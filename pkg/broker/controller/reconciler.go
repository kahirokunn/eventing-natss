/*
Copyright 2026 The Knative Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrs "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/controller"
	"knative.dev/pkg/kmap"
	"knative.dev/pkg/logging"
	"knative.dev/pkg/network"
	pkgreconciler "knative.dev/pkg/reconciler"
	"knative.dev/pkg/resolver"
	"knative.dev/pkg/tracker"

	eventingduckv1 "knative.dev/eventing/pkg/apis/duck/v1"
	eventingv1 "knative.dev/eventing/pkg/apis/eventing/v1"
	eventingclientset "knative.dev/eventing/pkg/client/clientset/versioned"
	eventinglisters "knative.dev/eventing/pkg/client/listers/eventing/v1"

	eventingv1alpha1 "knative.dev/eventing-natss/pkg/apis/eventing/v1alpha1"
	"knative.dev/eventing-natss/pkg/broker/autoscaler"
	brokerconfig "knative.dev/eventing-natss/pkg/broker/config"
	"knative.dev/eventing-natss/pkg/broker/contract"
	"knative.dev/eventing-natss/pkg/broker/controller/resources"
	brokeroidc "knative.dev/eventing-natss/pkg/broker/oidc"
	brokerutils "knative.dev/eventing-natss/pkg/broker/utils"
	commonconfig "knative.dev/eventing-natss/pkg/common/config"
)

const (
	// Event reasons
	ReasonContractUpdated                = "ContractUpdated"
	ReasonContractFailed                 = "ContractFailed"
	ReasonFilterDeploymentCreated        = "FilterDeploymentCreated"
	ReasonFilterDeploymentUpdated        = "FilterDeploymentUpdated"
	ReasonFilterDeploymentFailed         = "FilterDeploymentFailed"
	ReasonFilterServiceCreated           = "FilterServiceCreated"
	ReasonFilterServiceFailed            = "FilterServiceFailed"
	ReasonStreamCreated                  = "JetStreamStreamCreated"
	ReasonStreamUpdated                  = "JetStreamStreamUpdated"
	ReasonStreamFailed                   = "JetStreamStreamFailed"
	ReasonLegacyConfigDeprecated         = "LegacyConfigDeprecated"
	ReasonLegacyDefaultsConfigDeprecated = "LegacyDefaultsConfigDeprecated"
	ReasonConfigMapReferenceIgnored      = "ConfigMapReferenceIgnored"
	ReasonAutoscalerConfigured           = "AutoscalerConfigured"
	ReasonAutoscalerFallback             = "AutoscalerUnavailableFallback"
	ReasonAutoscalerFailed               = "AutoscalerReconcileFailed"
	ReasonAutoscalerSafetyWakeup         = "AutoscalerSafetyWakeup"

	// DataplaneClusterRoleName is retained for compatibility and names the
	// permanently empty legacy role. New filters never bind it.
	DataplaneClusterRoleName = "natsjetstream-broker-dataplane"
	// FilterReaderClusterRoleName is the namespace-scoped reader role bound to
	// each per-Broker filter ServiceAccount.
	FilterReaderClusterRoleName = "natsjetstream-broker-filter-reader"
	// OIDCTokenCreatorClusterRoleName permits a filter to request tokens only
	// for the reserved, permissionless delivery identity in its own namespace.
	OIDCTokenCreatorClusterRoleName = brokeroidc.TokenCreatorClusterRoleName
)

var (
	errFilterDeploymentNotOwned = errors.New("filter deployment is not owned by broker")
	errFilterServiceNotOwned    = errors.New("filter service is not owned by broker")
)

// Reconciler implements controller.Reconciler for Broker resources.
type Reconciler struct {
	kubeClientSet  kubernetes.Interface
	eventingClient eventingclientset.Interface
	dynamicClient  dynamic.Interface

	// Listers for Kubernetes resources
	deploymentLister appsv1listers.DeploymentLister
	serviceLister    corev1listers.ServiceLister

	// Lister for Triggers, used to decide whether a broker needs a filter
	brokerLister  eventinglisters.BrokerLister
	triggerLister eventinglisters.TriggerLister

	// Lister for the NatsJetStreamBrokerConfigs referenced by brokers
	brokerConfigLister cache.GenericLister

	// Contract manager for updating shared ingress configuration
	contractManager *contract.Manager

	// NATS JetStream connection
	js nats.JetStreamContext

	// URI resolver for resolving the dead letter sink address
	uriResolver *resolver.URIResolver

	// Tracks the NatsJetStreamBrokerConfigs referenced by brokers.
	tracker tracker.Interface

	// NATS URL for data plane components
	natsURL          string
	natsConfigJSON   string
	autoscalerConfig *commonconfig.NatsAutoscalerConfig

	// Image configuration
	filterImage          string
	filterServiceAccount string

	// Shared ingress service configuration
	ingressServiceName string
	ingressNamespace   string
}

// ReconcileKind implements Interface.ReconcileKind
func (r *Reconciler) ReconcileKind(ctx context.Context, b *eventingv1.Broker) pkgreconciler.Event {
	logger := logging.FromContext(ctx)
	logger.Infow("Reconciling broker", zap.String("broker", b.Name), zap.String("namespace", b.Namespace))

	// Get stream name for this broker
	streamName := brokerutils.BrokerStreamName(b)
	publishSubject := brokerutils.BrokerPublishSubjectName(b.Namespace, b.Name)

	// Load broker configuration (once for the entire reconciliation)
	brokerCfg, err := r.getBrokerConfig(ctx, b)
	if err != nil {
		logger.Errorw("Failed to get broker config", zap.Error(err))
		b.Status.MarkIngressFailed("ConfigLoadFailed", "Failed to load broker configuration: %v", err)
		return fmt.Errorf("failed to get broker config: %w", err)
	}

	// Step 1: Reconcile JetStream stream
	if err := r.reconcileStream(ctx, b, streamName, publishSubject, brokerCfg); err != nil {
		return err
	}

	// Step 2: Build contract ConfigMap for shared ingress
	brokerContract := contract.BrokerContract{
		UID:            string(b.UID),
		Namespace:      b.Namespace,
		Name:           b.Name,
		StreamName:     streamName,
		PublishSubject: publishSubject,
		Path:           fmt.Sprintf("/%s/%s", b.Namespace, b.Name),
		Generation:     b.Generation,
	}

	// Step 3: Update the shared ingress contract
	contractUpdated, err := r.contractManager.UpdateBrokerIfChanged(ctx, brokerContract)
	if err != nil {
		logger.Errorw("Failed to update contract", zap.Error(err))
		controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeWarning, ReasonContractFailed, err.Error())
		b.Status.MarkIngressFailed("ContractUpdateFailed", "Failed to update contract ConfigMap: %v", err)
		return fmt.Errorf("failed to update contract: %w", err)
	}

	if contractUpdated {
		controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeNormal, ReasonContractUpdated, "Contract updated")
	}

	// Step 4: Check shared ingress deployment readiness
	if err := r.propagateIngressAvailability(ctx, b); err != nil {
		return err
	}

	// Refresh the Broker dead letter sink before validating the aggregate
	// filter audience set. Triggers inherit this status; resolving it after the
	// audience gate would make an invalid referenced audience impossible to
	// correct because every reconcile would return on the stale inherited value.
	if b.Spec.Delivery == nil || b.Spec.Delivery.DeadLetterSink == nil {
		b.Status.MarkDeadLetterSinkNotConfigured()
	} else {
		dlsAddr, err := r.resolveDeadLetterSink(ctx, b)
		if err != nil {
			b.Status.MarkDeadLetterSinkResolvedFailed("DeadLetterSinkResolveFailed", "Failed to resolve dead letter sink: %v", err)
			return fmt.Errorf("failed to resolve dead letter sink: %w", err)
		}
		b.Status.MarkDeadLetterSinkResolvedSucceeded(eventingduckv1.NewDeliveryStatusFromAddressable(dlsAddr))
	}

	// Steps 5-7: The per-broker filter only dispatches events to trigger
	// subscribers, so it is needed only when triggers exist. Ingress and the
	// JetStream stream (steps 1-4) are always reconciled, so events are still
	// received and stored regardless of triggers — a filter created later
	// consumes the buffered messages.
	triggers, err := r.listTriggers(b)
	if err != nil {
		b.Status.MarkFilterFailed("TriggerListFailed", "Failed to list triggers: %v", err)
		return fmt.Errorf("failed to list triggers: %w", err)
	}
	if len(triggers) == 0 {
		triggers, err = r.listLiveTriggers(ctx, b)
		if err != nil {
			b.Status.MarkFilterFailed("TriggerListFailed", "Failed to confirm the live trigger list: %v", err)
			return fmt.Errorf("failed to confirm live triggers before filter cleanup: %w", err)
		}
	}
	autoscalerFallback := false
	autoscalerConfigured := false
	var autoscalerCleanupErr error
	if len(triggers) > 0 {
		oidcAudiences, err := brokeroidc.AudiencesFromTriggers(triggers)
		if err != nil {
			b.Status.MarkFilterFailed("OIDCAudienceInvalid", "Cannot configure destination identities: %v", err)
			return fmt.Errorf("invalid filter OIDC audiences: %w", err)
		}
		// Grant the filter only the namespaced and exact-secret access it needs.
		// Complete RBAC before creating or updating a Pod that uses the account.
		oidcIdentityUID, err := r.reconcileDataplaneRBACWithOIDCIdentity(ctx, b, len(oidcAudiences) > 0)
		if err != nil {
			b.Status.MarkFilterFailed("FilterRBACFailed", "Failed to configure filter identity and permissions: %v", err)
			controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeWarning, "FilterRBACFailed", err.Error())
			return err
		}

		filterMode := filterAvailabilityStatic
		settings, settingsErr := autoscaler.ResolveSettings(b.Annotations)
		autoscalingRequested := b.Annotations[autoscaler.ClassAnnotation] == autoscaler.KEDAClass

		switch {
		case !autoscalingRequested:
			cleanupErr, err := r.reconcileAutoscalerDisabled(ctx, b, streamName, brokerCfg, oidcIdentityUID)
			if err != nil {
				b.Status.MarkFilterFailed(ReasonAutoscalerFailed, "Failed to disable autoscaler: %v", err)
				return err
			}
			autoscalerCleanupErr = cleanupErr

		case settingsErr != nil:
			autoscalerFallback = true
			filterMode = filterAvailabilityFallback
			cleanupErr, err := r.reconcileAutoscalerFallback(ctx, b, streamName, brokerCfg, int32(autoscaler.FallbackReplicaCountFromAnnotations(b.Annotations)), settingsErr, oidcIdentityUID)
			if err != nil {
				b.Status.MarkFilterFailed(ReasonAutoscalerFailed, "Failed to activate autoscaler fallback: %v", err)
				return err
			}
			autoscalerCleanupErr = cleanupErr

		default:
			monitoring, err := r.monitoringConfig()
			if err != nil {
				autoscalerFallback = true
				filterMode = filterAvailabilityFallback
				cleanupErr, fallbackErr := r.reconcileAutoscalerFallback(ctx, b, streamName, brokerCfg, int32(autoscaler.FallbackReplicaCount(settings.MinScale)), err, oidcIdentityUID)
				if fallbackErr != nil {
					b.Status.MarkFilterFailed(ReasonAutoscalerFailed, "Failed to activate autoscaler fallback: %v", fallbackErr)
					return fallbackErr
				}
				autoscalerCleanupErr = cleanupErr
				break
			}

			// Create the target at the safety floor on first use, then preserve
			// the scale subresource value managed by KEDA.
			policy := autoscaledReplicaPolicy(settings)
			policy.oidcServiceAccountUID = oidcIdentityUID
			if err := r.reconcileFilterDeployment(ctx, b, streamName, brokerCfg, policy); err != nil {
				return err
			}
			expected, err := autoscaler.MakeScaledObject(b, triggers, resources.FilterName(b.Name), settings, monitoring)
			if err == nil {
				err = r.reconcileScaledObject(ctx, expected, b)
			}
			if err != nil {
				if errors.Is(err, errScaledObjectNotOwned) {
					b.Status.MarkFilterFailed(ReasonAutoscalerFailed, "Cannot manage autoscaler: %v", err)
					controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeWarning, ReasonAutoscalerFailed, err.Error())
					return err
				}
				autoscalerFallback = true
				filterMode = filterAvailabilityFallback
				cleanupErr, fallbackErr := r.reconcileAutoscalerFallback(ctx, b, streamName, brokerCfg, int32(autoscaler.FallbackReplicaCount(settings.MinScale)), err, oidcIdentityUID)
				if fallbackErr != nil {
					b.Status.MarkFilterFailed(ReasonAutoscalerFailed, "Failed to activate autoscaler fallback: %v", fallbackErr)
					return fallbackErr
				}
				autoscalerCleanupErr = cleanupErr
			} else {
				if err := r.reconcileAutoscalerSafetyWakeup(ctx, b, triggers, streamName, settings); err != nil {
					b.Status.MarkFilterFailed(ReasonAutoscalerFailed, "Failed autoscaler safety check: %v", err)
					return err
				}
				filterMode = filterAvailabilityAutoscaled
				autoscalerConfigured = true
				controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeNormal, ReasonAutoscalerConfigured, "KEDA autoscaler configured")
			}
		}

		filterService, err := r.reconcileFilterService(ctx, b)
		if err != nil {
			return err
		}
		if err := r.propagateFilterAvailability(ctx, b, filterService, filterMode); err != nil {
			return err
		}
	} else {
		// No triggers reference this broker: tear down the filter if present and
		// mark the condition ready so the broker still becomes Ready (required
		// before any trigger can be created against it).
		filterErr := r.deleteFilter(ctx, b)
		rbacErr := r.deleteDataplaneRBAC(ctx, b)
		if err := errors.Join(filterErr, rbacErr); err != nil {
			return err
		}
		b.Status.GetConditionSet().Manage(&b.Status).MarkTrueWithReason(eventingv1.BrokerConditionFilter, "NoTriggers", "No triggers reference this broker")
	}

	// Step 8: Set broker address to shared ingress with path
	b.Status.SetAddress(&duckv1.Addressable{
		Name: ptr.To("http"),
		URL: &apis.URL{
			Scheme: "http",
			Host:   network.GetServiceHostname(r.ingressServiceName, r.ingressNamespace),
			Path:   fmt.Sprintf("/%s/%s", b.Namespace, b.Name),
		},
	})

	// Step 9: Mark TriggerChannel as ready (we use JetStream instead of a channel)
	b.Status.GetConditionSet().Manage(&b.Status).MarkTrue(eventingv1.BrokerConditionTriggerChannel)

	// Step 10: This Broker authenticates outbound destinations independently,
	// but it does not implement Knative EventPolicy subject selection.
	b.Status.MarkEventPoliciesTrueWithReason("EventPoliciesSkipped", "Feature %q is disabled", "EventPolicy")

	if autoscalerCleanupErr != nil {
		return autoscalerCleanupErr
	}
	logger.Infow("Broker reconciliation completed successfully", zap.String("broker", b.Name))
	// ScaledObject status is not a KEDA heartbeat. Poll while autoscaling is
	// active so the live JetStream safety check can wake a filter if KEDA stops,
	// and so static fallback cleanup can be retried after KEDA recovers.
	if autoscalerFallback || autoscalerConfigured {
		return controller.NewRequeueAfter(30 * time.Second)
	}
	return nil
}

// reconcileStream creates the JetStream stream for the broker, or updates the
// existing stream to match brokerCfg.
func (r *Reconciler) reconcileStream(ctx context.Context, b *eventingv1.Broker, streamName, publishSubject string, brokerCfg *eventingv1alpha1.NatsJetStreamBrokerConfigSpec) pkgreconciler.Event {
	logger := logging.FromContext(ctx)
	streamConfig := brokerconfig.BuildNatsStreamConfig(streamName, publishSubject, brokerCfg)

	// Check if stream exists
	existing, err := r.js.StreamInfo(streamName)
	if err != nil {
		if !errors.Is(err, nats.ErrStreamNotFound) {
			logger.Errorw("Failed to get stream info", zap.Error(err), zap.String("stream", streamName))
			b.Status.MarkIngressFailed("StreamInfoFailed", "Failed to get JetStream stream info: %v", err)
			return fmt.Errorf("failed to get stream info: %w", err)
		}

		// Stream doesn't exist, create it
		_, err = r.js.AddStream(streamConfig)
		if err != nil {
			logger.Errorw("Failed to create JetStream stream", zap.Error(err), zap.String("stream", streamName))
			controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeWarning, ReasonStreamFailed, err.Error())
			b.Status.MarkIngressFailed("StreamCreationFailed", "Failed to create JetStream stream: %v", err)
			return fmt.Errorf("failed to create stream: %w", err)
		}

		logger.Infow("JetStream stream created", zap.String("stream", streamName))
		controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeNormal, ReasonStreamCreated, "JetStream stream created")
		return nil
	}

	// Update in place and let JetStream normalize defaults rather than duplicating
	// its defaulting rules here. Compare the stored configs before and after the
	// update so unchanged reconciliations don't emit update events.
	updated, err := r.js.UpdateStream(streamConfig)
	if err != nil {
		logger.Errorw("Failed to update JetStream stream", zap.Error(err), zap.String("stream", streamName))
		controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeWarning, ReasonStreamFailed, err.Error())
		b.Status.MarkIngressFailed("StreamUpdateFailed", "Failed to update JetStream stream: %v", err)
		return fmt.Errorf("failed to update stream: %w", err)
	}
	if !equality.Semantic.DeepEqual(existing.Config, updated.Config) {
		logger.Infow("JetStream stream updated", zap.String("stream", streamName))
		controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeNormal, ReasonStreamUpdated, "JetStream stream updated")
	}

	return nil
}

// resolveDeadLetterSink resolves the broker's dead letter sink to an Addressable.
// A Ref without a namespace defaults to the broker's namespace.
func (r *Reconciler) resolveDeadLetterSink(ctx context.Context, b *eventingv1.Broker) (*duckv1.Addressable, error) {
	destination := *b.Spec.Delivery.DeadLetterSink.DeepCopy()
	if destination.Ref != nil {
		namespace := destination.Ref.Namespace
		if namespace == "" {
			namespace = b.Namespace
		}
		destination.Ref.Namespace = namespace
	}
	return r.uriResolver.AddressableFromDestinationV1(ctx, destination, b)
}

// propagateIngressAvailability checks if the shared ingress deployment is available
func (r *Reconciler) propagateIngressAvailability(ctx context.Context, b *eventingv1.Broker) pkgreconciler.Event {
	logger := logging.FromContext(ctx)

	deployment, err := r.deploymentLister.Deployments(r.ingressNamespace).Get(r.ingressServiceName)
	if err != nil {
		if apierrs.IsNotFound(err) {
			b.Status.MarkIngressFailed("DeploymentNotFound", "Shared ingress deployment %q not found in namespace %q", r.ingressServiceName, r.ingressNamespace)
			return nil
		}
		logger.Errorw("Failed to get shared ingress deployment", zap.Error(err))
		b.Status.MarkIngressFailed("DeploymentGetFailed", "Failed to get shared ingress deployment: %v", err)
		return fmt.Errorf("failed to get ingress deployment: %w", err)
	}

	if deployment.Status.ReadyReplicas == 0 {
		b.Status.MarkIngressFailed("DeploymentNotReady", "Shared ingress deployment has no ready replicas")
		return nil
	}

	b.Status.GetConditionSet().Manage(&b.Status).MarkTrue(eventingv1.BrokerConditionIngress)
	return nil
}

type filterAvailabilityMode int

const (
	filterAvailabilityStatic filterAvailabilityMode = iota
	filterAvailabilityAutoscaled
	filterAvailabilityFallback
)

type filterReplicaPolicy struct {
	desiredReplicas       *int32
	preserveExisting      bool
	oidcServiceAccountUID types.UID
}

var filterReplicaStatic = filterReplicaPolicy{}

func autoscaledReplicaPolicy(settings autoscaler.Settings) filterReplicaPolicy {
	return filterReplicaPolicy{
		desiredReplicas:  ptr.To(int32(autoscaler.FallbackReplicaCount(settings.MinScale))),
		preserveExisting: true,
	}
}

func fallbackReplicaPolicy(replicas int32) filterReplicaPolicy {
	return filterReplicaPolicy{desiredReplicas: ptr.To(replicas)}
}

// propagateFilterAvailability checks if the filter deployment is available.
// A KEDA-managed desired replica count of zero is healthy, not an outage.
func (r *Reconciler) propagateFilterAvailability(ctx context.Context, b *eventingv1.Broker, svc *corev1.Service, modes ...filterAvailabilityMode) pkgreconciler.Event {
	logger := logging.FromContext(ctx)
	mode := filterAvailabilityStatic
	if len(modes) > 0 {
		mode = modes[0]
	}

	deploymentName := resources.FilterName(b.Name)
	deployment, err := r.deploymentLister.Deployments(b.Namespace).Get(deploymentName)
	if err != nil {
		if apierrs.IsNotFound(err) {
			b.Status.MarkFilterFailed("DeploymentNotFound", "Filter deployment does not exist")
			return nil // Don't return error, let controller requeue
		}
		logger.Errorw("Failed to get filter deployment", zap.Error(err))
		b.Status.MarkFilterFailed("DeploymentGetFailed", "Failed to get filter deployment: %v", err)
		return fmt.Errorf("failed to get filter deployment: %w", err)
	}
	if mode == filterAvailabilityAutoscaled && deployment.Spec.Replicas != nil && *deployment.Spec.Replicas == 0 {
		b.Status.GetConditionSet().Manage(&b.Status).MarkTrueWithReason(eventingv1.BrokerConditionFilter, "ScaledToZero", "KEDA scaled the filter deployment to zero")
		return nil
	}
	if deployment.Status.ReadyReplicas == 0 {
		b.Status.MarkFilterFailed("DeploymentNotReady", "Filter deployment has no ready replicas")
		return nil // Don't return error, let controller requeue
	}

	if mode == filterAvailabilityFallback {
		b.Status.GetConditionSet().Manage(&b.Status).MarkTrueWithReason(eventingv1.BrokerConditionFilter, ReasonAutoscalerFallback, "KEDA is unavailable; using static filter replicas")
	} else {
		b.Status.GetConditionSet().Manage(&b.Status).MarkTrue(eventingv1.BrokerConditionFilter)
	}
	return nil
}

// filterMetadataAnnotation holds a filterDeploymentMetadata as JSON.
const filterMetadataAnnotation = "natsjetstream.eventing.knative.dev/filter-deployment-metadata"

// filterDeploymentMetadata records what the controller applied to the filter
// Deployment: the label and annotation keys, so removed keys can be pruned
// without touching metadata set by other controllers, and a hash of the Spec.
type filterDeploymentMetadata struct {
	Labels      []string `json:"labels,omitempty"`
	Annotations []string `json:"annotations,omitempty"`

	PodLabels      []string `json:"podLabels,omitempty"`
	PodAnnotations []string `json:"podAnnotations,omitempty"`
	Env            []string `json:"env,omitempty"`

	// SpecHash detects fields removed from the configuration, which comparing
	// Specs cannot see.
	SpecHash string `json:"specHash,omitempty"`
}

// trackFilterMetadata records d's label and annotation keys and Spec hash in
// filterMetadataAnnotation. Call it on d as built, before anything else adds
// metadata.
func trackFilterMetadata(d *appsv1.Deployment) error {
	spec, err := json.Marshal(d.Spec)
	if err != nil {
		return fmt.Errorf("failed to encode filter deployment spec: %w", err)
	}
	var env []string
	for _, container := range d.Spec.Template.Spec.Containers {
		if container.Name == resources.FilterContainerName {
			for _, variable := range container.Env {
				env = append(env, variable.Name)
			}
		}
	}
	data, err := json.Marshal(filterDeploymentMetadata{
		PodLabels:      slices.Sorted(maps.Keys(d.Spec.Template.Labels)),
		PodAnnotations: slices.Sorted(maps.Keys(d.Spec.Template.Annotations)),
		Env:            env,
		Labels:         slices.Sorted(maps.Keys(d.Labels)),
		Annotations:    slices.Sorted(maps.Keys(d.Annotations)),
		SpecHash:       fmt.Sprintf("%x", sha256.Sum256(spec)),
	})
	if err != nil {
		return fmt.Errorf("failed to encode filter deployment metadata keys: %w", err)
	}
	// Union copies: d.Annotations may alias the broker configuration's map.
	d.Annotations = kmap.Union(d.Annotations, map[string]string{filterMetadataAnnotation: string(data)})
	return nil
}

// trackedFilterMetadata returns what trackFilterMetadata recorded on d, or the
// zero value if d was never tracked.
func trackedFilterMetadata(d *appsv1.Deployment) (filterDeploymentMetadata, error) {
	var tracked filterDeploymentMetadata
	if data := d.Annotations[filterMetadataAnnotation]; data != "" {
		if err := json.Unmarshal([]byte(data), &tracked); err != nil {
			return filterDeploymentMetadata{}, err
		}
	}
	return tracked, nil
}

// desiredFilterDeployment builds the filter Deployment the broker should have.
func (r *Reconciler) desiredFilterDeployment(b *eventingv1.Broker, streamName string, brokerCfg *eventingv1alpha1.NatsJetStreamBrokerConfigSpec, oidcUID types.UID) (*appsv1.Deployment, error) {
	var filterTemplate *eventingv1alpha1.DeploymentTemplate
	if brokerCfg != nil {
		filterTemplate = brokerCfg.Filter
	}

	d := resources.MakeFilterDeployment(&resources.FilterArgs{
		Broker:                b,
		Image:                 r.filterImage,
		ServiceAccountName:    r.dataplaneIdentity(b),
		StreamName:            streamName,
		NatsURL:               r.natsURL,
		NatsConfigJSON:        r.natsConfigJSON,
		OIDCServiceAccountUID: string(oidcUID),
		Template:              filterTemplate,
	})
	if err := trackFilterMetadata(d); err != nil {
		return nil, err
	}
	return d, nil
}

// reconcileFilterDeployment ensures the filter deployment exists and matches
// the broker configuration.
func (r *Reconciler) reconcileFilterDeployment(ctx context.Context, b *eventingv1.Broker, streamName string, brokerCfg *eventingv1alpha1.NatsJetStreamBrokerConfigSpec, policies ...filterReplicaPolicy) pkgreconciler.Event {
	policy := filterReplicaStatic
	if len(policies) > 0 {
		policy = policies[0]
	}
	expected, err := r.desiredFilterDeployment(b, streamName, brokerCfg, policy.oidcServiceAccountUID)
	if err != nil {
		return err
	}

	if policy.desiredReplicas != nil {
		expected.Spec.Replicas = ptr.To(*policy.desiredReplicas)
	}

	name := resources.FilterName(b.Name)
	existing, err := r.deploymentLister.Deployments(b.Namespace).Get(name)
	if apierrs.IsNotFound(err) {
		deployments := r.kubeClientSet.AppsV1().Deployments(b.Namespace)
		_, err = deployments.Create(ctx, expected, metav1.CreateOptions{})
		if err == nil {
			controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeNormal, ReasonFilterDeploymentCreated, "Filter deployment created")
			return nil
		}
		if !apierrs.IsAlreadyExists(err) {
			return r.failFilterDeployment(ctx, b, "create", err)
		}
		// A fallback can run before the informer sees the Deployment created
		// earlier in this reconciliation.
		existing, err = deployments.Get(ctx, name, metav1.GetOptions{})
	}
	if err != nil {
		return r.failFilterDeployment(ctx, b, "get", err)
	}
	if !metav1.IsControlledBy(existing, b) {
		return fmt.Errorf("%w: %s/%s", errFilterDeploymentNotOwned, b.Namespace, name)
	}
	if policy.preserveExisting && existing.Spec.Replicas != nil {
		expected.Spec.Replicas = ptr.To(*existing.Spec.Replicas)
	}
	return r.updateFilterDeployment(ctx, b, existing, expected)
}

// updateFilterDeployment updates existing if it differs from expected. Metadata
// added by other controllers, such as the revision annotation, is kept.
func (r *Reconciler) updateFilterDeployment(ctx context.Context, b *eventingv1.Broker, existing, expected *appsv1.Deployment) pkgreconciler.Event {
	tracked, err := trackedFilterMetadata(existing)
	if err != nil {
		b.Status.MarkFilterFailed("FilterDeploymentFailed", "Failed to decode filter deployment metadata keys: %v", err)
		return fmt.Errorf("failed to decode filter deployment metadata keys: %w", err)
	}

	labels := kmap.Union(kmap.ExcludeKeyList(existing.Labels, tracked.Labels), expected.Labels)
	annotations := kmap.Union(kmap.ExcludeKeyList(existing.Annotations, tracked.Annotations), expected.Annotations)

	toUpdate, err := mergeFilterDeployment(existing, expected, tracked)
	if err != nil {
		return err
	}
	toUpdate.Labels = labels
	toUpdate.Annotations = annotations
	if equality.Semantic.DeepEqual(toUpdate, existing) {
		return nil
	}
	if _, err := r.kubeClientSet.AppsV1().Deployments(b.Namespace).Update(ctx, toUpdate, metav1.UpdateOptions{}); err != nil {
		return r.failFilterDeployment(ctx, b, "update", err)
	}
	controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeNormal, ReasonFilterDeploymentUpdated, "Filter deployment updated")
	return nil
}

// failFilterDeployment logs err and marks the filter failed. verb is "get",
// "create" or "update".
func (r *Reconciler) failFilterDeployment(ctx context.Context, b *eventingv1.Broker, verb string, err error) pkgreconciler.Event {
	logging.FromContext(ctx).Errorw("Failed to "+verb+" filter deployment", zap.Error(err))
	b.Status.MarkFilterFailed("FilterDeploymentFailed", "Failed to "+verb+" filter deployment: %v", err)
	return fmt.Errorf("failed to %s filter deployment: %w", verb, err)
}

// reconcileFilterService ensures the filter service exists
func (r *Reconciler) reconcileFilterService(ctx context.Context, b *eventingv1.Broker) (*corev1.Service, pkgreconciler.Event) {
	logger := logging.FromContext(ctx)

	expected := resources.MakeFilterService(b)
	name := resources.FilterName(b.Name)

	existing, err := r.serviceLister.Services(b.Namespace).Get(name)
	if err != nil {
		if apierrs.IsNotFound(err) {
			svc, err := r.kubeClientSet.CoreV1().Services(b.Namespace).Create(ctx, expected, metav1.CreateOptions{})
			if err != nil {
				logger.Errorw("Failed to create filter service", zap.Error(err))
				b.Status.MarkFilterFailed("FilterServiceFailed", "Failed to create filter service: %v", err)
				return nil, fmt.Errorf("failed to create filter service: %w", err)
			}
			controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeNormal, ReasonFilterServiceCreated, "Filter service created")
			return svc, nil
		}
		logger.Errorw("Failed to get filter service", zap.Error(err))
		b.Status.MarkFilterFailed("FilterServiceFailed", "Failed to get filter service: %v", err)
		return nil, fmt.Errorf("failed to get filter service: %w", err)
	}

	if !metav1.IsControlledBy(existing, b) {
		return nil, fmt.Errorf("%w: %s/%s", errFilterServiceNotOwned, b.Namespace, name)
	}

	toUpdate, err := mergeFilterService(existing, expected)
	if err != nil {
		return nil, err
	}
	if !equality.Semantic.DeepEqual(toUpdate, existing) {
		svc, err := r.kubeClientSet.CoreV1().Services(b.Namespace).Update(ctx, toUpdate, metav1.UpdateOptions{})
		if err != nil {
			logger.Errorw("Failed to update filter service", zap.Error(err))
			b.Status.MarkFilterFailed("FilterServiceFailed", "Failed to update filter service: %v", err)
			return nil, fmt.Errorf("failed to update filter service: %w", err)
		}
		return svc, nil
	}

	return existing, nil
}

// listTriggers returns only Triggers owned by this Broker.
func (r *Reconciler) listTriggers(b *eventingv1.Broker) ([]*eventingv1.Trigger, error) {
	triggers, err := r.triggerLister.Triggers(b.Namespace).List(labels.Everything())
	if err != nil {
		return nil, err
	}
	result := make([]*eventingv1.Trigger, 0, len(triggers))
	for _, t := range triggers {
		if t.Spec.Broker == b.Name {
			result = append(result, t)
		}
	}
	return result, nil
}

// listLiveTriggers closes the destructive cache-miss window before filter
// teardown. Informers are eventually consistent, so an empty cached list is
// not sufficient evidence that a newly-created Trigger does not exist.
func (r *Reconciler) listLiveTriggers(ctx context.Context, b *eventingv1.Broker) ([]*eventingv1.Trigger, error) {
	if r.eventingClient == nil {
		return nil, errors.New("eventing client is unavailable")
	}
	list, err := r.eventingClient.EventingV1().Triggers(b.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	result := make([]*eventingv1.Trigger, 0, len(list.Items))
	for index := range list.Items {
		if list.Items[index].Spec.Broker == b.Name {
			result = append(result, list.Items[index].DeepCopy())
		}
	}
	return result, nil
}

// hasTriggers is retained as a small query helper for callers and tests.
func (r *Reconciler) hasTriggers(b *eventingv1.Broker) (bool, error) {
	triggers, err := r.listTriggers(b)
	return len(triggers) > 0, err
}

func (r *Reconciler) monitoringConfig() (autoscaler.MonitoringConfig, error) {
	if r.autoscalerConfig == nil {
		return autoscaler.MonitoringConfig{}, fmt.Errorf("autoscaler configuration is missing from config-nats-broker")
	}
	return autoscaler.ValidateMonitoringConfig(
		r.autoscalerConfig.MonitoringEndpoint,
		r.autoscalerConfig.Account,
		r.autoscalerConfig.UseHTTPS,
	)
}

func (r *Reconciler) reconcileAutoscalerDisabled(ctx context.Context, b *eventingv1.Broker, streamName string, brokerCfg *eventingv1alpha1.NatsJetStreamBrokerConfigSpec, oidcUIDs ...types.UID) (cleanupErr, reconcileErr error) {
	targetName := resources.FilterName(b.Name)
	if err := r.rejectForeignScaledObject(ctx, b, targetName); err != nil {
		return nil, err
	}
	policy := filterReplicaStatic
	if len(oidcUIDs) > 0 {
		policy.oidcServiceAccountUID = oidcUIDs[0]
	}
	if err := r.reconcileFilterDeployment(ctx, b, streamName, brokerCfg, policy); err != nil {
		return nil, err
	}
	return r.deleteScaledObject(ctx, b, targetName), nil
}

func (r *Reconciler) activateAutoscalerFallback(ctx context.Context, b *eventingv1.Broker, replicas int32, cause error) error {
	logger := logging.FromContext(ctx)
	logger.Warnw("KEDA autoscaler is unavailable; using static filter replicas", zap.Error(cause), zap.Int32("replicas", replicas))
	controller.GetEventRecorder(ctx).Event(b, corev1.EventTypeWarning, ReasonAutoscalerFallback, cause.Error())

	// The target Deployment has already been restored before cleanup starts, so
	// a KEDA finalizer cannot leave the Broker scaled to zero indefinitely.
	if err := r.deleteScaledObject(ctx, b, resources.FilterName(b.Name)); err != nil {
		return fmt.Errorf("failed to remove ScaledObject while activating fallback: %w", err)
	}
	return nil
}

// reconcileAutoscalerFallback restores the safety replica even when cleanup
// of an existing ScaledObject fails. Returning the cleanup error afterwards
// keeps reconciliation retrying and reasserting the replica until KEDA and its
// generated HPA no longer race the static fallback.
func (r *Reconciler) reconcileAutoscalerFallback(ctx context.Context, b *eventingv1.Broker, streamName string, brokerCfg *eventingv1alpha1.NatsJetStreamBrokerConfigSpec, replicas int32, cause error, oidcUIDs ...types.UID) (cleanupErr, reconcileErr error) {
	targetName := resources.FilterName(b.Name)
	if err := r.rejectForeignScaledObject(ctx, b, targetName); err != nil {
		return nil, err
	}
	policy := fallbackReplicaPolicy(replicas)
	if len(oidcUIDs) > 0 {
		policy.oidcServiceAccountUID = oidcUIDs[0]
	}
	if err := r.reconcileFilterDeployment(ctx, b, streamName, brokerCfg, policy); err != nil {
		return nil, err
	}
	return r.activateAutoscalerFallback(ctx, b, replicas, cause), nil
}

// deleteFilter removes the filter deployment and service for a broker with no
// triggers. Missing resources are treated as already deleted.
func (r *Reconciler) deleteFilter(ctx context.Context, b *eventingv1.Broker) pkgreconciler.Event {
	logger := logging.FromContext(ctx)
	name := resources.FilterName(b.Name)
	if err := r.preflightFilterDeletion(ctx, b, name); err != nil {
		return err
	}
	if err := r.deleteScaledObject(ctx, b, name); err != nil {
		logger.Errorw("Failed to delete filter ScaledObject", zap.Error(err))
		b.Status.MarkFilterFailed("ScaledObjectDeleteFailed", "Failed to delete filter ScaledObject: %v", err)
		return fmt.Errorf("failed to delete filter ScaledObject: %w", err)
	}

	if err := r.deleteFilterDeployment(ctx, b, name); err != nil {
		logger.Errorw("Failed to delete filter deployment", zap.Error(err))
		b.Status.MarkFilterFailed("FilterDeploymentDeleteFailed", "Failed to delete filter deployment: %v", err)
		return fmt.Errorf("failed to delete filter deployment: %w", err)
	}
	if err := r.deleteFilterService(ctx, b, name); err != nil {
		logger.Errorw("Failed to delete filter service", zap.Error(err))
		b.Status.MarkFilterFailed("FilterServiceDeleteFailed", "Failed to delete filter service: %v", err)
		return fmt.Errorf("failed to delete filter service: %w", err)
	}
	return nil
}

// preflightFilterDeletion validates every same-name child before mutating any
// of them. This prevents a foreign collision in one kind from causing partial
// deletion of the Broker-owned children in the other kinds.
func (r *Reconciler) preflightFilterDeletion(ctx context.Context, b *eventingv1.Broker, name string) error {
	if err := r.preflightScaledObjectDeletion(ctx, b, name); err != nil {
		return err
	}
	deployment, err := r.kubeClientSet.AppsV1().Deployments(b.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil && !apierrs.IsNotFound(err) {
		return fmt.Errorf("failed to get filter deployment before deletion: %w", err)
	}
	if err == nil && !metav1.IsControlledBy(deployment, b) {
		return fmt.Errorf("%w: %s/%s", errFilterDeploymentNotOwned, b.Namespace, name)
	}
	service, err := r.kubeClientSet.CoreV1().Services(b.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil && !apierrs.IsNotFound(err) {
		return fmt.Errorf("failed to get filter service before deletion: %w", err)
	}
	if err == nil && !metav1.IsControlledBy(service, b) {
		return fmt.Errorf("%w: %s/%s", errFilterServiceNotOwned, b.Namespace, name)
	}
	return nil
}

func objectDeleteOptions(object metav1.Object, propagation *metav1.DeletionPropagation) metav1.DeleteOptions {
	uid := object.GetUID()
	resourceVersion := object.GetResourceVersion()
	return metav1.DeleteOptions{
		PropagationPolicy: propagation,
		Preconditions: &metav1.Preconditions{
			UID:             &uid,
			ResourceVersion: &resourceVersion,
		},
	}
}

func (r *Reconciler) deleteFilterDeployment(ctx context.Context, b *eventingv1.Broker, name string) error {
	client := r.kubeClientSet.AppsV1().Deployments(b.Namespace)
	existing, err := client.Get(ctx, name, metav1.GetOptions{})
	if apierrs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(existing, b) {
		return fmt.Errorf("%w: %s/%s", errFilterDeploymentNotOwned, b.Namespace, name)
	}
	if existing.DeletionTimestamp == nil {
		foreground := metav1.DeletePropagationForeground
		if err := client.Delete(ctx, name, objectDeleteOptions(existing, &foreground)); err != nil && !apierrs.IsNotFound(err) {
			return err
		}
	}
	remaining, err := client.Get(ctx, name, metav1.GetOptions{})
	if apierrs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if remaining.UID != existing.UID || !metav1.IsControlledBy(remaining, b) {
		return fmt.Errorf("%w: %s/%s changed while being deleted", errFilterDeploymentNotOwned, b.Namespace, name)
	}
	return controller.NewRequeueAfter(time.Second)
}

func (r *Reconciler) deleteFilterService(ctx context.Context, b *eventingv1.Broker, name string) error {
	client := r.kubeClientSet.CoreV1().Services(b.Namespace)
	existing, err := client.Get(ctx, name, metav1.GetOptions{})
	if apierrs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(existing, b) {
		return fmt.Errorf("%w: %s/%s", errFilterServiceNotOwned, b.Namespace, name)
	}
	if existing.DeletionTimestamp == nil {
		if err := client.Delete(ctx, name, objectDeleteOptions(existing, nil)); err != nil && !apierrs.IsNotFound(err) {
			return err
		}
	}
	remaining, err := client.Get(ctx, name, metav1.GetOptions{})
	if apierrs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if remaining.UID != existing.UID || !metav1.IsControlledBy(remaining, b) {
		return fmt.Errorf("%w: %s/%s changed while being deleted", errFilterServiceNotOwned, b.Namespace, name)
	}
	return controller.NewRequeueAfter(time.Second)
}

// FinalizeKind cleans up resources when the broker is deleted
func (r *Reconciler) FinalizeKind(ctx context.Context, b *eventingv1.Broker) pkgreconciler.Event {
	logger := logging.FromContext(ctx)
	logger.Infow("Finalizing broker", zap.String("broker", b.Name))

	// Revoke cross-namespace access before performing external cleanup. Keeping
	// the finalizer on failure prevents a partially removed Broker from leaving
	// credentials reachable through a stale binding.
	if err := r.deleteDataplaneRBAC(ctx, b); err != nil {
		return err
	}

	// Delete from contract ConfigMap
	if err := r.contractManager.DeleteBroker(ctx, b.Namespace, b.Name); err != nil {
		logger.Errorw("Failed to delete broker from contract", zap.Error(err))
		return fmt.Errorf("failed to delete broker from contract: %w", err)
	}

	streamName := brokerutils.BrokerStreamName(b)

	// Delete the JetStream stream
	err := r.js.DeleteStream(streamName)
	if err != nil && !errors.Is(err, nats.ErrStreamNotFound) {
		logger.Errorw("Failed to delete JetStream stream", zap.Error(err), zap.String("stream", streamName))
		return fmt.Errorf("failed to delete stream: %w", err)
	}

	logger.Infow("Broker finalization completed", zap.String("broker", b.Name))
	return nil
}
