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

package filter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"go.uber.org/zap"
	apierrs "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/tools/cache"

	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/logging"
	"knative.dev/pkg/reconciler"

	eventingv1 "knative.dev/eventing/pkg/apis/eventing/v1"
	eventinglisters "knative.dev/eventing/pkg/client/listers/eventing/v1"
	"knative.dev/eventing/pkg/kncloudevents"

	"knative.dev/eventing-natss/pkg/broker/constants"
	brokeroidc "knative.dev/eventing-natss/pkg/broker/oidc"
	brokerutils "knative.dev/eventing-natss/pkg/broker/utils"
)

// FilterReconciler reconciles triggers and manages consumer subscriptions
type FilterReconciler struct {
	reconciler.LeaderAwareFuncs

	logger *zap.SugaredLogger

	triggerLister eventinglisters.TriggerLister
	brokerLister  eventinglisters.BrokerLister

	consumerManager *ConsumerManager
	brokerScope     *BrokerScope
	enqueue         func(interface{})

	// triggerUIDs maps "namespace/name" keys to trigger UIDs so that
	// delete events (where the object is gone from the lister) can
	// still look up the UID to clean up the consumer subscription.
	triggerUIDs map[string]string
	mu          sync.RWMutex
}

// NewFilterReconciler creates a new filter reconciler
func NewFilterReconciler(
	ctx context.Context,
	triggerLister eventinglisters.TriggerLister,
	brokerLister eventinglisters.BrokerLister,
	consumerManager *ConsumerManager,
) *FilterReconciler {
	return &FilterReconciler{
		logger:          logging.FromContext(ctx),
		triggerLister:   triggerLister,
		brokerLister:    brokerLister,
		consumerManager: consumerManager,
		triggerUIDs:     make(map[string]string),
	}
}

// Reconcile implements reconciler.Interface. It is called by the controller
// work queue and handles both create/update and delete events.
func (r *FilterReconciler) Reconcile(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return fmt.Errorf("invalid resource key: %w", err)
	}

	trigger, err := r.triggerLister.Triggers(namespace).Get(name)
	if err != nil {
		if apierrs.IsNotFound(err) {
			return errors.Join(r.deleteTrackedTrigger(key), r.refreshActiveOIDCAudienceState())
		}
		return fmt.Errorf("failed to get trigger: %w", err)
	}

	if r.brokerScope != nil && !r.brokerScope.owns(trigger) {
		return errors.Join(r.deleteTrackedTrigger(key), r.refreshActiveOIDCAudienceState())
	}
	// A same-name replacement must not leave the old UID subscribed.
	r.mu.RLock()
	previousUID := r.triggerUIDs[key]
	r.mu.RUnlock()
	if previousUID != "" && previousUID != string(trigger.UID) {
		if err := r.deleteTrackedTrigger(key); err != nil {
			return err
		}
	}
	r.mu.Lock()
	r.triggerUIDs[key] = string(trigger.UID)
	r.mu.Unlock()

	return r.ReconcileTrigger(ctx, trigger)
}

func (r *FilterReconciler) deleteTrackedTrigger(key string) error {
	r.mu.RLock()
	uid, ok := r.triggerUIDs[key]
	r.mu.RUnlock()
	if !ok {
		return nil
	}
	if err := r.DeleteTrigger(uid); err != nil {
		return err
	}
	r.mu.Lock()
	if r.triggerUIDs[key] == uid {
		delete(r.triggerUIDs, key)
	}
	r.mu.Unlock()
	return nil
}

// ReconcileTrigger reconciles a trigger to ensure the filter has a subscription
func (r *FilterReconciler) ReconcileTrigger(ctx context.Context, trigger *eventingv1.Trigger) error {
	if r.brokerScope != nil && !r.brokerScope.owns(trigger) {
		return r.DeleteTrigger(string(trigger.UID))
	}
	logger := r.logger.With(
		zap.String("trigger", trigger.Name),
		zap.String("namespace", trigger.Namespace),
	)
	if err := r.refreshActiveOIDCAudienceState(); err != nil {
		return err
	}

	// Get the broker
	broker, err := r.brokerLister.Brokers(trigger.Namespace).Get(trigger.Spec.Broker)
	if err != nil {
		if apierrs.IsNotFound(err) {
			logger.Debugw("broker not found, skipping trigger")
			return nil
		}
		return fmt.Errorf("failed to get broker: %w", err)
	}

	// Check broker class
	if broker.GetAnnotations()[eventingv1.BrokerClassAnnotationKey] != constants.BrokerClassName {
		logger.Debugw("broker is not NatsJetStreamBroker, skipping")
		return nil
	}

	// Status is the credential authority consumed by this process. Never keep a
	// subscription while it belongs to an older generation or is unresolved.
	subscriber, deadLetterSink, destinationsResolved := resolvedTriggerDestinations(trigger)
	if !broker.IsReady() {
		if destinationsResolved && r.consumerManager != nil && r.consumerManager.hasDestinationTokenFailure(string(trigger.UID)) {
			if err := r.consumerManager.validateDestinationTokens(ctx, string(trigger.UID), subscriber, deadLetterSink); err != nil {
				return err
			}
			r.consumerManager.markDestinationTokensValidated(string(trigger.UID), trigger.Generation)
			return nil
		}
		logger.Debugw("broker is not ready, stopping trigger subscription")
		if err := r.stopSubscriptionPreservingTokenFailure(string(trigger.UID)); err != nil {
			return err
		}
		if r.consumerManager == nil {
			return nil
		}
		if !destinationsResolved {
			r.consumerManager.clearDestinationTokenFailures(string(trigger.UID))
			return nil
		}
		// A token issuance failure makes this Pod unready, which in turn makes
		// the Broker unready. Keep checking the already current, resolved status
		// while stopped so credential recovery can break that dependency cycle.
		if err := r.consumerManager.validateDestinationTokens(ctx, string(trigger.UID), subscriber, deadLetterSink); err != nil {
			return err
		}
		r.consumerManager.markDestinationTokensValidated(string(trigger.UID), trigger.Generation)
		return nil
	}
	if !destinationsResolved || !trigger.Status.IsReady() {
		logger.Debugw("trigger subscriber is not currently resolved, stopping subscription")
		if r.consumerManager != nil {
			r.consumerManager.clearDestinationTokenValidation(string(trigger.UID))
		}
		return r.stopSubscription(string(trigger.UID))
	}

	// Get broker ingress URL for reply events
	var brokerIngressURL *duckv1.Addressable
	if broker.Status.Address != nil && broker.Status.Address.URL != nil {
		brokerIngressURL = &duckv1.Addressable{URL: broker.Status.Address.URL.DeepCopy()}
	}

	if (nonEmptyAudience(subscriber.Audience) || (deadLetterSink != nil && nonEmptyAudience(deadLetterSink.Audience))) &&
		(trigger.Status.Auth == nil || trigger.Status.Auth.ServiceAccountName == nil || *trigger.Status.Auth.ServiceAccountName != brokeroidc.DeliveryServiceAccountName) {
		logger.Debugw("trigger OIDC identity is not current, stopping subscription")
		return r.stopSubscription(string(trigger.UID))
	}
	if err := r.consumerManager.validateDestinationTokens(ctx, string(trigger.UID), subscriber, deadLetterSink); err != nil {
		_ = r.stopSubscriptionPreservingTokenFailure(string(trigger.UID))
		return err
	}
	r.consumerManager.markDestinationTokensValidated(string(trigger.UID), trigger.Generation)

	// Build retry config from the effective delivery spec (trigger overrides broker).
	delivery := brokerutils.EffectiveDelivery(trigger, broker)
	var retryConfig *kncloudevents.RetryConfig
	if delivery != nil {
		config, err := kncloudevents.RetryConfigFromDeliverySpec(*delivery)
		if err != nil {
			logger.Warnw("failed to build retry config from delivery spec", zap.Error(err))
		} else {
			retryConfig = &config
		}
	}

	// Build no-retry config (JetStream handles retries via redelivery). Each
	// request times out after the delivery timeout, which the Trigger
	// reconciler keeps shorter than the consumer's AckWait.
	requestTimeout := brokerutils.DeliveryTimeout(delivery)
	var noRetryConfig = kncloudevents.RetryConfig{
		RetryMax: 0,
		CheckRetry: func(ctx context.Context, resp *http.Response, err error) (bool, error) {
			return false, nil
		},
		Backoff: func(attemptNum int, resp *http.Response) time.Duration {
			return 0
		},
		RequestTimeout: requestTimeout,
	}

	// Subscribe to the trigger's consumer
	err = r.consumerManager.SubscribeTrigger(
		trigger,
		broker,
		subscriber,
		brokerIngressURL,
		deadLetterSink,
		retryConfig,
		&noRetryConfig,
	)
	if err != nil {
		return fmt.Errorf("failed to subscribe to trigger: %w", err)
	}

	return nil
}

func (r *FilterReconciler) validateActiveOIDCAudiences() error {
	triggers, err := r.triggerLister.Triggers(r.brokerScope.Namespace).List(labels.Everything())
	if err != nil {
		return fmt.Errorf("list Triggers for OIDC validation: %w", err)
	}
	owned := make([]*eventingv1.Trigger, 0, len(triggers))
	for _, trigger := range triggers {
		if r.brokerScope.owns(trigger) {
			owned = append(owned, trigger)
		}
	}
	if _, err := brokeroidc.AudiencesFromTriggers(owned); err != nil {
		return fmt.Errorf("invalid active OIDC audience set: %w", err)
	}
	return nil
}

func (r *FilterReconciler) refreshActiveOIDCAudienceState() error {
	if r.brokerScope == nil {
		return nil
	}
	err := r.validateActiveOIDCAudiences()
	if r.consumerManager != nil {
		becameValid := r.consumerManager.setAudienceConfigurationValid(err == nil)
		if becameValid && r.enqueue != nil {
			triggers, listErr := r.triggerLister.Triggers(r.brokerScope.Namespace).List(labels.Everything())
			if listErr != nil {
				return errors.Join(err, fmt.Errorf("list Triggers after OIDC audience recovery: %w", listErr))
			}
			for _, trigger := range triggers {
				if r.brokerScope.owns(trigger) {
					r.enqueue(trigger)
				}
			}
		}
	}
	return err
}

func nonEmptyAudience(audience *string) bool {
	return audience != nil && *audience != ""
}

func resolvedTriggerDestinations(trigger *eventingv1.Trigger) (duckv1.Addressable, *duckv1.Addressable, bool) {
	subscriberResolved := trigger.Status.GetCondition(eventingv1.TriggerConditionSubscriberResolved)
	deadLetterResolved := trigger.Status.GetCondition(eventingv1.TriggerConditionDeadLetterSinkResolved)
	if trigger.Status.ObservedGeneration != trigger.Generation ||
		subscriberResolved == nil || !subscriberResolved.IsTrue() ||
		deadLetterResolved == nil || !deadLetterResolved.IsTrue() ||
		trigger.Status.SubscriberURI == nil {
		return duckv1.Addressable{}, nil, false
	}
	subscriber := duckv1.Addressable{
		URL:      trigger.Status.SubscriberURI.DeepCopy(),
		CACerts:  trigger.Status.SubscriberCACerts,
		Audience: trigger.Status.SubscriberAudience,
	}
	var deadLetterSink *duckv1.Addressable
	if trigger.Status.DeadLetterSinkURI != nil {
		deadLetterSink = &duckv1.Addressable{
			URL:      trigger.Status.DeadLetterSinkURI.DeepCopy(),
			CACerts:  trigger.Status.DeadLetterSinkCACerts,
			Audience: trigger.Status.DeadLetterSinkAudience,
		}
	}
	return subscriber, deadLetterSink, true
}

func (r *FilterReconciler) stopSubscription(triggerUID string) error {
	if r.consumerManager == nil {
		return nil
	}
	return r.consumerManager.UnsubscribeTrigger(triggerUID)
}

func (r *FilterReconciler) stopSubscriptionPreservingTokenFailure(triggerUID string) error {
	if r.consumerManager == nil {
		return nil
	}
	return r.consumerManager.unsubscribeTrigger(triggerUID, false)
}

// DeleteTrigger removes the subscription for a deleted trigger
func (r *FilterReconciler) DeleteTrigger(triggerUID string) error {
	return r.consumerManager.UnsubscribeTrigger(triggerUID)
}
