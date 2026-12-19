/*
Copyright 2021 The Knative Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dispatcher

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	nethttp "net/http"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	cejs "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v2"
	ce "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/event"
	"go.uber.org/zap"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	commonce "knative.dev/eventing-natss/pkg/common/cloudevents"
	commonerr "knative.dev/eventing-natss/pkg/common/error"
	"knative.dev/eventing-natss/pkg/tracing"

	"knative.dev/eventing/pkg/auth"
	eventingchannels "knative.dev/eventing/pkg/channel"
	"knative.dev/eventing/pkg/eventingtls"
	"knative.dev/eventing/pkg/kncloudevents"
	"knative.dev/pkg/logging"
)

// Dispatcher is responsible for managing both directions of events over the NatsJetStreamChannel. It manages the
// lifecycle of the following components:
// - Stream per NatsJetStreamChannel
// - HTTP receiver which publishes to the desired Stream
// - Consumer per .spec.subscribers[] of a channel, forwarding events to the specified subscriber address.
type Dispatcher struct {
	receiver   *eventingchannels.EventReceiver
	dispatcher *kncloudevents.Dispatcher

	js nats.JetStreamContext

	publishSubjectFunc  StreamSubjectFunc
	consumerNameFunc    ConsumerNameFunc
	consumerSubjectFunc ConsumerSubjectFunc

	// hostToChannelMap represents a map[string]eventingchannels.ChannelReference
	hostToChannelMap sync.Map

	consumerUpdateLock sync.Mutex
	channelSubscribers map[types.NamespacedName]sets.Set[string]
	consumers          map[types.UID]Consumer
}

func NewDispatcher(ctx context.Context, args NatsDispatcherArgs) (*Dispatcher, error) {
	logger := logging.FromContext(ctx)

	oidcTokenProvider := auth.NewOIDCTokenProvider(ctx)
	d := &Dispatcher{
		dispatcher: kncloudevents.NewDispatcher(eventingtls.ClientConfig{}, oidcTokenProvider),

		js: args.JetStream,

		publishSubjectFunc:  args.SubjectFunc,
		consumerNameFunc:    args.ConsumerNameFunc,
		consumerSubjectFunc: args.ConsumerSubjectFunc,

		channelSubscribers: make(map[types.NamespacedName]sets.Set[string]),
		consumers:          make(map[types.UID]Consumer),
	}

	receiverFunc, err := eventingchannels.NewEventReceiver(
		d.messageReceiver,
		logger.Desugar(),
		eventingchannels.ResolveChannelFromHostHeader(d.getChannelReferenceFromHost),
	)
	if err != nil {
		logger.Error("failed to create message receiver")
		return nil, err
	}

	d.receiver = receiverFunc

	return d, nil
}

func (d *Dispatcher) Start(ctx context.Context) error {
	if d.receiver == nil {
		return fmt.Errorf("message receiver not set")
	}

	return d.receiver.Start(ctx)
}

// RegisterChannelHost registers the NatsDispatcher to accept HTTP events matching the specified HostName
func (d *Dispatcher) RegisterChannelHost(config ChannelConfig) error {
	if old, ok := d.hostToChannelMap.LoadOrStore(config.HostName, config.ChannelReference); ok {
		// map already contained a channel reference for this hostname, check they both reference the same channel,
		// we only care about the Name/Namespace pair matching, since stream name is immutable.
		if old != config.ChannelReference {
			// if something is already there, but it's not the same channel, then fail
			return fmt.Errorf(
				"duplicate hostName found. Each channel must have a unique host header. HostName:%s, channel:%s.%s, channel:%s.%s",
				config.HostName,
				old.(eventingchannels.ChannelReference).Namespace,
				old.(eventingchannels.ChannelReference).Name,
				config.Namespace,
				config.Name,
			)
		}
	}

	return nil
}

func (d *Dispatcher) ReconcileConsumers(ctx context.Context, config ChannelConfig, isLeader bool) error {
	logger := logging.FromContext(ctx).With(zap.Bool("is_leader", isLeader))
	channelNamespacedName := types.NamespacedName{
		Namespace: config.Namespace,
		Name:      config.Name,
	}

	d.consumerUpdateLock.Lock()
	defer d.consumerUpdateLock.Unlock()

	currentSubs, ok := d.channelSubscribers[channelNamespacedName]
	if !ok {
		currentSubs = sets.New[string]()
	}
	expectedSubs := sets.New[string](config.SubscriptionsUIDs()...)

	toAddSubs := expectedSubs.Difference(currentSubs)
	toRemoveSubs := currentSubs.Difference(expectedSubs)
	toUpdateSubs := currentSubs.Intersection(expectedSubs)

	nextSubs := sets.New[string]()
	var subErrs commonerr.SubscriberErrors
	var retryUpdate bool
	for _, sub := range config.Subscriptions {

		uid := string(sub.UID)
		subLogger := logger.With(zap.String("sub_uid", uid))

		var (
			status SubscriberStatusType
			err    error
		)

		if toUpdateSubs.Has(uid) {
			subLogger.Debugw("updating existing subscription")
			err = d.updateSubscription(ctx, config, sub, isLeader)
		}

		if toAddSubs.Has(uid) {
			subLogger.Debugw("subscription not configured for dispatcher, subscribing")
			status, err = d.subscribe(logging.WithLogger(ctx, subLogger), config, sub, isLeader)
		} else {
			// Keep the local binding even if refreshing its configuration failed.
			status = SubscriberStatusTypeUpToDate
		}

		logger.Debugw("Subscription status after add/update", zap.Any("SubStatus", status))

		switch status {
		case SubscriberStatusTypeCreated, SubscriberStatusTypeUpToDate:
			nextSubs.Insert(uid)
		case SubscriberStatusTypeDeleted, SubscriberStatusTypeSkipped, SubscriberStatusTypeError:
			nextSubs.Delete(uid)
		}

		if errors.Is(err, errConsumerPending) {
			subLogger.Debug("waiting for the leader to update consumer settings")
			retryUpdate = true
		} else if err != nil {
			subLogger.Errorw("failed to reconcile subscription", zap.Error(err))
			subErrs.AddError(uid, err)
		}
	}

	for _, toRemove := range toRemoveSubs.UnsortedList() {
		subLogger := logger.With(zap.String("sub_uid", toRemove))
		subLogger.Debugw("extraneous subscription configured for dispatcher, unsubscribing")
		err := d.unsubscribe(ctx, config, types.UID(toRemove), isLeader)
		if err != nil {
			subErrs.AddError(toRemove, err)
		}

		nextSubs.Delete(toRemove)
	}

	d.channelSubscribers[channelNamespacedName] = nextSubs

	// subErrs used to be a *SubscriberErrors but the return type is always non-nil since the interface type on the
	// return isn't the same as the type of subErrs: https://yourbasic.org/golang/gotcha-why-nil-error-not-equal-nil/
	if len(subErrs) > 0 {
		return subErrs
	}
	if retryUpdate {
		return errConsumerPending
	}

	return nil
}

var errConsumerPending = errors.New("consumer settings pending")

func (d *Dispatcher) updateSubscription(ctx context.Context, config ChannelConfig, sub Subscription, isLeader bool) error {
	consumer := d.consumers[sub.UID]
	sub.ackWait = 0
	consumer.UpdateSubscription(&config, sub)
	info, err := d.getOrEnsureConsumer(ctx, config, sub, isLeader)
	if info != nil {
		consumer.UpdateSubscription(&config, sub.forConsumer(&config, info))
	}
	return err
}

// A follower can bind before the leader has applied the new limits. Only
// cap the retry count when the sink must run before the last server attempt.
// Without a sink, JetStream can honor a higher limit as soon as it changes.
func (sub Subscription) forConsumer(config *ChannelConfig, info *nats.ConsumerInfo) Subscription {
	sub.ackWait = min(info.Config.AckWait, sub.effectiveAckWait(config))
	return sub.withMaxDeliver(info.Config.MaxDeliver)
}

func deliverySettingsMatch(info *nats.ConsumerInfo, desired *nats.ConsumerConfig) bool {
	// JetStream supplies these defaults for explicit acknowledgements.
	if desired.AckWait == 0 {
		desired.AckWait = 30 * time.Second
	}
	if desired.MaxDeliver == 0 {
		desired.MaxDeliver = -1
	}
	return info.Config.AckWait == desired.AckWait && info.Config.MaxDeliver == desired.MaxDeliver
}

func isPushConsumer(info *nats.ConsumerInfo) bool {
	return len(info.Config.DeliverSubject) > 0
}

func (d *Dispatcher) subscribe(ctx context.Context, config ChannelConfig, sub Subscription, isLeader bool) (SubscriberStatusType, error) {
	logger := logging.FromContext(ctx)

	info, err := d.getOrEnsureConsumer(ctx, config, sub, isLeader)
	logger.Debugw("ConsumerInfo created", zap.Any("ConsumerInfo", info))
	if info == nil {
		if errors.Is(err, errConsumerPending) {
			return SubscriberStatusTypeSkipped, err
		}
		logger.Errorw("failed to getOrEnsureConsumer during subscribe")
		return SubscriberStatusTypeError, err
	}

	pending := err
	sub = sub.forConsumer(&config, info)
	var consumer Consumer
	if isPushConsumer(info) {
		pushConsumer := &PushConsumer{
			sub:              sub,
			dispatcher:       d.dispatcher,
			channelNamespace: config.Namespace,
			logger:           logger,
			ctx:              ctx,
		}
		jsSub, err := d.js.QueueSubscribe(info.Config.DeliverSubject, info.Config.DeliverGroup, pushConsumer.MsgHandler,
			nats.Bind(info.Stream, info.Name), nats.ManualAck())
		if err != nil {
			logger.Errorw("failed to create queue subscription for consumer")
			return SubscriberStatusTypeError, err
		}
		pushConsumer.jsSub = jsSub

		mp := otel.GetMeterProvider()
		tp := otel.GetTracerProvider()
		pushConsumer.tracer = tp.Tracer(scopeName)

		meter := mp.Meter(scopeName)
		pushConsumer.dispatchDuration, err = meter.Float64Histogram(
			"kn.eventing.dispatch.duration",
			metric.WithDescription("The duration to dispatch the event"),
			metric.WithUnit("s"),
			metric.WithExplicitBucketBoundaries(latencyBounds...),
		)
		if err != nil {
			logger.Errorw("failed to set up dispatch duration metric", zap.Error(err))
			return SubscriberStatusTypeError, err
		}
		consumer = pushConsumer
	} else {
		natsSub, err := d.js.PullSubscribe(".>", info.Config.Durable, nats.Bind(info.Stream, info.Name), nats.ManualAck())
		if err != nil {
			logger.Errorw("failed to pull subscribe to jetstream", zap.Error(err))
			return SubscriberStatusTypeError, err
		}
		consumer, err = NewPullConsumer(ctx, natsSub, sub, d.dispatcher, &config)
		if err != nil {
			logger.Errorw("failed to create pull consumer", zap.Error(err))
			return SubscriberStatusTypeError, err
		}
		err = consumer.(*PullConsumer).Start()
		if err != nil {
			logger.Errorw("failed to start pull consumer", zap.Error(err))
			return SubscriberStatusTypeError, err
		}
	}

	d.consumers[sub.UID] = consumer

	return SubscriberStatusTypeCreated, pending
}

func (d *Dispatcher) unsubscribe(ctx context.Context, config ChannelConfig, uid types.UID, isLeader bool) (err error) {
	consumer, ok := d.consumers[uid]
	if !ok {
		return fmt.Errorf(
			"unable to unsubscribe, Consumer is not present in consumers map for UID: %s",
			string(uid),
		)
	}

	delete(d.consumers, uid)

	defer func() {
		if isLeader {
			if err2 := d.deleteConsumer(ctx, config, string(uid)); err2 != nil {
				if err == nil {
					err = err2
				} else {
					err = fmt.Errorf("failed to deleteConsumer after failed consumer.Close(): %s: %w", err2.Error(), err)
				}
			}
		}
	}()

	return consumer.Close()
}

// getOrEnsureConsumer obtains the current ConsumerInfo for this Subscription, updating/creating one if the dispatcher
// is a leader.
func (d *Dispatcher) getOrEnsureConsumer(ctx context.Context, config ChannelConfig, sub Subscription, isLeader bool) (*nats.ConsumerInfo, error) {
	name := d.consumerNameFunc(string(sub.UID))
	info, err := d.js.ConsumerInfo(config.StreamName, name)
	if errors.Is(err, nats.ErrConsumerNotFound) {
		if !isLeader {
			return nil, errConsumerPending
		}
		subject := d.consumerSubjectFunc(config.Namespace, config.Name, string(sub.UID))
		desired := buildConsumerConfig(ctx, &config, name, subject, sub.RetryConfig)
		// Recreate a lost durable with the type of the local binding.
		if c := d.consumers[sub.UID]; c != nil {
			if c.ConsumerType() == PushConsumerType {
				desired = buildPushConsumerConfig(name, subject, config.ConsumerConfigTemplate, sub.RetryConfig)
			} else {
				desired = buildPullConsumerConfig(name, config.ConsumerConfigTemplate, sub.RetryConfig)
			}
		}
		return d.js.AddConsumer(config.StreamName, desired)
	}
	if err != nil {
		return nil, fmt.Errorf("get consumer %s: %w", name, err)
	}

	// AddConsumer only compares existing durables. Refresh them on startup
	// as well as on subsequent reconciles, preserving their binding type.
	var desired *nats.ConsumerConfig
	if isPushConsumer(info) {
		desired = buildPushConsumerConfig(name, info.Config.DeliverSubject, config.ConsumerConfigTemplate, sub.RetryConfig)
	} else {
		desired = buildPullConsumerConfig(name, config.ConsumerConfigTemplate, sub.RetryConfig)
	}
	matched := deliverySettingsMatch(info, desired)
	if isLeader {
		// Handlers already in flight may still be using the previous timeout
		// or retry budget. New deliveries use the shorter local limits now.
		shorter := desired.AckWait < info.Config.AckWait
		fewer := desired.MaxDeliver > 0 && (info.Config.MaxDeliver < 0 || desired.MaxDeliver < info.Config.MaxDeliver)
		pending := info.NumAckPending > 0 && (shorter || fewer)
		if pending {
			if shorter {
				desired.AckWait = info.Config.AckWait
			}
			if fewer {
				desired.MaxDeliver = info.Config.MaxDeliver
			}
		}
		updated, err := d.js.UpdateConsumer(config.StreamName, desired)
		if err != nil {
			// Keep serving the existing durable and report the failed refresh.
			return info, fmt.Errorf("update consumer %s: %w", name, err)
		}
		if pending {
			return updated, errConsumerPending
		}
		return updated, nil
	}
	if !matched {
		return info, errConsumerPending
	}
	return info, nil
}

func (d *Dispatcher) deleteConsumer(ctx context.Context, config ChannelConfig, uid string) error {
	logger := logging.FromContext(ctx)
	consumerName := d.consumerNameFunc(uid)

	if err := d.js.DeleteConsumer(config.StreamName, consumerName); err != nil {
		logger.Errorw("failed to delete JetStream Consumer", zap.Error(err))
		return err
	}

	return nil
}

func (d *Dispatcher) messageReceiver(ctx context.Context, ch eventingchannels.ChannelReference, event event.Event, _ nethttp.Header) error {
	message := binding.ToMessage(&event)

	logger := logging.FromContext(ctx)
	logger.Debugw("received message from HTTP receiver", zap.Any("event", event))

	eventID := commonce.IDExtractorTransformer("")

	transformers := append([]binding.Transformer{&eventID},
		tracing.SerializeTraceTransformers(ctx)...,
	)

	ctx = ce.WithEncodingStructured(ctx)
	writer := new(bytes.Buffer)
	if _, err := cejs.WriteMsg(ctx, message, writer, transformers...); err != nil {
		logger.Error("failed to write binding.Message to bytes.Buffer")
		return err
	}

	subject := d.publishSubjectFunc(ch.Namespace, ch.Name)
	logger = logger.With(zap.String("msg_id", string(eventID)))
	logger.Debugw("parsed message into JetStream encoding, publishing to subject", zap.String("subj", subject))

	// publish the message, passing the cloudevents ID as the MsgId so that we can benefit from detecting duplicate
	// messages
	_, err := d.js.Publish(subject, writer.Bytes(), nats.MsgId(string(eventID)))
	if err != nil {
		logger.Errorw("failed to publish message", zap.Error(err))
		return err
	}

	logger.Debugw("successfully published message to JetStream")
	return nil
}

func (d *Dispatcher) getChannelReferenceFromHost(host string) (eventingchannels.ChannelReference, error) {
	cr, ok := d.hostToChannelMap.Load(host)
	if !ok {
		return eventingchannels.ChannelReference{}, eventingchannels.UnknownHostError(host)
	}
	return cr.(eventingchannels.ChannelReference), nil
}
