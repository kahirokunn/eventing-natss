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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	cejs "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/spec"
	"github.com/cloudevents/sdk-go/v2/protocol"
	cehttp "github.com/cloudevents/sdk-go/v2/protocol/http"
	"github.com/cloudevents/sdk-go/v2/types"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	otelsemconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/logging"
	"knative.dev/pkg/observability/semconv"

	brokerutils "knative.dev/eventing-natss/pkg/broker/utils"
	jsutils "knative.dev/eventing-natss/pkg/channel/jetstream/utils"
	"knative.dev/eventing-natss/pkg/tracing"
	eventingduckv1 "knative.dev/eventing/pkg/apis/duck/v1"
	eventingv1 "knative.dev/eventing/pkg/apis/eventing/v1"
	"knative.dev/eventing/pkg/eventfilter"
	"knative.dev/eventing/pkg/eventfilter/attributes"
	"knative.dev/eventing/pkg/eventfilter/subscriptionsapi"
	"knative.dev/eventing/pkg/kncloudevents"
	eventingutils "knative.dev/eventing/pkg/utils"
)

var retryMax int32 = 3
var retryTimeout = "PT1S"
var retryBackoffDelay = "PT0.5S"

// TypeExtractorTransformer extracts the CloudEvent type from a message.
// Copied from channel/jetstream/dispatcher to avoid importing that package
// which registers channel informers.
type TypeExtractorTransformer string

func (a *TypeExtractorTransformer) Transform(reader binding.MessageMetadataReader, _ binding.MessageMetadataWriter) error {
	_, ty := reader.GetAttribute(spec.Type)
	if ty != nil {
		tyParsed, err := types.ToString(ty)
		if err != nil {
			return err
		}
		*a = TypeExtractorTransformer(tyParsed)
	}
	return nil
}

var retryDelivery = eventingduckv1.BackoffPolicyLinear
var defaultRetry, _ = kncloudevents.RetryConfigFromDeliverySpec(eventingduckv1.DeliverySpec{
	Retry:         &retryMax,
	Timeout:       &retryTimeout,
	BackoffPolicy: &retryDelivery,
	BackoffDelay:  &retryBackoffDelay,
})

// TriggerHandler handles message dispatch for a single trigger
type TriggerHandler struct {
	logger *zap.SugaredLogger
	ctx    context.Context

	// Subscriptions are keyed by trigger UID, so the trigger's identity never
	// changes across Update and its telemetry attributes are built once.
	metricAttrs metric.MeasurementOption
	spanAttrs   []attribute.KeyValue

	// During shutdown, finish active HTTP requests but return events
	// waiting for a retry to the durable consumer.
	conn            *nats.Conn
	shutdownStarted <-chan struct{}

	// Dispatcher for sending events
	dispatcher *kncloudevents.Dispatcher

	configMu sync.RWMutex
	config   *handlerConfig

	// Observability. tracer is used to wrap each dispatch in a span;
	// dispatchDuration records the per-dispatch HTTP wall time; processDuration
	// records the pre-dispatch work (message decode + filter evaluation);
	// dispatchAttempts counts subscriber and dead letter sink requests by the
	// delivery result.
	tracer           trace.Tracer
	dispatchDuration metric.Float64Histogram
	processDuration  metric.Float64Histogram
	dispatchAttempts metric.Int64Counter
}

type handlerConfig struct {
	subscriber       duckv1.Addressable
	subscriberURL    string
	filter           eventfilter.Filter
	brokerIngressURL *duckv1.Addressable
	retryConfig      *kncloudevents.RetryConfig
	noRetryConfig    *kncloudevents.RetryConfig
	deadLetterSink   *duckv1.Addressable
}

// NewTriggerHandler creates a new handler for a trigger
func NewTriggerHandler(
	ctx context.Context,
	trigger *eventingv1.Trigger,
	subscriber duckv1.Addressable,
	brokerIngressURL *duckv1.Addressable,
	deadLetterSink *duckv1.Addressable,
	retryConfig *kncloudevents.RetryConfig,
	noRetryConfig *kncloudevents.RetryConfig,
	dispatcher *kncloudevents.Dispatcher,
	tracer trace.Tracer,
	dispatchDuration metric.Float64Histogram,
	processDuration metric.Float64Histogram,
	dispatchAttempts metric.Int64Counter,
) (*TriggerHandler, error) {
	logger := logging.FromContext(ctx).With(
		zap.String("trigger", trigger.Name),
		zap.String("namespace", trigger.Namespace),
	)

	// Fall back to the global tracer if none was provided, matching
	// kncloudevents.NewDispatcher's behavior. dispatchDuration is allowed to
	// stay nil — the histogram record sites already guard.
	if tracer == nil {
		tracer = otel.GetTracerProvider().Tracer("knative.dev/eventing-natss/pkg/broker/filter")
	}

	name := attribute.String("kn.trigger.name", trigger.Name)
	namespace := attribute.String("kn.trigger.namespace", trigger.Namespace)
	h := &TriggerHandler{
		logger:           logger,
		ctx:              ctx,
		metricAttrs:      metric.WithAttributes(name, namespace),
		spanAttrs:        []attribute.KeyValue{name, namespace, attribute.String("kn.trigger.uid", string(trigger.UID))},
		dispatcher:       dispatcher,
		tracer:           tracer,
		dispatchDuration: dispatchDuration,
		processDuration:  processDuration,
		dispatchAttempts: dispatchAttempts,
	}
	h.Update(trigger, subscriber, brokerIngressURL, deadLetterSink, retryConfig, noRetryConfig)
	return h, nil
}

// Update replaces all mutable trigger configuration as one snapshot. It takes
// ownership of its arguments: callers build them fresh per reconcile or take
// them from the read-only informer cache, and must not mutate them afterwards.
func (h *TriggerHandler) Update(
	trigger *eventingv1.Trigger,
	subscriber duckv1.Addressable,
	brokerIngressURL *duckv1.Addressable,
	deadLetterSink *duckv1.Addressable,
	retryConfig *kncloudevents.RetryConfig,
	noRetryConfig *kncloudevents.RetryConfig,
) {
	h.replaceConfig(&handlerConfig{
		subscriber:       subscriber,
		subscriberURL:    subscriber.URL.String(),
		filter:           buildTriggerFilter(h.logger, trigger),
		brokerIngressURL: brokerIngressURL,
		deadLetterSink:   deadLetterSink,
		retryConfig:      retryConfig,
		noRetryConfig:    noRetryConfig,
	})
}

// limitRequestTimeout applies the new retry policy immediately while
// keeping requests within the last confirmed AckWait.
func (h *TriggerHandler) limitRequestTimeout(retry, noRetry *kncloudevents.RetryConfig) (*kncloudevents.RetryConfig, *kncloudevents.RetryConfig) {
	h.configMu.RLock()
	timeout := h.config.requestTimeout()
	h.configMu.RUnlock()

	if noRetry != nil && noRetry.RequestTimeout > timeout {
		cfg := *noRetry
		cfg.RequestTimeout = timeout
		noRetry = &cfg
	}
	if retry != nil && retry.RequestTimeout > timeout {
		cfg := *retry
		cfg.RequestTimeout = timeout
		retry = &cfg
	}
	return retry, noRetry
}

// updateDeliveryLimits keeps the filter installed before the ConsumerInfo
// lookup. Trigger operations are serialized, but dispatches can still be
// reading that snapshot, so publish a copy.
func (h *TriggerHandler) updateDeliveryLimits(retry, noRetry *kncloudevents.RetryConfig) {
	h.configMu.Lock()
	defer h.configMu.Unlock()
	next := *h.config
	next.retryConfig, next.noRetryConfig = retry, noRetry
	h.config = &next
}

func (config *handlerConfig) maxRetries() int {
	if config == nil || config.retryConfig == nil {
		return 0
	}
	return config.retryConfig.RetryMax
}

// replaceConfig swaps in next and cleans up the previous filter. Taking the
// write lock waits for evaluations using the previous filter to complete.
func (h *TriggerHandler) replaceConfig(next *handlerConfig) {
	h.configMu.Lock()
	previous := h.config
	h.config = next
	h.configMu.Unlock()

	if previous != nil && previous.filter != nil {
		previous.filter.Cleanup()
	}
}

// filterEvent evaluates event against the current configuration. The read
// lock keeps replaceConfig from cleaning the filter mid-evaluation; the
// returned snapshot is immutable and stays valid after the lock is released.
func (h *TriggerHandler) filterEvent(ctx context.Context, event *cloudevents.Event) (*handlerConfig, eventfilter.FilterResult) {
	h.configMu.RLock()
	defer h.configMu.RUnlock()
	config := h.config
	if config == nil || config.filter == nil {
		return config, eventfilter.NoFilter
	}
	return config, config.filter.Filter(ctx, *event)
}

// HandleMessage processes a NATS message, applies filter, and dispatches to subscriber.
// ctx cancels subscriber requests when the subscription stops. Each request has
// its own delivery timeout; reply forwarding and message settlement can finish
// after cancellation.
func (h *TriggerHandler) HandleMessage(ctx context.Context, msg *nats.Msg) {
	logger := h.logger.With(zap.String("msg_id", msg.Header.Get(nats.MsgIdHdr)))
	ctx = logging.WithLogger(ctx, logger)

	delivery := newPendingDelivery(msg, logger, progressInterval)
	defer delivery.cancelProgress()
	h.doHandle(ctx, delivery)
}

// doHandle processes the message synchronously
func (h *TriggerHandler) doHandle(ctx context.Context, msg *pendingDelivery) {
	logger := logging.FromContext(ctx)

	// Record the pre-dispatch processing time (message decode + filter eval).
	// recordProcess is idempotent: it is called explicitly just before dispatch
	// and via defer, so any early return (unknown encoding, decode failure,
	// filtered out) is captured exactly once and dispatch time is never
	// included. It reads the ctx variable at call time, so the span context set
	// up below is used once available.
	processStart := time.Now()
	processRecorded := false
	recordProcess := func() {
		if processRecorded || h.processDuration == nil {
			return
		}
		processRecorded = true
		h.processDuration.Record(ctx, time.Since(processStart).Seconds(), h.metricAttrs)
	}
	defer recordProcess()

	// Convert NATS message to CloudEvents message
	message := cejs.NewMessage(msg.msg)
	if message.ReadEncoding() == binding.EncodingUnknown {
		logger.Errorw("received a message with unknown encoding")
		if err := msg.Term(); err != nil {
			logger.Errorw("failed to terminate message", zap.Error(err))
		}
		return
	}

	// Convert to CloudEvent for filtering
	event, err := binding.ToEvent(ctx, message)
	if err != nil {
		logger.Errorw("failed to convert message to CloudEvent", zap.Error(err))
		if err := msg.Term(); err != nil {
			logger.Errorw("failed to terminate message", zap.Error(err))
		}
		return
	}

	// Adopt the producer's trace context from the CloudEvent extensions and
	// start a span that covers filter eval, HTTP attempts and settlement. Using a
	// stable span name keeps trace-UI aggregation usable; per-trigger details
	// live in attributes so they can be filtered without fragmenting names.
	ctx = tracing.ParseSpanContext(ctx, event)
	ctx, span := h.tracer.Start(ctx, "broker.filter.dispatch")
	defer span.End()
	span.SetAttributes(h.spanAttrs...)
	span.SetAttributes(
		attribute.String("cloudevents.event.id", event.ID()),
		attribute.String("cloudevents.event.type", event.Type()),
		attribute.String("cloudevents.event.source", event.Source()),
	)

	// Apply filter
	config, filterResult := h.filterEvent(ctx, event)
	if config == nil {
		return
	}
	span.SetAttributes(attribute.String("messaging.destination.name", config.subscriberURL))
	if filterResult == eventfilter.FailFilter {
		span.SetAttributes(attribute.String("filter.outcome", "fail"))
		logger.Debugw("event filtered out",
			zap.String("type", event.Type()),
			zap.String("source", event.Source()),
		)
		// Ack the message since it was intentionally filtered
		if err := msg.Ack(); err != nil {
			logger.Errorw("failed to ack filtered message", zap.Error(err))
		}
		return
	}
	if config.filter != nil {
		span.SetAttributes(attribute.String("filter.outcome", "pass"))
	}

	// Dispatch to subscriber
	logger.Debugw("dispatching event to subscriber",
		zap.String("subscriber", config.subscriberURL),
		zap.String("type", event.Type()),
		zap.String("source", event.Source()),
		zap.String("id", event.ID()),
	)

	// Pre-dispatch work is done; record it before the HTTP call so dispatch
	// time (tracked separately by dispatchDuration) is excluded.
	recordProcess()

	dispatchInfo, err := h.dispatchEvent(ctx, event, msg, config)
	if dispatchInfo != nil && dispatchInfo.ResponseCode != 0 {
		span.SetAttributes(attribute.Int("http.response.status_code", dispatchInfo.ResponseCode))
	}
	if eventProcessingDeadlineExceeded(err) {
		span.SetStatus(codes.Error, "dispatch timed out or canceled")
		logger.Warnw("subscriber request timed out or was canceled", zap.Error(err))
		return
	} else if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		logger.Errorw("failed to dispatch event",
			zap.Error(err),
			zap.Int("response_code", dispatchInfo.ResponseCode),
		)
		return
	}

	logger.Debugw("event dispatched successfully",
		zap.Int("response_code", dispatchInfo.ResponseCode),
	)
}

// sendToSubscriber retries within one JetStream delivery. A nil result
// means dispatch was interrupted and the message must stay pending.
func (h *TriggerHandler) sendToSubscriber(ctx context.Context, event *cloudevents.Event, msg *pendingDelivery, config *handlerConfig, headers http.Header, te *TypeExtractorTransformer) (*kncloudevents.DispatchInfo, protocol.Result, error) {
	var reconnects uint64
	if h.conn != nil && config.maxRetries() > 0 {
		reconnects = h.conn.Stats().Reconnects
	}
	span := trace.SpanFromContext(ctx)
	for attemptNumber := 1; ; attemptNumber++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		span.SetAttributes(attribute.Int("subscriber.attempt", attemptNumber))
		retry, attempt := h.startDispatchAttempt(ctx, config.noRetryConfig)
		info, err := h.dispatcher.SendEvent(ctx, *event, config.subscriber,
			kncloudevents.WithHeader(headers),
			kncloudevents.WithTransformers(te),
			kncloudevents.WithRetryConfig(retry),
		)
		if h.dispatchDuration != nil && info.Duration >= 0 {
			h.dispatchDuration.Record(ctx, info.Duration.Seconds(), h.metricAttrs)
		}
		if errors.Is(err, context.Canceled) {
			return info, nil, err
		}

		result := determineNatsResult(info.ResponseCode, err)
		switch {
		case protocol.IsACK(result):
			h.recordDispatchAttempt(ctx, attempt, deliveryResultSubscriberSuccess, err)
			return info, result, err
		case !protocol.IsNACK(result):
			h.recordDispatchAttempt(ctx, attempt, deliveryResultSubscriberPermanent, err)
			return info, result, err
		}

		outcome := deliveryResultSubscriberRetry
		if errors.Is(err, context.DeadlineExceeded) {
			outcome = deliveryResultSubscriberTimeout
		}
		h.recordDispatchAttempt(ctx, attempt, outcome, err)
		if attemptNumber > config.maxRetries() {
			return info, result, err
		}

		response := &http.Response{StatusCode: info.ResponseCode, Header: info.ResponseHeader}
		delay := jsutils.CalculateNakDelayForRetryNumber(attemptNumber, config.retryConfig, response)
		logging.FromContext(ctx).Warnw("subscriber request failed, scheduling retry",
			zap.Int("attempt", attemptNumber), zap.Int("response_code", info.ResponseCode),
			zap.Duration("backoff", delay), zap.Error(err))
		span.AddEvent("subscriber.retry", trace.WithAttributes(
			attribute.Int("subscriber.attempt", attemptNumber),
			attribute.Int("http.response.status_code", info.ResponseCode),
			attribute.Int64("backoff.ms", delay.Milliseconds())))
		if !h.waitForRetry(ctx, msg, delay, reconnects) {
			return info, nil, err
		}
	}
}

// waitForRetry returns false when JetStream should redeliver instead.
// A reconnect during backoff can hide missed progress updates. In that
// case another filter may already be processing the same event.
func (h *TriggerHandler) waitForRetry(ctx context.Context, msg *pendingDelivery, delay time.Duration, reconnects uint64) bool {
	retryAt := time.Now().Add(delay)
	if delay > 0 {
		select {
		case <-ctx.Done():
		case <-h.shutdownStarted:
		case <-time.After(delay):
		}
	}
	if h.conn != nil && (!h.conn.IsConnected() || h.conn.Stats().Reconnects != reconnects) {
		logging.FromContext(ctx).Warn("leaving event pending after NATS connection loss")
		return false
	}
	// Also check for shutdown when the retry has no delay.
	select {
	case <-ctx.Done():
	case <-h.shutdownStarted:
	default:
		return true
	}

	// No HTTP request is in flight. Preserve the remaining backoff and
	// let the next filter resume without waiting for the full AckWait.
	if err := msg.NakWithDelay(time.Until(retryAt)); err != nil {
		logging.FromContext(ctx).Warnw("failed to return event during retry backoff", zap.Error(err))
	}
	return false
}

func (h *TriggerHandler) dispatchEvent(ctx context.Context, event *cloudevents.Event, msg *pendingDelivery, config *handlerConfig) (*kncloudevents.DispatchInfo, error) {
	logger := logging.FromContext(ctx)
	span := trace.SpanFromContext(ctx)
	if meta, err := msg.msg.Metadata(); err == nil {
		span.SetAttributes(attribute.Int("delivery.attempt", int(meta.NumDelivered)))
	}

	additionalHeaders := tracing.ConvertEventToHttpHeader(event)
	te := TypeExtractorTransformer("")
	dispatchInfo, result, err := h.sendToSubscriber(ctx, event, msg, config, additionalHeaders, &te)
	if result == nil {
		return dispatchInfo, err
	}
	if protocol.IsACK(result) {
		if config.brokerIngressURL != nil && len(dispatchInfo.ResponseBody) > 0 {
			msg.extendAckWait()
		}
		ctx, cancel := settleContext(ctx, config)
		defer cancel()
		span.SetAttributes(attribute.String("nats.result", "ack"))
		// If the subscriber returned a CloudEvent response, forward it to broker ingress for re-routing.
		if config.brokerIngressURL != nil {
			responseEvent, parseErr := responseToEvent(ctx, dispatchInfo)
			if parseErr != nil {
				logger.Warnw("failed to parse response event from subscriber", zap.Error(parseErr))
			} else if responseEvent != nil {
				replyDispatchInfo, replyErr := h.dispatcher.SendEvent(ctx, *responseEvent, *config.brokerIngressURL,
					kncloudevents.WithRetryConfig(&defaultRetry),
					kncloudevents.WithHeader(eventingutils.PassThroughHeaders(dispatchInfo.ResponseHeader)),
					kncloudevents.WithTransformers(&te),
				)
				if replyErr != nil {
					logger.Errorw("failed to send reply to broker ingress",
						zap.Error(replyErr),
						zap.Int("response_code", replyDispatchInfo.ResponseCode),
					)
				}
			}
		}
		if err := msg.Ack(nats.Context(ctx)); err != nil {
			logger.Errorw("failed to ack message", zap.Error(err))
		}
		return dispatchInfo, err
	}

	// Both exhausted retries and permanent failures go straight to the sink.
	// Only settle the original message once dead letter delivery is complete.
	if config.deadLetterSink != nil && !h.sendToDeadLetterSink(ctx, *event, msg, config, additionalHeaders, &te) {
		return dispatchInfo, err
	}

	ctx, cancel := settleContext(ctx, config)
	defer cancel()
	if protocol.IsNACK(result) {
		if config.deadLetterSink != nil {
			span.SetAttributes(attribute.String("nats.result", "ack_after_dls"))
		} else {
			span.SetAttributes(attribute.String("nats.result", "ack_retries_exhausted"))
		}
		if err := msg.Ack(nats.Context(ctx)); err != nil {
			logger.Errorw("failed to ack message after last retry", zap.Error(err))
		}
	} else {
		if config.deadLetterSink != nil {
			span.SetAttributes(attribute.String("nats.result", "term_after_dls"))
		} else {
			span.SetAttributes(attribute.String("nats.result", "term"))
		}
		if err := msg.Term(nats.Context(ctx)); err != nil {
			logger.Errorw("failed to term message", zap.Error(err))
		}
	}
	return dispatchInfo, err
}

// sendToDeadLetterSink returns false if shutdown interrupted delivery. A
// permanent sink failure or exhausted sink retries still settle the message.
func (h *TriggerHandler) sendToDeadLetterSink(ctx context.Context, event cloudevents.Event, msg *pendingDelivery, config *handlerConfig, headers http.Header, te *TypeExtractorTransformer) bool {
	logger := logging.FromContext(ctx)
	msg.extendAckWait()

	// The sink gets its own retries under the same delivery policy.
	// Never mutate the shared snapshot.
	cfg := kncloudevents.NoRetries()
	if config.retryConfig != nil {
		cfg = *config.retryConfig
	}
	if cfg.CheckRetry == nil {
		cfg.CheckRetry = kncloudevents.SelectiveRetry
	}
	if cfg.Backoff == nil {
		cfg.Backoff = kncloudevents.NoRetries().Backoff
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = config.requestTimeout()
	}
	ctx, stop := deadLetterContext(ctx, brokerutils.ConsumerAckWait(cfg.RequestTimeout))
	defer stop()

	retry, attempt := h.startDispatchAttempt(ctx, &cfg)
	info, err := h.dispatcher.SendEvent(ctx, event, *config.deadLetterSink,
		kncloudevents.WithRetryConfig(retry),
		kncloudevents.WithHeader(headers),
		kncloudevents.WithTransformers(te),
	)
	result := deliveryResultDeadLetterSuccess
	if err != nil {
		result = deliveryResultDeadLetterFailure
		logger.Errorw("failed to send to dead letter sink",
			zap.Error(err),
			zap.Int("response_code", info.ResponseCode),
		)
	}
	h.recordDispatchAttempt(ctx, attempt, result, err)
	return !errors.Is(err, context.Canceled)
}

// pendingDelivery extends AckWait throughout retries and backoff. Once shutdown
// begins, give the sink one final AckWait window to finish.
func deadLetterContext(ctx context.Context, ackWait time.Duration) (context.Context, context.CancelFunc) {
	delivery, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-delivery.Done():
		case <-time.After(ackWait):
			cancel()
		}
	})
	return delivery, func() {
		stop()
		cancel()
	}
}

// Values of the kn.eventing.delivery.result attribute of the dispatch attempts counter.
const (
	deliveryResultSubscriberSuccess   = "subscriber_success"
	deliveryResultSubscriberRetry     = "subscriber_retry"
	deliveryResultSubscriberPermanent = "subscriber_permanent"
	deliveryResultSubscriberTimeout   = "subscriber_timeout"
	deliveryResultDeadLetterSuccess   = "dead_letter_success"
	deliveryResultDeadLetterFailure   = "dead_letter_failure"
)

type dispatchAttempt struct {
	statusCode      int
	transportFailed bool
}

// The dispatcher can replace a transport or body read error with a synthetic
// 500. Observe the actual response in CheckRetry before that conversion.
func (h *TriggerHandler) startDispatchAttempt(ctx context.Context, retry *kncloudevents.RetryConfig) (*kncloudevents.RetryConfig, *dispatchAttempt) {
	if h.dispatchAttempts == nil || !h.dispatchAttempts.Enabled(ctx) {
		return retry, nil
	}

	// Each concurrent delivery needs its own callbacks and response state.
	cfg := kncloudevents.NoRetries()
	if retry != nil {
		cfg = *retry
	}
	attempt := &dispatchAttempt{}
	checkRetry := cfg.CheckRetry
	cfg.CheckRetry = func(ctx context.Context, resp *http.Response, err error) (bool, error) {
		if resp != nil {
			attempt.statusCode = resp.StatusCode
		}
		attempt.transportFailed = err != nil
		return checkRetry(ctx, resp, err)
	}
	if cfg.RetryMax > 0 {
		backoff := cfg.Backoff
		cfg.Backoff = func(n int, resp *http.Response) time.Duration {
			// A cancellation during backoff must not report the previous response.
			*attempt = dispatchAttempt{}
			return backoff(n, resp)
		}
	}
	return &cfg, attempt
}

func (h *TriggerHandler) recordDispatchAttempt(ctx context.Context, attempt *dispatchAttempt, result string, err error) {
	if attempt == nil {
		return
	}
	attrs := make([]attribute.KeyValue, 0, 3)
	attrs = append(attrs, attribute.String("kn.eventing.delivery.result", result))
	if attempt.statusCode > 0 {
		attrs = append(attrs, semconv.HTTPResponseStatusCode(attempt.statusCode))
	}
	if err != nil {
		errorType := "request_error"
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			errorType = "timeout"
		case errors.Is(err, context.Canceled):
			errorType = "canceled"
		case attempt.statusCode > 0:
			errorType = strconv.Itoa(attempt.statusCode)
		case attempt.transportFailed:
			errorType = "connection_error"
		}
		attrs = append(attrs, otelsemconv.ErrorTypeKey.String(errorType))
	}
	h.dispatchAttempts.Add(ctx, 1, h.metricAttrs, metric.WithAttributes(attrs...))
}

func eventProcessingDeadlineExceeded(err error) bool {
	return err != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled))
}

// responseToEvent parses the subscriber's HTTP response into a CloudEvent.
// Returns (nil, nil) if the response body is empty (e.g. 202 Accepted or empty 200).
func responseToEvent(ctx context.Context, di *kncloudevents.DispatchInfo) (*cloudevents.Event, error) {
	if len(di.ResponseBody) == 0 {
		return nil, nil
	}
	resp := &http.Response{
		StatusCode: di.ResponseCode,
		Header:     di.ResponseHeader,
		Body:       io.NopCloser(bytes.NewReader(di.ResponseBody)),
	}
	msg := cehttp.NewMessageFromHttpResponse(resp)
	defer msg.Finish(nil)
	if msg.ReadEncoding() == binding.EncodingUnknown {
		return nil, nil
	}
	return binding.ToEvent(ctx, msg)
}

// Cleanup releases resources
func (h *TriggerHandler) Cleanup() {
	h.replaceConfig(nil)
}

func determineNatsResult(responseCode int, err error) protocol.Result {
	result := protocol.ResultACK
	if err != nil {
		if jsutils.IsRetriableStatusCode(responseCode) {
			// Retriable error, effectively this is nats protocol NACK
			result = protocol.NewReceipt(false, "%w", err)
		} else {
			// Non-retriable error
			result = err
		}
	}
	return result
}

// settleContext preserves tracing and logging while allowing reply forwarding
// and message settlement to finish after shutdown starts.
func settleContext(ctx context.Context, config *handlerConfig) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), brokerutils.ConsumerAckWait(config.requestTimeout()))
}

func (config *handlerConfig) requestTimeout() time.Duration {
	if config != nil && config.noRetryConfig != nil && config.noRetryConfig.RequestTimeout > 0 {
		return config.noRetryConfig.RequestTimeout
	}
	return brokerutils.DefaultDeliveryTimeout
}

// buildTriggerFilter builds a filter from the trigger spec.
// Priority:
// 1. trigger.Spec.Filters (new subscriptions API filters) - if defined
// 2. trigger.Spec.Filter (legacy attributes filter) - if defined
// 3. nil (pass all events) - if neither is defined
func buildTriggerFilter(logger *zap.SugaredLogger, trigger *eventingv1.Trigger) eventfilter.Filter {
	switch {
	case len(trigger.Spec.Filters) > 0:
		// Use new subscriptions API filters
		logger.Debugw("using subscriptions API filters",
			zap.Any("filters", trigger.Spec.Filters),
		)
		return subscriptionsapi.CreateSubscriptionsAPIFilters(logger.Desugar(), trigger.Spec.Filters)
	case trigger.Spec.Filter != nil && trigger.Spec.Filter.Attributes != nil:
		// Use legacy attributes filter
		logger.Debugw("using legacy attributes filter",
			zap.Any("filter", trigger.Spec.Filter),
		)
		return attributes.NewAttributesFilter(trigger.Spec.Filter.Attributes)
	default:
		// No filter defined, pass all events
		logger.Debugw("no filter defined, passing all events")
		return nil
	}
}
