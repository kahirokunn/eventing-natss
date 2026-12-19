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
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/logging"

	brokerutils "knative.dev/eventing-natss/pkg/broker/utils"
	natsTesting "knative.dev/eventing-natss/pkg/channel/jetstream/dispatcher/testing"
	"knative.dev/eventing/pkg/kncloudevents"
)

// subscribeTimeoutTest uses the production consumer manager and dispatcher.
// Only the server's AckWait is shortened in tests that exercise its extension.
func subscribeTimeoutTest(t *testing.T, subscriberURL, ingressURL, dlsURL string, retry *kncloudevents.RetryConfig, timeout, ackWait time.Duration) (*ConsumerManager, nats.JetStreamContext, string, string) {
	t.Helper()
	s := natsTesting.RunBasicJetstreamServer()
	t.Cleanup(func() { natsTesting.ShutdownJSServerAndRemoveStorage(t, s) })
	conn, js := natsTesting.JsClient(t, s)
	t.Cleanup(conn.Close)
	stream, consumer := setupStreamAndConsumer(t, js, "default", "timeout-broker", "timeout-trigger")
	info, err := js.ConsumerInfo(stream, consumer)
	require.NoError(t, err)
	info.Config.AckWait = ackWait
	_, err = js.UpdateConsumer(stream, &info.Config)
	require.NoError(t, err)

	cm := newConsumerManagerForTest(t, conn, js, &ConsumerManagerConfig{
		FetchBatchSize: 1,
		FetchTimeout:   100 * time.Millisecond,
		MaxConcurrency: 2,
	})
	t.Cleanup(func() {
		if err := cm.Close(); err != ErrConsumerManagerClosed {
			require.NoError(t, err)
		}
	})
	address := func(raw string) *duckv1.Addressable {
		if raw == "" {
			return nil
		}
		u, err := apis.ParseURL(raw)
		require.NoError(t, err)
		return &duckv1.Addressable{URL: u}
	}
	require.NoError(t, cm.SubscribeTrigger(
		makeTriggerWithUID("default", "timeout-trigger", "timeout-broker", "timeout-trigger"),
		makeTestBrokerForNats("default", "timeout-broker"),
		*address(subscriberURL), address(ingressURL), address(dlsURL), retry,
		&kncloudevents.RetryConfig{
			RequestTimeout: timeout,
			CheckRetry:     func(context.Context, *http.Response, error) (bool, error) { return false, nil },
		},
	))
	return cm, js, stream, consumer
}

func waitTimeoutMessageSettled(t *testing.T, js nats.JetStreamContext, stream, consumer string) {
	t.Helper()
	require.Eventually(t, func() bool {
		info, err := js.ConsumerInfo(stream, consumer)
		return err == nil && info.NumAckPending == 0 && info.AckFloor.Stream == 1
	}, 5*time.Second, 10*time.Millisecond, "message was not acknowledged")
}

func TestDeliveryTimeout_RetryAndDeadLetter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dls     bool
		backoff time.Duration
	}{
		{name: "dead letter sink", dls: true},
		{name: "backoff before retry", dls: true, backoff: 150 * time.Millisecond},
		{name: "no dead letter sink"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := make(chan time.Time, 10)
			subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				attempts <- time.Now()
				<-r.Context().Done()
			}))
			t.Cleanup(subscriber.Close)
			deliveries := make(chan string, 10)
			dls := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				deliveries <- r.Header.Get("Ce-Id")
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(dls.Close)
			dlsURL := ""
			if tc.dls {
				dlsURL = dls.URL
			}
			const timeout = 200 * time.Millisecond
			ackWait := brokerutils.ConsumerAckWait(timeout)
			_, js, stream, consumer := subscribeTimeoutTest(t, subscriber.URL, "", dlsURL,
				&kncloudevents.RetryConfig{RetryMax: 2, Backoff: func(int, *http.Response) time.Duration { return tc.backoff }}, timeout, ackWait)
			publishStructuredCE(t, js, brokerutils.BrokerPublishSubjectName("default", "timeout-broker"), "timeout-event")
			waitTimeoutMessageSettled(t, js, stream, consumer)
			info, err := js.ConsumerInfo(stream, consumer)
			require.NoError(t, err)
			require.EqualValues(t, 1, info.Delivered.Consumer, "HTTP retries must share one JetStream delivery")
			require.Len(t, attempts, 3)
			previous := <-attempts
			for range 2 {
				current := <-attempts
				// The client starts its timeout just before the server records the
				// request. Allow that small difference while checking that the
				// backoff follows the failed request, rather than overlapping it.
				require.GreaterOrEqual(t, current.Sub(previous), timeout+tc.backoff-20*time.Millisecond)
				previous = current
			}
			if tc.dls {
				require.Len(t, deliveries, 1)
				require.Equal(t, "timeout-event", <-deliveries)
			} else {
				require.Empty(t, deliveries)
			}
		})
	}
}

func TestDeliveryTimeout_ExtendsAckWaitForReply(t *testing.T) {
	attempts := make(chan struct{}, 10)
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts <- struct{}{}
		time.Sleep(time.Second)
		w.Header().Set("Content-Type", "application/cloudevents+json")
		_, _ = io.WriteString(w, `{"specversion":"1.0","id":"reply-event","source":"test/reply","type":"test.reply"}`)
	}))
	t.Cleanup(subscriber.Close)
	replies := make(chan string, 10)
	ingress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(800 * time.Millisecond)
		replies <- r.Header.Get("Ce-Id")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(ingress.Close)
	_, js, stream, consumer := subscribeTimeoutTest(t, subscriber.URL, ingress.URL, "",
		&kncloudevents.RetryConfig{RetryMax: 2}, 2*time.Second, brokerutils.ConsumerAckWait(2*time.Second))
	// Shorten the lease after subscription to exercise the immediate extension
	// before a reply, independently of the subscription's configuration check.
	info, err := js.ConsumerInfo(stream, consumer)
	require.NoError(t, err)
	info.Config.AckWait = 1500 * time.Millisecond
	_, err = js.UpdateConsumer(stream, &info.Config)
	require.NoError(t, err)
	publishStructuredCE(t, js, brokerutils.BrokerPublishSubjectName("default", "timeout-broker"), "reply-original")
	waitTimeoutMessageSettled(t, js, stream, consumer)
	require.Equal(t, "reply-event", receiveWithin(t, replies, "reply did not reach ingress"))
	require.Len(t, attempts, 1)
	<-attempts
	select {
	case <-attempts:
		t.Fatal("subscriber was called again while forwarding the reply")
	case <-time.After(2 * time.Second):
	}
	require.Empty(t, replies, "reply was forwarded more than once")
}

func TestDeliveryTimeout_UnsubscribeFinishesDeadLetter(t *testing.T) {
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(subscriber.Close)
	started := make(chan struct{}, 10)
	delivered := make(chan string, 10)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	dls := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-release
		delivered <- r.Header.Get("Ce-Id")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(dls.Close)
	cm, js, stream, consumer := subscribeTimeoutTest(t, subscriber.URL, "", dls.URL,
		&kncloudevents.RetryConfig{}, 200*time.Millisecond, brokerutils.ConsumerAckWait(200*time.Millisecond))
	t.Cleanup(unblock)
	publishStructuredCE(t, js, brokerutils.BrokerPublishSubjectName("default", "timeout-broker"), "shutdown-dls")
	receiveWithin(t, started, "dead letter request did not start")
	done := make(chan error, 1)
	go func() { done <- cm.UnsubscribeTrigger("timeout-trigger") }()
	select {
	case err := <-done:
		t.Fatalf("unsubscribe returned before dead letter delivery: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	require.NoError(t, receiveWithin(t, done, "unsubscribe did not finish"))
	require.Equal(t, "shutdown-dls", receiveWithin(t, delivered, "dead letter request was canceled"))
	waitTimeoutMessageSettled(t, js, stream, consumer)
	require.Empty(t, delivered)
	require.Empty(t, started, "dead letter request was retried")
}

func TestDeliveryTimeout_CanceledSubscriberStaysPending(t *testing.T) {
	started := make(chan struct{}, 10)
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		started <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(subscriber.Close)
	deliveries := make(chan struct{}, 10)
	dls := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		deliveries <- struct{}{}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(dls.Close)
	cm, js, stream, consumer := subscribeTimeoutTest(t, subscriber.URL, "", dls.URL,
		&kncloudevents.RetryConfig{}, 5*time.Second, brokerutils.ConsumerAckWait(5*time.Second))
	publishStructuredCE(t, js, brokerutils.BrokerPublishSubjectName("default", "timeout-broker"), "canceled-event")
	receiveWithin(t, started, "subscriber request did not start")
	require.NoError(t, cm.UnsubscribeTrigger("timeout-trigger"))
	info, err := js.ConsumerInfo(stream, consumer)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.NumAckPending)
	require.Zero(t, info.AckFloor.Stream)
	require.Empty(t, deliveries, "canceled request must not go to the dead letter sink")
}

func subscribeRetryTest(t *testing.T, ackWait time.Duration) *nats.Subscription {
	t.Helper()
	s := natsTesting.RunBasicJetstreamServer()
	t.Cleanup(func() { natsTesting.ShutdownJSServerAndRemoveStorage(t, s) })
	conn, js := natsTesting.JsClient(t, s)
	t.Cleanup(conn.Close)
	stream, consumer := setupStreamAndConsumer(t, js, "default", "retry-broker", "retry-trigger")
	updateAckWaitForTest(t, js, stream, consumer, ackWait)
	subject := brokerutils.BrokerPublishSubjectName("default", "retry-broker")
	sub, err := js.PullSubscribe(subject+".>", consumer, nats.Bind(stream, consumer))
	require.NoError(t, err)
	publishStructuredCE(t, js, subject, "interrupted")
	return sub
}

// A long dead letter backoff must not trigger subscriber redelivery. Once
// shutdown interrupts delivery, JetStream must be able to redeliver again.
func TestDeadLetterKeepsMessagePendingUntilShutdown(t *testing.T) {
	const ackWait = 400 * time.Millisecond
	sub := subscribeRetryTest(t, ackWait)
	msgs, err := sub.Fetch(1, nats.MaxWait(time.Second))
	require.NoError(t, err)

	ctx, shutdown := context.WithCancel(logCtx())
	defer shutdown()
	// Scale the progress interval with this test's shortened AckWait.
	pending := newPendingDelivery(msgs[0], logging.FromContext(ctx), ackWait/2)
	defer pending.stopProgress()
	delivery, stop := deadLetterContext(ctx, ackWait)
	defer stop()
	_, err = sub.Fetch(1, nats.MaxWait(2*ackWait))
	require.ErrorIs(t, err, nats.ErrTimeout)
	require.NoError(t, delivery.Err())

	shutdown()
	receiveWithin(t, delivery.Done(), "dead letter delivery did not stop after shutdown")
	pending.stopProgress()
	redelivered, err := sub.Fetch(1, nats.MaxWait(2*time.Second))
	require.NoError(t, err)
	require.Equal(t, msgs[0].Data, redelivered[0].Data)
}

// Simulate five crashes after Fetch and before settlement. The next handler
// must still get a full set of HTTP attempts for the same CloudEvent.
func TestSubscriberAttemptsResetOnRedelivery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		retries int
		status  int
	}{
		{"success with zero retries", 0, http.StatusNoContent},
		{"exhausted retries reach the sink", 2, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := make(chan string, 10)
			subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts <- r.Header.Get("Ce-Id")
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(subscriber.Close)
			deliveries := make(chan string, 10)
			dls := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				deliveries <- r.Header.Get("Ce-Id")
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(dls.Close)
			subURL, err := apis.ParseURL(subscriber.URL)
			require.NoError(t, err)
			dlsURL, err := apis.ParseURL(dls.URL)
			require.NoError(t, err)
			ctx := logCtx()
			noRetry := kncloudevents.NoRetries()
			h, err := NewTriggerHandler(ctx, makeTrigger("default", "retry-trigger", ""),
				duckv1.Addressable{URL: subURL}, nil, &duckv1.Addressable{URL: dlsURL},
				&kncloudevents.RetryConfig{RetryMax: tc.retries}, &noRetry, newTestDispatcher(ctx), nil, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(h.Cleanup)
			sub := subscribeRetryTest(t, 250*time.Millisecond)
			for range 5 {
				_, err := sub.Fetch(1, nats.MaxWait(2*time.Second))
				require.NoError(t, err)
			}
			msgs, err := sub.Fetch(1, nats.MaxWait(2*time.Second))
			require.NoError(t, err)
			h.HandleMessage(ctx, msgs[0])
			require.Eventually(t, func() bool {
				info, err := sub.ConsumerInfo()
				return err == nil && info.NumAckPending == 0 && info.AckFloor.Consumer == 6
			}, 5*time.Second, 10*time.Millisecond, "sixth delivery was not acknowledged")
			require.Len(t, attempts, 1+tc.retries)
			for range 1 + tc.retries {
				require.Equal(t, "interrupted", <-attempts)
			}
			if tc.status == http.StatusServiceUnavailable {
				require.Len(t, deliveries, 1)
				require.Equal(t, "interrupted", <-deliveries)
			} else {
				require.Empty(t, deliveries)
			}
		})
	}
}

func TestSubscriberBackoffKeepsMessagePendingUntilShutdown(t *testing.T) {
	const ackWait = 400 * time.Millisecond
	sub := subscribeRetryTest(t, ackWait)
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(subscriber.Close)
	ctx, cancel := context.WithCancel(logCtx())
	defer cancel()
	h := newTestHandler(t, ctx, subscriber.URL, "")
	t.Cleanup(h.Cleanup)
	started := make(chan string, 2)
	retryAfterMax := 1500 * time.Millisecond
	h.config.retryConfig = &kncloudevents.RetryConfig{
		RetryMax:              1,
		RetryAfterMaxDuration: &retryAfterMax,
		Backoff: func(_ int, resp *http.Response) time.Duration {
			started <- resp.Header.Get("Retry-After")
			return 0
		},
	}
	msgs, err := sub.Fetch(1, nats.MaxWait(time.Second))
	require.NoError(t, err)
	pending := newPendingDelivery(msgs[0], logging.FromContext(ctx), ackWait/4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer pending.stopProgress()
		h.doHandle(ctx, pending)
	}()
	require.Equal(t, "30", receiveWithin(t, started, "subscriber backoff did not start"))
	_, err = sub.Fetch(1, nats.MaxWait(2*ackWait))
	require.ErrorIs(t, err, nats.ErrTimeout)
	cancel()
	receiveWithin(t, done, "shutdown did not interrupt backoff")
	redelivered, err := sub.Fetch(1, nats.MaxWait(2*time.Second))
	require.NoError(t, err)
	require.Equal(t, msgs[0].Data, redelivered[0].Data)
	require.NoError(t, redelivered[0].AckSync())
}

func TestGracefulShutdownReturnsRetryWithRemainingBackoff(t *testing.T) {
	started := make(chan time.Time, 2)
	retry := &kncloudevents.RetryConfig{RetryMax: 1, Backoff: func(int, *http.Response) time.Duration {
		started <- time.Now()
		return 2 * time.Second
	}}
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(subscriber.Close)
	cm, js, stream, consumer := subscribeTimeoutTest(t, subscriber.URL, "", "", retry,
		time.Second, brokerutils.ConsumerAckWait(time.Second))
	subject := brokerutils.BrokerPublishSubjectName("default", "timeout-broker")
	publishStructuredCE(t, js, subject, "shutdown-backoff")
	start := receiveWithin(t, started, "subscriber did not start backoff")
	done := make(chan error, 1)
	go func() { done <- cm.Shutdown(context.Background()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("shutdown waited for the HTTP retry")
	}

	sub, err := js.PullSubscribe(subject+".>", consumer, nats.Bind(stream, consumer))
	require.NoError(t, err)
	msgs, err := sub.Fetch(1, nats.MaxWait(4*time.Second))
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 1900*time.Millisecond, "shutdown skipped backoff")
	require.NoError(t, msgs[0].AckSync())
}

func TestSubscriberBackoffStopsAfterReconnect(t *testing.T) {
	started := make(chan struct{}, 1)
	retry := &kncloudevents.RetryConfig{RetryMax: 1, Backoff: func(int, *http.Response) time.Duration {
		started <- struct{}{}
		return time.Second
	}}
	attempts := make(chan struct{}, 3)
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts <- struct{}{}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(subscriber.Close)
	cm, js, stream, consumer := subscribeTimeoutTest(t, subscriber.URL, "", "", retry,
		time.Second, brokerutils.ConsumerAckWait(time.Second))
	publishStructuredCE(t, js, brokerutils.BrokerPublishSubjectName("default", "timeout-broker"), "reconnect")
	receiveWithin(t, started, "subscriber did not start backoff")
	require.NoError(t, cm.conn.ForceReconnect())
	require.Eventually(t, func() bool {
		return cm.conn.IsConnected() && cm.conn.Stats().Reconnects > 0
	}, 3*time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		return cm.subscriptions["timeout-trigger"].activeDispatches.Load() == 0
	}, 3*time.Second, 10*time.Millisecond)
	require.Len(t, attempts, 1)
	info, err := js.ConsumerInfo(stream, consumer)
	require.NoError(t, err)
	require.Equal(t, 1, info.NumAckPending)
	require.Zero(t, info.AckFloor.Stream)
}

func TestConcurrencyChangeCountsEventsInBackoff(t *testing.T) {
	attempts := make(chan string, 6)
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts <- r.Header.Get("Ce-Id")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(subscriber.Close)
	started := make(chan struct{}, 2)
	retry := &kncloudevents.RetryConfig{RetryMax: 1, Backoff: func(int, *http.Response) time.Duration {
		started <- struct{}{}
		return time.Second
	}}
	cm, js, _, _ := subscribeTimeoutTest(t, subscriber.URL, "", "", retry,
		time.Second, brokerutils.ConsumerAckWait(0))
	subject := brokerutils.BrokerPublishSubjectName("default", "timeout-broker")
	publishStructuredCE(t, js, subject, "first")
	receiveWithin(t, started, "first request did not enter backoff")
	require.Equal(t, "first", <-attempts)

	trigger := makeTriggerWithUID("default", "timeout-trigger", "timeout-broker", "timeout-trigger")
	trigger.Annotations = map[string]string{TriggerMaxConcurrencyAnnotation: "1"}
	url, err := apis.ParseURL(subscriber.URL)
	require.NoError(t, err)
	require.NoError(t, cm.SubscribeTrigger(trigger, makeTestBrokerForNats("default", "timeout-broker"),
		duckv1.Addressable{URL: url}, nil, nil, nil, nil))
	publishStructuredCE(t, js, subject, "second")
	require.Equal(t, "first", receiveWithin(t, attempts, "retry did not finish"))
	require.Equal(t, "second", receiveWithin(t, attempts, "next event stayed blocked after retry"))
}
