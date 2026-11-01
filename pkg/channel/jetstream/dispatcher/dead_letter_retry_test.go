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

package dispatcher

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cejs "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v2"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"knative.dev/eventing-natss/pkg/apis/messaging/v1alpha1"
	dispatchertesting "knative.dev/eventing-natss/pkg/channel/jetstream/dispatcher/testing"
	jsutils "knative.dev/eventing-natss/pkg/channel/jetstream/utils"
	"knative.dev/eventing/pkg/channel/fanout"
	"knative.dev/eventing/pkg/eventingtls"
	"knative.dev/eventing/pkg/kncloudevents"
	"knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/logging"
)

// TestChannelDeadLetterRetries uses the same failure scenarios as the Broker
// tests, through both real consumer implementations rather than send alone.
func TestChannelDeadLetterRetries(t *testing.T) {
	for _, consumerType := range []v1alpha1.ConsumerType{v1alpha1.PullConsumerType, v1alpha1.PushConsumerType} {
		t.Run(string(consumerType), func(t *testing.T) {
			for _, tc := range []struct {
				name                string
				subscriberStatus    int
				deadLetterStatuses  []int
				retries             int
				unsetRetry          bool
				cancelDLS           bool
				timeoutFirst        bool
				invalidSink         bool
				wantSubscriberCalls int64
				wantDeadLetterCalls int64
			}{
				{name: "non-retriable subscriber, DLS recovers", subscriberStatus: 400, deadLetterStatuses: []int{503, 202}, retries: 2, wantSubscriberCalls: 1, wantDeadLetterCalls: 2},
				{name: "subscriber exhausted, DLS recovers", subscriberStatus: 503, deadLetterStatuses: []int{503, 503, 202}, retries: 2, wantSubscriberCalls: 3, wantDeadLetterCalls: 3},
				{name: "DLS retries exhausted", subscriberStatus: 400, deadLetterStatuses: []int{503}, retries: 2, wantSubscriberCalls: 1, wantDeadLetterCalls: 3},
				{name: "non-retriable DLS response", subscriberStatus: 400, deadLetterStatuses: []int{400}, retries: 2, wantSubscriberCalls: 1, wantDeadLetterCalls: 1},
				{name: "DLS request timeout recovers", subscriberStatus: 400, deadLetterStatuses: []int{503, 202}, retries: 2, timeoutFirst: true, wantSubscriberCalls: 1, wantDeadLetterCalls: 2},
				{name: "missing subscriber URL", subscriberStatus: -1, deadLetterStatuses: []int{202}, wantDeadLetterCalls: 1},
				{name: "sink setup failure after non-retriable response", subscriberStatus: 400, invalidSink: true, retries: 2, wantSubscriberCalls: 1},
				{name: "zero retries", subscriberStatus: 400, deadLetterStatuses: []int{503}, retries: 0, wantSubscriberCalls: 1, wantDeadLetterCalls: 1},
				{name: "unset retries", subscriberStatus: 400, deadLetterStatuses: []int{503}, unsetRetry: true, wantSubscriberCalls: 1, wantDeadLetterCalls: 1},
				{name: "consumer canceled during DLS", subscriberStatus: 400, deadLetterStatuses: []int{503}, retries: 2, cancelDLS: true, wantSubscriberCalls: 1, wantDeadLetterCalls: 1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					s := dispatchertesting.RunBasicJetstreamServer()
					defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
					conn, js := dispatchertesting.JsClient(t, s)
					defer conn.Close()
					const stream, subject, consumerName = "PARITY", "events", "consumer"
					if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.MemoryStorage}); err != nil {
						t.Fatal(err)
					}
					var subscriberCalls, deadLetterCalls atomic.Int64
					subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						subscriberCalls.Add(1)
						w.WriteHeader(tc.subscriberStatus)
						_, _ = w.Write([]byte("subscriber failure"))
					}))
					defer subscriber.Close()
					started := make(chan struct{}, 1)
					interrupted := make(chan struct{}, 1)
					dls := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						call := int(deadLetterCalls.Add(1))
						if subscriberCalls.Load() != tc.wantSubscriberCalls {
							t.Errorf("subscriber called again during DLS: %d", subscriberCalls.Load())
						}
						info, err := js.ConsumerInfo(stream, consumerName)
						if err != nil || info.NumAckPending != 1 {
							t.Errorf("pending during DLS: %+v, %v", info, err)
						}
						if got := r.Header.Get("Ce-Knativeerrorcode"); got != strconv.Itoa(tc.subscriberStatus) {
							t.Errorf("original error code changed: %q", got)
						}
						if got := strings.TrimSuffix(r.Header.Get("Ce-Knativeerrordest"), "/"); got != subscriber.URL && tc.subscriberStatus != -1 {
							t.Errorf("original error destination changed: %q", got)
						}
						if got := r.Header.Get("Ce-Knativeerrordata"); got != base64.StdEncoding.EncodeToString([]byte("subscriber failure")) && tc.subscriberStatus != -1 {
							t.Errorf("original error body changed: %q", got)
						}
						data, err := io.ReadAll(r.Body)
						var original struct {
							Value int `json:"value"`
						}
						if err != nil || json.Unmarshal(data, &original) != nil || original.Value != 7 || r.Header.Get("Ce-Id") != "parity-event" {
							t.Errorf("original event changed: %q, %v", data, err)
						}
						if tc.timeoutFirst && call == 1 {
							<-r.Context().Done()
							return
						}
						if tc.cancelDLS {
							started <- struct{}{}
							<-r.Context().Done()
							interrupted <- struct{}{}
							return
						}
						w.WriteHeader(tc.deadLetterStatuses[min(call, len(tc.deadLetterStatuses))-1])
					}))
					defer dls.Close()
					var retryConfig *kncloudevents.RetryConfig
					if !tc.unsetRetry {
						cfg := kncloudevents.NoRetries()
						cfg.RetryMax = tc.retries
						cfg.CheckRetry = kncloudevents.SelectiveRetry
						cfg.RequestTimeout = 500 * time.Millisecond
						if tc.timeoutFirst {
							cfg.RequestTimeout = 300 * time.Millisecond
						}
						cfg.Backoff = func(attempt int, _ *http.Response) time.Duration {
							if tc.cancelDLS {
								// Shutdown must also interrupt a pending retry delay.
								return 5 * time.Second
							}
							return time.Duration(attempt+1) * 50 * time.Millisecond
						}
						retryConfig = &cfg
					}
					subscriberURL, _ := apis.ParseURL(subscriber.URL)
					if tc.subscriberStatus == -1 {
						subscriberURL = nil
					}
					dlsURL, _ := apis.ParseURL(dls.URL)
					if tc.invalidSink {
						dlsURL.Host = "example.test:invalid-port"
					}
					subscription := Subscription{UID: "consumer", Subscription: fanout.Subscription{Subscriber: duckv1.Addressable{URL: subscriberURL}, DeadLetter: &duckv1.Addressable{URL: dlsURL}, RetryConfig: retryConfig}}
					channelConfig := ChannelConfig{StreamName: stream, ConsumerConfigTemplate: &v1alpha1.ConsumerConfigTemplate{ConsumerType: consumerType, FetchMaxWait: metav1.Duration{Duration: 20 * time.Millisecond}}}
					lifecycle, cancel := context.WithCancel(logging.WithLogger(context.Background(), zap.NewNop().Sugar()))
					defer cancel()
					dispatcher := kncloudevents.NewDispatcher(eventingtls.ClientConfig{}, nil)
					d := &Dispatcher{dispatcher: dispatcher, js: js, consumerNameFunc: func(string) string { return consumerName },
						consumerSubjectFunc: func(string, string, string) string { return "deliver" }, consumers: map[types.UID]Consumer{}}
					var stop func() error
					if consumerType == v1alpha1.PullConsumerType {
						_, err := d.getOrEnsureConsumer(lifecycle, channelConfig, subscription, true)
						require.NoError(t, err)
						sub, err := js.PullSubscribe(subject, consumerName, nats.Bind(stream, consumerName))
						if err != nil {
							t.Fatal(err)
						}
						defer sub.Unsubscribe() //nolint:errcheck
						consumer, err := NewPullConsumer(lifecycle, sub, subscription, dispatcher, &channelConfig)
						if err != nil {
							t.Fatal(err)
						}
						done := make(chan error, 1)
						go func() { done <- consumer.Start() }()
						require.Eventually(t, func() bool { consumer.lifecycleMu.Lock(); defer consumer.lifecycleMu.Unlock(); return consumer.started }, time.Second, time.Millisecond, "pull consumer did not start")
						stop = sync.OnceValue(func() error {
							err := consumer.Close()
							startErr := <-done
							if err != nil {
								return err
							}
							return startErr
						})
					} else {
						if _, err := d.subscribe(lifecycle, channelConfig, subscription, true); err != nil {
							t.Fatal(err)
						}
						stop = sync.OnceValue(d.consumers[subscription.UID].Close)
					}
					defer func() {
						if err := stop(); err != nil {
							t.Errorf("Close: %v", err)
						}
					}()
					event := &nats.Msg{Subject: subject, Header: nats.Header{"Content-Type": []string{"application/cloudevents+json"}}, Data: []byte(`{"specversion":"1.0","type":"test.type","source":"test/source","id":"parity-event","data":{"value":7}}`)}
					if _, err := js.PublishMsg(event); err != nil {
						t.Fatal(err)
					}
					if tc.cancelDLS {
						select {
						case <-started:
						case <-time.After(5 * time.Second):
							t.Fatal("DLS never started")
						}
						if err := stop(); err != nil {
							t.Fatal(err)
						}
						select {
						case <-interrupted:
						case <-time.After(2 * time.Second):
							t.Fatal("sink request survived cancellation")
						}
						info, err := js.ConsumerInfo(stream, consumerName)
						if err != nil || info.NumAckPending != 1 {
							t.Fatalf("canceled DLS was settled: %+v, %v", info, err)
						}
					} else {
						require.Eventually(t, func() bool {
							info, err := js.ConsumerInfo(stream, consumerName)
							return err == nil && info.NumAckPending == 0 && info.NumPending == 0
						}, 5*time.Second, 10*time.Millisecond, "message not settled")
					}
					if got := subscriberCalls.Load(); got != tc.wantSubscriberCalls {
						t.Errorf("subscriber calls=%d, want %d", got, tc.wantSubscriberCalls)
					}
					if got := deadLetterCalls.Load(); got != tc.wantDeadLetterCalls {
						t.Errorf("DLS calls=%d, want %d", got, tc.wantDeadLetterCalls)
					}
				})
			}
		})
	}
}

// Interrupt the first sink request after the final subscriber attempt. Verify
// recovery with an actual fetch, not just a transient NumAckPending value.
func TestInterruptedFinalDeliveryResumesAtDeadLetterSink(t *testing.T) {
	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	conn, js := dispatchertesting.JsClient(t, s)
	defer conn.Close()
	const stream, subject, consumer = "RECOVERY", "recover", "worker"
	_, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.MemoryStorage})
	require.NoError(t, err)

	var calls atomic.Int32
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer dest.Close()
	var attempts atomic.Int32
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Ce-Id") != "recover-me" {
			t.Error("missing original event")
		}
		if attempts.Add(1) == 1 {
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return
		}
		if code := r.Header.Get("Ce-Knativeerrorcode"); code != "-1" {
			t.Errorf("recovered event error code = %q", code)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer sink.Close()
	destURL, _ := apis.ParseURL(dest.URL)
	sinkURL, _ := apis.ParseURL(sink.URL)
	cfg := kncloudevents.NoRetries()
	cfg.RequestTimeout = time.Second
	sub := Subscription{UID: consumer, Subscription: fanout.Subscription{Subscriber: duckv1.Addressable{URL: destURL}, DeadLetter: &duckv1.Addressable{URL: sinkURL}, RetryConfig: &cfg}}
	channel := ChannelConfig{StreamName: stream, ConsumerConfigTemplate: &v1alpha1.ConsumerConfigTemplate{ConsumerType: v1alpha1.PullConsumerType}}
	ctx := logging.WithLogger(context.Background(), zap.NewNop().Sugar())
	d := &Dispatcher{dispatcher: kncloudevents.NewDispatcher(eventingtls.ClientConfig{}, nil), js: js, consumerNameFunc: func(id string) string { return id }, consumerSubjectFunc: func(string, string, string) string { return "" }}
	// Bind an existing durable that predates dead letter recovery.
	initial := buildPullConsumerConfig(consumer, channel.ConsumerConfigTemplate, &cfg)
	_, err = js.AddConsumer(stream, initial)
	require.NoError(t, err)
	info, err := d.getOrEnsureConsumer(ctx, channel, sub, true)
	require.NoError(t, err)
	pull, err := js.PullSubscribe(subject, consumer, nats.Bind(stream, consumer))
	require.NoError(t, err)
	_, err = js.Publish(subject, []byte(`{"specversion":"1.0","source":"test","type":"test","id":"recover-me"}`))
	require.NoError(t, err)
	send := func(ctx context.Context) error {
		msgs, err := pull.Fetch(1, nats.MaxWait(4*time.Second))
		require.NoError(t, err)
		_, err = SendMessage(d.dispatcher, ctx, cejs.NewMessage(msgs[0]), sub.Subscriber, info.Config.AckWait, msgs[0], WithDeadLetterSink(sub.DeadLetter), WithRetryConfig(&cfg))
		return err
	}
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, send(short), context.DeadlineExceeded)
	require.NoError(t, send(ctx))
	require.EqualValues(t, 1, calls.Load())
	require.EqualValues(t, 2, attempts.Load())
	info, err = pull.ConsumerInfo()
	require.NoError(t, err)
	require.Zero(t, info.NumAckPending)
	require.EqualValues(t, 1, info.AckFloor.Stream)
}

func TestClosingSinkRetriesDoesNotSkipQueuedSubscriber(t *testing.T) {
	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	conn, js := dispatchertesting.JsClient(t, s)
	defer conn.Close()
	_, err := js.AddStream(&nats.StreamConfig{Name: "QUEUED", Subjects: []string{"queued"}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	pull, err := js.PullSubscribe("queued", "worker", nats.AckExplicit(), nats.AckWait(time.Second))
	require.NoError(t, err)
	_, err = js.Publish("queued", []byte(`{"specversion":"1.0","source":"test","type":"test","id":"queued"}`))
	require.NoError(t, err)
	msgs, err := pull.Fetch(1, nats.MaxWait(time.Second))
	require.NoError(t, err)
	var calls atomic.Int32
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer dest.Close()
	addr, err := apis.ParseURL(dest.URL)
	require.NoError(t, err)
	ctx, closeSink := jsutils.WithDeadLetterCancel(logging.WithLogger(context.Background(), zap.NewNop().Sugar()))
	closeSink(ErrConsumerClosed)
	md := kncloudevents.NewDispatcher(eventingtls.ClientConfig{}, nil)
	_, err = SendMessage(md, ctx, cejs.NewMessage(msgs[0]), duckv1.Addressable{URL: addr}, time.Second, msgs[0], WithDeadLetterSink(&duckv1.Addressable{URL: addr}))
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
	info, err := pull.ConsumerInfo()
	require.NoError(t, err)
	require.EqualValues(t, 1, info.AckFloor.Stream)
}
