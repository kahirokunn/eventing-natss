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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"knative.dev/eventing-natss/pkg/apis/messaging/v1alpha1"
	dispatchertesting "knative.dev/eventing-natss/pkg/channel/jetstream/dispatcher/testing"
	"knative.dev/eventing-natss/pkg/channel/jetstream/utils"
	"knative.dev/eventing/pkg/channel"
	"knative.dev/eventing/pkg/channel/fanout"
	"knative.dev/eventing/pkg/eventingtls"
	"knative.dev/eventing/pkg/kncloudevents"
	"knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/logging"
)

func TestShutdownWaitsForDeliveryAndPreservesDurable(t *testing.T) {
	for _, kind := range []v1alpha1.ConsumerType{v1alpha1.PushConsumerType, v1alpha1.PullConsumerType} {
		t.Run(string(kind), func(t *testing.T) {
			s := dispatchertesting.RunBasicJetstreamServer()
			defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
			conn, js := dispatchertesting.JsClient(t, s)
			defer conn.Close()
			_, err := js.AddStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"orders"}, Storage: nats.MemoryStorage})
			require.NoError(t, err)
			started := make(chan struct{}, 1)
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				started <- struct{}{}
				select {
				case <-release:
					w.WriteHeader(http.StatusAccepted)
				case <-r.Context().Done():
				}
			}))
			defer server.Close()
			addr, err := apis.ParseURL(server.URL)
			require.NoError(t, err)
			ctx, cancel := context.WithCancelCause(logging.WithLogger(context.Background(), zap.NewNop().Sugar()))
			defer cancel(nil)
			d := &Dispatcher{js: js, dispatcher: kncloudevents.NewDispatcher(eventingtls.ClientConfig{}, nil),
				consumerNameFunc: utils.ConsumerName, consumerSubjectFunc: utils.ConsumerSubjectName,
				deliveries: ctx, stopping: make(chan struct{}),
				consumers: make(map[types.UID]Consumer), channelSubscribers: make(map[types.NamespacedName]sets.Set[string])}
			cfg := ChannelConfig{StreamName: "ORDERS", ChannelReference: channel.ChannelReference{Name: "orders", Namespace: "default"},
				ConsumerConfigTemplate: &v1alpha1.ConsumerConfigTemplate{ConsumerType: kind, FetchMaxWait: metav1.Duration{Duration: time.Minute}},
				Subscriptions:          []Subscription{{UID: "worker", Subscription: fanout.Subscription{Subscriber: duckv1.Addressable{URL: addr}}}}}
			registered := make(chan error, 1)
			if kind == v1alpha1.PushConsumerType {
				require.NoError(t, d.ReconcileConsumers(ctx, cfg, true))
			} else {
				go func() { registered <- d.ReconcileConsumers(ctx, cfg, true) }()
			}
			_, err = js.Publish("orders", []byte(`{"specversion":"1.0","id":"event","type":"order","source":"test"}`))
			require.NoError(t, err)
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("subscriber did not receive event")
			}
			done := make(chan struct{})
			go func() { d.stopConsumers(); close(done) }()
			<-d.stopping
			select {
			case <-done:
				t.Error("returned before subscriber completed")
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown did not complete")
			}
			if kind == v1alpha1.PullConsumerType {
				require.NoError(t, <-registered)
			}
			require.ErrorIs(t, d.ReconcileConsumers(ctx, cfg, true), ErrConsumerClosed)
			info, err := js.ConsumerInfo("ORDERS", utils.ConsumerName("worker"))
			require.NoError(t, err)
			require.EqualValues(t, 1, info.AckFloor.Stream)
		})
	}
}
