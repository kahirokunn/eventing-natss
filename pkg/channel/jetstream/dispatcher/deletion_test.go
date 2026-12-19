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
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	dispatchertesting "knative.dev/eventing-natss/pkg/channel/jetstream/dispatcher/testing"
	"knative.dev/eventing-natss/pkg/channel/jetstream/utils"
	"knative.dev/eventing/pkg/channel"
	"knative.dev/pkg/logging"
)

type failFirstDelete struct {
	nats.JetStreamContext
	attempts int
}

func (js *failFirstDelete) DeleteConsumer(stream, name string, opts ...nats.JSOpt) error {
	js.attempts++
	if js.attempts == 1 {
		return nats.ErrTimeout
	}
	return js.JetStreamContext.DeleteConsumer(stream, name, opts...)
}

func TestReconcileRetriesDurableDeletionAfterLocalClose(t *testing.T) {
	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	conn, js := dispatchertesting.JsClient(t, s)
	defer conn.Close()
	_, err := js.AddStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"orders"}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	ctx := logging.WithLogger(context.Background(), zap.NewNop().Sugar())
	fault := &failFirstDelete{JetStreamContext: js}
	d := &Dispatcher{js: fault, consumerNameFunc: utils.ConsumerName, consumerSubjectFunc: utils.ConsumerSubjectName,
		consumers: make(map[types.UID]Consumer), channelSubscribers: make(map[types.NamespacedName]sets.Set[string])}
	cfg := ChannelConfig{StreamName: "ORDERS", ChannelReference: channel.ChannelReference{Name: "orders", Namespace: "default"},
		Subscriptions: []Subscription{{UID: "worker"}}}
	require.NoError(t, d.ReconcileConsumers(ctx, cfg, true))
	cfg.Subscriptions = nil
	require.Error(t, d.ReconcileConsumers(ctx, cfg, true))
	require.Empty(t, d.consumers)
	_, err = js.ConsumerInfo("ORDERS", utils.ConsumerName("worker"))
	require.NoError(t, err)
	require.NoError(t, d.ReconcileConsumers(ctx, cfg, true))
	_, err = js.ConsumerInfo("ORDERS", utils.ConsumerName("worker"))
	require.ErrorIs(t, err, nats.ErrConsumerNotFound)
	require.NoError(t, d.ReconcileConsumers(ctx, cfg, true))
	require.Equal(t, 2, fault.attempts)

	// A subscription can become desired again between the failed delete
	// and its retry. It must regain a binding without deleting the durable.
	cfg.Subscriptions = []Subscription{{UID: "worker"}}
	require.NoError(t, d.ReconcileConsumers(ctx, cfg, true))
	fault.attempts = 0
	cfg.Subscriptions = nil
	require.Error(t, d.ReconcileConsumers(ctx, cfg, true))
	cfg.Subscriptions = []Subscription{{UID: "worker"}}
	require.NoError(t, d.ReconcileConsumers(ctx, cfg, true))
	require.NotNil(t, d.consumers["worker"])
	require.Equal(t, 1, fault.attempts)
	cfg.Subscriptions = nil
	require.NoError(t, d.ReconcileConsumers(ctx, cfg, true))
}
