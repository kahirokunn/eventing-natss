/*
Copyright 2026 The Knative Authors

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
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"knative.dev/eventing-natss/pkg/apis/messaging/v1alpha1"
	dispatchertesting "knative.dev/eventing-natss/pkg/channel/jetstream/dispatcher/testing"
	"knative.dev/eventing-natss/pkg/channel/jetstream/utils"
	"knative.dev/eventing/pkg/channel"
	"knative.dev/pkg/logging"
	logtesting "knative.dev/pkg/logging/testing"
)

func TestReconcilePullConsumersDoesNotWaitForClose(t *testing.T) {
	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	conn, js := dispatchertesting.JsClient(t, s)
	defer conn.Close()
	ctx := logging.WithLogger(context.Background(), logtesting.TestLogger(t))
	_, err := js.AddStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	d := &Dispatcher{js: js, consumerNameFunc: utils.ConsumerName, consumerSubjectFunc: utils.ConsumerSubjectName,
		consumers: make(map[types.UID]Consumer), channelSubscribers: make(map[types.NamespacedName]sets.Set[string])}
	config := ChannelConfig{StreamName: "ORDERS", ChannelReference: channel.ChannelReference{Name: "orders", Namespace: "default"},
		ConsumerConfigTemplate: &v1alpha1.ConsumerConfigTemplate{ConsumerType: v1alpha1.PullConsumerType, FilterSubject: "orders.new"},
		Subscriptions:          []Subscription{{UID: "worker-a"}, {UID: "worker-b"}}}
	reconcile := func() {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- d.ReconcileConsumers(ctx, config, true) }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("reconcile blocked on the pull loop")
		}
	}
	reconcile()
	require.Len(t, d.consumers, 2)
	c := d.consumers["worker-a"].(*PullConsumer)
	reconcile()
	// Both an active binding and one already drained must close cleanly.
	drained := d.consumers["worker-b"].(*PullConsumer).natsConsumer
	require.NoError(t, drained.Drain())
	require.Eventually(t, func() bool { return !drained.IsValid() }, time.Second, time.Millisecond)
	config.Subscriptions = nil
	reconcile()
	require.Empty(t, d.consumers)
	require.False(t, c.natsConsumer.IsValid())
	require.ErrorIs(t, c.Start(), ErrConsumerClosed)
	require.ErrorIs(t, c.Close(), ErrConsumerClosed)
	_, err = js.ConsumerInfo("ORDERS", utils.ConsumerName("worker-a"))
	require.ErrorIs(t, err, nats.ErrConsumerNotFound)
}
