/*
Copyright 2022 The Knative Authors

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
	nethttp "net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"k8s.io/apimachinery/pkg/types"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"knative.dev/eventing/pkg/channel/fanout"
	"knative.dev/eventing/pkg/kncloudevents"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	dispatchertesting "knative.dev/eventing-natss/pkg/channel/jetstream/dispatcher/testing"
	"knative.dev/eventing-natss/pkg/client/injection/client"
	fakeclientset "knative.dev/eventing-natss/pkg/client/injection/client/fake"
	reconcilertesting "knative.dev/eventing-natss/pkg/reconciler/testing"
	messagingv1client "knative.dev/eventing/pkg/client/injection/client"
	fakeeventingclient "knative.dev/eventing/pkg/client/injection/client/fake"
	fakekubeclient "knative.dev/pkg/client/injection/kube/client/fake"
	"knative.dev/pkg/controller"
	"knative.dev/pkg/logging"
	logtesting "knative.dev/pkg/logging/testing"

	"knative.dev/eventing-natss/pkg/apis/messaging/v1alpha1"
	"knative.dev/eventing-natss/pkg/channel/jetstream/utils"
	"knative.dev/eventing/pkg/channel"
)

func TestDispatcher_RegisterChannelHost(t *testing.T) {
	nc := reconcilertesting.NewNatsJetStreamChannel(testNS, ncName)
	config := createChannelConfig(nc)

	d := &Dispatcher{}

	err := d.RegisterChannelHost(*config)
	if err != nil {
		t.Fatal(err)
	}
}

func TestDispatcher_Start(t *testing.T) {
	ctx := logging.WithLogger(context.Background(), logtesting.TestLogger(t))

	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	_, js := dispatchertesting.JsClient(t, s)
	streamConfig := buildStreamConfig("test", utils.PublishSubjectName(testNS, ncName), nil)
	_, err := js.AddStream(streamConfig)
	require.NoError(t, err)

	ls := reconcilertesting.NewListers([]runtime.Object{})

	ctx, _ = fakekubeclient.With(ctx, ls.GetKubeObjects()...)
	ctx, _ = fakeeventingclient.With(ctx, ls.GetEventingObjects()...)
	ctx, _ = fakeclientset.With(ctx, ls.GetNatssObjects()...)

	eventRecorder := record.NewFakeRecorder(10)
	ctx = controller.WithEventRecorder(ctx, eventRecorder)

	d, err := NewDispatcher(ctx, NatsDispatcherArgs{
		JetStream:           js,
		SubjectFunc:         utils.PublishSubjectName,
		ConsumerNameFunc:    utils.ConsumerName,
		ConsumerSubjectFunc: utils.ConsumerSubjectName,
		PodName:             "test",
		ContainerName:       "test",
	})
	require.NoError(t, err)

	event := cloudevents.NewEvent(cloudevents.VersionV1)
	event.SetID(uuid.New().String())
	event.SetType("testtype")
	event.SetSource("testsource")
	_ = event.SetData(cloudevents.ApplicationJSON, "{\"destination\":1}")

	err = d.messageReceiver(ctx, channel.ChannelReference{
		Namespace: testNS, Name: ncName,
	}, event, nethttp.Header{})
	require.NoError(t, err)
}

func TestDispatcher_ReconcileConsumers(t *testing.T) {
	ctx := logging.WithLogger(context.Background(), logtesting.TestLogger(t))

	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	_, js := dispatchertesting.JsClient(t, s)

	ls := reconcilertesting.NewListers([]runtime.Object{})

	ctx, _ = fakekubeclient.With(ctx, ls.GetKubeObjects()...)
	ctx, _ = fakeeventingclient.With(ctx, ls.GetEventingObjects()...)
	ctx, _ = fakeclientset.With(ctx, ls.GetNatssObjects()...)

	eventRecorder := record.NewFakeRecorder(10)
	ctx = controller.WithEventRecorder(ctx, eventRecorder)

	nc := reconcilertesting.NewNatsJetStreamChannel(testNS, ncName, reconcilertesting.WithNatsJetStreamChannelSubscribers(subscribers))
	sub := fanout.Subscription{
		RetryConfig: &kncloudevents.RetryConfig{
			RequestTimeout: time.Second,
			RetryMax:       1,
		},
	}
	config := createChannelConfig(nc, Subscription{
		UID:          subscriber1UID,
		Subscription: sub,
	})

	d, err := NewDispatcher(ctx, NatsDispatcherArgs{
		JetStream:           js,
		SubjectFunc:         utils.PublishSubjectName,
		ConsumerNameFunc:    utils.ConsumerName,
		ConsumerSubjectFunc: utils.ConsumerSubjectName,
		PodName:             "test",
		ContainerName:       "test",
	})
	require.NoError(t, err)

	reconciler := &Reconciler{
		skipOrphanedSubscriptions: false,
		msgingClient:              messagingv1client.Get(ctx),
		clientSet:                 client.Get(ctx),
		js:                        js,
		dispatcher:                d,
		streamNameFunc:            utils.StreamName,
		consumerNameFunc:          utils.ConsumerName,
	}
	_ = reconciler.reconcileStream(ctx, nc)

	err = d.ReconcileConsumers(ctx, *config, true)
	if err != nil {
		t.Fatal(err)
	}

	configNew := createChannelConfig(nc, Subscription{
		UID: subscriber1UID,
	}, Subscription{
		UID: subscriber2UID,
	})

	err = d.ReconcileConsumers(ctx, *configNew, true)
	if err != nil {
		t.Fatal(err)
	}
}

func createChannelConfig(nc *v1alpha1.NatsJetStreamChannel, subs ...Subscription) *ChannelConfig {
	if subs == nil {
		subs = []Subscription{}
	}
	return &ChannelConfig{
		ChannelReference: channel.ChannelReference{
			Namespace: nc.Namespace,
			Name:      nc.Name,
		},
		StreamName:             utils.StreamName(nc),
		HostName:               "a.b.c.d",
		ConsumerConfigTemplate: nc.Spec.ConsumerConfigTemplate,
		Subscriptions:          subs,
	}
}

func TestConsumerDeliverySettingsFollowJetStream(t *testing.T) {
	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	conn, js := dispatchertesting.JsClient(t, s)
	defer conn.Close()
	ctx := logging.WithLogger(context.Background(), logtesting.TestLogger(t))
	for _, kind := range []v1alpha1.ConsumerType{v1alpha1.PushConsumerType, v1alpha1.PullConsumerType} {
		t.Run(string(kind), func(t *testing.T) {
			stream := "test" + string(kind)
			_, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{stream}, Storage: nats.MemoryStorage})
			require.NoError(t, err)

			config := ChannelConfig{StreamName: stream, ConsumerConfigTemplate: &v1alpha1.ConsumerConfigTemplate{ConsumerType: kind}}
			sub := Subscription{UID: "worker", Subscription: fanout.Subscription{RetryConfig: &kncloudevents.RetryConfig{RequestTimeout: 6 * time.Second}}}
			initial := buildConsumerConfig(ctx, &config, "worker", "deliver", sub.RetryConfig)
			info, err := js.AddConsumer(stream, initial)
			require.NoError(t, err)
			sub.ackWait = info.Config.AckWait
			var consumer Consumer
			var snapshot func() Subscription
			if kind == v1alpha1.PushConsumerType {
				c := &PushConsumer{sub: sub}
				consumer = c
				snapshot = func() Subscription { return c.sub }
			} else {
				c := &PullConsumer{sub: sub}
				consumer, snapshot = c, func() Subscription { return c.sub }
			}
			d := &Dispatcher{js: js, consumerSubjectFunc: func(string, string, string) string { return "deliver" }, consumerNameFunc: func(id string) string { return id }, consumers: map[types.UID]Consumer{sub.UID: consumer}}
			next := sub
			next.RetryConfig = &kncloudevents.RetryConfig{RequestTimeout: time.Second, RetryMax: 3}

			invalid := config
			invalid.ConsumerConfigTemplate = &v1alpha1.ConsumerConfigTemplate{FilterSubject: "bad..subject"}
			bound, err := d.getOrEnsureConsumer(ctx, invalid, next, true)
			require.Error(t, err)
			require.Equal(t, info.Config, bound.Config)

			existing, err := d.getOrEnsureConsumer(ctx, config, next, false)
			require.ErrorIs(t, err, errConsumerPending)
			require.Equal(t, info.Config, existing.Config)
			require.ErrorIs(t, d.updateSubscription(ctx, config, next, false), errConsumerPending)
			require.Less(t, snapshot().ackWait, sub.ackWait)
			// This follower must not terminate a retry at the old limit
			// if the leader increases MaxDeliver before the next refresh.
			require.Equal(t, next.RetryConfig.RetryMax, snapshot().RetryConfig.RetryMax)

			// A routing update may add a sink before another successful
			// ConsumerInfo call. The original durable still has one attempt.
			withSink := next
			withSink.ackWait = 0
			withSink.DeadLetter = &withSink.Subscriber
			consumer.UpdateSubscription(&config, withSink)
			require.Equal(t, info.Config.MaxDeliver-1, snapshot().RetryConfig.RetryMax)
			require.NoError(t, d.updateSubscription(ctx, config, next, true))
			info, err = js.ConsumerInfo(stream, "worker")
			require.NoError(t, err)
			require.Less(t, info.Config.AckWait, sub.ackWait)
			require.Equal(t, info.Config.AckWait, snapshot().ackWait)
			require.Equal(t, next.RetryConfig, snapshot().RetryConfig)

			// The leader may lower the server limit between the follower's
			// last read and a second update that raises retries and adds a sink.
			require.ErrorIs(t, d.updateSubscription(ctx, config, sub, false), errConsumerPending)
			_, err = d.getOrEnsureConsumer(ctx, config, sub, true)
			require.NoError(t, err)
			consumer.UpdateSubscription(&config, withSink)
			require.Equal(t, sub.RetryConfig.RetryMax, snapshot().RetryConfig.RetryMax)

			_, err = d.getOrEnsureConsumer(ctx, config, next, true)
			require.NoError(t, err)
			require.NoError(t, d.updateSubscription(ctx, config, next, false))
			require.Equal(t, info.Config.AckWait, snapshot().ackWait)
			require.NoError(t, js.DeleteConsumer(stream, "worker"))
			sub.Name = "rerouted"
			require.NoError(t, d.updateSubscription(ctx, config, sub, true))
			require.Equal(t, "rerouted", snapshot().Name)
			info, err = js.ConsumerInfo(stream, "worker")
			require.NoError(t, err)
			require.Equal(t, sub.ackWait, info.Config.AckWait)
			require.Equal(t, info.Config.AckWait, snapshot().ackWait)
		})
	}
}

func TestShorterAckWaitDoesNotExpirePendingDelivery(t *testing.T) {
	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	conn, js := dispatchertesting.JsClient(t, s)
	defer conn.Close()
	ctx := logging.WithLogger(context.Background(), logtesting.TestLogger(t))
	_, err := js.AddStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"orders"}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	d := &Dispatcher{js: js, consumerNameFunc: func(id string) string { return id }, consumerSubjectFunc: func(string, string, string) string { return "" }}
	cfg := ChannelConfig{StreamName: "ORDERS", ConsumerConfigTemplate: &v1alpha1.ConsumerConfigTemplate{ConsumerType: v1alpha1.PullConsumerType}}
	sub := Subscription{UID: "worker", Subscription: fanout.Subscription{RetryConfig: &kncloudevents.RetryConfig{RequestTimeout: 6 * time.Second}}}
	before, err := d.getOrEnsureConsumer(ctx, cfg, sub, true)
	require.NoError(t, err)
	pull, err := js.PullSubscribe("orders", "worker", nats.Bind("ORDERS", "worker"))
	require.NoError(t, err)
	_, err = js.Publish("orders", []byte("event"))
	require.NoError(t, err)
	msgs, err := pull.Fetch(1, nats.MaxWait(time.Second))
	require.NoError(t, err)
	sub.RetryConfig = &kncloudevents.RetryConfig{RequestTimeout: time.Second}
	_, err = d.getOrEnsureConsumer(ctx, cfg, sub, true)
	require.ErrorIs(t, err, errConsumerPending)
	current, err := pull.ConsumerInfo()
	require.NoError(t, err)
	require.Equal(t, before.Config.AckWait, current.Config.AckWait)
	require.NoError(t, msgs[0].AckSync())
	after, err := d.getOrEnsureConsumer(ctx, cfg, sub, true)
	require.NoError(t, err)
	require.Less(t, after.Config.AckWait, before.Config.AckWait)
}
