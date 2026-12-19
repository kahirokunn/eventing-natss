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
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"knative.dev/eventing-natss/pkg/apis/messaging/v1alpha1"
	dispatchertesting "knative.dev/eventing-natss/pkg/channel/jetstream/dispatcher/testing"
	"knative.dev/eventing/pkg/channel/fanout"
	"knative.dev/eventing/pkg/eventingtls"
	"knative.dev/eventing/pkg/kncloudevents"
	"knative.dev/pkg/apis"
	duckv1 "knative.dev/pkg/apis/duck/v1"
	"knative.dev/pkg/logging"
)

func TestPullReplyCanReachDeadLetterSinkAfterAckWait(t *testing.T) {
	s := dispatchertesting.RunBasicJetstreamServer()
	defer dispatchertesting.ShutdownJSServerAndRemoveStorage(t, s)
	conn, js := dispatchertesting.JsClient(t, s)
	defer conn.Close()
	_, err := js.AddStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"orders"}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	const window = 700 * time.Millisecond
	pull, err := js.PullSubscribe("orders", "worker", nats.AckExplicit(), nats.AckWait(window))
	require.NoError(t, err)
	_, err = js.Publish("orders", []byte(`{"specversion":"1.0","id":"original","type":"order","source":"test"}`))
	require.NoError(t, err)
	var subscriberCalls, replyCalls, sinkCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subscriber":
			subscriberCalls.Add(1)
			w.Header().Set("Content-Type", "application/cloudevents+json")
			_, _ = w.Write([]byte(`{"specversion":"1.0","id":"reply","type":"result","source":"test"}`))
		case "/reply":
			replyCalls.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		case "/sink":
			sinkCalls.Add(1)
			if r.Header.Get("Ce-Id") != "original" || r.Header.Get("Ce-Knativeerrorcode") != "500" {
				t.Error("missing original event or reply failure code")
			}
			w.WriteHeader(http.StatusAccepted)
		}
	}))
	defer server.Close()
	address := func(path string) *duckv1.Addressable {
		u, err := apis.ParseURL(server.URL + path)
		require.NoError(t, err)
		return &duckv1.Addressable{URL: u}
	}

	sub := Subscription{UID: "worker", Subscription: fanout.Subscription{
		Subscriber: *address("/subscriber"), Reply: address("/reply"), DeadLetter: address("/sink")}}
	parent, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	ctx := logging.WithLogger(parent, zap.NewNop().Sugar())
	c, err := NewPullConsumer(ctx, pull, sub, kncloudevents.NewDispatcher(eventingtls.ClientConfig{}, nil),
		&ChannelConfig{ConsumerConfigTemplate: &v1alpha1.ConsumerConfigTemplate{}})
	require.NoError(t, err)
	messages, err := pull.Fetch(1, nats.MaxWait(time.Second))
	require.NoError(t, err)
	require.NoError(t, c.handleMessage(ctx, messages[0]))
	require.EqualValues(t, 1, subscriberCalls.Load())
	require.EqualValues(t, 1, replyCalls.Load())
	require.EqualValues(t, 1, sinkCalls.Load())
	info, err := pull.ConsumerInfo()
	require.NoError(t, err)
	require.EqualValues(t, 1, info.AckFloor.Stream)
}
