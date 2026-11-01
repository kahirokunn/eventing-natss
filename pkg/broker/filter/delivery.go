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
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"

	brokerutils "knative.dev/eventing-natss/pkg/broker/utils"
)

// Even when a timeout change shortens AckWait, the Trigger controller
// always includes at least AckWaitMargin in the new window.
const progressInterval = brokerutils.AckWaitMargin / 2

// pendingDelivery keeps the message alive until processing ends. Progress must
// stop before settlement: sending it after a delayed NAK would reset that delay.
type pendingDelivery struct {
	msg    *nats.Msg
	logger *zap.SugaredLogger
	stop   chan struct{}
	done   chan struct{}
	once   sync.Once
}

func newPendingDelivery(msg *nats.Msg, logger *zap.SugaredLogger, interval time.Duration) *pendingDelivery {
	d := &pendingDelivery{msg: msg, logger: logger, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(d.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-d.stop:
				return
			case <-ticker.C:
				// A write may have blocked across both a tick and cancellation.
				select {
				case <-d.stop:
					return
				default:
					d.extendAckWait()
				}
			}
		}
	}()
	return d
}

func (d *pendingDelivery) extendAckWait() {
	if err := d.msg.InProgress(); err != nil {
		d.logger.Warnw("failed to extend AckWait while processing message", zap.Error(err))
	}
}

// A canceled dispatch leaves the message pending. It need not hold a
// dispatch slot while a progress write finishes on a stalled connection.
func (d *pendingDelivery) cancelProgress() {
	d.once.Do(func() { close(d.stop) })
}

// Settlement must wait for the last progress write so it cannot race a NAK.
func (d *pendingDelivery) stopProgress() {
	d.cancelProgress()
	<-d.done
}

func (d *pendingDelivery) Ack(opts ...nats.AckOpt) error {
	d.stopProgress()
	return d.msg.Ack(opts...)
}

func (d *pendingDelivery) NakWithDelay(delay time.Duration, opts ...nats.AckOpt) error {
	d.stopProgress()
	return d.msg.NakWithDelay(delay, opts...)
}

func (d *pendingDelivery) Term(opts ...nats.AckOpt) error {
	d.stopProgress()
	return d.msg.Term(opts...)
}
