// Copyright 2021 - 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/logutil"
)

var (
	eventTunnelTransferSkippedNotStarted = logutil.Event{Name: "proxy.tunnel.transfer-skipped-not-started", Message: "tunnel has not started, skip transfer"}
	eventTunnelTransferSkippedInProgress = logutil.Event{Name: "proxy.tunnel.transfer-skipped-in-progress", Message: "tunnel is already in transfer, skip transfer"}
	eventProxyRebalanceQueueFull         = logutil.Event{Name: "proxy.rebalance.queue-full", Message: "rebalance queue is full"}
)

type tunnelDeliver struct {
	logger *log.MOLogger
	queue  chan<- *tunnel
}

// newTunnelDeliver creates a new tunnel deliver.
func newTunnelDeliver(queue chan<- *tunnel, logger *log.MOLogger) *tunnelDeliver {
	return &tunnelDeliver{
		logger: logger,
		queue:  queue,
	}
}

// deliver reserves the tunnel for the worker. validate, when set, checks
// that the selected backend is still current while the reservation lock is held.
func (d *tunnelDeliver) deliver(t *tunnel, typ transferType, validate func() bool) {
	if t == nil {
		return
	}
	if !t.mu.TryLock() {
		if typ == transferByScaling {
			// Discovery may remove the draining CN before the next pass.
			t.setTransferIntentForType(true, transferByScaling)
		}
		return
	}
	defer t.mu.Unlock()
	if t.mu.closed || t.migrationDeferred(time.Now()) {
		return
	}
	if !t.mu.started {
		d.logger.DebugEvent(eventTunnelTransferSkippedNotStarted)
		return
	}
	if t.mu.inTransfer {
		d.logger.DebugEventLazy(eventTunnelTransferSkippedInProgress, func() []zap.Field {
			return []zap.Field{zap.Uint32("connection-id", t.cc.ConnID())}
		})
		return
	}
	if validate != nil && !validate() {
		return
	}

	t.setTransferType(typ)
	t.mu.inTransfer = true
	select {
	case d.queue <- t:
	default:
		t.mu.inTransfer = false
		t.setTransferType(transferByRebalance)
		if typ == transferByScaling {
			t.setTransferIntentForType(true, transferByScaling)
		}
		d.logger.WarnEventLazy(eventProxyRebalanceQueueFull, func() []zap.Field {
			return []zap.Field{zap.Uint32("connection-id", t.cc.ConnID()), zap.Int("queue-capacity", cap(d.queue))}
		})
	}
}
