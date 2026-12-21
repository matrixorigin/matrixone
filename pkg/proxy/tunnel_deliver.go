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

// A request identifies the source seen by its producer. Rebalance requests
// also carry the registration sequence to distinguish reconnections to it.
type transferRequest struct {
	move     *loadMove
	tunnel   *tunnel
	source   string
	sequence uint64
	typ      transferType
}

var (
	eventTunnelTransferSkippedNotStarted = logutil.Event{Name: "proxy.tunnel.transfer-skipped-not-started", Message: "tunnel has not started, skip transfer"}
	eventTunnelTransferSkippedInProgress = logutil.Event{Name: "proxy.tunnel.transfer-skipped-in-progress", Message: "tunnel is already in transfer, skip transfer"}
	eventProxyRebalanceQueueFull         = logutil.Event{Name: "proxy.rebalance.queue-full", Message: "rebalance queue is full"}
)

type tunnelDeliver struct {
	logger      *log.MOLogger
	queue       chan<- transferRequest
	connManager *connManager
}

func newTunnelDeliver(queue chan<- transferRequest, logger *log.MOLogger, cm *connManager) *tunnelDeliver {
	return &tunnelDeliver{logger: logger, queue: queue, connManager: cm}
}

// deliver validates the source and claims the transfer under one tunnel lock.
// A busy tunnel can be reconsidered without waiting on its data path.
func (d *tunnelDeliver) deliver(request transferRequest) bool {
	t := request.tunnel
	if t == nil || !t.mu.TryLock() {
		return false
	}
	defer t.mu.Unlock()
	if t.mu.closed || t.migrationDeferred(time.Now()) {
		return false
	}
	if !t.mu.started {
		d.logger.DebugEvent(eventTunnelTransferSkippedNotStarted)
		return false
	}
	if t.mu.inTransfer {
		d.logger.DebugEventLazy(eventTunnelTransferSkippedInProgress, func() []zap.Field {
			return []zap.Field{zap.Uint32("connection-id", t.cc.ConnID())}
		})
		return false
	}
	if t.mu.sc == nil {
		return false
	}
	source := t.mu.sc.GetCNServer()
	if source == nil || source.uuid != request.source {
		return false
	}
	// A re-registration on the same CN also invalidates a rebalance selection.
	// This lock order matches replacement closing its old backend.
	if request.typ != transferByScaling &&
		!d.connManager.hasRegistration(source.hash, source.uuid, t, request.sequence) {
		return false
	}

	if plan := request.move; plan != nil {
		if t.hasTransferIntent() || time.Now().Before(t.nextMove) {
			return false
		}
		if plan.active {
			t.activeMove.Store(plan)
			t.nextMove = plan.cooldown
			return true
		}
	}
	t.activeMove.Store(nil)
	t.mu.inTransfer = true
	select {
	case d.queue <- request:
		if request.move != nil {
			t.nextMove = request.move.cooldown
		}
		return true
	default:
		t.mu.inTransfer = false
		d.logger.WarnEventLazy(eventProxyRebalanceQueueFull, func() []zap.Field {
			return []zap.Field{zap.Uint32("connection-id", t.cc.ConnID()), zap.Int("queue-capacity", cap(d.queue))}
		})
	}
	return false
}
