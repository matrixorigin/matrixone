// Copyright 2022 Matrix Origin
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

package lockservice

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
)

// RecoveryStamp records which allocator retirement preceded txn creation.
// It is never inferred from a lock acquired later by that transaction.
type RecoveryStamp struct {
	AllocatorID string
	Epoch       uint64
}

type RecoveryStampProvider interface {
	TxnRecoveryStamp(ctx, closeCtx context.Context) RecoveryStamp
}

// Valid holds the allocator and admission locks while checking the stamp.
// A fresh transaction does not clear the fence for delayed commits.
func (l *lockTableAllocator) validAfterRetirement(sid string, binds []pb.LockTable, epoch uint64, stamp RecoveryStamp) bool {
	if stamp.Epoch != epoch || stamp.AllocatorID == "" || stamp.AllocatorID != l.allocatorID {
		return false
	}
	if len(binds) == 0 {
		return true
	}
	source := l.mu.services[sid]
	if source == nil || source.sourceEpoch <= epoch {
		return false
	}
	for _, b := range binds {
		if b.AllocatorID != stamp.AllocatorID || (b.ServiceID != sid && b.SourceEpoch != source.sourceEpoch) {
			return false
		}
	}
	return true
}

type retirementSample struct {
	RecoveryStamp
	sent          time.Time
	watermark     uint64
	bindWatermark uint64
}

const renewalRetryDelay = 250 * time.Millisecond

type sourceRejoin struct {
	latest     atomic.Pointer[retirementSample]
	forceRenew atomic.Bool

	// Only the slow path and heartbeat publication take mu. The leader owns
	// the RPC; a newer observation can cancel it and wake all its followers.
	mu      sync.Mutex
	pending <-chan struct{}
	cancel  context.CancelFunc
	retryAt time.Time
}

func (r *sourceRejoin) publish(sample *retirementSample) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.latest.Store(sample)
	r.forceRenew.Store(false)
	r.retryAt = time.Time{}
	if r.cancel != nil {
		r.cancel()
	}
}

func (r *sourceRejoin) invalidate() {
	r.mu.Lock()
	defer r.mu.Unlock()
	last := r.latest.Load()
	if last == nil {
		last = &retirementSample{}
	}
	r.latest.Store(&retirementSample{
		RecoveryStamp: last.RecoveryStamp,
		watermark:     last.watermark,
		bindWatermark: last.bindWatermark,
		sent:          time.Now(),
	})
	r.forceRenew.Store(true)
	r.retryAt = time.Time{}
	if r.cancel != nil {
		r.cancel()
	}
}

// A paused process can accept SQL before the keeper runs again. Share a
// renewal probe on a long gap. Only accepted allocator observations can
// advance the stamp; failures never extend the sample's freshness.
func (s *service) TxnRecoveryStamp(ctx, closeCtx context.Context) RecoveryStamp {
	r := &s.rejoin
	last := r.latest.Load()
	if last == nil || (!r.forceRenew.Load() && time.Since(last.sent) < s.cfg.KeepBindTimeout.Duration) {
		return last.stamp()
	}
	r.mu.Lock()
	if current := r.latest.Load(); current != last || time.Now().Before(r.retryAt) {
		r.mu.Unlock()
		if r.forceRenew.Load() {
			return RecoveryStamp{}
		}
		return current.stamp()
	}
	ctx, cancel := contextWithServiceClose(ctx, closeCtx)
	defer cancel()
	ctx, stop := contextWithServiceClose(ctx, s.lifecycle.ctx)
	defer stop()
	if pending := r.pending; pending != nil {
		r.mu.Unlock()
		select {
		case <-pending:
			if r.forceRenew.Load() {
				return RecoveryStamp{}
			}
			return r.latest.Load().stamp()
		case <-ctx.Done():
			return RecoveryStamp{}
		}
	}
	probe, finish := context.WithTimeout(ctx, defaultRPCTimeout)
	r.pending, r.cancel = probe.Done(), finish
	r.mu.Unlock()

	s.renewRegistration(probe)

	r.mu.Lock()
	current := r.latest.Load()
	if current == last && ctx.Err() == nil {
		r.retryAt = time.Now().Add(renewalRetryDelay)
	}
	r.pending, r.cancel = nil, nil
	r.mu.Unlock()
	finish()
	if r.forceRenew.Load() {
		return RecoveryStamp{}
	}
	return current.stamp()
}

func (s *service) renewRegistration(ctx context.Context) {
	req := acquireRequest()
	defer releaseRequest(req)
	req.Method = pb.Method_KeepLockTableBind
	req.KeepLockTableBind = pb.KeepLockTableBindRequest{ServiceID: s.serviceID, RenewOnly: true}
	before := s.allocatorStateSnapshot()
	sent := time.Now()
	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return
	}
	defer releaseResponse(resp)
	if ctx.Err() != nil {
		return
	}
	r := resp.KeepLockTableBind
	if _, accepted := s.observeAllocatorStateWithHoldersFromSnapshot(
		"rejoin", allocatorState{id: r.AllocatorID, version: r.AllocatorVersion}, before, true, s.tableGroups,
	); accepted {
		s.observeRetirement(sent, r)
	}
}

func (sample *retirementSample) stamp() RecoveryStamp {
	if sample == nil || sample.Epoch == 0 {
		return RecoveryStamp{}
	}
	return sample.RecoveryStamp
}

func (s *service) observeRetirement(sent time.Time, r pb.KeepLockTableBindResponse) {
	if r.AllocatorID == "" {
		return
	}
	s.allocatorVersionMu.Lock()
	defer s.allocatorVersionMu.Unlock()
	if id := s.allocatorStateSnapshot().id; id != "" && id != r.AllocatorID {
		return
	}
	last := s.rejoin.latest.Load()
	if last != nil && sent.Before(last.sent) {
		return
	}
	sample := &retirementSample{
		RecoveryStamp: RecoveryStamp{AllocatorID: r.AllocatorID, Epoch: r.RetiredEpoch},
		sent:          sent,
	}
	if last != nil && last.AllocatorID == r.AllocatorID {
		sample.watermark = last.watermark
		sample.bindWatermark = last.bindWatermark
		if r.RetiredEpoch != 0 && r.RetiredEpoch < last.watermark {
			return
		}
	}
	// A failed probe can fence this source before its owner binds retire
	// at the very same epoch. Apply each retirement exactly once.
	sourceAdvanced := r.RetiredEpoch > sample.watermark
	ownerAdvanced := r.BindRetired && r.BindRetiredEpoch > sample.bindWatermark
	if sourceAdvanced || ownerAdvanced {
		if sourceAdvanced {
			sample.watermark = r.RetiredEpoch
		}
		if ownerAdvanced {
			sample.bindWatermark = r.BindRetiredEpoch
		}
		s.bindChangeMu.Lock()
		defer s.bindChangeMu.Unlock()
		type tableKey struct {
			group uint32
			table uint64
		}
		cachedEpochs := make(map[tableKey]uint64)
		s.tableGroups.iter(func(id uint64, table lockTable) bool {
			bind := table.getBind()
			cachedEpochs[tableKey{bind.Group, id}] = cachedSourceEpoch(table)
			return true
		})
		s.removeLockTablesWithFence(s.tableGroups, func(bind pb.LockTable) bool {
			// The local owner table stores locks for transactions from all CNs.
			// A source registration renewal must invalidate this CN's remote
			// routes while preserving lock state it still owns.
			epoch, ok := cachedEpochs[tableKey{bind.Group, bind.Table}]
			if !ok || bind.AllocatorID != r.AllocatorID {
				return false
			}
			if bind.ServiceID == s.serviceID {
				return ownerAdvanced && epoch <= sample.bindWatermark
			}
			return sourceAdvanced && epoch <= sample.watermark
		}, allocatorState{id: r.AllocatorID, version: r.AllocatorVersion})
	}
	s.rejoin.publish(sample)
}

func cachedSourceEpoch(t lockTable) uint64 {
	if p, ok := t.(*localLockTableProxy); ok {
		t = p.remote
	}
	switch v := t.(type) {
	case *remoteLockTable:
		return v.sourceEpoch
	case *localLockTable:
		return v.sourceEpoch
	}
	return 0
}

func (s *service) retiredBind(b pb.LockTable) bool {
	sample := s.rejoin.latest.Load()
	return sample != nil && sample.AllocatorID == b.AllocatorID && sample.watermark != 0 && (b.SourceEpoch == 0 || b.SourceEpoch <= sample.watermark)
}
