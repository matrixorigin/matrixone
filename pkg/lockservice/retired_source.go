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
	"bytes"
	"context"
	"sync"
	"time"

	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"golang.org/x/time/rate"
)

type recoveryKey struct {
	holder     *activeTxn
	generation uint64
	table      lockTableBindKey
}

type recoveryTarget struct {
	source, txn string
	holder      *activeTxn
	generation  uint64
	bind        pb.LockTable
}

func (r recoveryTarget) key() recoveryKey {
	return recoveryKey{r.holder, r.generation, lockTableBindKey{r.bind.Group, r.bind.Table}}
}

func sameRecoveryBind(a, b pb.LockTable) bool {
	return a.Valid && b.Valid && a.AllocatorID != "" && a.Equal(b) && a.AllocatorID == b.AllocatorID
}

func (r *recoveryTarget) matchesLocked(t *activeTxn) bool {
	// Generations belong to individual pooled objects. A replacement
	// holder for the same ID can have the same generation on another object.
	if t != r.holder || t.generation.Load() != r.generation || t.remoteService != r.source ||
		!bytes.Equal(t.txnID, []byte(r.txn)) || t.hasPendingRemoteWork() {
		return false
	}
	h := t.lockHolders[r.bind.Group]
	return h != nil && r.bind.SourceEpoch != 0 &&
		h.tableBindIntents[r.bind.Table].bind.SourceEpoch == r.bind.SourceEpoch &&
		sameRecoveryBind(r.bind, h.tableBinds[r.bind.Table])
}

// A waiter scan produces bursts. Rate-limit dispatch, not admission, so
// unused time between scans can drain different holders from the same CN.
const maxPendingRecoveries = 256

type recoveryGate struct {
	mu      sync.Mutex
	limiter *rate.Limiter
	workers int
	queue   chan recoveryTarget
	pending map[recoveryKey]struct{}
}

func (s *service) enqueueRecovery(r recoveryTarget) {
	g := &s.recovery
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.pending[r.key()]; ok || len(g.pending) >= maxPendingRecoveries {
		return
	}
	if g.queue == nil {
		g.queue = make(chan recoveryTarget, maxPendingRecoveries)
		g.pending = make(map[recoveryKey]struct{})
		g.limiter = rate.NewLimiter(64, 2)
	}
	if g.workers < 2 {
		if err := s.stopper.RunTask(s.drainRecoveries); err != nil {
			return
		}
		g.workers++
	}
	g.pending[r.key()] = struct{}{}
	g.queue <- r
}

func (s *service) drainRecoveries(ctx context.Context) {
	g := &s.recovery
	for {
		g.mu.Lock()
		if ctx.Err() != nil {
			clear(g.pending)
			g.queue = nil
		}
		// Serialize empty-to-idle with enqueue so no work is stranded.
		if len(g.queue) == 0 {
			g.workers--
			g.mu.Unlock()
			return
		}
		r := <-g.queue
		limiter := g.limiter
		g.mu.Unlock()
		// A resumed source can invalidate a whole backlog. Discard those
		// entries without charging the next source for their tokens. A live
		// candidate can still change while waiting, so recheck at dispatch.
		if s.recoveryCurrent(r) && limiter.Wait(ctx) == nil && s.recoveryCurrent(r) {
			s.recoverRetiredSource(ctx, r)
		}
		g.mu.Lock()
		delete(g.pending, r.key())
		g.mu.Unlock()
	}
}

func (s *service) recoveryCurrent(r recoveryTarget) bool {
	h := s.activeTxnHolder
	if h.hasRemoteLockBind(r.source, r.bind, 2*s.cfg.KeepBindTimeout.Duration) {
		return false
	}
	t := h.peekTxn([]byte(r.txn)).txn
	if t == nil || !t.TryLock() {
		return false
	}
	defer t.Unlock()
	return r.matchesLocked(t)
}

func (s *service) tryRetiredSource(w pb.WaitTxn, b pb.LockTable) {
	if !b.Valid || b.ServiceID != s.serviceID || b.AllocatorID == "" || w.CreatedOn == s.serviceID {
		return
	}
	h := s.activeTxnHolder
	if h.hasRemoteLockBind(w.CreatedOn, b, 2*s.cfg.KeepBindTimeout.Duration) {
		return
	}
	entry := h.peekTxn(w.TxnID)
	if entry.txn == nil || entry.remoteService != w.CreatedOn {
		return
	}
	t := entry.txn
	if !t.TryLock() {
		return
	}
	if held := t.lockHolders[b.Group]; held != nil {
		b.SourceEpoch = held.tableBindIntents[b.Table].bind.SourceEpoch
	}
	target := recoveryTarget{w.CreatedOn, string(w.TxnID), t, entry.generation, b}
	match := target.matchesLocked(t)
	t.Unlock()
	if match {
		s.enqueueRecovery(target)
	}
}

func (s *service) recoverRetiredSource(parent context.Context, r recoveryTarget) {
	ctx, cancel := context.WithTimeout(parent, 500*time.Millisecond)
	defer cancel()
	req := acquireRequest()
	defer releaseRequest(req)
	req.Method = pb.Method_CheckOrphan
	req.CheckOrphan = pb.CheckOrphanRequest{ServiceID: r.source, Txn: []byte(r.txn), RecoveryBind: &r.bind}
	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return
	}
	defer releaseResponse(resp)
	result := resp.CheckOrphan
	if ctx.Err() != nil || !r.authorized(result) ||
		s.activeTxnHolder.hasRemoteLockBind(r.source, r.bind, 2*s.cfg.KeepBindTimeout.Duration) {
		return
	}
	_ = s.releaseRemoteTable(ctx, r.bind, pb.UnlockRequest{
		TxnID: req.CheckOrphan.Txn, CommitTS: *result.FenceTS,
	}, &r)
}

func (r *recoveryTarget) authorized(result pb.CheckOrphanResponse) bool {
	echo := result.Recovered
	return result.Orphan && echo != nil && echo.ServiceID == r.source &&
		bytes.Equal(echo.Txn, []byte(r.txn)) && echo.RecoveryBind != nil &&
		r.bind.SourceEpoch != 0 && r.bind.SourceEpoch == echo.RecoveryBind.SourceEpoch &&
		sameRecoveryBind(*echo.RecoveryBind, r.bind) &&
		result.FenceTS != nil && !result.FenceTS.IsEmpty()
}

// The missing source registration is already a fence. Valid requires its
// exact epoch, which cannot be recreated by Resume or re-registration.
// Only an already admitted commit can still be running.
func (l *lockTableAllocator) fenceRetiredSource(ctx context.Context, req pb.CheckOrphanRequest) pb.CheckOrphanResponse {
	var denied pb.CheckOrphanResponse
	b := req.RecoveryBind
	version, id := parseServiceID(req.ServiceID)
	if b == nil || b.SourceEpoch == 0 || b.AllocatorID != l.allocatorID || b.ServiceID == req.ServiceID || version <= 0 || id == "" || len(req.ServiceID) > 128 || len(req.Txn) == 0 || len(req.Txn) > 64 {
		return denied
	}
	// Same lock order as Valid. No network operation under these locks.
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.mu.services[req.ServiceID] != nil || !sameRecoveryBind(l.mu.lockTables[b.Group][b.Table], *b) {
		return denied
	}
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()
	l.inactiveMu.RLock()
	defer l.inactiveMu.RUnlock()
	retired := l.retiredEpoch[req.ServiceID].epoch
	// Expiring the tombstone cannot make this registration usable again.
	// Under l.mu the source is absent, Valid rejects every nonzero epoch
	// for it, and registerService can issue only a strictly newer epoch.
	// Keep the admission check below even after tombstone collection.
	if retired == 0 {
		retired = l.mu.lastSourceEpoch
	}
	if b.SourceEpoch > retired || ctx.Err() != nil {
		return denied
	}
	if v, ok := l.ctl.Load(req.ServiceID); ok {
		if v.(*commitCtl).hasRetiredCommit(retired, b) {
			return denied
		}
	}
	ts := l.newFenceTS()
	if ts.IsEmpty() {
		return denied
	}
	return pb.CheckOrphanResponse{Orphan: true, Recovered: &req, FenceTS: &ts}
}
