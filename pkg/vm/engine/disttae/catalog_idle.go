// Copyright 2026 Matrix Origin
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

package disttae

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"go.uber.org/zap"
)

const (
	idleMaxIntents           = 64
	idleMaxWorkers           = 2
	idleAttemptBytes         = 32 << 20
	idleTotalBytes           = 48 << 20
	idleEntryOverhead        = 64 // slice header and amortized queue backing storage
	idleRebuildSlowThreshold = 2 * time.Minute
)

var errIdleDCAFull = moerr.NewInternalErrorNoCtx("tenant catalog rebuild exceeded its DCA budget")
var errIdleAccountGone = moerr.NewInternalErrorNoCtx("tenant catalog rebuild: account ID no longer exists")

type catalogUsage struct {
	holders int
	last    atomic.Int64 // monotonic duration since policy creation, plus one
}

type catalogIdleAttempt struct {
	seq    uint64
	cache  *cache.CatalogCache
	ctx    context.Context
	cancel context.CancelCauseFunc
	queue  [][]byte
	bytes  int // includes detached batches until applied or discarded
}

type catalogIdleIntent struct {
	done        chan struct{}
	err         error
	historyOnly bool
	subSeq      uint64              // one outstanding TN request per stream
	subErr      error               // rejection of the last subscription on this stream
	minCut      timestamp.Timestamp // delivered history must be included in the local cut
}

// frame serializes only catalog dispatch and short handoffs. All remaining
// state except the immutable settings and last-use atomics belongs to lazy.mu.
// Never perform SQL, wait for workers, or acquire a tree lock under lazy.mu.
type catalogIdlePolicy struct {
	frame            sync.Mutex
	to               timestamp.Timestamp
	frontierWait     chan struct{} // allocated only when the new stream has not reached its activation cut
	start            time.Time
	ttl              time.Duration
	evict            bool
	retain           map[uint32]bool
	usage            map[uint32]*catalogUsage
	cache            *cache.CatalogCache
	intents          map[uint32]*catalogIdleIntent
	applied          func() timestamp.Timestamp
	filteredAccounts atomic.Int32 // current-stream accounts whose cache updates must be intercepted
	attempts         map[uint32]*catalogIdleAttempt
	bytes            int
	changed          chan struct{}
	workers, cleaner chan struct{}
	report           CatalogIdleReport
}

type CatalogIdleReport struct {
	Mode            string    `json:"mode"`
	TTL             string    `json:"ttl"`
	ScanTime        time.Time `json:"scan_time"`
	Candidates      int       `json:"candidates"`
	EstimatedBytes  int64     `json:"estimated_catalog_bytes"`
	Evictions       uint64    `json:"evictions"`
	Rebuilds        uint64    `json:"rebuilds"`
	Retries         uint64    `json:"retries"`
	RecoveryIntents int       `json:"recovery_intents"`
	DCABytes        int       `json:"dca_bytes"`
}

func newCatalogIdlePolicy(mode string, ttl time.Duration, retained []uint32) *catalogIdlePolicy {
	p := &catalogIdlePolicy{
		start: time.Now(), ttl: ttl, evict: mode == "evict", report: CatalogIdleReport{Mode: mode, TTL: ttl.String()},
		retain: map[uint32]bool{0: true}, usage: make(map[uint32]*catalogUsage),
		intents: make(map[uint32]*catalogIdleIntent), attempts: make(map[uint32]*catalogIdleAttempt),
		changed: make(chan struct{}), workers: make(chan struct{}, idleMaxWorkers), cleaner: make(chan struct{}, 1),
	}
	for _, id := range retained {
		p.retain[id] = true
	}
	return p
}

func (p *catalogIdlePolicy) notifyLocked() { close(p.changed); p.changed = make(chan struct{}) }

// Called with frame held; ordinary frames allocate nothing.
func (p *catalogIdlePolicy) finishFrameLocked(to timestamp.Timestamp) {
	p.to = to
	if p.frontierWait != nil {
		close(p.frontierWait)
		p.frontierWait = nil
	}
}
func (p *catalogIdlePolicy) usageLocked(id uint32) *catalogUsage {
	u := p.usage[id]
	if u == nil {
		u = &catalogUsage{}
		p.usage[id] = u
	}
	return u
}
func (p *catalogIdlePolicy) now() int64 { return time.Since(p.start).Nanoseconds() + 1 }
func (u *catalogUsage) touch(now int64) {
	for old := u.last.Load(); now > old; old = u.last.Load() {
		if u.last.CompareAndSwap(old, now) {
			return
		}
	}
}
func (s *lazyCatalogCNState) idleReadyLocked(id uint32) {
	if p := s.idle; p != nil && !p.retain[id] {
		p.usageLocked(id).last.CompareAndSwap(0, p.now())
	}
}

type catalogIdleView struct {
	s  *lazyCatalogCNState
	cc *cache.CatalogCache
}

func (s *lazyCatalogCNState) bindIdleCache(cc *cache.CatalogCache) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idle.cache = cc
	view := catalogIdleView{s, cc}
	var guard cache.CatalogVisibility
	if s.idle.evict {
		guard = view
	}
	cc.BindActivity(view.touch, guard)
}

func (v catalogIdleView) Read(id uint32, ts timestamp.Timestamp, touch bool) bool {
	return v.readable(id, ts, touch, true)
}

func (v catalogIdleView) CanReuseVersion(id uint32, baseline timestamp.Timestamp, identityMatched bool) bool {
	return v.readable(id, baseline, false, !identityMatched)
}

func (v catalogIdleView) readable(id uint32, ts timestamp.Timestamp, touch, needHistory bool) bool {
	if id == 0 {
		return true
	}
	s := v.s
	p := s.idle
	s.mu.RLock()
	entry := s.accounts[id]
	current := p.cache == v.cc
	ready := current && entry != nil && entry.state == accountReady
	var lower timestamp.Timestamp
	if ready {
		lower = entry.readyTS
	}
	if current && touch {
		if u := p.usage[id]; u != nil {
			u.touch(p.now())
		}
	}
	s.mu.RUnlock()
	// A normal transaction opens at applied.Next(); MaxTs is a latest-value probe.
	if !ready || (!ts.Equal(types.MaxTs().ToTimestamp()) && ts.Greater(p.applied().Next())) {
		return false
	}
	return !needHistory || (!ts.Less(lower) && v.cc.CanServe(types.TimestampToTS(ts)))
}
func (v catalogIdleView) touch(id uint32) {
	if id == 0 {
		return
	}
	s := v.s
	s.mu.RLock()
	if s.idle.cache == v.cc {
		if u := s.idle.usage[id]; u != nil {
			u.touch(s.idle.now())
		}
	}
	s.mu.RUnlock()
}

// CoversSince checks the projection generation, independently of history GC
// and of the transaction watermark (which can lag catalog frame dispatch).
func (v catalogIdleView) CoversSince(id uint32, at timestamp.Timestamp) bool {
	if id == 0 {
		return true
	}
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	e := v.s.accounts[id]
	return v.s.idle.cache == v.cc && e != nil && e.state == accountReady && !at.Less(e.readyTS)
}

func (s *lazyCatalogCNState) resetIdleStreamLocked() {
	p := s.idle
	if p == nil {
		return
	}
	p.finishFrameLocked(timestamp.Timestamp{})
	p.cache = nil
	p.filteredAccounts.Store(0)
	for _, a := range p.attempts {
		a.cancel(errActivationInterruptedByReconnect)
	}
	for _, r := range p.intents {
		r.subSeq = 0
		r.subErr = nil
		r.minCut = timestamp.Timestamp{}
	}
	for id, u := range p.usage {
		if _, wanted := s.wantedAccounts[id]; !wanted && u.holders == 0 && p.intents[id] == nil {
			delete(p.usage, id)
		}
	}
	p.notifyLocked()
}

// pinIdle registers the holder before activation. A reset never owns the
// holder; its release still refers to the same local usage record afterwards.
func (s *lazyCatalogCNState) pinIdle(ctx, owner context.Context, id uint32) (func(), error) {
	p := s.idle
	if p == nil || p.retain[id] {
		return nil, nil
	}
	for {
		s.mu.Lock()
		if ctx.Err() != nil {
			s.mu.Unlock()
			return nil, ctx.Err()
		}
		if owner.Err() != nil {
			s.mu.Unlock()
			return nil, owner.Err()
		}
		if entry := s.accounts[id]; entry != nil && entry.state == accountEvicting {
			change := p.changed
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-owner.Done():
				return nil, owner.Err()
			case <-change:
				continue
			}
		}
		u := p.usageLocked(id)
		u.holders++
		s.mu.Unlock()
		return sync.OnceFunc(func() {
			s.mu.Lock()
			u.holders--
			entry := s.accounts[id]
			if _, wanted := s.wantedAccounts[id]; !wanted && u.holders == 0 && p.intents[id] == nil && (entry == nil || entry.state == accountInactive) {
				delete(p.usage, id)
			}
			s.mu.Unlock()
		}), nil
	}
}

func (s *lazyCatalogCNState) candidateLocked(id uint32, now int64) bool {
	p := s.idle
	entry := s.accounts[id]
	u := p.usage[id]
	if p.retain[id] || entry == nil || entry.state != accountReady || u == nil || u.holders != 0 || p.intents[id] != nil {
		return false
	}
	last := u.last.Load()
	return last != 0 && now-last >= int64(p.ttl)
}

func (s *lazyCatalogCNState) runIdleCatalog(ctx context.Context) {
	p := s.idle
	t := time.NewTicker(max(time.Second, min(p.ttl/4, time.Hour)))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.scanIdleCatalog(ctx)
		}
	}
}

func (s *lazyCatalogCNState) scanIdleCatalog(ctx context.Context) {
	p := s.idle
	s.mu.RLock()
	cc := p.cache
	now := p.now()
	var ids []uint32
	for id := range s.accounts {
		if s.candidateLocked(id, now) {
			ids = append(ids, id)
		}
	}
	s.mu.RUnlock()
	if cc == nil {
		return
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var bytes int64
	var candidates int
	for _, id := range ids {
		n, err := cc.EstimateAccountBytes(ctx, id)
		if err != nil {
			return
		}
		p.frame.Lock()
		s.mu.Lock()
		ok := p.cache == cc && s.candidateLocked(id, p.now())
		if ok && p.evict {
			ok = !p.to.IsEmpty() && !p.to.Less(s.accounts[id].readyTS)
		}
		if ok && p.evict {
			s.setStateLocked(s.accounts[id], accountEvicting)
			delete(s.wantedAccounts, id)
			p.usage[id].last.Store(0)
		}
		s.mu.Unlock()
		p.frame.Unlock()
		if !ok {
			continue
		}
		candidates++
		bytes += n
		if p.evict {
			if err := s.clearIdleAccount(ctx, cc, id); err != nil {
				return
			}
			s.mu.Lock()
			if p.cache == cc {
				s.setStateLocked(s.accounts[id], accountEvicted)
				p.report.Evictions++
				p.notifyLocked()
			}
			s.mu.Unlock()
		}
	}
	s.mu.Lock()
	if p.cache == cc {
		p.report.ScanTime = time.Now()
		p.report.Candidates = candidates
		p.report.EstimatedBytes = bytes
	}
	s.mu.Unlock()
}

func (s *lazyCatalogCNState) clearIdleAccount(ctx context.Context, cc *cache.CatalogCache, id uint32) error {
	select {
	case s.idle.cleaner <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.idle.cleaner }()
	return cc.EvictAccount(ctx, id)
}

// Called inside the complete catalog frame, after PartitionState was updated.
// Copy wire bytes only for a rebuilding account; detached data must not retain
// the original multi-table logtail response. An overflow aborts only this attempt.
func (s *lazyCatalogCNState) routeIdleEntry(cc *cache.CatalogCache, entry *api.Entry) (bool, error) {
	id, ok, err := catalog.LazyCatalogEntryAccountID(*entry)
	if !ok || err != nil || id == 0 {
		return false, err
	}
	p := s.idle
	s.mu.RLock()
	e := s.accounts[id]
	if p.cache != cc || (e != nil && (e.state == accountEvicting || e.state == accountEvicted || e.state == accountResubscribing)) {
		s.mu.RUnlock()
		return true, nil
	}
	if e == nil || e.state != accountRebuilding {
		s.mu.RUnlock()
		return false, nil
	}
	a := p.attempts[id]
	if a == nil || a.cache != cc || a.ctx.Err() != nil {
		s.mu.RUnlock()
		return true, nil
	}
	// Dispatch is the only producer and holds frame. Concurrent drains can
	// only increase the remaining budget while we encode outside lazy.mu.
	room := min(idleAttemptBytes-a.bytes, s.remainingDCABytesLocked())
	s.mu.RUnlock()
	if entry.ProtoSize()+idleEntryOverhead > room {
		a.cancel(errIdleDCAFull)
		return true, nil
	}
	b, err := entry.Marshal()
	s.mu.Lock()
	if p.attempts[id] == a && p.cache == cc && a.ctx.Err() == nil {
		if err != nil {
			a.cancel(err)
		} else {
			a.queue = append(a.queue, b)
			n := len(b) + idleEntryOverhead
			a.bytes += n
			p.bytes += n
		}
	}
	s.mu.Unlock()
	return true, nil
}

// TTL only removes cache rows. These states already have the account's TN
// history in this stream's PartitionState, even if no live cache can be served.
func (s *lazyCatalogCNState) hasCatalogHistoryLocked(id uint32) bool {
	if s.idle.cache == nil || s.accounts[id] == nil {
		return false
	}
	switch s.accounts[id].state {
	case accountReady, accountReadyDraining, accountEvicting, accountEvicted, accountRebuilding:
		return true
	}
	return false
}

func waitCatalogChange(ctx, owner context.Context, changed <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-owner.Done():
		return owner.Err()
	case <-changed:
		return nil
	}
}

func (s *lazyCatalogCNState) needsIdleRecoveryLocked(id uint32) bool {
	entry := s.accounts[id]
	// Without an intent, resubscribing means a cold attempt failed before
	// its ACK. A live caller must subscribe, not assume a local replay cut.
	return s.idle.intents[id] != nil || (entry != nil && entry.state.filtersIdleUpdates() && entry.state != accountResubscribing)
}

func (c *PushClient) recoverIdleCatalog(ctx, owner context.Context, e *Engine, id uint32, historyOnly bool) (bool, error) {
	s := c.lazyCatalog
	p := s.idle
	for {
		s.mu.Lock()
		if historyOnly && s.hasCatalogHistoryLocked(id) {
			s.mu.Unlock()
			return true, nil
		}
		r := p.intents[id]
		if r == nil {
			if !historyOnly && !s.needsIdleRecoveryLocked(id) {
				s.mu.Unlock()
				return false, nil
			}
			// Cold activation also installs the three historical tails. Never send
			// a second activation while that stream request is outstanding.
			if flight, ok := s.inflightActivations.Load(id); historyOnly && ok {
				act := flight.(*inflightActivation)
				s.mu.Unlock()
				if err := waitCatalogChange(ctx, owner, act.done); err != nil {
					return true, err
				}
				if act.err != nil {
					return true, act.err
				}
				continue
			}
			if len(p.intents) >= idleMaxIntents || p.bytes >= idleTotalBytes {
				change := p.changed
				s.mu.Unlock()
				if err := waitCatalogChange(ctx, owner, change); err != nil {
					return true, err
				}
				continue
			}
			if ctx.Err() != nil {
				s.mu.Unlock()
				return true, ctx.Err()
			}
			r = &catalogIdleIntent{done: make(chan struct{}), historyOnly: historyOnly}
			p.intents[id] = r
			s.mu.Unlock()
			finish := func(err error) {
				s.mu.Lock()
				r.err = err
				delete(p.intents, id)
				close(r.done)
				p.notifyLocked()
				s.mu.Unlock()
			}
			if !c.runOwned(func() { finish(c.runCatalogRecovery(owner, e, id, r)) }) {
				finish(context.Canceled)
			}
		} else if historyOnly && !r.historyOnly {
			// Reconnect may still be restoring the subscription. Its ACK wakes
			// us without waiting for (or requiring) live-cache reconstruction.
			change := p.changed
			s.mu.Unlock()
			if err := waitCatalogChange(ctx, owner, change); err != nil {
				return true, err
			}
			continue
		} else {
			s.mu.Unlock()
		}
		if err := waitCatalogChange(ctx, owner, r.done); err != nil {
			return true, err
		}
		if r.err == nil && !historyOnly && r.historyOnly {
			continue // A live caller still needs a cache rebuild.
		}
		return true, r.err
	}
}

func (c *PushClient) runCatalogRecovery(owner context.Context, e *Engine, id uint32, r *catalogIdleIntent) error {
	s := c.lazyCatalog
	p := s.idle
	backoff := 250 * time.Millisecond
	for {
		select {
		case <-owner.Done():
			return owner.Err()
		case p.workers <- struct{}{}:
		}
		var err error
		if r.historyOnly {
			err = c.restoreIdleSubscription(owner, id, r)
		} else {
			err = c.rebuildIdleOnce(owner, e, id, r)
		}
		<-p.workers
		if err == nil || owner.Err() != nil || errors.Is(err, errIdleAccountGone) || moerr.IsMoErrCode(err, moerr.ErrBadConfig) || moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
			return err
		}
		s.mu.Lock()
		p.report.Retries++
		s.mu.Unlock()
		logutil.Warn("catalog idle rebuild will retry", zap.Uint32("account-id", id), zap.Error(err), zap.Duration("backoff", backoff))
		if !waitPushClient(owner, backoff) {
			return owner.Err()
		}
		backoff = min(30*time.Second, backoff*2)
	}
}

// After reconnect the account is no longer in the TN subscription. Register
// before sending, under the subscriber readiness lock just like normal
// activation. Do not resend an outstanding request on the same stream:
// its PartitionState history must be applied only once.
func (c *PushClient) restoreIdleSubscription(ctx context.Context, id uint32, r *catalogIdleIntent) error {
	s, sub := c.lazyCatalog, c.subscriber
	for {
		sub.mu.Lock()
		client, err := sub.waitReadyClientLocked(ctx)
		if err != nil {
			sub.mu.Unlock()
			return err
		}
		s.mu.Lock()
		p := s.idle
		if p.cache == nil || s.hasCatalogHistoryLocked(id) {
			missing := p.cache == nil
			s.mu.Unlock()
			sub.mu.Unlock()
			if missing {
				return errActivationInterruptedByReconnect
			}
			return nil
		}
		if r.subErr != nil {
			err := r.subErr
			r.subErr = nil
			s.mu.Unlock()
			sub.mu.Unlock()
			return err
		}
		var send uint64
		if r.subSeq == 0 {
			send = s.seqCounter.Add(1)
			r.subSeq = send
			s.setStateLocked(s.getOrCreateEntry(id), accountResubscribing)
		}
		change := p.changed
		s.mu.Unlock()
		sub.mu.Unlock()
		if send != 0 {
			if err := client.ActivateAccountForCatalog(ctx, id, send); err != nil {
				s.mu.Lock()
				if r.subSeq == send {
					r.subSeq = 0
				}
				s.mu.Unlock()
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-change:
		}
	}
}

func (c *PushClient) rebuildIdleOnce(owner context.Context, e *Engine, id uint32, r *catalogIdleIntent) (err error) {
	s := c.lazyCatalog
	p := s.idle
	started := time.Now()
	slow := time.AfterFunc(idleRebuildSlowThreshold, func() {
		logutil.Warn("catalog idle rebuild is slow", zap.Uint32("account-id", id), zap.Duration("elapsed", time.Since(started)))
	})
	defer slow.Stop()
	if err = c.subscriber.waitReady(owner); err != nil {
		return err
	}
boundary:
	p.frame.Lock()
	s.mu.Lock()
	cc := p.cache
	entry := s.accounts[id]
	if cc == nil {
		s.mu.Unlock()
		p.frame.Unlock()
		return errActivationInterruptedByReconnect
	}
	if entry != nil && entry.state == accountReady {
		s.mu.Unlock()
		p.frame.Unlock()
		return nil
	}
	if entry != nil && entry.state == accountEvicting {
		change := p.changed
		s.mu.Unlock()
		p.frame.Unlock()
		select {
		case <-owner.Done():
			return owner.Err()
		case <-change:
			return errActivationInterruptedByReconnect
		}
	}
	if entry == nil || entry.state != accountEvicted {
		s.mu.Unlock()
		p.frame.Unlock()
		if err = c.restoreIdleSubscription(owner, id, r); err != nil {
			return err
		}
		goto boundary
	}
	cut := p.to
	if cut.IsEmpty() || cut.Less(entry.readyTS) || cut.Less(r.minCut) {
		if p.frontierWait == nil {
			p.frontierWait = make(chan struct{})
		}
		change := p.frontierWait
		s.mu.Unlock()
		p.frame.Unlock()
		select {
		case <-owner.Done():
			return owner.Err()
		case <-change:
			goto boundary
		}
	}
	ctx, cancel := context.WithCancelCause(owner)
	a := &catalogIdleAttempt{seq: s.seqCounter.Add(1), cache: cc, ctx: ctx, cancel: cancel}
	p.attempts[id] = a
	s.pendingSeq[id] = a.seq
	s.setStateLocked(entry, accountRebuilding)
	s.mu.Unlock()
	p.frame.Unlock()
	defer cancel(nil)
	defer func() {
		if err == nil {
			return
		}
		p.frame.Lock()
		s.mu.Lock()
		if p.attempts[id] == a {
			delete(p.attempts, id)
			p.bytes -= a.bytes
			a.queue = nil
			p.notifyLocked()
		}
		current := p.cache == cc && s.pendingSeq[id] == a.seq
		if current {
			delete(s.pendingSeq, id)
			s.setStateLocked(entry, accountEvicting)
		}
		s.mu.Unlock()
		p.frame.Unlock()
		if current {
			if cleanErr := s.finishIdleCleanup(owner, cc, id); cleanErr != nil {
				err = cleanErr
			}
		}
	}()
	if _, err = e.cli.WaitLogTailAppliedAt(ctx, cut); err != nil {
		return err
	}
	if err = c.replayCatalogCacheInto(ctx, e, cut, []uint32{id}, cc, true); err != nil {
		return err
	}
	for {
		p.frame.Lock()
		s.mu.Lock()
		if ctx.Err() != nil || p.cache != cc || s.pendingSeq[id] != a.seq {
			s.mu.Unlock()
			p.frame.Unlock()
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return errActivationInterruptedByReconnect
		}
		batch := a.queue
		a.queue = nil
		if len(batch) == 0 {
			delete(p.attempts, id)
			delete(s.pendingSeq, id)
			s.setStateLocked(entry, accountReady)
			entry.readyTS = cut
			s.wantedAccounts[id] = struct{}{}
			p.usageLocked(id).last.Store(p.now())
			p.report.Rebuilds++
			s.mu.Unlock()
			p.frame.Unlock()
			return nil
		}
		s.mu.Unlock()
		p.frame.Unlock()
		for i, b := range batch {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			var delta api.Entry
			if err = delta.Unmarshal(b); err != nil {
				return err
			}
			c.applyCatalogCacheChange(func() { applyToCatalogCache(cc.WithoutActivity(), &delta) })
			batch[i] = nil
			s.mu.Lock()
			wasFull := p.bytes >= idleTotalBytes
			a.bytes -= len(b) + idleEntryOverhead
			p.bytes -= len(b) + idleEntryOverhead
			if wasFull {
				p.notifyLocked()
			}
			s.mu.Unlock()
		}
	}
}

func (s *lazyCatalogCNState) finishIdleCleanup(ctx context.Context, cc *cache.CatalogCache, id uint32) error {
	if err := s.clearIdleAccount(ctx, cc, id); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idle.cache == cc {
		s.setStateLocked(s.getOrCreateEntry(id), accountEvicted)
		s.idle.notifyLocked()
	}
	return nil
}
