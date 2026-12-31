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
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func TestRetiredSourceAdmission(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.clock = &fenceTestClock{upper: timestamp.Timestamp{PhysicalTime: 42}}
		owner := a.Get("owner", 0, 42, 42, pb.Sharding_None)
		sid := getServiceIdentifier("source", 1700000000000000000)
		b := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		require.NotZero(t, b.SourceEpoch)
		require.Zero(t, owner.SourceEpoch)
		require.Zero(t, a.Get(sid, 0, 42, 42, pb.Sharding_None).SourceEpoch)
		req := pb.CheckOrphanRequest{ServiceID: sid, Txn: []byte("old"), RecoveryBind: &b}
		check := func() pb.CheckOrphanResponse { return a.fenceRetiredSource(t.Context(), req) }
		a.ownerAbsentSince.Store(sid, time.Now())
		require.Nil(t, check().Recovered)
		invalid, err := a.Valid(sid, req.Txn, []pb.LockTable{b})
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.AddInvalidService(sid)
		require.Nil(t, check().Recovered)
		a.disableTableBinds(a.getServiceBinds(sid))
		require.Nil(t, check().Recovered, "admitted commit still in flight")
		a.FinishCommit(sid, req.Txn)
		future := b
		future.SourceEpoch++
		for _, bad := range []pb.LockTable{owner, b, future} {
			if bad.SourceEpoch == b.SourceEpoch {
				bad.Version++
			}
			req.RecoveryBind = &bad
			require.Nil(t, check().Recovered)
		}
		req.RecoveryBind = &b
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		require.Nil(t, a.fenceRetiredSource(canceled, req).Recovered)
		saved := a.clock
		a.clock = nil
		require.Nil(t, check().Recovered)
		a.clock = saved
		res := check()
		require.NotNil(t, res.Recovered)
		require.Equal(t, int64(43), res.FenceTS.PhysicalTime)
		// More than twice the former lifetime budget. No cleanup or restart.
		for i := range 8193 {
			req.Txn = []byte(fmt.Sprint(i))
			require.NotNil(t, check().Recovered)
		}
		require.Zero(t, a.getCtl(sid).size())
		a.resumeService(sid)
		require.Nil(t, check().Recovered)
		a.cleanCommitStateOnce(t.Context(), func(context.Context, string) (bool, [][]byte, error) { return true, nil, nil }, 0)
		fresh := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		require.NotEqual(t, b.SourceEpoch, fresh.SourceEpoch)
		require.False(t, b.Changed(fresh))
		for _, bad := range []pb.LockTable{b, fresh} {
			if bad.SourceEpoch == fresh.SourceEpoch {
				bad.AllocatorID = "another"
			}
			invalid, err = a.Valid(sid, []byte("old"), []pb.LockTable{bad})
			require.NoError(t, err)
			require.Equal(t, []uint64{42}, invalid)
		}
		invalid, err = a.Valid(sid, []byte("new"), []pb.LockTable{fresh})
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.FinishCommit(sid, []byte("new"))
	})
}

func TestRetiredSourceTimeoutFenceLifetime(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		sid := getServiceIdentifier("source", 1700000000000000000)
		a.Get("owner", 0, 42, 42, pb.Sharding_None)
		bind := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		follower := []byte("follower")
		invalid, err := a.Valid(sid, follower, []pb.LockTable{bind})
		require.NoError(t, err)
		require.Empty(t, invalid)
		meta := retireSourceForTest(t, a, sid)
		leader := []byte("leader")
		sweep := []pb.OrphanTxn{{Service: sid, Txn: [][]byte{leader}}}
		require.Equal(t, [][]byte{leader}, a.AddCannotCommit(sweep))
		cleanup := func() {
			a.cleanCommitStateOnce(t.Context(), func(context.Context, string) (bool, [][]byte, error) {
				return true, nil, nil
			}, 0)
		}
		cleanup()
		require.True(t, a.HasInvalidService(sid))
		require.Equal(t, [][]byte{leader}, a.AddCannotCommit(sweep))

		fresh := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		require.True(t, a.KeepLockTableBind(sid))
		next := []byte("new-registration")
		invalid, err = a.Valid(sid, next, []pb.LockTable{fresh}, meta)
		require.NoError(t, err)
		require.Empty(t, invalid)
		defer a.FinishCommit(sid, next)
		require.Equal(t, [][]byte{leader}, a.AddCannotCommit(sweep))
		a.FinishCommit(sid, follower)
		require.Empty(t, a.AddCannotCommit(sweep), "a newer registration must not pin old cleanup")
		cleanup()
		require.Empty(t, a.retiredEpoch[sid])
	})
}

func TestCommitAdmissionTracksInflightBinds(t *testing.T) {
	c := &commitCtl{}
	protected := pb.LockTable{
		Group: 2, Table: 42, OriginTable: 420, ServiceID: "owner",
		Version: 9, AllocatorID: "allocator", SourceEpoch: 11, Valid: true,
	}
	unrelated := protected
	unrelated.Table = 43
	otherEpoch := protected
	otherEpoch.SourceEpoch++
	local := protected
	local.ServiceID = "source"
	local.Table = 44
	protectedKey := commitBindKeysForService("source", []pb.LockTable{protected})
	unrelatedKey := commitBindKeysForService("source", []pb.LockTable{unrelated})
	localKeys := commitBindKeysForService("source", []pb.LockTable{local})
	require.Empty(t, localKeys)

	require.Equal(t, committingState, c.beginCommitWithBindKeys("txn-1", protectedKey))
	require.Equal(t, committingState, c.beginCommitWithBindKeys("txn-1", unrelatedKey))
	require.Equal(t, committingState, c.beginCommitWithBindKeys("txn-2", protectedKey))
	require.Equal(t, committingState, c.beginCommitWithBindKeys("local", localKeys))
	require.Nil(t, c.retiredBinds)
	epoch := protected.SourceEpoch
	require.False(t, c.hasRetiredCommit(epoch-1, nil))
	require.True(t, c.hasRetiredCommit(epoch, nil))
	require.True(t, c.hasRetiredCommit(epoch, &protected))
	otherVersion := protected
	otherVersion.Version++
	require.False(t, c.hasRetiredCommit(epoch, &otherVersion))
	require.True(t, c.hasRetiredCommit(epoch, &unrelated))
	require.False(t, c.hasRetiredCommit(epoch, &otherEpoch), "a different source incarnation must not pin recovery")
	require.False(t, c.hasRetiredCommit(epoch, &local), "local binds cannot be named by retired-source recovery")

	require.True(t, c.finishCommit("txn-1"))
	require.True(t, c.hasRetiredCommit(epoch, &unrelated), "bind references stay until all requests finish")
	require.True(t, c.finishCommit("txn-1"))
	require.False(t, c.hasRetiredCommit(epoch, &unrelated))
	require.True(t, c.hasRetiredCommit(epoch, &protected), "another admitted transaction still protects the bind")
	require.Equal(t, committingState, c.beginCommitWithBindKeys("fresh", []commitBindKey{commitKey(otherEpoch)}))
	require.False(t, c.hasRetiredCommit(epoch, &otherEpoch))
	require.True(t, c.hasRetiredCommit(otherEpoch.SourceEpoch, &otherEpoch))
	require.True(t, c.hasRetiredCommit(otherEpoch.SourceEpoch, &protected))
	require.True(t, c.finishCommit("txn-2"))
	require.True(t, c.finishCommit("local"))
	require.False(t, c.hasRetiredCommit(otherEpoch.SourceEpoch, &protected))
	require.True(t, c.hasRetiredCommit(otherEpoch.SourceEpoch, nil))
	require.True(t, c.finishCommit("fresh"))
	require.False(t, c.hasRetiredCommit(otherEpoch.SourceEpoch, nil))
	require.Nil(t, c.retiredBinds)
	// An inactive marker can expire while the registration is still live.
	require.Equal(t, committingState, c.beginCommitWithBindKeys("after-expiry", []commitBindKey{commitKey(otherEpoch)}))
	require.True(t, c.hasRetiredCommit(otherEpoch.SourceEpoch, &otherEpoch))
	require.True(t, c.finishCommit("after-expiry"))
}

func TestRetiredSourceQueueShutdown(t *testing.T) {
	s := &service{stopper: stopper.NewStopper("recovery-test")}
	defer s.stopper.Stop()
	h := newMapBasedTxnHandler("owner", getLogger(""), nil, nil, nil, nil).(*mapBasedTxnHolder)
	s.activeTxnHolder = h
	bind := pb.LockTable{Valid: true, AllocatorID: "allocator", ServiceID: "owner", SourceEpoch: 1}
	for i := range 2 {
		id := fmt.Sprint(i)
		txn := &activeTxn{RWMutex: &sync.RWMutex{}, txnID: []byte(id), remoteService: "s",
			lockHolders: map[uint32]*tableLockHolder{0: {tableBinds: map[uint64]pb.LockTable{0: bind},
				tableBindIntents: map[uint64]lockTableIntent{0: {bind: bind}}}}}
		h.getActiveTxnShard(id).txns[id] = activeTxnEntry{txn: txn, remoteService: "s"}
	}
	g := &s.recovery
	// Hold both dispatchers in token waits until shutdown. Pending must
	// include the token wait and must never grow with duplicate reports.
	g.queue = make(chan recoveryTarget, maxPendingRecoveries)
	g.pending = make(map[recoveryKey]struct{})
	g.limiter = rate.NewLimiter(rate.Every(time.Hour), 1)
	require.True(t, g.limiter.Allow())
	var last recoveryTarget
	for i := range maxPendingRecoveries + 1 {
		// The first two entries consume the workers. Then enqueue
		// distinct tables of the same holders, including duplicates.
		id := fmt.Sprint(i % 2)
		r := recoveryTarget{source: "s", txn: id, holder: h.peekTxn([]byte(id)).txn, bind: bind}
		r.bind.Table = uint64(i / 2)
		s.enqueueRecovery(r)
		s.enqueueRecovery(r)
		last = r
	}
	g.mu.Lock()
	workers, n := g.workers, len(g.pending)
	_, dropped := g.pending[last.key()]
	g.mu.Unlock()
	require.Equal(t, 2, workers)
	require.Equal(t, maxPendingRecoveries, n)
	require.False(t, dropped)
	s.stopper.Stop()
	require.Zero(t, g.workers)
	require.Empty(t, g.pending)
	require.Empty(t, g.queue)
	s.enqueueRecovery(recoveryTarget{})
	require.Empty(t, g.pending)
}

func TestRetiredSourceProbeHint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls, hints := 0, 0
		h := newMapBasedTxnHandler("local", getLogger(""), nil, nil, nil, nil).(*mapBasedTxnHolder)
		defer h.close()
		h.validTxn = func(txn pb.WaitTxn) (bool, error) {
			calls++
			if calls <= 2 {
				return false, moerr.NewBackendCannotConnectNoCtx("offline")
			}
			return true, nil
		}
		h.onUnknown = func(txn pb.WaitTxn, _ pb.LockTable) { hints++ }
		bind := pb.LockTable{Table: 42}
		for _, sid := range []string{"first", "second", "third"} {
			h.keepRemoteLockBindActive(sid, bind)
		}
		var w pb.WaitTxn
		for i := range 64 {
			w = pb.WaitTxn{CreatedOn: []string{"first", "second"}[i%2], TxnID: []byte{byte(i)}}
			require.Empty(t, h.remoteOrphanFence(w, &bind, time.Hour))
		}
		require.Equal(t, 2, calls)
		require.Equal(t, 64, hints)
		require.True(t, h.isValidRemoteTxn(w))
		require.Empty(t, h.remoteOrphanFence(pb.WaitTxn{CreatedOn: "third"}, &bind, time.Hour))
		time.Sleep(time.Second)
		require.Empty(t, h.remoteOrphanFence(w, &bind, time.Hour))
		require.Equal(t, 5, calls)
		require.Equal(t, 64, hints)
	})
}

func TestFailedProbeSourcesBounded(t *testing.T) {
	var hints failedTxnProbes
	now := time.Now()
	for i := range maxFailedProbeSources {
		hints.record(fmt.Sprint(i), now)
	}
	hints.record("overflow", now)
	require.False(t, hints.recent("overflow", now))
	require.Len(t, hints.until, maxFailedProbeSources)
	now = now.Add(time.Second)
	hints.record("new", now)
	require.True(t, hints.recent("new", now))
	require.Len(t, hints.until, 1)
}

func TestRetiredSourceCheckCursor(t *testing.T) {
	mw := &waiterEvents{checkOrphanC: make(chan checkOrphan, 2)}
	for i := range 5 {
		w := newWaiter()
		w.setStatus(blocking)
		w.startWait()
		require.Equal(t, int32(1), w.ref("test", nil))
		key := []byte{byte(i)}
		w.conflictKey.Store(&key)
		mw.mu.blockedWaiters = append(mw.mu.blockedWaiters, w)
	}
	for i := range 3 {
		mw.check(time.Hour)
		mw.check(time.Hour) // a full channel must not advance the cursor
		for j := range 2 {
			require.Equal(t, byte((i*2+j)%5), (<-mw.checkOrphanC).key[0])
		}
	}
	// Remove a completed waiter before the cursor. The next unsent waiter
	// moved left by one and must be checked immediately.
	mw.mu.blockedWaiters[0].setStatus(completed)
	mw.check(time.Hour)
	require.Equal(t, byte(1), (<-mw.checkOrphanC).key[0])
	require.Equal(t, byte(2), (<-mw.checkOrphanC).key[0])
	mw.mu.blockedWaiters = mw.mu.blockedWaiters[:1]
	mw.check(time.Hour)
	require.Equal(t, byte(1), (<-mw.checkOrphanC).key[0])
}

func TestRetiredSourceResumeRace(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.clock = &fenceTestClock{}
		a.Get("owner", 0, 42, 42, pb.Sharding_None)
		sid := getServiceIdentifier("source", 1700000000000000000)
		for i := range 64 {
			b := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
			a.disableTableBinds(a.getServiceBinds(sid))
			a.AddInvalidService(sid)
			req := pb.CheckOrphanRequest{ServiceID: sid, Txn: []byte(fmt.Sprint(i)), RecoveryBind: &b}
			result := make(chan pb.CheckOrphanResponse, 1)
			go func() { result <- a.fenceRetiredSource(t.Context(), req) }()
			a.resumeService(sid)
			a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
			invalid, err := a.Valid(sid, req.Txn, []pb.LockTable{b})
			require.NoError(t, err)
			require.Equal(t, []uint64{42}, invalid)
			if res := <-result; res.Recovered != nil {
				require.Equal(t, b.SourceEpoch, res.Recovered.RecoveryBind.SourceEpoch)
			}
		}
	})
}

func TestRetiredSourceAuthorization(t *testing.T) {
	b := pb.LockTable{Valid: true, ServiceID: "owner", Table: 42, AllocatorID: "epoch", SourceEpoch: 1}
	target := recoveryTarget{source: "source", txn: "txn", generation: 1, bind: b}
	res := pb.CheckOrphanResponse{Orphan: true}
	require.False(t, target.authorized(res)) // legacy reply
	res.Recovered = &pb.CheckOrphanRequest{ServiceID: "source", Txn: []byte("txn"), RecoveryBind: &b}
	res.FenceTS = &timestamp.Timestamp{}
	require.False(t, target.authorized(res))
	res.FenceTS.PhysicalTime = 42
	data, err := res.Marshal()
	require.NoError(t, err)
	var got pb.CheckOrphanResponse
	require.NoError(t, got.Unmarshal(data))
	require.True(t, target.authorized(got))
	got.Orphan = false
	require.False(t, target.authorized(got))
	got.Orphan = true
	got.Recovered.RecoveryBind.Version++
	require.False(t, target.authorized(got))
	got.Recovered.RecoveryBind.Version--
	got.Recovered.ServiceID = "another"
	require.False(t, target.authorized(got))
	got.Recovered.ServiceID = "source"
	got.Recovered.Txn = []byte("other")
	require.False(t, target.authorized(got))
}

// Use a real remote lock and allocator RPC. Control only the liveness observation
// and the age of the heartbeat, without waiting for production timeouts.
func TestRetiredSourceWaiterRecovery(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(t, []string{"source", "owner"}, 10*time.Second, func(a *lockTableAllocator, nodes []*service) {
		source, owner := nodes[0], nodes[1]
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		const table = 987
		row, id := []byte("row"), []byte("old")
		opts := newTestRowExclusiveOptions()
		_, err := owner.Lock(ctx, table, [][]byte{row}, []byte("seed"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))
		result, err := source.Lock(ctx, table, [][]byte{row}, id, opts)
		require.NoError(t, err)
		require.NotZero(t, result.LockedOn.SourceEpoch)
		defer func() { require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{})) }()
		lt := owner.tableGroups.get(0, table).(*localLockTable)
		h := owner.activeTxnHolder.(*mapBasedTxnHolder)
		entry := h.peekTxn(id)
		require.NotNil(t, entry.txn)
		// The owner sends the lock reply before releasing the transaction
		// mutex. Synchronize with that release before recovery uses TryLock.
		entry.txn.Lock()
		entry.txn.Unlock()

		sid := source.serviceID
		require.Equal(t, sid, entry.remoteService)
		sb := a.getServiceBinds(sid)
		require.NotNil(t, sb)
		a.disableTableBinds(sb)
		a.AddInvalidService(sid)
		// Even a valid TN reply must not close a replacement or a busy holder.
		target := recoveryTarget{sid, string(id), entry.txn, entry.generation, result.LockedOn}
		require.False(t, owner.recoveryCurrent(target))
		h.mu.Lock()
		h.mu.remoteLockBinds[getRemoteLockBindKey(sid, lt.bind)] = time.Now().Add(-3 * owner.cfg.KeepBindTimeout.Duration)
		h.mu.Unlock()
		require.True(t, owner.recoveryCurrent(target))
		attempt := func(r recoveryTarget) {
			owner.recoverRetiredSource(ctx, r)
			require.True(t, h.hasActiveTxn(id))
		}
		stale := target
		stale.generation++
		attempt(stale)
		replaced := target
		replaced.holder = &activeTxn{}
		attempt(replaced)
		require.NotNil(t, a.fenceRetiredSource(ctx, pb.CheckOrphanRequest{ServiceID: sid, Txn: id, RecoveryBind: &target.bind}).Recovered)
		entry.txn.Lock()
		entry.txn.remoteInFlight++
		entry.txn.Unlock()
		attempt(target)
		entry.txn.Lock()
		entry.txn.remoteInFlight--
		closing := entry.txn.closing.Load()
		entry.txn.Unlock()
		require.False(t, closing)
		h.validTxn = func(pb.WaitTxn) (bool, error) { return false, context.DeadlineExceeded }
		// A full stale backlog must leave the sole dispatch token for the
		// actual holder, even if all previous entries are for this same CN.
		g := &owner.recovery
		g.queue = make(chan recoveryTarget, maxPendingRecoveries)
		g.pending = make(map[recoveryKey]struct{})
		g.limiter = rate.NewLimiter(rate.Every(time.Hour), 1)
		for i := range maxPendingRecoveries - 1 {
			stale := target
			stale.txn = fmt.Sprint(i)
			stale.generation += uint64(i + 1)
			g.pending[stale.key()] = struct{}{}
			g.queue <- stale
		}
		owner.events.checkOrphan(checkOrphan{lt: lt, key: row})
		require.Eventually(t, func() bool { return !h.hasActiveTxn(id) }, 2*time.Second, time.Millisecond)
		opts.Policy = pb.WaitPolicy_FastFail
		_, err = owner.Lock(ctx, table, [][]byte{row}, []byte("next"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("next"), timestamp.Timestamp{}))

		// The source comes back without restarting. Its cache still contains the
		// retired generation. A late invalidation must not evict a newer route.
		a.resumeService(sid)
		invalid, err := a.Valid(sid, id, []pb.LockTable{result.LockedOn})
		require.NoError(t, err)
		require.Equal(t, []uint64{table}, invalid)
		matchesOld := func(bind pb.LockTable) bool { return bind.SourceEpoch == result.LockedOn.SourceEpoch }
		source.ForceRefreshLockTableBinds(invalid, matchesOld)
		require.Nil(t, source.tableGroups.get(0, table))
		next := []byte("resumed")
		fresh, err := source.Lock(ctx, table, [][]byte{row}, next, opts)
		require.NoError(t, err)
		defer func() { require.NoError(t, source.Unlock(ctx, next, timestamp.Timestamp{})) }()
		require.NotZero(t, fresh.LockedOn.SourceEpoch)
		require.NotEqual(t, result.LockedOn.SourceEpoch, fresh.LockedOn.SourceEpoch)
		source.ForceRefreshLockTableBinds(invalid, matchesOld)
		require.NotNil(t, source.tableGroups.get(0, table))
		meta := CommitRequestMeta{Recovery: RecoveryStamp{
			AllocatorID: a.allocatorID, Epoch: a.retiredEpoch[sid].epoch,
		}}
		invalid, err = a.Valid(sid, next, []pb.LockTable{fresh.LockedOn}, meta)
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.FinishCommit(sid, next)
	}, func(c *Config) {
		// This test controls source retirement and heartbeat age explicitly.
		c.KeepBindDuration.Duration = time.Hour
		c.KeepRemoteLockDuration.Duration = time.Hour
	})
}

// A mirror asks the transaction coordinator to lock on a third CN. The
// generation recorded for commit must be the coordinator's, never the mirror's.
func TestRetiredSourceForwardedLock(t *testing.T) {
	runLockServiceTests(t, []string{"coordinator", "owner", "mirror"}, func(a *lockTableAllocator, nodes []*service) {
		source, owner, mirror := nodes[0], nodes[1], nodes[2]
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		id := []byte("forward")
		rows := [][]byte{[]byte("row")}
		opts := newTestRowExclusiveOptions()
		_, err := owner.Lock(ctx, 987, rows, []byte("seed"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))
		_, err = source.Lock(ctx, 988, rows, id, opts)
		require.NoError(t, err)
		defer func() { require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{})) }()
		opts.ForwardTo = source.serviceID
		result, err := mirror.Lock(ctx, 987, rows, id, opts)
		require.NoError(t, err)
		require.NotZero(t, result.LockedOn.SourceEpoch)
		require.Equal(t, a.getServiceBinds(source.serviceID).sourceEpoch, result.LockedOn.SourceEpoch)
		invalid, err := a.Valid(source.serviceID, id, []pb.LockTable{result.LockedOn})
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.FinishCommit(source.serviceID, id)
	})
}

func TestRetiredSourceKeepaliveInvalidatesOlderTimeoutSnapshot(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const sid = "renewed-source"
		a.Get(sid, 0, 42, 42, pb.Sharding_None)
		binds := a.getServiceBinds(sid)
		generation, timedOut := binds.timeoutSnapshot(time.Now(), 0)
		require.True(t, timedOut)
		require.True(t, a.KeepLockTableBind(sid))
		require.False(t, a.disableTableBindsAtGeneration(binds, generation, nil, 0))
		require.False(t, a.HasInvalidService(sid))
		require.Empty(t, a.retiredEpoch)
	})
}

func TestRetirementWatermarkSurvivesMarkerExpiry(t *testing.T) {
	runLockServiceTests(t, []string{"source"}, func(a *lockTableAllocator, nodes []*service) {
		s := nodes[0]
		s.rejoin.latest.Store(&retirementSample{RecoveryStamp: RecoveryStamp{AllocatorID: a.allocatorID, Epoch: 7}, sent: time.Now().Add(-time.Second), watermark: 7})
		s.observeRetirement(time.Now(), pb.KeepLockTableBindResponse{OK: true, AllocatorID: a.allocatorID, AllocatorVersion: a.version})
		sample := s.rejoin.latest.Load()
		require.Zero(t, sample.Epoch)
		require.Equal(t, uint64(7), sample.watermark)
		require.True(t, s.retiredBind(pb.LockTable{AllocatorID: a.allocatorID}))
		require.True(t, s.retiredBind(pb.LockTable{AllocatorID: a.allocatorID, SourceEpoch: 7}))
		require.False(t, s.retiredBind(pb.LockTable{AllocatorID: a.allocatorID, SourceEpoch: 8}))
		before := time.Now()
		s.observeRetirement(before, pb.KeepLockTableBindResponse{
			OK: false, AllocatorID: a.allocatorID, AllocatorVersion: a.version,
		})
		sample = s.rejoin.latest.Load()
		require.Zero(t, sample.Epoch)
		require.Equal(t, uint64(7), sample.watermark)
		require.False(t, sample.sent.Before(before))
		require.Empty(t, sample.stamp())
	})
}
