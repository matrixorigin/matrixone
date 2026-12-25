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
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

// Tests that pause the full traversal must actually take it. Inject an
// inconclusive edge read so the same barriers also verify fallback.
type unknownWaitEdges struct{ waitEdgeReader }

func (unknownWaitEdges) readWaitEdge(context.Context, pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
	return pb.GetWaitEdgeResponse{}
}

// Unlike a synthetic wait graph, both the redirect and the owner's
// snapshot here must survive the real protobuf and transport round trip.
func TestWaitEdgeRemoteOwner(t *testing.T) {
	defer defaultLazyCheckDuration.Store(defaultLazyCheckDuration.Load())
	runLockServiceTestsWithAdjustConfig(t, []string{"owner", "origin", "observer"}, 10*time.Second,
		func(_ *lockTableAllocator, ss []*service) {
			owner, origin, observer := ss[0], ss[1], ss[2]
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			first, second, requester := []byte("a"), []byte("b"), []byte("c")
			rows := [][]byte{{1}, {2}}
			for i, id := range [][]byte{first, second} {
				mustAddTestLock(t, ctx, owner, 10, id, rows[i:i+1], pb.Granularity_Row)
				defer owner.Unlock(ctx, id, timestamp.Timestamp{})
			}
			waitCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() {
				_, err := origin.Lock(waitCtx, 10, rows, requester, newTestRowExclusiveOptions())
				done <- err
				close(done)
			}()
			defer func() { stop(); <-done; require.NoError(t, origin.Unlock(ctx, requester, timestamp.Timestamp{})) }()
			id := pb.WaitTxn{TxnID: requester, CreatedOn: origin.serviceID}
			read := func(serviceID string, txn pb.WaitTxn, ownerOnly bool) pb.GetWaitEdgeResponse {
				return observer.readWaitEdge(ctx, pb.GetWaitEdgeRequest{ServiceID: serviceID, Txn: txn, OwnerOnly: ownerOnly})
			}
			var previous pb.WaitTxn
			for i, holder := range [][]byte{first, second} {
				waitWaiters(t, owner, 10, rows[i], 1)
				route := read(origin.serviceID, id, false)
				require.Equal(t, pb.WaitEdgeState_Owner, route.State)
				require.Equal(t, owner.serviceID, route.Owner)
				edge := read(route.Owner, id, true)
				require.Equal(t, pb.WaitEdgeState_Edge, edge.State)
				require.Equal(t, holder, edge.Holder.TxnID)
				require.Equal(t, owner.serviceID, edge.Holder.CreatedOn)
				require.Equal(t, owner.serviceID, edge.Waiter.WaiterAddress)
				require.True(t, sameTxn(id, edge.Waiter))
				require.NotZero(t, edge.Waiter.WaitGeneration)
				require.Equal(t, pb.WaitEdgeState_Edge, read(owner.serviceID, edge.Waiter, true).State)
				if i > 0 {
					require.NotEqual(t, previous.WaitGeneration, edge.Waiter.WaitGeneration)
					require.Equal(t, pb.WaitEdgeState_Unknown, read(owner.serviceID, previous, true).State)
				}
				previous = edge.Waiter
				require.NoError(t, owner.Unlock(ctx, holder, timestamp.Timestamp{}))
			}
			require.NoError(t, <-done)
			require.Equal(t, pb.WaitEdgeState_Terminal, read(origin.serviceID, id, false).State)
			require.Equal(t, pb.WaitEdgeState_Unknown, read(owner.serviceID, previous, true).State)
			require.Equal(t, pb.WaitEdgeState_Unknown, read(owner.serviceID, id, false).State)
		}, func(cfg *Config) {
			defaultLazyCheckDuration.Store(5 * time.Second)
			cfg.TxnIterFunc = func(func([]byte) bool) {}
		})
}

type chainReader struct {
	alive bool
	calls int
	read  func(pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse
}

func (r *chainReader) GetServiceID() string { return "s" }
func (r *chainReader) rowBlocker(*localLockTable, []byte, *[]byte, uint64) (pb.WaitTxn, bool) {
	return chainTxn('b'), r.alive
}
func (r *chainReader) readWaitEdge(_ context.Context, q pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
	r.calls++
	return r.read(q)
}
func chainTxn(id byte) pb.WaitTxn { return pb.WaitTxn{TxnID: []byte{id}, CreatedOn: string(id)} }
func chainEdge(waiter, holder byte, owner string) pb.GetWaitEdgeResponse {
	w := chainTxn(waiter)
	w.WaiterAddress = owner
	w.WaitGeneration = uint64(waiter)
	return pb.GetWaitEdgeResponse{State: pb.WaitEdgeState_Edge, Waiter: w, Holder: chainTxn(holder)}
}
func chainSeed() deadlockTxn {
	lt := &localLockTable{bind: pb.LockTable{ServiceID: "s"}}
	return deadlockTxn{table: lt, waitTxn: chainEdge('a', 'b', "s").Waiter, holdTxnID: []byte("b"), holderOrigin: "b"}
}
func TestWaitChainChecksEveryGeneration(t *testing.T) {
	for _, tc := range []string{"stable", "changed generation", "changed holder", "changed owner", "expired seed", "failed lookup", "terminal", "redirect loop"} {
		t.Run(tc, func(t *testing.T) {
			seed := chainSeed()
			seed.earlyUntil = time.Now().Add(time.Hour)
			r := &chainReader{alive: true}
			r.read = func(q pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
				if !q.OwnerOnly || tc == "redirect loop" {
					if tc == "terminal" {
						return pb.GetWaitEdgeResponse{State: pb.WaitEdgeState_Terminal}
					}
					if tc == "expired seed" {
						r.alive = false
					}
					return pb.GetWaitEdgeResponse{State: pb.WaitEdgeState_Owner, Owner: "other"}
				}
				e := chainEdge('b', 'a', "other")
				if q.Txn.WaitGeneration != 0 {
					switch tc {
					case "changed generation":
						e.Waiter.WaitGeneration++
					case "changed holder":
						e.Holder = chainTxn('c')
					case "changed owner":
						e.Waiter.WaiterAddress = "restarted"
					case "failed lookup":
						return pb.GetWaitEdgeResponse{}
					}
				}
				return e
			}
			d := &detector{edgeService: r}
			cycle, retry, terminal := d.detect(t.Context(), nil, seed)
			require.False(t, retry)
			require.Equal(t, tc == "terminal", terminal != nil)
			require.LessOrEqual(t, r.calls, 3)
			if tc == "stable" {
				require.NotNil(t, cycle)
				victim := canonicalDeadlockVictim(cycle)
				require.NotZero(t, victim.WaitGeneration)
				require.NotEmpty(t, victim.WaiterAddress)
				require.Equal(t, 3, r.calls)
			} else {
				require.Nil(t, cycle)
			}
			if tc == "expired seed" || tc == "terminal" {
				require.Equal(t, 1, r.calls)
			}
		})
	}
}

func TestWaitChainTrimsPrefixAndBoundsReads(t *testing.T) {
	r := &chainReader{alive: true}
	d := &detector{edgeService: r}
	seed := chainSeed()
	r.read = func(q pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
		id := q.Txn.TxnID[0]
		next := id + 1
		if id == 'd' {
			next = 'b'
		}
		return chainEdge(id, next, string(id))
	}
	cycle, complete := d.checkWaitChain(t.Context(), seed)
	require.True(t, complete)
	require.Equal(t, "62 <= 64 <= 63 <= 62", printPathFromRoot(cycle))
	require.False(t, bytes.Equal(seed.waitTxn.TxnID, canonicalDeadlockVictim(cycle).TxnID))
	r.calls = 0
	r.read = func(q pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
		id := q.Txn.TxnID[0]
		if !q.OwnerOnly {
			return pb.GetWaitEdgeResponse{State: pb.WaitEdgeState_Owner, Owner: "other"}
		}
		if id == 'h' {
			return chainEdge(id, 'a', "other")
		}
		return chainEdge(id, id+1, "other")
	}
	cycle, complete = d.checkWaitChain(t.Context(), seed)
	require.Nil(t, cycle)
	require.False(t, complete)
	require.Equal(t, 16, r.calls)
}

func TestContinuedWaitExpiresAndConsumesGrant(t *testing.T) {
	txn := &activeTxn{slowGrantUntil: -1}
	c := lockContext{txn: txn}
	require.False(t, c.continuedWait(0))
	require.Zero(t, txn.slowGrantUntil)
	txn.slowGrantUntil = time.Since(waitClockStart) + time.Hour
	require.True(t, c.continuedWait(0))
	require.False(t, c.continuedWait(0))
	c.result.HasConflict = true
	require.False(t, c.continuedWait(0))
	c.offset = 1
	require.True(t, c.continuedWait(0))
	owner := &remoteLockTable{}
	txn.startRemoteLock(owner)
	require.Same(t, owner, txn.waitOwner)
	txn.startRemoteLock(&remoteLockTable{})
	txn.finishRemoteLock()
	require.Empty(t, txn.waitOwner)
	txn.finishRemoteLock()
	require.Zero(t, txn.remoteInFlight)
}

// Leave the early task in flight until after the regular submission.
// The first read sees a terminal holder. The second edge arrives later.
func TestEarlyWaitCannotConsumeBatch(t *testing.T) {
	r := &chainReader{alive: true}
	d := &detector{edgeService: r, c: make(chan deadlockTxn, 2)}
	d.mu.activeCheckTxn = make(map[string]activeCheck)
	events := waiterEvents{detector: d}
	seed := chainSeed()
	w := newWaiter()
	w.txn = seed.waitTxn
	w.setStatus(blocking)
	w.prompt.stage = promptInitial
	w.waitGeneration.Store(w.txn.WaitGeneration)
	w.lt.Store(seed.table)
	row := []byte("test")
	w.conflictKey.Store(&row)
	w.waitFor = [][]byte{seed.holdTxnID}
	w.holderOrigin = seed.holderOrigin
	until := time.Now().Add(time.Hour)
	d.tryEarlyCheck(w, until, 0)
	d.tryEarlyCheck(w, until, 0)
	require.Len(t, d.c, 1)
	early := <-d.c
	require.Empty(t, d.mu.activeCheckTxn)
	require.True(t, d.mu.earlyActive)
	require.False(t, events.advancePrompt(w, deadlockCheckBatchDelay, false))
	require.Len(t, d.c, 1)
	normal := <-d.c
	require.True(t, normal.earlyUntil.IsZero())
	require.Equal(t, normal.result, w.prompt.result)
	require.Equal(t, checkRunning, w.prompt.result.Load())
	r.read = func(pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
		return pb.GetWaitEdgeResponse{State: pb.WaitEdgeState_Terminal}
	}
	cycle, _, terminal := d.detect(t.Context(), nil, early)
	require.NotNil(t, terminal)
	require.Nil(t, cycle)
	require.Equal(t, checkRunning, w.prompt.result.Load())
	r.read = func(pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse { return chainEdge('b', 'a', "b") }
	cycle, complete := d.checkWaitChain(t.Context(), normal)
	require.True(t, complete)
	require.NotNil(t, cycle)
	d.mu.earlyActive = false
	d.tryEarlyCheck(w, until, 0)
	require.Empty(t, d.c, "a normal check is active")
	delete(d.mu.activeCheckTxn, string(w.txn.TxnID))
	d.mu.closed = true
	d.tryEarlyCheck(w, until, 0)
	require.Empty(t, d.c)
}

func TestWaitEdgeBudgetAndCancellation(t *testing.T) {
	r := &chainReader{alive: true}
	d := &detector{edgeService: r}
	seed := chainSeed()
	seed.earlyUntil = time.Now().Add(time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.read = func(pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
		cancel()
		return pb.GetWaitEdgeResponse{State: pb.WaitEdgeState_Owner, Owner: "other"}
	}
	cycle, complete := d.checkWaitChain(ctx, seed)
	require.Nil(t, cycle)
	require.False(t, complete)
	require.Equal(t, 1, r.calls)
	seed.earlyUntil = time.Now().Add(-time.Hour)
	cycle, complete = d.checkWaitChain(t.Context(), seed)
	require.Nil(t, cycle)
	require.False(t, complete)
	require.Equal(t, 1, r.calls)
}

func TestWaitChainAbortClaimLifetime(t *testing.T) {
	var d detector
	var wg sync.WaitGroup
	id := []byte("victim")
	var applied atomic.Int32
	for range 8 {
		wg.Go(func() {
			if d.claimAbort(id) {
				applied.Add(1)
			}
		})
	}
	wg.Wait()
	require.Equal(t, int32(1), applied.Load())
	d.txnClosed(id)
	require.True(t, d.claimAbort(id))
	d.txnClosed(id)
}

// An unknown route must not suppress the regular graph walk. In particular
// the origin cannot infer a terminal state from an empty local wait list.
func TestWaitEdgeRequiresUnambiguousOrigin(t *testing.T) {
	h := newMapBasedTxnHandler("origin", nil, nil, nil, nil, nil)
	s := service{serviceID: "origin", activeTxnHolder: h}
	q := pb.GetWaitEdgeRequest{ServiceID: s.serviceID, Txn: pb.WaitTxn{CreatedOn: s.serviceID, TxnID: []byte("t")}}
	unknown := func() {
		t.Helper()
		require.Equal(t, pb.WaitEdgeState_Unknown, s.localWaitEdge(q).State)
	}
	unknown()
	txn := h.getActiveTxn(q.Txn.TxnID, true, "")
	defer reuse.Free(txn, nil)
	defer h.deleteActiveTxn(q.Txn.TxnID)
	require.Equal(t, pb.WaitEdgeState_Terminal, s.localWaitEdge(q).State)
	q.ServiceID = "retired"
	unknown()
	q.ServiceID = s.serviceID
	q.OwnerOnly = true
	unknown()
	q.OwnerOnly = false
	txn.Lock()
	unknown()
	txn.Unlock()
	owner := &remoteLockTable{bind: pb.LockTable{ServiceID: "owner"}}
	txn.startRemoteLock(owner)
	require.Equal(t, pb.WaitEdgeState_Owner, s.localWaitEdge(q).State)
	txn.startRemoteLock(nil)
	unknown()
	txn.finishRemoteLock()
	unknown()
	txn.finishRemoteLock()
	txn.handoffWaiters++
	unknown()
	txn.handoffWaiters--
	txn.remoteCutoffs = map[*remoteLockTable]int64{owner: 1}
	unknown()
	txn.remoteCutoffs = nil
	txn.markDeadlockLocked()
	txn.startRemoteLock(owner)
	unknown()
	txn.finishRemoteLock()
	require.Equal(t, pb.WaitEdgeState_Terminal, s.localWaitEdge(q).State)
	q.OwnerOnly = true
	unknown()
	q.OwnerOnly = false
	txn.closing.Store(true)
	unknown()
}

func TestWaitChainHandoffRetainsRegularCheck(t *testing.T) {
	for _, age := range []time.Duration{deadlockCheckBatchDelay, maxProgressDelay} {
		seed := chainSeed()
		d := &detector{c: make(chan deadlockTxn, 1)}
		d.mu.activeCheckTxn = make(map[string]activeCheck)
		events := waiterEvents{detector: d}
		w := newWaiter()
		w.txn = seed.waitTxn
		w.waitFor = [][]byte{seed.holdTxnID}
		w.holderOrigin = seed.holderOrigin
		w.lt.Store(seed.table)
		key := []byte("k")
		w.conflictKey.Store(&key)
		w.prompt = promptCheck{stage: promptInitial, grants: new(atomic.Uint64)}
		require.Equal(t, seed.holderOrigin, w.promptHolder())
		w.prompt.grants.Add(1)
		require.False(t, events.advancePrompt(w, age, false))
		if age < maxProgressDelay {
			require.Empty(t, d.c)
			require.False(t, events.advancePrompt(w, age+deadlockCheckBatchDelay, false))
		}
		require.Len(t, d.c, 1)
		task := <-d.c
		require.Empty(t, task.holderOrigin)
		require.True(t, task.earlyUntil.IsZero())
		require.Equal(t, seed.holdTxnID, task.holdTxnID)
		require.Equal(t, checkRunning, w.prompt.result.Load())
	}
}

func TestWaitChainIgnoredHolderNeedsOriginProof(t *testing.T) {
	for _, reply := range []pb.GetWaitEdgeResponse{
		{}, {State: pb.WaitEdgeState_Owner, Owner: "other"},
		chainEdge('b', 'a', "b"), {State: pb.WaitEdgeState_Terminal},
	} {
		r := &chainReader{alive: true, read: func(pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse { return reply }}
		d := detector{edgeService: r}
		seed := chainSeed()
		seed.earlyUntil = time.Now().Add(time.Hour)
		require.True(t, d.claimAbort(seed.holdTxnID))
		cycle, complete := d.checkWaitChain(context.Background(), seed)
		require.Nil(t, cycle)
		require.Equal(t, reply.State == pb.WaitEdgeState_Terminal, complete)
		require.Equal(t, 1, r.calls)
	}
}

// The owner can receive the abort after the waiter woke and even after
// the original transaction released its locks. Only the latter retires it.
func TestWaitEdgeLateAbortAcrossRelease(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, ss []*service) {
		owner, sender := ss[0], ss[1]
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		blocker, id := []byte("blocker"), []byte("reused")
		defer owner.Unlock(ctx, id, timestamp.Timestamp{})
		defer owner.Unlock(ctx, blocker, timestamp.Timestamp{})
		block := func() (pb.WaitTxn, <-chan error) {
			t.Helper()
			mustAddTestLock(t, ctx, owner, 1, blocker, newTestRows(1), pb.Granularity_Row)
			done := deadlockWaitLock(ctx, owner, id, 1)
			waitWaiters(t, owner, 1, newTestRows(1)[0], 1)
			txn := owner.activeTxnHolder.getActiveTxn(id, false, "")
			txn.RLock()
			defer txn.RUnlock()
			require.Len(t, txn.blockedWaiters, 1)
			wait := txn.blockedWaiters[0].waitTxn()
			wait.WaiterAddress = owner.serviceID
			require.NotZero(t, wait.WaitGeneration)
			return wait, done
		}
		grant := func(done <-chan error) {
			t.Helper()
			require.NoError(t, owner.Unlock(ctx, blocker, timestamp.Timestamp{}))
			require.NoError(t, <-done)
		}
		deliver := func(wait pb.WaitTxn, accepted, claimed bool) {
			t.Helper()
			ok, err := sender.abortRemoteDeadlockTxn(wait)
			require.NoError(t, err)
			require.Equal(t, accepted, ok)
			_, found := owner.deadlockDetector.ignoreTxns.Load(string(id))
			require.Equal(t, claimed, found)
		}

		old, done := block()
		grant(done)
		require.NoError(t, owner.Unlock(ctx, id, timestamp.Timestamp{}))

		mustAddTestLock(t, ctx, owner, 1, id, newTestRows(2), pb.Granularity_Row)
		deliver(old, true, false)
		current, done := block()
		stale := current
		stale.WaiterAddress = "0000000000000000000" + getUUIDFromServiceIdentifier(owner.serviceID)
		deliver(stale, false, false)
		deliver(old, true, false)
		grant(done)
		deliver(current, true, true)
		_, err := owner.Lock(ctx, 1, newTestRows(3), id, newTestRowExclusiveOptions())
		require.ErrorIs(t, err, ErrDeadLockDetected)
	})
}

// A terminal response can race with a new, opposite wait. The hint owns its
// IDs and only one registration can claim it, even across concurrent locks.
func TestTerminalWaitIdentityAndConsumption(t *testing.T) {
	seed := chainSeed()
	seed.earlyUntil = time.Now().Add(time.Hour)
	d := &detector{}
	hint := newTerminalWait(seed)
	require.NotNil(t, hint)
	d.terminal.Store(hint)
	seed.waitTxn.TxnID[0] = 'x'
	seed.holdTxnID[0] = 'y'
	b := chainTxn('b')
	for _, tc := range []struct {
		waiter         pb.WaitTxn
		holder, origin string
	}{
		{chainTxn('a'), "b", "b"},
		{chainTxn('c'), "a", "a"},
		{b, "c", "a"},
		{b, "a", "new-a"},
		{pb.WaitTxn{TxnID: b.TxnID, CreatedOn: "new-b"}, "a", "a"},
	} {
		require.Nil(t, d.takeTerminal(tc.waiter, []byte(tc.holder), tc.origin))
	}
	var claimed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if d.takeTerminal(b, []byte("a"), "a") == hint {
				claimed.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), claimed.Load())
	require.Nil(t, d.terminal.Load())
	seed = chainSeed()
	seed.earlyUntil = time.Now().Add(-time.Hour)
	d.terminal.Store(newTerminalWait(seed))
	require.Nil(t, d.takeTerminal(b, []byte("a"), "a"))
	require.Nil(t, d.terminal.Load())
	seed.holdTxnID = make([]byte, 17)
	require.Nil(t, newTerminalWait(seed))
}

// B waits for A behind other waiters. A's previous Terminal(B) may only
// schedule local owner reads for the old generation of A, never a redirect.
func TestTerminalWaitLocalRevalidation(t *testing.T) {
	for _, mode := range []string{"cycle", "requeued", "third txn", "redirect", "unknown", "busy", "expired"} {
		t.Run(mode, func(t *testing.T) {
			r := &chainReader{alive: true}
			d := &detector{edgeService: r, c: make(chan deadlockTxn, 2)}
			d.mu.activeCheckTxn = make(map[string]activeCheck)
			events := waiterEvents{detector: d}
			s := chainSeed()
			// The synthetic seed is B -> A. The earlier terminal probe was A -> B.
			prev := deadlockTxn{waitTxn: chainEdge('b', 'a', "s").Waiter, holderOrigin: "a", holdTxnID: []byte("a"), earlyUntil: time.Now().Add(time.Minute)}
			d.terminal.Store(newTerminalWait(prev))
			w := newWaiter()
			w.txn = s.waitTxn
			w.setStatus(blocking)
			w.waitAt.Store(time.Now().Add(time.Hour))
			w.waitGeneration.Store(s.waitTxn.WaitGeneration)
			w.lt.Store(s.table)
			key := []byte("key")
			w.conflictKey.Store(&key)
			w.waitFor = [][]byte{s.holdTxnID}
			w.holderOrigin = s.holderOrigin
			w.prompt.stage = promptInitial
			c := &lockContext{ctx: t.Context(), w: w, waitTxn: w.txn, result: pb.Result{ConflictTxn: s.holdTxnID, Waiters: 2}}
			d.mu.earlyActive = mode == "busy"
			if mode == "expired" {
				c.lockWaitDeadline = time.Now().Add(-time.Second)
			}
			events.tryEarlyCheck(c, false)
			require.Nil(t, d.terminal.Load())
			require.Equal(t, promptInitial, w.prompt.stage)
			if mode != "busy" && mode != "expired" {
				require.Len(t, d.c, 1)
				early := <-d.c
				require.Equal(t, prev.waitTxn.WaitGeneration, early.reverseGeneration)
				require.Equal(t, s.waitTxn.WaitGeneration, early.waitTxn.WaitGeneration)
				require.False(t, early.earlyUntil.After(prev.earlyUntil))
				r.read = func(q pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
					require.True(t, q.OwnerOnly)
					require.Equal(t, "s", q.ServiceID)
					require.Equal(t, prev.waitTxn.WaitGeneration, q.Txn.WaitGeneration)
					edge := chainEdge('b', 'a', "s")
					switch mode {
					case "requeued":
						if r.calls == 2 {
							edge.Waiter.WaitGeneration++
						}
					case "third txn":
						edge.Holder = chainTxn('c')
					case "redirect":
						return pb.GetWaitEdgeResponse{State: pb.WaitEdgeState_Owner, Owner: "other"}
					case "unknown":
						return pb.GetWaitEdgeResponse{}
					}
					return edge
				}
				cycle, retry, next := d.detect(t.Context(), nil, early)
				require.Nil(t, next)
				require.False(t, retry)
				require.Equal(t, mode == "cycle", cycle != nil)
				require.LessOrEqual(t, r.calls, 2)
			}
			require.Empty(t, d.c)
			require.False(t, events.advancePrompt(w, deadlockCheckBatchDelay, false))
			require.Len(t, d.c, 1)
			normal := <-d.c
			require.Zero(t, normal.reverseGeneration)
			require.True(t, normal.earlyUntil.IsZero())
		})
	}
}
