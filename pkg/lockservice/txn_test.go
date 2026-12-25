// Copyright 2023 Matrix Origin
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
	"errors"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type retryableUnlockTestTable struct {
	bind      pb.LockTable
	calls     int
	failFirst bool
}

func (l *retryableUnlockTestTable) lock(
	context.Context,
	*activeTxn,
	[][]byte,
	LockOptions,
	func(pb.Result, error),
) {
	panic("unexpected lock")
}

func (l *retryableUnlockTestTable) unlock(
	*activeTxn,
	*cowSlice,
	timestamp.Timestamp,
	...pb.ExtraMutation,
) {
	panic("expected context-aware unlock")
}

func (l *retryableUnlockTestTable) unlockWithContext(
	_ context.Context,
	_ *activeTxn,
	_ *cowSlice,
	_ timestamp.Timestamp,
	_ ...pb.ExtraMutation,
) error {
	l.calls++
	if l.failFirst && l.calls == 1 {
		return context.DeadlineExceeded
	}
	return nil
}

func (l *retryableUnlockTestTable) getLock(context.Context, []byte, pb.WaitTxn, func(Lock)) error {
	panic("unexpected getLock")
}

func (l *retryableUnlockTestTable) getLockHolder(
	context.Context,
	[]byte,
) (pb.WaitTxn, bool, error) {
	return pb.WaitTxn{}, false, errors.New("unexpected getLockHolder")
}

func (l *retryableUnlockTestTable) getBind() pb.LockTable { return l.bind }

func (l *retryableUnlockTestTable) close(closeReason) {}

func TestLockAdded(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("t1")
		fsp := newFixedSlicePool(2)
		txn := newActiveTxn(id, string(id), fsp, "")
		defer reuse.Free(txn, nil)

		err := txn.lockAdded(0, pb.LockTable{Table: 1}, [][]byte{[]byte("k1")}, getLogger(""))
		assert.NoError(t, err)
		err = txn.lockAdded(0, pb.LockTable{Table: 1}, [][]byte{[]byte("k11")}, getLogger(""))
		assert.NoError(t, err)
		err = txn.lockAdded(0, pb.LockTable{Table: 2}, [][]byte{[]byte("k2"), []byte("k22")}, getLogger(""))
		assert.NoError(t, err)
		assert.Equal(t, 2, len(txn.getHoldLocksLocked(0).tableKeys))

		sp := txn.getHoldLocksLocked(0).tableKeys[1]
		s := sp.slice()
		defer s.unref()
		assert.Equal(t, 2, s.len())

		sp2 := txn.getHoldLocksLocked(0).tableKeys[2]
		s2 := sp2.slice()
		defer s2.unref()
		assert.Equal(t, 2, s2.len())
	})
}

func TestCleanupOnlyLockStateTransitions(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("t1")
		bind := pb.LockTable{Group: 0, Table: 1}
		logger := getLogger("")
		txn := newActiveTxn(id, string(id), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)

		key1 := []byte("k1")
		key2 := []byte("k2")
		require.NoError(t, txn.recordRemoteLocks(
			bind, [][]byte{key1}, logger, false, false))

		holder := txn.getHoldLocksLocked(bind.Group)
		require.Contains(t, holder.tableKeys, bind.Table,
			"cleanup-only locks must remain available to transaction close")
		require.Contains(t, holder.uncertainLockKeys[bind.Table], string(key1))

		// A successful retry promotes the row to a confirmed holder.
		require.NoError(t, txn.lockAdded(
			bind.Group, bind, [][]byte{key1}, logger))
		require.Nil(t, holder.uncertainLockKeys)

		// A later failed retry must not downgrade a row already confirmed held.
		require.NoError(t, txn.recordRemoteLocks(
			bind, [][]byte{key1, key2}, logger, false, false))
		require.NotContains(t, holder.uncertainLockKeys[bind.Table], string(key1))
		require.Contains(t, holder.uncertainLockKeys[bind.Table], string(key2))

		require.NoError(t, holder.replaceLockKeys(bind.Table, map[string]struct{}{string(key2): {}}, nil))
		require.Nil(t, holder.uncertainLockKeys)
	})
}

func TestLockAddedThatShouldFail(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("t1")
		fsp := newFixedSlicePool(2)
		txn := newActiveTxn(id, string(id), fsp, "")
		defer reuse.Free(txn, nil)
		err := txn.lockAdded(0, pb.LockTable{Table: 1}, [][]byte{[]byte("k2"), []byte("k22"), []byte("k222")}, getLogger(""))
		assert.Error(t, err)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade))
	})
}

func TestLockTableBindTouchedTracksFenceIntentOnly(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("t1")
		fsp := newFixedSlicePool(2)
		txn := newActiveTxn(id, string(id), fsp, "")
		defer reuse.Free(txn, nil)

		bind := pb.LockTable{Group: 0, Table: 1, ServiceID: "s1", Version: 1}
		assert.True(t, txn.lockTableBindTouched(bind, nil))
		assert.False(t, txn.lockTableBindTouched(bind, nil))

		h := txn.getHoldLocksLocked(bind.Group)
		assert.Empty(t, h.tableBinds)
		assert.Equal(t, bind, h.tableBindIntents[bind.Table].bind)

		refs := make(map[uint32]map[uint64]uint64)
		txn.incLockTableRef(refs, bind.ServiceID)
		assert.Equal(t, uint64(1), refs[bind.Group][bind.Table])

		changed := bind
		changed.Version++
		assert.True(t, txn.fenceByBindChanged(changed, getLogger("")))
		assert.True(t, txn.isFenced())

		txn.reset()
		assert.Empty(t, txn.lockHolders)
	})
}

func TestFetchWhoWaitingMeSkipsInactiveWaiters(t *testing.T) {
	reuse.RunReuseTests(func() {
		logger := getLogger("")
		bind := pb.LockTable{Group: 0, Table: 1, ServiceID: "owner"}
		key := []byte("key")
		holderID := []byte("holder")

		txn := newActiveTxn(holderID, string(holderID), newFixedSlicePool(2), "")
		defer reuse.Free(txn, nil)
		require.NoError(t, txn.lockAdded(0, bind, [][]byte{key}, logger))

		lt := newLocalLockTable(
			bind,
			nil,
			nil,
			runtime.DefaultRuntime().Clock(),
			nil,
			logger,
		).(*localLockTable)

		holders := newHolders()
		holders.add(pb.WaitTxn{TxnID: holderID, CreatedOn: "origin"})
		waiterQueue := newWaiterQueue()
		waiterQueue.init(logger)

		completedWaiter := acquireWaiter(pb.WaitTxn{TxnID: []byte("completed")}, "test", logger)
		completedWaiter.setStatus(completed)
		defer completedWaiter.close("test", logger)

		notifiedWaiter := acquireWaiter(pb.WaitTxn{TxnID: []byte("notified")}, "test", logger)
		notifiedWaiter.setStatus(notified)
		defer notifiedWaiter.close("test", logger)

		blockingWaiter := acquireWaiter(pb.WaitTxn{TxnID: []byte("blocking")}, "test", logger)
		blockingWaiter.setStatus(blocking)
		defer blockingWaiter.close("test", logger)

		waiterQueue.put(completedWaiter, notifiedWaiter, blockingWaiter)
		defer func() {
			removed, _ := waiterQueue.remove(completedWaiter)
			require.True(t, removed)
			removed, _ = waiterQueue.remove(notifiedWaiter)
			require.True(t, removed)
			removed, _ = waiterQueue.remove(blockingWaiter)
			require.True(t, removed)
		}()

		lt.mu.store.Add(key, Lock{
			value:    flagLockRow | flagLockExclusiveMode,
			createAt: time.Now(),
			holders:  holders,
			waiters:  waiterQueue,
		})

		var waitingTxnIDs [][]byte
		ok, err := txn.fetchWhoWaitingMe(
			context.Background(),
			"origin",
			holderID,
			func(waitTxn pb.WaitTxn, waiterAddress string) bool {
				waitingTxnIDs = append(waitingTxnIDs, waitTxn.TxnID)
				assert.Equal(t, bind.ServiceID, waiterAddress)
				return true
			},
			func(_ context.Context, group uint32, table uint64) (lockTable, error) {
				assert.Equal(t, bind.Group, group)
				assert.Equal(t, bind.Table, table)
				return lt, nil
			},
		)

		assert.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, [][]byte{[]byte("blocking")}, waitingTxnIDs)
	})
}

func TestClose(t *testing.T) {
	reuse.RunReuseTests(func() {
		events := newWaiterEvents(1, nil, nil, time.Second, nil, getLogger(""))
		defer events.close()

		id := []byte("t1")
		fsp := newFixedSlicePool(2)
		txn := newActiveTxn(id, string(id), fsp, "")
		tables := map[uint64]lockTable{
			1: newLocalLockTable(pb.LockTable{Table: 1}, nil, events, runtime.DefaultRuntime().Clock(), nil, getLogger("")),
			2: newLocalLockTable(pb.LockTable{Table: 2}, nil, events, runtime.DefaultRuntime().Clock(), nil, getLogger("")),
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()

		tables[1].lock(ctx, txn, [][]byte{[]byte("k1")}, LockOptions{}, func(r pb.Result, err error) {
			assert.NoError(t, err)
		})

		tables[2].lock(ctx, txn, [][]byte{[]byte("k2")}, LockOptions{}, func(r pb.Result, err error) {
			assert.NoError(t, err)
		})

		txn.close(
			txn.txnID,
			timestamp.Timestamp{},
			func(group uint32, table uint64) (lockTable, error) {
				return tables[table], nil
			},
			getLogger(""),
		)
		assert.Empty(t, txn.txnID)
		assert.Empty(t, txn.txnKey)
		assert.Empty(t, txn.blockedWaiters)
		assert.Empty(t, txn.getHoldLocksLocked(0).tableKeys)
		assert.Empty(t, txn.getHoldLocksLocked(0).tableBinds)
		assert.Equal(t, 0, tables[1].(*localLockTable).mu.store.Len())
		assert.Equal(t, 0, tables[2].(*localLockTable).mu.store.Len())
	})
}

func TestCloseWithoutFreeWithContextRetriesOnlyFailedTables(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("unknown-commit")
		txn := newActiveTxn(id, string(id), newFixedSlicePool(2), "")
		defer reuse.Free(txn, nil)

		tables := map[uint64]*retryableUnlockTestTable{
			1: {bind: pb.LockTable{Group: 0, Table: 1}},
			2: {bind: pb.LockTable{Group: 0, Table: 2}, failFirst: true},
		}
		require.NoError(t, txn.lockAdded(0, tables[1].bind, [][]byte{[]byte("k1")}, getLogger("")))
		require.NoError(t, txn.lockAdded(0, tables[2].bind, [][]byte{[]byte("k2")}, getLogger("")))

		err := txn.closeWithoutFreeWithContext(
			context.Background(),
			id,
			timestamp.Timestamp{},
			func(_ uint32, table uint64) (lockTable, error) {
				return tables[table], nil
			},
			getLogger(""),
		)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 1, tables[1].calls)
		require.Equal(t, 1, tables[2].calls)
		holder := txn.getHoldLocksLocked(0)
		require.NotContains(t, holder.tableKeys, uint64(1))
		require.Contains(t, holder.tableKeys, uint64(2))

		require.NoError(t, txn.closeWithoutFreeWithContext(
			context.Background(),
			id,
			timestamp.Timestamp{},
			func(_ uint32, table uint64) (lockTable, error) {
				return tables[table], nil
			},
			getLogger(""),
		))
		require.Equal(t, 1, tables[1].calls, "successful tables must not be replayed")
		require.Equal(t, 2, tables[2].calls)
		require.Empty(t, txn.lockHolders)
	})
}

func TestRetryableCloseReleasesBlockedWaiterOnce(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("waiting-transaction")
		txn := newActiveTxn(id, string(id), newFixedSlicePool(2), "")
		defer reuse.Free(txn, nil)
		w := acquireWaiter(pb.WaitTxn{TxnID: id}, "", nil)
		defer func() {
			w.disableNotify()
			w.close("test cleanup", nil)
		}()
		txn.setBlocked(w, getLogger(""))

		closeTxn := func() error {
			return txn.closeWithoutFreeWithContext(context.Background(), id,
				timestamp.Timestamp{}, func(uint32, uint64) (lockTable, error) {
					return nil, nil
				}, getLogger(""))
		}
		require.NoError(t, closeTxn())
		select {
		case result := <-w.c:
			require.ErrorIs(t, result.err, ErrTxnNotFound)
		default:
			t.Fatal("blocked waiter was not notified")
		}
		require.Empty(t, txn.blockedWaiters)
		require.NoError(t, closeTxn())
		require.Equal(t, int32(1), w.refCount.Load(), "retry must preserve the waiter's own reference")
	})
}

func TestCloseWithoutFreeWithContextReturnsCanceledLookup(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("canceled-lookup")
		txn := newActiveTxn(id, string(id), newFixedSlicePool(2), "")
		defer reuse.Free(txn, nil)

		bind := pb.LockTable{Group: 0, Table: 1}
		require.NoError(t, txn.lockAdded(0, bind, [][]byte{[]byte("k1")}, getLogger("")))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := txn.closeWithoutFreeWithContext(
			ctx,
			id,
			timestamp.Timestamp{},
			func(uint32, uint64) (lockTable, error) {
				return nil, ctx.Err()
			},
			getLogger(""),
		)
		require.ErrorIs(t, err, context.Canceled)
		require.Contains(t, txn.getHoldLocksLocked(0).tableKeys, bind.Table,
			"canceled cleanup must retain the table for a later retry")
	})
}

func TestExactLockKeysAcrossSegments(t *testing.T) {
	reuse.RunReuseTests(func() {
		fsp := newFixedSlicePool(2)
		defer func() { require.Equal(t, fsp.acquireV.Load(), fsp.releaseV.Load()) }()
		txn := newActiveTxn([]byte("txn"), "txn", fsp, "")
		defer reuse.Free(txn, nil)
		bind := pb.LockTable{Table: 1}
		logger := getLogger("")
		keys := [][]byte{{1}, {2}, {3}, {4}, {5}, {6}, {7}}
		require.NoError(t, txn.addLocks(0, bind, keys[:3], nil, logger, true, true))
		h := txn.getHoldLocksLocked(0)
		early := h.tableKeys[1].slice()
		defer early.unref()
		require.NoError(t, txn.addLocks(0, bind, keys[3:], nil, logger, false, true))
		require.True(t, moerr.IsMoErrCode(txn.lockAdded(0, bind, [][]byte{{8}}, logger), moerr.ErrLockNeedUpgrade))
		full := h.tableKeys[1].slice()
		defer full.unref()
		require.Equal(t, keys, full.all())
		for p := full; p != nil; p = p.prev {
			require.LessOrEqual(t, p.cap(), 2)
		}
		var visited [][]byte
		full.iter(func(key []byte) bool {
			visited = append(visited, key)
			return len(visited) < 3
		})
		require.Equal(t, keys[:3], visited)
		require.Len(t, h.uncertainLockKeys[1], 4)
		for range 10 {
			require.NoError(t, txn.addLocks(0, bind, keys, nil, logger, false, true))
		}
		require.Equal(t, len(keys), h.tableKeys[1].mustGet().totalLen())
		removed := map[string]struct{}{string(keys[1]): {}, string(keys[4]): {}}
		current := h.tableKeys[1]
		err := h.replaceLockKeys(bind.Table, removed, [][]byte{{8}, {9}})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade))
		require.Same(t, current, h.tableKeys[1])
		require.Equal(t, keys, current.mustGet().all())
		require.Contains(t, h.uncertainLockKeys[1], string(keys[4]))
		require.NoError(t, h.replaceLockKeys(bind.Table, removed, nil))
		retained := h.tableKeys[1].slice()
		require.Equal(t, [][]byte{{1}, {3}, {4}, {6}, {7}}, retained.all())
		retained.unref()
		require.Len(t, h.uncertainLockKeys[1], 3)
		require.Equal(t, keys[:3], early.all())
		require.Equal(t, keys, full.all())
	})
}

func TestRejectedIntentKeepsPriorLockEvidence(t *testing.T) {
	reuse.RunReuseTests(func() {
		for _, tc := range []string{"first", "overlap", "both-rejected", "held", "uncertain", "replaced", "fenced", "proxy-uncertain", "proxy-cancel"} {
			t.Run(tc, func(t *testing.T) {
				txn := newActiveTxnLocked([]byte("t"), "t", newFixedSlicePool(8), "")
				defer func() { txn.Unlock(); reuse.Free(txn, nil) }()
				bind := pb.LockTable{Group: 3, Table: 9, ServiceID: "old", Version: 1}
				remote := &remoteLockTable{bind: bind}
				var table lockTable = remote
				if tc == "proxy-uncertain" || tc == "proxy-cancel" {
					table = newLockTableProxy("s2", remote, getLogger(""))
				}
				require.True(t, txn.lockTableBindTouched(bind, table))
				if tc != "proxy-cancel" {
					txn.beginRemoteAttempt(remote)
				}
				switch tc {
				case "overlap", "both-rejected":
					require.False(t, txn.lockTableBindTouched(bind, remote))
					txn.beginRemoteAttempt(remote)
				case "held":
					require.NoError(t, txn.recordRemoteLocks(bind, [][]byte{{1}}, getLogger(""), true, false))
				case "proxy-cancel":
					ctx, cancel := context.WithCancel(t.Context())
					cancel()
					table.lock(ctx, txn, [][]byte{{1}}, LockOptions{LockOptions: newTestRowExclusiveOptions()}, func(_ pb.Result, err error) { require.ErrorIs(t, err, context.Canceled) })
					require.Empty(t, txn.lockHolders[bind.Group].tableBindIntents)
					return
				case "proxy-uncertain":
					require.False(t, txn.lockTableBindTouched(bind, table))
					txn.beginRemoteAttempt(remote)
					txn.retainRemoteCleanup(remote, 123)
				case "uncertain":
					txn.retainRemoteCleanup(remote, 123)
				case "replaced":
					remote = &remoteLockTable{bind: bind}
				case "fenced":
					txn.markFenced()
				}
				deferred := txn.rejectRemoteAttempt(remote)
				require.Equal(t, tc == "overlap" || tc == "both-rejected", deferred)
				if tc == "both-rejected" {
					require.False(t, txn.rejectRemoteAttempt(remote))
				}
				bind.Version++
				txn.fenceByBindChangedLocked(bind, getLogger(""))
				require.Equal(t, tc != "first" && tc != "both-rejected", txn.isFenced())
			})
		}
	})
}

func TestProxyBatchRejectionOnlyDiscardsUnownedBinding(t *testing.T) {
	reuse.RunReuseTests(func() {
		for _, tc := range []string{"rejected", "other-batch", "other-rpc", "held", "uncertain", "unrelated-proxy"} {
			t.Run(tc, func(t *testing.T) {
				txn := newActiveTxnLocked([]byte("t"), "t", newFixedSlicePool(8), "")
				defer func() { txn.proxyWaits = nil; txn.Unlock(); reuse.Free(txn, nil) }()
				bind := pb.LockTable{Group: 3, Table: 9, ServiceID: "old", Version: 1}
				remote := &remoteLockTable{bind: bind}
				proxy := newLockTableProxy("peer", remote, getLogger("")).(*localLockTableProxy)
				txn.lockTableBindTouched(bind, proxy)
				batch := &sharedOps{proxy: proxy}
				batch.rejected.Store(true)
				txn.proxyWaits = []*sharedOps{batch}
				switch tc {
				case "other-batch":
					txn.proxyWaits = append(txn.proxyWaits, &sharedOps{proxy: proxy})
				case "other-rpc":
					txn.beginRemoteAttempt(remote)
				case "held":
					require.NoError(t, txn.lockAdded(bind.Group, bind, [][]byte{{1}}, getLogger("")))
				case "uncertain":
					txn.retainRemoteCleanup(remote, 123)
				case "unrelated-proxy":
					batch.proxy = newLockTableProxy("peer", remote, getLogger("")).(*localLockTableProxy)
				}
				bind.Version++
				mustFence := tc != "rejected"
				require.Equal(t, mustFence, txn.fenceByBindChangedLocked(bind, getLogger("")))
				_, retained := txn.lockHolders[bind.Group].tableBindIntents[bind.Table]
				require.Equal(t, mustFence, retained)
			})
		}
	})
}

type waitSnapshotTable struct {
	retryableUnlockTestTable
	lookup func(func(Lock)) error
}

func (l *waitSnapshotTable) getLock(_ context.Context, _ []byte, _ pb.WaitTxn, fn func(Lock)) error {
	return l.lookup(fn)
}

func TestFetchWhoWaitingMeSnapshotLifetime(t *testing.T) {
	for _, tc := range []string{"closing", "list", "cycle", "revalidate", "error"} {
		t.Run(tc, func(t *testing.T) {
			logger := getLogger("")
			s := &service{
				serviceID:       "origin",
				activeTxnHolder: newMapBasedTxnHandler("origin", logger, newFixedSlicePool(2), nil, nil, nil),
				tableGroups:     &lockTableHolders{holders: make(map[uint32]*lockTableHolder), logger: logger},
			}
			id := []byte("holder")
			txn := s.activeTxnHolder.getActiveTxn(id, true, "")
			defer reuse.Free(txn, nil)
			bind := pb.LockTable{Table: 1, ServiceID: s.serviceID}
			require.NoError(t, txn.lockAdded(0, bind, [][]byte{{1}, {2}}, logger))
			keys := txn.lockHolders[0].tableKeys[1].slice()
			defer keys.unref()
			w := acquireWaiter(pb.WaitTxn{TxnID: []byte("waiter"), CreatedOn: s.serviceID}, "test", logger)
			w.setStatus(blocking)
			defer w.close("test", logger)
			q := newWaiterQueue()
			q.init(logger)
			q.put(w)
			defer q.remove(w)
			lt := &waitSnapshotTable{}
			lt.bind = bind
			calls := 0
			lt.lookup = func(fn func(Lock)) error {
				calls++
				if tc == "closing" {
					txn.closing.Store(true)
					if calls == 2 {
						fn(Lock{waiters: q})
					}
					return nil
				}
				// The first lookup has already streamed an edge. Retire the
				// holder and recycle the same address and ID before returning.
				fn(Lock{waiters: q})
				txn.Lock()
				txn.reset()
				txn.txnID, txn.txnKey = id, string(id)
				txn.Unlock()
				if tc == "error" {
					return context.Canceled
				}
				return nil
			}
			s.tableGroups.set(0, 1, lt)
			switch tc {
			case "cycle", "revalidate":
				holder := txn.toWaitTxn(s.serviceID, false)
				graph := &waiters{}
				graph.reset(deadlockTxn{holdTxnID: w.txn.TxnID, waitTxn: holder})
				if tc == "revalidate" {
					target := w.waitTxn()
					target.WaiterAddress = s.serviceID
					graph.target = &target
				}
				ok, err := s.fetchTxnWaitingList(context.Background(), holder, graph)
				require.NoError(t, err)
				require.True(t, ok)
				require.Nil(t, graph.deadlock)
				require.Empty(t, graph.current().children)
				require.False(t, graph.matched)
			default:
				ok, list, err := s.GetWaitingList(context.Background(), id)
				if tc == "closing" {
					require.NoError(t, err)
					require.True(t, ok)
					require.Len(t, list, 1)
					require.Equal(t, 2, calls)
					return
				}
				if tc == "error" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.NoError(t, err)
				}
				require.False(t, ok)
				require.Empty(t, list)
			}
			require.Equal(t, 1, calls)
			require.Equal(t, int32(1), keys.atomic.ref.Load())
		})
	}
}
