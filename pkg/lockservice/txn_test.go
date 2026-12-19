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
	"strconv"
	"testing"
	"time"
	"unsafe"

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

func TestTableLockHolderKeepsCommonAllocationCompact(t *testing.T) {
	require.Equal(
		t,
		uintptr(4)*unsafe.Sizeof(uintptr(0)),
		unsafe.Sizeof(tableLockHolder{}),
	)

	holder := &tableLockHolder{}
	require.Nil(t, holder.extra)
	require.Nil(t, holder.nonCoarsenableTables())
	require.Nil(t, holder.coarsenedTables())
	require.Nil(t, holder.ownerLocalWaitSnapshots())
	require.Nil(t, holder.remoteUnlockRequiredTables())
	require.Nil(t, holder.uncertainLockKeys())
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

func TestCatalogNameLedgerBounds(t *testing.T) {
	const nameTable = 17
	for _, tc := range []struct {
		name  string
		bind  pb.LockTable
		limit int
		want  int
	}{
		{"catalog", pb.LockTable{Table: nameTable}, 2, minCatalogNameKeys},
		{"larger-config", pb.LockTable{Table: nameTable}, 2048, 2048},
		{"row-shard", pb.LockTable{Table: nameTable, OriginTable: 23, Sharding: pb.Sharding_ByRow}, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &service{fsp: newFixedSlicePool(tc.limit)}
			WithCatalogNameTables(nameTable-1, nameTable)(s)
			txn := activeTxn{fsp: s.fsp}
			keys := make([][]byte, tc.want)
			for i := range keys {
				keys[i] = []byte(strconv.Itoa(i))
			}
			ledger, err := txn.newLockKeys(tc.bind, keys[:1])
			require.NoError(t, err)
			defer ledger.close()
			require.NoError(t, ledger.append(keys[1:]))
			err = ledger.append([][]byte{[]byte("overflow")})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockCapacityExceeded), "%v", err)
			require.Equal(t, keys, ledger.mustGet().all())
		})
	}
}

func TestLockAdded(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("t1")
		fsp := newFixedSlicePool(2)
		txn := newActiveTxn(id, string(id), fsp, "")
		defer reuse.Free(txn, nil)

		err := txn.lockAdded(0, pb.LockTable{Table: 1}, [][]byte{[]byte("k1")}, pb.LockOptions{}, getLogger(""))
		assert.NoError(t, err)
		err = txn.lockAdded(0, pb.LockTable{Table: 1}, [][]byte{[]byte("k11")}, pb.LockOptions{}, getLogger(""))
		assert.NoError(t, err)
		err = txn.lockAdded(0, pb.LockTable{Table: 2}, [][]byte{[]byte("k2"), []byte("k22")}, pb.LockOptions{}, getLogger(""))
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
		require.NoError(t, txn.lockAddedForCleanup(
			bind.Group, bind, [][]byte{key1}, pb.LockOptions{}, logger))

		holder := txn.getHoldLocksLocked(bind.Group)
		require.Contains(t, holder.tableKeys, bind.Table,
			"cleanup-only locks must remain available to transaction close")
		require.Contains(t, holder.uncertainLockKeys()[bind.Table], string(key1))

		// A successful retry promotes the row to a confirmed holder.
		require.NoError(t, txn.lockAdded(
			bind.Group, bind, [][]byte{key1}, pb.LockOptions{}, logger))
		require.Nil(t, holder.uncertainLockKeys())

		// A later failed retry must not downgrade a row already confirmed held.
		require.NoError(t, txn.lockAddedForCleanup(
			bind.Group, bind, [][]byte{key1, key2}, pb.LockOptions{}, logger))
		require.NotContains(t, holder.uncertainLockKeys()[bind.Table], string(key1))
		require.Contains(t, holder.uncertainLockKeys()[bind.Table], string(key2))

		// The current range-merge path replaces the complete transaction ledger
		// atomically; stale cleanup-only state must follow that representation.
		require.NoError(t, txn.replaceLocks(
			bind.Group, bind, [][]byte{[]byte("k3")}, logger))
		require.Nil(t, holder.uncertainLockKeys())
	})
}

func TestLockAddedThatShouldFail(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("t1")
		fsp := newFixedSlicePool(2)
		txn := newActiveTxn(id, string(id), fsp, "")
		defer reuse.Free(txn, nil)
		err := txn.lockAdded(0, pb.LockTable{Table: 1}, [][]byte{[]byte("k2"), []byte("k22"), []byte("k222")}, pb.LockOptions{}, getLogger(""))
		assert.Error(t, err)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrLockCapacityExceeded))
	})
}

func TestCoarsenLockRequestUsesTransactionTableState(t *testing.T) {
	reuse.RunReuseTests(func() {
		fsp := newFixedSlicePool(32)
		txn := newActiveTxn([]byte("t1"), "t1", fsp, "")
		defer reuse.Free(txn, nil)
		bind := pb.LockTable{Group: 1, Table: 10}
		require.NoError(t, txn.lockAdded(
			bind.Group,
			bind,
			[][]byte{[]byte("b"), []byte("d")},
			pb.LockOptions{},
			getLogger(""),
		))

		exclusive := pb.LockOptions{
			Granularity: pb.Granularity_Row,
			Mode:        pb.LockMode_Exclusive,
		}
		rows := [][]byte{[]byte("f")}
		gotRows, gotOpts, replace := txn.coarsenLockRequest(
			bind.Group, bind.Table, rows, exclusive, 3)
		require.False(t, replace)
		require.Equal(t, rows, gotRows)
		require.Equal(t, pb.Granularity_Row, gotOpts.Granularity)

		gotRows, gotOpts, replace = txn.coarsenLockRequest(
			bind.Group,
			bind.Table,
			[][]byte{[]byte("f"), []byte("a")},
			exclusive,
			3,
		)
		require.True(t, replace)
		require.Equal(t, pb.Granularity_Range, gotOpts.Granularity)
		require.Equal(t, [][]byte{[]byte("a"), []byte("f")}, gotRows)

		// Budgets are isolated by physical table and lock group. A first large
		// request is still bounded without consulting planner cardinality.
		gotRows, gotOpts, replace = txn.coarsenLockRequest(
			bind.Group,
			bind.Table+1,
			[][]byte{[]byte("z"), []byte("x"), []byte("y"), []byte("w")},
			exclusive,
			3,
		)
		require.True(t, replace)
		require.Equal(t, pb.Granularity_Range, gotOpts.Granularity)
		require.Equal(t, [][]byte{[]byte("w"), []byte("z")}, gotRows)

		shared := exclusive
		shared.Mode = pb.LockMode_Shared
		sharedRows := [][]byte{[]byte("a"), []byte("z")}
		gotRows, gotOpts, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table, sharedRows, shared, 3)
		require.False(t, replace)
		require.Equal(t, pb.Granularity_Row, gotOpts.Granularity)
		require.Equal(t, sharedRows, gotRows)

		sharded := exclusive
		sharded.Sharding = pb.Sharding_ByRow
		shardedRows := [][]byte{[]byte("z")}
		gotRows, _, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table, shardedRows, sharded, 2)
		require.False(t, replace)
		require.Equal(t, shardedRows, gotRows)

		rangeOptions := exclusive
		rangeOptions.Granularity = pb.Granularity_Range
		gotRows, gotOpts, replace = txn.coarsenLockRequest(
			bind.Group,
			bind.Table,
			[][]byte{[]byte("e"), []byte("h")},
			rangeOptions,
			3,
		)
		require.True(t, replace)
		require.Equal(t, pb.Granularity_Range, gotOpts.Granularity)
		require.Equal(t, [][]byte{[]byte("b"), []byte("h")}, gotRows)

		// Invalid inputs remain invalid so validation stays in the lock-table
		// layer; coarsening must not silently repair them.
		malformedRange := [][]byte{[]byte("e")}
		gotRows, _, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table, malformedRange, rangeOptions, 1)
		require.False(t, replace)
		require.Equal(t, malformedRange, gotRows)
		unsupported := exclusive
		unsupported.Granularity = pb.Granularity(99)
		gotRows, _, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table, rows, unsupported, 1)
		require.False(t, replace)
		require.Equal(t, rows, gotRows)

		// Re-entrant duplicates add no physical ownership, so crossing the naive
		// held-plus-requested count must not widen them into a range.
		duplicates := [][]byte{[]byte("q"), []byte("q"), []byte("q"), []byte("q")}
		gotRows, gotOpts, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table+2, duplicates, exclusive, 3)
		require.False(t, replace)
		require.Equal(t, pb.Granularity_Row, gotOpts.Granularity)
		require.Equal(t, [][]byte{[]byte("q")}, gotRows)

		// The same rule applies to rows already retained by the transaction. An
		// exact re-lock does not consume budget and must stay exact even when a
		// naive cardinality sum crosses the configured limit.
		reentrant := [][]byte{[]byte("b"), []byte("b")}
		gotRows, gotOpts, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table, reentrant, exclusive, 3)
		require.False(t, replace)
		require.Equal(t, pb.Granularity_Row, gotOpts.Granularity)
		require.Empty(t, gotRows)
	})
}

func TestCommittedCoarseningRemainsMonotonicAcrossBatches(t *testing.T) {
	reuse.RunReuseTests(func() {
		txn := newActiveTxn([]byte("t1"), "t1", newFixedSlicePool(32), "")
		defer reuse.Free(txn, nil)
		bind := pb.LockTable{Group: 1, Table: 10}
		exclusive := pb.LockOptions{
			Granularity: pb.Granularity_Row,
			Mode:        pb.LockMode_Exclusive,
		}
		require.NoError(t, txn.lockAdded(
			bind.Group,
			bind,
			[][]byte{[]byte("b"), []byte("d"), []byte("f")},
			exclusive,
			getLogger(""),
		))

		rows, opts, replace := txn.coarsenLockRequest(
			bind.Group, bind.Table, [][]byte{[]byte("h")}, exclusive, 3)
		require.True(t, replace)
		require.Equal(t, pb.Granularity_Range, opts.Granularity)
		require.Equal(t, [][]byte{[]byte("b"), []byte("h")}, rows)
		require.NoError(t, txn.replaceLocks(bind.Group, bind, rows, getLogger("")))
		require.Contains(t, txn.lockHolders[bind.Group].coarsenedTables(), bind.Table)

		// One sub-budget batch must widen the committed range immediately. It
		// must not start accumulating another exact-key generation.
		rows, opts, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table, [][]byte{[]byte("a"), []byte("z")}, exclusive, 3)
		require.True(t, replace)
		require.Equal(t, pb.Granularity_Range, opts.Granularity)
		require.Equal(t, [][]byte{[]byte("a"), []byte("z")}, rows)

		// Ordinary explicit ranges do not opt into persistent widening: doing so
		// below the budget would introduce conflicts across an unowned gap.
		other := pb.LockTable{Group: bind.Group, Table: bind.Table + 1}
		rangeOpts := exclusive
		rangeOpts.Granularity = pb.Granularity_Range
		require.NoError(t, txn.lockAdded(
			other.Group, other, [][]byte{[]byte("a"), []byte("b")}, rangeOpts, getLogger("")))
		row := [][]byte{[]byte("z")}
		gotRows, gotOpts, gotReplace := txn.coarsenLockRequest(
			other.Group, other.Table, row, exclusive, 3)
		require.False(t, gotReplace)
		require.Equal(t, pb.Granularity_Row, gotOpts.Granularity)
		require.Equal(t, row, gotRows)
		require.NotContains(t, txn.lockHolders[other.Group].coarsenedTables(), other.Table)

		// Eligibility remains conservative after coarsening. If the transaction
		// later acquires a Shared lock, persistent widening is disabled because
		// the key-only ledger can no longer prove all retained ownership Exclusive.
		shared := exclusive
		shared.Mode = pb.LockMode_Shared
		require.NoError(t, txn.lockAdded(
			bind.Group, bind, [][]byte{[]byte("shared")}, shared, getLogger("")))
		rows, _, replace = txn.coarsenLockRequest(
			bind.Group, bind.Table, [][]byte{[]byte("zz")}, exclusive, 2)
		require.False(t, replace)
		require.Equal(t, [][]byte{[]byte("zz")}, rows)

		// Retryable table cleanup must remove representation state together with
		// the last ownership route so a reused transaction/table starts cleanly.
		holder := txn.lockHolders[bind.Group]
		locks := holder.tableKeys[bind.Table]
		txn.removeClosedLockTable(bind.Group, bind.Table, locks)
		require.NotContains(t, holder.coarsenedTables(), bind.Table)
		require.NotContains(t, holder.nonCoarsenableTables(), bind.Table)
	})
}

func TestCoarsenLockRequestRequiresCompleteExclusiveOwnership(t *testing.T) {
	reuse.RunReuseTests(func() {
		fsp := newFixedSlicePool(32)
		txn := newActiveTxn([]byte("t1"), "t1", fsp, "")
		defer reuse.Free(txn, nil)

		exclusive := pb.LockOptions{
			Granularity: pb.Granularity_Row,
			Mode:        pb.LockMode_Exclusive,
		}
		shared := exclusive
		shared.Mode = pb.LockMode_Shared

		sharedBind := pb.LockTable{Group: 1, Table: 10}
		require.NoError(t, txn.lockAdded(
			sharedBind.Group,
			sharedBind,
			[][]byte{[]byte("a"), []byte("b")},
			shared,
			getLogger(""),
		))
		rows := [][]byte{[]byte("c"), []byte("d")}
		gotRows, gotOpts, replace := txn.coarsenLockRequest(
			sharedBind.Group,
			sharedBind.Table,
			rows,
			exclusive,
			3,
		)
		require.False(t, replace)
		require.Equal(t, rows, gotRows)
		require.Equal(t, pb.Granularity_Row, gotOpts.Granularity)
		require.Contains(t,
			txn.lockHolders[sharedBind.Group].nonCoarsenableTables(),
			sharedBind.Table,
		)

		shardedBind := pb.LockTable{Group: 1, Table: 11, Sharding: pb.Sharding_ByRow}
		sharded := exclusive
		sharded.Sharding = pb.Sharding_ByRow
		require.NoError(t, txn.lockAdded(
			shardedBind.Group,
			shardedBind,
			[][]byte{[]byte("a"), []byte("b")},
			sharded,
			getLogger(""),
		))
		gotRows, _, replace = txn.coarsenLockRequest(
			shardedBind.Group,
			shardedBind.Table,
			rows,
			exclusive,
			3,
		)
		require.False(t, replace)
		require.Equal(t, rows, gotRows)

		// An explicit bookkeeping failure publishes neither keys nor eligibility
		// state, so a later all-Exclusive ownership set can still be coarsened.
		failedBind := pb.LockTable{Group: 1, Table: 12}
		txn.beforeLockAdded = func([]byte, [][]byte) error {
			return moerr.NewInternalErrorNoCtx("injected")
		}
		require.Error(t, txn.lockAdded(
			failedBind.Group,
			failedBind,
			[][]byte{[]byte("shared")},
			shared,
			getLogger(""),
		))
		txn.beforeLockAdded = nil
		require.NotContains(t,
			txn.lockHolders[failedBind.Group].nonCoarsenableTables(),
			failedBind.Table,
		)
		require.NoError(t, txn.lockAdded(
			failedBind.Group,
			failedBind,
			[][]byte{[]byte("a"), []byte("b")},
			exclusive,
			getLogger(""),
		))
		_, _, replace = txn.coarsenLockRequest(
			failedBind.Group,
			failedBind.Table,
			rows,
			exclusive,
			3,
		)
		require.True(t, replace)
	})
}

func TestReplaceLocksFailurePreservesOwnership(t *testing.T) {
	reuse.RunReuseTests(func() {
		fsp := newFixedSlicePool(8)
		txn := newActiveTxn([]byte("t1"), "t1", fsp, "")
		defer reuse.Free(txn, nil)
		bind := pb.LockTable{Group: 1, Table: 10}
		original := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
		require.NoError(t, txn.lockAdded(bind.Group, bind, original, pb.LockOptions{}, getLogger("")))

		expectedErr := errors.New("injected bookkeeping failure")
		txn.beforeLockAdded = func([]byte, [][]byte) error { return expectedErr }
		err := txn.replaceLocks(
			bind.Group,
			bind,
			[][]byte{[]byte("a"), []byte("z")},
			getLogger(""),
		)
		require.ErrorIs(t, err, expectedErr)
		require.NotContains(t, txn.lockHolders[bind.Group].coarsenedTables(), bind.Table)
		locks := txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		require.Equal(t, original, locks.all())
		locks.unref()

		txn.beforeLockAdded = nil
		err = txn.replaceLocks(
			bind.Group,
			bind,
			newTestRows(1, 2, 3, 4, 5, 6, 7, 8, 9),
			getLogger(""),
		)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockCapacityExceeded))
		locks = txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		require.Equal(t, original, locks.all())
		locks.unref()

		require.NoError(t, txn.replaceLocks(
			bind.Group,
			bind,
			[][]byte{[]byte("a"), []byte("z")},
			getLogger(""),
		))
		locks = txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		require.Equal(t, [][]byte{[]byte("a"), []byte("z")}, locks.all())
		locks.unref()

		// A key acquired while a coarsened range was waiting is outside the
		// committed replacement and must remain available for transaction cleanup.
		require.NoError(t, txn.lockAdded(
			bind.Group,
			bind,
			[][]byte{[]byte("zz")},
			pb.LockOptions{},
			getLogger(""),
		))
		require.NoError(t, txn.replaceLocks(
			bind.Group,
			bind,
			[][]byte{[]byte("a"), []byte("m")},
			getLogger(""),
		))
		locks = txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		require.Equal(t,
			[][]byte{[]byte("z"), []byte("zz"), []byte("a"), []byte("m")},
			locks.all(),
		)
		locks.unref()
	})
}

func TestLockTableBindTouchedTracksFenceIntentOnly(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("t1")
		fsp := newFixedSlicePool(2)
		txn := newActiveTxn(id, string(id), fsp, "")
		defer reuse.Free(txn, nil)

		bind := pb.LockTable{
			Table: 1, ServiceID: "s1", Version: 1, Valid: true,
			OriginTable: 42, Sharding: pb.Sharding_ByRow, AllocatorID: "allocator",
		}
		otherTable, otherGroup := bind, bind
		otherTable.Table++
		otherGroup.Group++
		otherGroup.Valid = false
		binds := []pb.LockTable{bind, otherTable, otherGroup}
		for _, current := range binds {
			require.True(t, txn.lockTableBindTouched(current))
			require.False(t, txn.lockTableBindTouched(current))
			assert.Empty(t, txn.lockHolders[current.Group].tableBinds)
		}

		require.ElementsMatch(t, binds, txn.lockTableBindsLocked())
		refs := make(map[uint32]map[uint64]uint64)
		txn.incLockTableRef(refs, bind.ServiceID)
		assert.Equal(t, map[uint32]map[uint64]uint64{0: {1: 1, 2: 1}, 1: {1: 1}}, refs)

		changed := bind
		changed.Version++
		assert.True(t, txn.fenceByBindChanged(changed, getLogger("")))
		assert.True(t, txn.bindChanged)

		txn.reset()
		assert.Empty(t, txn.lockHolders)
		require.True(t, txn.lockTableBindTouched(changed))
		assert.Equal(t, []pb.LockTable{changed}, txn.lockTableBindsLocked())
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
		require.NoError(t, txn.lockAdded(0, bind, [][]byte{key}, pb.LockOptions{}, logger))

		lt := newLocalLockTable(
			bind,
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

		// A snapshot racing holder release must not retain an edge merely
		// because the transaction bookkeeping still contains the lock key.
		holders.remove(holderID)
		assert.False(t, blockingWaiter.isBlockingFor(holderID, holders))
	})
}

func TestFetchWhoWaitingMeKeepsLogicalMergeDependency(t *testing.T) {
	reuse.RunReuseTests(func() {
		logger := getLogger("")
		bind := pb.LockTable{Group: 0, Table: 1, ServiceID: "owner"}
		key := []byte("key")
		holderA := []byte("holder-a")
		holderB := []byte("holder-b")
		holderC := []byte("holder-c")

		txnB := newActiveTxn(holderB, string(holderB), newFixedSlicePool(2), "")
		defer reuse.Free(txnB, nil)
		require.NoError(t, txnB.lockAdded(0, bind, [][]byte{key}, pb.LockOptions{}, logger))
		txnC := newActiveTxn(holderC, string(holderC), newFixedSlicePool(2), "")
		defer reuse.Free(txnC, nil)
		require.NoError(t, txnC.lockAdded(0, bind, [][]byte{key}, pb.LockOptions{}, logger))

		lt := newLocalLockTable(
			bind,
			nil,
			runtime.DefaultRuntime().Clock(),
			nil,
			logger,
		).(*localLockTable)
		holders := newHolders()
		holders.add(pb.WaitTxn{TxnID: holderA, CreatedOn: "origin"})
		holders.add(pb.WaitTxn{TxnID: holderB, CreatedOn: "origin"})
		q := newWaiterQueue()
		q.init(logger)
		mergeWaiter := acquireWaiter(
			pb.WaitTxn{TxnID: holderA, CreatedOn: "origin"},
			"test logical merge dependency",
			logger,
		)
		mergeWaiter.setStatus(blocking)
		mergeWaiter.notifyOnSharedHolderChange = true
		mergeWaiter.waitFor = append(mergeWaiter.waitFor, holderB)
		q.put(mergeWaiter)
		defer func() {
			removed, _ := q.remove(mergeWaiter)
			require.True(t, removed)
			mergeWaiter.close("test logical merge dependency", logger)
		}()
		lt.mu.store.Add(key, Lock{
			value:    flagLockRow | flagLockSharedMode,
			createAt: time.Now(),
			holders:  holders,
			waiters:  q,
		})
		// C joins after A is already queued. The frozen admission-time waitFor
		// snapshot contains only B, but a current deadlock snapshot must expose
		// the new logical A -> C dependency as well.
		holders.add(pb.WaitTxn{TxnID: holderC, CreatedOn: "origin"})

		fetch := func(txn *activeTxn, holder []byte) [][]byte {
			t.Helper()
			var waitingTxnIDs [][]byte
			ok, err := txn.fetchWhoWaitingMe(
				context.Background(),
				"origin",
				holder,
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
			require.NoError(t, err)
			require.True(t, ok)
			return waitingTxnIDs
		}

		require.Equal(t, [][]byte{holderA}, fetch(txnB, holderB))
		require.Equal(t, [][]byte{holderA}, fetch(txnC, holderC))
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
			1: newLocalLockTable(pb.LockTable{Table: 1}, events, runtime.DefaultRuntime().Clock(), nil, getLogger("")),
			2: newLocalLockTable(pb.LockTable{Table: 2}, events, runtime.DefaultRuntime().Clock(), nil, getLogger("")),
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
			func(bind pb.LockTable) (lockTable, error) {
				return tables[bind.Table], nil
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

func TestBlockedWaiterCleanupReleasesBackingReferences(t *testing.T) {
	reuse.RunReuseTests(func() {
		logger := getLogger("")
		txnID := []byte("blocked-waiter-cleanup")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(2), "")

		first := acquireWaiter(pb.WaitTxn{TxnID: []byte("first")}, "test", logger)
		second := acquireWaiter(pb.WaitTxn{TxnID: []byte("second")}, "test", logger)
		txn.Lock()
		txn.setBlocked(first, logger)
		txn.setBlocked(second, logger)
		txn.clearBlocked(first, logger)

		retainedSlots := txn.blockedWaiters[:2]
		require.Same(t, second, retainedSlots[0])
		require.Nil(t, retainedSlots[1])

		txn.closeBlockWaiters(logger)
		retainedSlots = txn.blockedWaiters[:2]
		require.Nil(t, retainedSlots[0])
		require.Nil(t, retainedSlots[1])
		txn.Unlock()
		first.close("test", logger)
		second.close("test", logger)

		terminal := acquireWaiter(pb.WaitTxn{TxnID: []byte("terminal")}, "test", logger)
		txn.Lock()
		txn.setBlocked(terminal, logger)
		txn.cancelBlocks(logger)
		require.Nil(t, txn.blockedWaiters[:1][0])
		txn.Unlock()
		terminal.wait(context.Background(), logger)
		terminal.close("test", logger)

		reuse.Free(txn, nil)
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
		require.NoError(t, txn.lockAdded(0, tables[1].bind, [][]byte{[]byte("k1")}, pb.LockOptions{}, getLogger("")))
		require.NoError(t, txn.lockAdded(0, tables[2].bind, [][]byte{[]byte("k2")}, pb.LockOptions{}, getLogger("")))

		err := txn.closeWithoutFreeWithContext(
			context.Background(),
			id,
			timestamp.Timestamp{},
			func(bind pb.LockTable) (lockTable, error) {
				return tables[bind.Table], nil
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
			func(bind pb.LockTable) (lockTable, error) {
				return tables[bind.Table], nil
			},
			getLogger(""),
		))
		require.Equal(t, 1, tables[1].calls, "successful tables must not be replayed")
		require.Equal(t, 2, tables[2].calls)
		require.Empty(t, txn.lockHolders)
	})
}

func TestCloseSynchronousWithoutFreeDetachesRetryableTableSuccesses(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("synchronous-retry")
		txn := newActiveTxn(id, string(id), newFixedSlicePool(2), "")
		defer reuse.Free(txn, nil)

		tables := map[uint64]*retryableUnlockTestTable{
			1: {bind: pb.LockTable{Group: 0, Table: 1}},
			2: {bind: pb.LockTable{Group: 0, Table: 2}, failFirst: true},
		}
		require.NoError(t, txn.lockAdded(0, tables[1].bind, [][]byte{[]byte("k1")}, pb.LockOptions{}, getLogger("")))
		require.NoError(t, txn.lockAdded(0, tables[2].bind, [][]byte{[]byte("k2")}, pb.LockOptions{}, getLogger("")))

		closeTxn := func() error {
			return txn.closeSynchronousWithoutFreeWithContext(
				context.Background(),
				id,
				timestamp.Timestamp{},
				func(bind pb.LockTable) (lockTable, error) {
					return tables[bind.Table], nil
				},
				getLogger(""),
			)
		}
		require.ErrorIs(t, closeTxn(), context.DeadlineExceeded)
		require.Equal(t, 1, tables[1].calls)
		require.Equal(t, 1, tables[2].calls)
		holder := txn.getHoldLocksLocked(0)
		require.NotContains(t, holder.tableKeys, uint64(1))
		require.Contains(t, holder.tableKeys, uint64(2))

		require.NoError(t, closeTxn())
		require.Equal(t, 1, tables[1].calls, "successful tables must not be replayed")
		require.Equal(t, 2, tables[2].calls)
		require.Empty(t, txn.lockHolders)
	})
}

func TestCloseWithoutFreeWithContextReturnsCanceledLookup(t *testing.T) {
	reuse.RunReuseTests(func() {
		id := []byte("canceled-lookup")
		txn := newActiveTxn(id, string(id), newFixedSlicePool(2), "")
		defer reuse.Free(txn, nil)

		bind := pb.LockTable{Group: 0, Table: 1}
		require.NoError(t, txn.lockAdded(0, bind, [][]byte{[]byte("k1")}, pb.LockOptions{}, getLogger("")))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := txn.closeWithoutFreeWithContext(
			ctx,
			id,
			timestamp.Timestamp{},
			func(pb.LockTable) (lockTable, error) {
				return nil, ctx.Err()
			},
			getLogger(""),
		)
		require.ErrorIs(t, err, context.Canceled)
		require.Contains(t, txn.getHoldLocksLocked(0).tableKeys, bind.Table,
			"canceled cleanup must retain the table for a later retry")
	})
}
