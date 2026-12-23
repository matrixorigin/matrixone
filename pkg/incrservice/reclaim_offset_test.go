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

package incrservice

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/constraints"
)

func TestReclaimUnusedOffset(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		svc := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 10000}).(*service)
		defer svc.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		otherTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)

		cols := []AutoColumn{{TableID: 10, ColName: "id", ColIndex: 0, Offset: 0, Step: 1}}
		require.NoError(t, svc.Create(ctx, 10, cols, createTxn))

		// Uncommitted create owned by same txn reclaims back to 0; another txn does not.
		got, reclaimed := ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, createTxn)
		require.True(t, reclaimed)
		require.EqualValues(t, 0, got)
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, otherTxn)
		require.False(t, reclaimed)
		require.EqualValues(t, 10000, got)

		// Commit table creation: zero rows issued yet, so reclamation returns 0.
		require.NoError(t, createTxn.Commit(ctx))
		require.NoError(t, otherTxn.Rollback(ctx))
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, nil)
		require.True(t, reclaimed)
		require.EqualValues(t, 0, got)
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 0, nil)
		require.True(t, reclaimed)
		require.EqualValues(t, 0, got)

		// Issue IDs 1, 2, 3 on a TINYINT column: unused suffix is [4, 10001), stopping at 3.
		vec := newTestVector[int8](3, types.T_int8.ToType(), nil, nil)
		last, err := svc.InsertValues(ctx, 10, 0, nil, []*vector.Vector{vec}, 3, 3)
		require.NoError(t, err)
		require.Equal(t, GeneratedIDs{First: 1, Last: 3}, last)
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, nil)
		require.True(t, reclaimed)
		require.EqualValues(t, 3, got)

		// Gap owned by another CN (persisted=20000 while this CN ends at 10000) must NOT reclaim.
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 20000, nil)
		require.False(t, reclaimed)
		require.EqualValues(t, 20000, got)

		// Epoch mismatch and missing remote table cache must NOT reclaim.
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 1, "id", 0, 10000, nil)
		require.False(t, reclaimed)
		require.EqualValues(t, 10000, got)
		got, reclaimed = ReclaimUnusedOffset(svc, 999, 0, "id", 0, 10000, nil)
		require.False(t, reclaimed)
		require.EqualValues(t, 10000, got)

		// Unissued terminal MaxUint64 plus adjacent normal range reclaims cleanly.
		termCol := &columnCache{
			col:           AutoColumn{ColName: "id", Step: 1},
			committed:     true,
			terminal:      true,
			terminalValue: math.MaxUint64,
			ranges:        &ranges{step: 1, values: []uint64{math.MaxUint64 - 2, math.MaxUint64}},
		}
		got, reclaimed = termCol.reclaimUnusedOffset(math.MaxUint64, false)
		require.False(t, reclaimed)
		require.EqualValues(t, uint64(math.MaxUint64-3), got)

		// A second CN can open a cache at the persisted offset and reclaim the
		// range it just reserved. That does not prove that the residual belongs
		// to an issued value on this CN.
		remoteCol := &columnCache{
			col:       AutoColumn{ColName: "id", Offset: 10000, Step: 1},
			committed: true,
			ranges:    &ranges{step: 1, values: []uint64{10001, 20001}},
		}
		got, authoritative := remoteCol.reclaimUnusedOffset(20000, false)
		require.EqualValues(t, 10000, got)
		require.False(t, authoritative)

		// Consuming the local prefix makes the residual an authoritative
		// high-water mark, including when the highest row was deleted.
		issuedCol := &columnCache{
			col:        AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed:  true,
			hasIssued:  true,
			lastIssued: 3,
			ranges:     &ranges{step: 1, values: []uint64{4, 10001}},
		}
		got, authoritative = issuedCol.reclaimUnusedOffset(10000, false)
		require.EqualValues(t, 3, got)
		require.True(t, authoritative)

		// A later local reservation can sit above an unissued foreign range.
		// Its reclaimed boundary is not proven by the first local prefix.
		interleaved := &columnCache{
			col:        AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed:  true,
			hasIssued:  true,
			lastIssued: 10000,
			ranges:     &ranges{step: 1, values: []uint64{40001, 50001}},
		}
		got, authoritative = interleaved.reclaimUnusedOffset(50000, false)
		require.EqualValues(t, 40000, got)
		require.False(t, authoritative)

		// A foreign manual INSERT or ALTER AUTO_INCREMENT bump is not local
		// issuance, even when this cache later receives the range above it.
		foreignBump := &columnCache{
			col:       AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed: true,
			ranges:    &ranges{step: 1, values: []uint64{32768, 42768}},
		}
		got, authoritative = foreignBump.reclaimUnusedOffset(42767, false)
		require.EqualValues(t, 32767, got)
		require.False(t, authoritative)

		// Once this cache genuinely issues the entire range, the persisted
		// boundary is authoritative even though no suffix remains to reclaim.
		exhausted := &columnCache{
			col:        AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed:  true,
			hasIssued:  true,
			lastIssued: 10000,
			ranges:     &ranges{step: 1},
		}
		got, authoritative = exhausted.reclaimUnusedOffset(10000, false)
		require.EqualValues(t, 10000, got)
		require.True(t, authoritative)

		// A warmed cache that only prefetched after a foreign reservation must
		// retain the unresolved boundary.
		warmed := &columnCache{
			col:       AutoColumn{ColName: "id", Offset: 10000, Step: 1},
			committed: true,
			ranges:    &ranges{step: 1, values: []uint64{10001, 20001}},
		}
		got, authoritative = warmed.reclaimUnusedOffset(20000, false)
		require.EqualValues(t, 10000, got)
		require.False(t, authoritative)
	})
}

func TestReclaimUnusedOffsetPrivateReset(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()
		store := NewMemStore()
		svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
		defer svc.Close()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		other, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		defer other.Rollback(ctx)

		cols := []AutoColumn{
			{TableID: 10, ColName: "id", ColIndex: 0, Step: 1},
			{TableID: 10, ColName: "b", ColIndex: 1, Step: 1},
		}
		require.NoError(t, store.Create(ctx, 10, cols, nil))
		require.NoError(t, svc.SetOffsets(WithAutoIncrementEpoch(ctx, 1, op), 10, []AutoColumnOffset{
			{ColName: "id", Offset: 499}, {ColName: "b", Offset: 499},
		}, op))
		got, authoritative := ReclaimUnusedOffset(svc, 10, 1, "id", 0, 499, op)
		require.EqualValues(t, 499, got, "an unbuilt private reset has no suffix to reclaim")
		require.False(t, authoritative)

		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		input, otherInput := vector.NewVec(types.T_int64.ToType()), vector.NewVec(types.T_int64.ToType())
		defer input.Free(mp)
		defer otherInput.Free(mp)
		require.NoError(t, vector.AppendFixed(input, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(otherInput, int64(1), false, mp))
		ids, err := svc.InsertValues(ctx, 10, 1, op, []*vector.Vector{input, otherInput}, 1, 0)
		require.NoError(t, err)
		require.EqualValues(t, 500, ids.Last)
		persistedCols, err := store.GetColumns(ctx, 10, op)
		require.NoError(t, err)
		persisted := persistedCols[0].Offset
		require.EqualValues(t, 10499, persisted)
		require.Equal(t, persisted, persistedCols[1].Offset)
		// A built private reset has equal reservation ends, but slot 0
		// issued 500 and slot 1 has yet to issue anything.
		require.EqualValues(t, 500, AlterCopyOffset(svc, 10, 1, 0, persisted, op))
		require.EqualValues(t, 499, AlterCopyOffset(svc, 10, 1, 1, persisted, op))
		got, authoritative = ReclaimUnusedOffset(svc, 10, 1, "b", 0, persisted, op)
		require.EqualValues(t, 499, got)
		require.False(t, authoritative)
		require.EqualValues(t, persisted, AlterCopyOffset(svc, 10, 1, 0, persisted, other))
		require.EqualValues(t, persisted, AlterCopyOffset(svc, 10, 1, 0, persisted, nil))

		reclaim := func(txnOp client.TxnOperator) (uint64, bool) {
			return ReclaimUnusedOffset(svc, 10, 1, "id", 0, persisted, txnOp)
		}
		got, authoritative = reclaim(op)
		require.EqualValues(t, 500, got)
		require.True(t, authoritative)
		for name, txnOp := range map[string]client.TxnOperator{"foreign": other, "nil": nil} {
			t.Run(name, func(t *testing.T) {
				got, authoritative := reclaim(txnOp)
				require.EqualValues(t, persisted, got)
				require.False(t, authoritative)
			})
		}
		got, authoritative = ReclaimUnusedOffset(svc, 10, 2, "id", 0, persisted, op)
		require.EqualValues(t, persisted, got)
		require.False(t, authoritative)

		key := privateResetKey{txnID: string(op.Txn().ID), tableID: 10}
		lazy := svc.mu.private[key].(*lazyPrivateTableCache)
		built := lazy.acquireBuiltCache().(*tableCache)
		defer built.release()
		cc := built.getColumnCache("id")
		for _, guard := range []struct {
			name  string
			set   func()
			clear func()
		}{
			{"active allocation", func() { cc.allocation = newAllocationAttempt() }, func() { cc.allocation = nil }},
			{"pending allocation", func() { cc.pending = &pendingAllocation{} }, func() { cc.pending = nil }},
			{"retired column", func() { cc.retired = true }, func() { cc.retired = false }},
			{"overflow", func() { cc.overflow = true }, func() { cc.overflow = false }},
			{"non-unit step", func() { cc.col.Step = 2 }, func() { cc.col.Step = 1 }},
		} {
			t.Run(guard.name, func(t *testing.T) {
				cc.Lock()
				guard.set()
				cc.Unlock()
				got, authoritative := reclaim(op)
				require.EqualValues(t, persisted, got)
				require.False(t, authoritative)
				cc.Lock()
				guard.clear()
				cc.Unlock()
			})
		}
		t.Run("retired private wrapper", func(t *testing.T) {
			lazy.lifecycle.Lock()
			lazy.lifecycle.retired = true
			lazy.lifecycle.Unlock()
			got, authoritative := reclaim(op)
			require.EqualValues(t, persisted, got)
			require.False(t, authoritative)
			lazy.lifecycle.Lock()
			lazy.lifecycle.retired = false
			lazy.lifecycle.Unlock()
		})
		t.Run("closed service", func(t *testing.T) {
			svc.mu.Lock()
			svc.mu.closed = true
			svc.mu.Unlock()
			got, authoritative := reclaim(op)
			require.EqualValues(t, persisted, got)
			require.False(t, authoritative)
			svc.mu.Lock()
			svc.mu.closed = false
			svc.mu.Unlock()
		})
		next, err := cc.current(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 501, next, "all reclaim probes must leave the private source cache intact")
		require.NoError(t, op.Rollback(ctx))
		require.NoError(t, other.Rollback(ctx))
	})
}

func TestReclaimUnusedOffsetPrivateRename(t *testing.T) {
	t.Run("rename_insert_reclaim_guards_and_commit_control", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			ctx, cancel := context.WithTimeout(
				defines.AttachAccountId(context.Background(), catalog.System_Account),
				10*time.Second,
			)
			defer cancel()

			store := NewMemStore()
			svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
			defer svc.Close()

			op, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			other, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op.Rollback(ctx)
			defer other.Rollback(ctx)

			cols := []AutoColumn{
				{TableID: 10, ColName: "id", ColIndex: 0, Offset: 30, Step: 1},
				{TableID: 10, ColName: "b", ColIndex: 1, Offset: 30, Step: 1},
			}
			require.NoError(t, store.Create(ctx, 10, cols, nil))

			require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 10, "id", "k", 0, op))

			// Before INSERT on a cold table, rs.private is nil and reclaim does not build a cache.
			got, authoritative := ReclaimUnusedOffset(svc, 10, 2, "k", 0, 30, op)
			require.EqualValues(t, 30, got)
			require.False(t, authoritative)
			require.EqualValues(t, 30, AlterCopyOffset(svc, 10, 2, 0, 30, op))
			key := privateResetKey{txnID: string(op.Txn().ID), tableID: 10}
			svc.mu.Lock()
			require.Nil(t, svc.mu.renameStates[key].private)
			svc.mu.Unlock()

			// INSERT materializes rs.private at epoch 2, issuing 31 on slot 0 and explicit 1 on slot 1.
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			in0, in1 := vector.NewVec(types.T_int64.ToType()), vector.NewVec(types.T_int64.ToType())
			defer in0.Free(mp)
			defer in1.Free(mp)
			require.NoError(t, vector.AppendFixed(in0, int64(0), true, mp))
			require.NoError(t, vector.AppendFixed(in1, int64(1), false, mp))
			ids, err := svc.InsertValues(ctx, 10, 2, op, []*vector.Vector{in0, in1}, 1, 0)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{First: 31, Last: 31}, ids)

			persistedCols, err := store.GetColumns(ctx, 10, op)
			require.NoError(t, err)
			const persisted = uint64(10030)
			require.EqualValues(t, persisted, persistedCols[0].Offset)
			require.EqualValues(t, persisted, persistedCols[1].Offset)

			// Same transaction reclaims slot 0 to 31 (authoritative) and slot 1 to 30 (unissued => not authoritative).
			require.EqualValues(t, 31, AlterCopyOffset(svc, 10, 2, 0, persisted, op))
			require.EqualValues(t, 30, AlterCopyOffset(svc, 10, 2, 1, persisted, op))
			got, authoritative = ReclaimUnusedOffset(svc, 10, 2, "k", 0, persisted, op)
			require.EqualValues(t, 31, got)
			require.True(t, authoritative)
			got, authoritative = ReclaimUnusedOffset(svc, 10, 2, "b", 1, persisted, op)
			require.EqualValues(t, 30, got)
			require.False(t, authoritative)

			// Foreign and nil transactions remain isolated; stale and future epochs fail closed.
			for name, txnOp := range map[string]client.TxnOperator{"foreign": other, "nil": nil} {
				t.Run(name, func(t *testing.T) {
					require.EqualValues(t, persisted, AlterCopyOffset(svc, 10, 2, 0, persisted, txnOp))
					got, authoritative := ReclaimUnusedOffset(svc, 10, 2, "k", 0, persisted, txnOp)
					require.EqualValues(t, persisted, got)
					require.False(t, authoritative)
				})
			}
			for _, badEpoch := range []uint32{0, 1, 3} {
				require.EqualValues(t, persisted, AlterCopyOffset(svc, 10, badEpoch, 0, persisted, op))
				got, authoritative = ReclaimUnusedOffset(svc, 10, badEpoch, "k", 0, persisted, op)
				require.EqualValues(t, persisted, got)
				require.False(t, authoritative)
			}

			// Conservative guards on rs and rs.private must fail closed without mutating state.
			svc.mu.Lock()
			rs := svc.mu.renameStates[key]
			priv := rs.private.(*tableCache)
			svc.mu.Unlock()
			cc := priv.getColumnCache("k")
			require.NotNil(t, cc)

			for _, guard := range []struct {
				name  string
				set   func()
				clear func()
			}{
				{"active allocation", func() { cc.Lock(); cc.allocation = newAllocationAttempt(); cc.Unlock() }, func() { cc.Lock(); cc.allocation = nil; cc.Unlock() }},
				{"pending allocation", func() { cc.Lock(); cc.pending = &pendingAllocation{}; cc.Unlock() }, func() { cc.Lock(); cc.pending = nil; cc.Unlock() }},
				{"retired column", func() { cc.Lock(); cc.retired = true; cc.Unlock() }, func() { cc.Lock(); cc.retired = false; cc.Unlock() }},
				{"overflow", func() { cc.Lock(); cc.overflow = true; cc.Unlock() }, func() { cc.Lock(); cc.overflow = false; cc.Unlock() }},
				{"non-unit step", func() { cc.Lock(); cc.col.Step = 2; cc.Unlock() }, func() { cc.Lock(); cc.col.Step = 1; cc.Unlock() }},
				{"in-flight rename build", func() { svc.mu.Lock(); rs.build = &tableCacheBuild{ready: make(chan struct{})}; svc.mu.Unlock() }, func() { svc.mu.Lock(); rs.build = nil; svc.mu.Unlock() }},
				{"retired rename private cache", func() { priv.lifecycle.Lock(); priv.lifecycle.retired = true; priv.lifecycle.Unlock() }, func() { priv.lifecycle.Lock(); priv.lifecycle.retired = false; priv.lifecycle.Unlock() }},
				{"destroyed table", func() { svc.mu.Lock(); svc.mu.destroyed[10] = deleteCtx{tableID: 10}; svc.mu.Unlock() }, func() { svc.mu.Lock(); delete(svc.mu.destroyed, 10); svc.mu.Unlock() }},
				{"closed service", func() { svc.mu.Lock(); svc.mu.closed = true; svc.mu.Unlock() }, func() { svc.mu.Lock(); svc.mu.closed = false; svc.mu.Unlock() }},
			} {
				t.Run(guard.name, func(t *testing.T) {
					guard.set()
					defer guard.clear()
					require.EqualValues(t, persisted, AlterCopyOffset(svc, 10, 2, 0, persisted, op))
					got, authoritative := ReclaimUnusedOffset(svc, 10, 2, "k", 0, persisted, op)
					require.EqualValues(t, persisted, got)
					require.False(t, authoritative)
				})
			}
			// Unready rename state fails closed without blocking under s.mu.
			svc.mu.Lock()
			savedReady := rs.ready
			rs.ready = make(chan struct{})
			svc.mu.Unlock()
			require.EqualValues(t, persisted, AlterCopyOffset(svc, 10, 2, 0, persisted, op))
			svc.mu.Lock()
			rs.ready = savedReady
			svc.mu.Unlock()

			next, err := cc.current(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 32, next, "reclaim probes must leave rs.private intact")
			priv.lifecycle.Lock()
			require.Zero(t, priv.lifecycle.users)
			priv.lifecycle.Unlock()

			// Committed control: COMMIT promotes rs.private into s.mu.tables[10], matching uncommitted reclaim.
			require.NoError(t, op.Commit(ctx))
			require.EqualValues(t, 31, AlterCopyOffset(svc, 10, 2, 0, persisted, nil))
			got, authoritative = ReclaimUnusedOffset(svc, 10, 2, "k", 0, persisted, nil)
			require.EqualValues(t, 31, got)
			require.True(t, authoritative)
			require.NoError(t, other.Rollback(ctx))
		})
	})

	t.Run("rename_insert_second_rename_and_case_only", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			ctx, cancel := context.WithTimeout(
				defines.AttachAccountId(context.Background(), catalog.System_Account),
				10*time.Second,
			)
			defer cancel()

			store := NewMemStore()
			svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
			defer svc.Close()

			op, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op.Rollback(ctx)

			cols := []AutoColumn{
				{TableID: 11, ColName: "id", ColIndex: 0, Offset: 30, Step: 1},
				{TableID: 11, ColName: "b", ColIndex: 1, Offset: 30, Step: 1},
			}
			require.NoError(t, store.Create(ctx, 11, cols, nil))
			require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 11, "id", "a", 0, op))

			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			in0, in1 := vector.NewVec(types.T_int64.ToType()), vector.NewVec(types.T_int64.ToType())
			defer in0.Free(mp)
			defer in1.Free(mp)
			require.NoError(t, vector.AppendFixed(in0, int64(0), true, mp))
			require.NoError(t, vector.AppendFixed(in1, int64(1), false, mp))
			ids, err := svc.InsertValues(ctx, 11, 2, op, []*vector.Vector{in0, in1}, 1, 0)
			require.NoError(t, err)
			require.EqualValues(t, 31, ids.Last)

			// Second rename (a -> c, epoch 2->3) and third case-only rename (c -> C, epoch 3->4).
			require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 2, 3, op), 11, "a", "c", 0, op))
			require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 3, 4, op), 11, "c", "C", 0, op))

			const persisted = uint64(10030)
			for _, stale := range []uint32{1, 2, 3} {
				require.EqualValues(t, persisted, AlterCopyOffset(svc, 11, stale, 0, persisted, op))
				got, authoritative := ReclaimUnusedOffset(svc, 11, stale, "C", 0, persisted, op)
				require.EqualValues(t, persisted, got)
				require.False(t, authoritative)
			}
			require.EqualValues(t, 31, AlterCopyOffset(svc, 11, 4, 0, persisted, op))
			require.EqualValues(t, 30, AlterCopyOffset(svc, 11, 4, 1, persisted, op))
			got, authoritative := ReclaimUnusedOffset(svc, 11, 4, "C", 0, persisted, op)
			require.EqualValues(t, 31, got)
			require.True(t, authoritative)
			got, authoritative = ReclaimUnusedOffset(svc, 11, 4, "b", 1, persisted, op)
			require.EqualValues(t, 30, got)
			require.False(t, authoritative)
		})
	})

	t.Run("warm_rename_without_insert_transfer_and_column_swap", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			ctx, cancel := context.WithTimeout(
				defines.AttachAccountId(context.Background(), catalog.System_Account),
				10*time.Second,
			)
			defer cancel()

			store := NewMemStore()
			svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
			defer svc.Close()

			cols := []AutoColumn{
				{TableID: 12, ColName: "a", ColIndex: 0, Offset: 30, Step: 1},
				{TableID: 12, ColName: "b", ColIndex: 1, Offset: 30, Step: 1},
			}
			require.NoError(t, store.Create(ctx, 12, cols, nil))

			// Warm committed resident cache: slot 0 issues 31 & 32, slot 1 issues 31 only.
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			aVec, bVec := vector.NewVec(types.T_int64.ToType()), vector.NewVec(types.T_int64.ToType())
			defer aVec.Free(mp)
			defer bVec.Free(mp)
			require.NoError(t, vector.AppendFixed(aVec, int64(0), true, mp))
			require.NoError(t, vector.AppendFixed(aVec, int64(0), true, mp))
			require.NoError(t, vector.AppendFixed(bVec, int64(0), true, mp))
			require.NoError(t, vector.AppendFixed(bVec, int64(1), false, mp))
			ids, err := svc.InsertValues(ctx, 12, 0, nil, []*vector.Vector{aVec, bVec}, 2, 0)
			require.NoError(t, err)
			require.Equal(t, GeneratedIDs{First: 31, Last: 32}, ids)

			op, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			other, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op.Rollback(ctx)
			defer other.Rollback(ctx)

			// Chained rename a -> c (0->1), b -> a (1->2) with NO insert inside op.
			require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 12, "a", "c", 0, op))
			require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 12, "b", "a", 1, op))

			const persisted = uint64(10030)
			// AlterCopyOffset resolves by source slot index.
			require.EqualValues(t, 32, AlterCopyOffset(svc, 12, 2, 0, persisted, op))
			require.EqualValues(t, 31, AlterCopyOffset(svc, 12, 2, 1, persisted, op))
			// ReclaimUnusedOffset maps post-rename names back through rs.ops so "a" selects old "b" (slot 1), not slot 0.
			got, authoritative := ReclaimUnusedOffset(svc, 12, 2, "c", 0, persisted, op)
			require.EqualValues(t, 32, got)
			require.True(t, authoritative)
			got, authoritative = ReclaimUnusedOffset(svc, 12, 2, "a", 1, persisted, op)
			require.EqualValues(t, 31, got)
			require.True(t, authoritative)
			// Renamed-away name "b" is invisible in op and fails closed.
			got, authoritative = ReclaimUnusedOffset(svc, 12, 2, "b", 1, persisted, op)
			require.EqualValues(t, persisted, got)
			require.False(t, authoritative)
			// Stale epoch 0 or 1 in op must NOT fall through to epoch-0 s.mu.tables.
			for _, stale := range []uint32{0, 1} {
				require.EqualValues(t, persisted, AlterCopyOffset(svc, 12, stale, 0, persisted, op))
				got, authoritative = ReclaimUnusedOffset(svc, 12, stale, "a", 0, persisted, op)
				require.EqualValues(t, persisted, got)
				require.False(t, authoritative)
			}
			// Foreign txn still sees committed epoch-0 cache, and fails closed at uncommitted epoch 2.
			require.EqualValues(t, 32, AlterCopyOffset(svc, 12, 0, 0, persisted, other))
			require.EqualValues(t, persisted, AlterCopyOffset(svc, 12, 2, 0, persisted, other))

			// Reload invalidates generation & baseCache; op fails closed.
			require.NoError(t, svc.Reload(ctx, 12))
			require.EqualValues(t, persisted, AlterCopyOffset(svc, 12, 2, 0, persisted, op))
			got, authoritative = ReclaimUnusedOffset(svc, 12, 2, "c", 0, persisted, op)
			require.EqualValues(t, persisted, got)
			require.False(t, authoritative)
		})
	})

	t.Run("reset_rename_and_rename_reset_precedence", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			ctx, cancel := context.WithTimeout(
				defines.AttachAccountId(context.Background(), catalog.System_Account),
				10*time.Second,
			)
			defer cancel()

			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			nullVec := func() *vector.Vector {
				v := vector.NewVec(types.T_int64.ToType())
				require.NoError(t, vector.AppendFixed(v, int64(0), true, mp))
				return v
			}

			t.Run("reset_then_rename_then_insert", func(t *testing.T) {
				store := NewMemStore()
				svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer svc.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, store.Create(ctx, 20, []AutoColumn{{TableID: 20, ColName: "id", ColIndex: 0, Step: 1}}, nil))
				require.NoError(t, svc.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 20, "id", 499, op))
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 20, "id", "k", 0, op))
				v := nullVec()
				defer v.Free(mp)
				ids, err := svc.InsertValues(ctx, 20, 2, op, []*vector.Vector{v}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 500, ids.Last)
				require.EqualValues(t, 500, AlterCopyOffset(svc, 20, 2, 0, 10499, op))
				got, authoritative := ReclaimUnusedOffset(svc, 20, 2, "k", 0, 10499, op)
				require.EqualValues(t, 500, got)
				require.True(t, authoritative)
				require.EqualValues(t, 10499, AlterCopyOffset(svc, 20, 1, 0, 10499, op))
			})

			t.Run("reset_then_insert_then_rename", func(t *testing.T) {
				store := NewMemStore()
				svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer svc.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, store.Create(ctx, 21, []AutoColumn{{TableID: 21, ColName: "id", ColIndex: 0, Step: 1}}, nil))
				require.NoError(t, svc.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 21, "id", 499, op))
				v := nullVec()
				defer v.Free(mp)
				ids, err := svc.InsertValues(ctx, 21, 1, op, []*vector.Vector{v}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 500, ids.Last)
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 21, "id", "k", 0, op))
				require.EqualValues(t, 500, AlterCopyOffset(svc, 21, 2, 0, 10499, op))
				got, authoritative := ReclaimUnusedOffset(svc, 21, 2, "k", 0, 10499, op)
				require.EqualValues(t, 500, got)
				require.True(t, authoritative)
				require.EqualValues(t, 10499, AlterCopyOffset(svc, 21, 1, 0, 10499, op))
			})

			t.Run("rename_then_insert_then_reset_then_insert", func(t *testing.T) {
				store := NewMemStore()
				svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer svc.Close()
				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, store.Create(ctx, 22, []AutoColumn{{TableID: 22, ColName: "id", ColIndex: 0, Offset: 30, Step: 1}}, nil))
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 22, "id", "k", 0, op))
				v1 := nullVec()
				defer v1.Free(mp)
				ids, err := svc.InsertValues(ctx, 22, 1, op, []*vector.Vector{v1}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 31, ids.Last)
				require.NoError(t, svc.SetOffset(WithAutoIncrementEpoch(ctx, 2, op), 22, "k", 499, op))
				// Unbuilt reset takes precedence and does not fall through to rs or tables.
				got, authoritative := ReclaimUnusedOffset(svc, 22, 2, "k", 0, 499, op)
				require.EqualValues(t, 499, got)
				require.False(t, authoritative)
				// Insert after reset builds s.mu.private[key] and reclaims to 500.
				v2 := nullVec()
				defer v2.Free(mp)
				ids, err = svc.InsertValues(ctx, 22, 2, op, []*vector.Vector{v2}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 500, ids.Last)
				require.EqualValues(t, 500, AlterCopyOffset(svc, 22, 2, 0, 10499, op))
				got, authoritative = ReclaimUnusedOffset(svc, 22, 2, "k", 0, 10499, op)
				require.EqualValues(t, 500, got)
				require.True(t, authoritative)
			})

			t.Run("warm_rename_then_reset_discard_does_not_resurrect_base", func(t *testing.T) {
				store := NewMemStore()
				svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer svc.Close()
				require.NoError(t, store.Create(ctx, 23, []AutoColumn{{TableID: 23, ColName: "id", ColIndex: 0, Offset: 30, Step: 1}}, nil))
				v := nullVec()
				defer v.Free(mp)
				ids, err := svc.InsertValues(ctx, 23, 0, nil, []*vector.Vector{v}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 31, ids.Last)

				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer op.Rollback(ctx)
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 23, "id", "k", 0, op))
				require.EqualValues(t, 31, AlterCopyOffset(svc, 23, 1, 0, 10030, op))
				// SetOffsets + DiscardOffsetReset without statement rollback supersedes baseCache.
				require.NoError(t, svc.SetOffset(WithAutoIncrementEpoch(ctx, 2, op), 23, "k", 499, op))
				require.NoError(t, svc.DiscardOffsetReset(ctx, 23, op))
				require.EqualValues(t, 10030, AlterCopyOffset(svc, 23, 1, 0, 10030, op))
				got, authoritative := ReclaimUnusedOffset(svc, 23, 1, "k", 0, 10030, op)
				require.EqualValues(t, 10030, got)
				require.False(t, authoritative)
			})
		})
	})

	t.Run("statement_rollback_restores_rename_reclaim", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			ctx, cancel := context.WithTimeout(
				defines.AttachAccountId(context.Background(), catalog.System_Account),
				10*time.Second,
			)
			defer cancel()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)

			t.Run("restore_rs_private_after_failed_ddl", func(t *testing.T) {
				store := NewMemStore().(*memStore)
				svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer svc.Close()
				rawOp, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				op := &statementTestTxn{TxnOperator: rawOp, workspace: &statementTestWorkspace{}}
				defer op.Rollback(ctx)

				require.NoError(t, store.Create(ctx, 30, []AutoColumn{{TableID: 30, ColName: "id", ColIndex: 0, Offset: 30, Step: 1}}, nil))
				_ = op.checkpoint(store)
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 30, "id", "k", 0, op))
				_ = op.checkpoint(store)
				v := vector.NewVec(types.T_int64.ToType())
				defer v.Free(mp)
				require.NoError(t, vector.AppendFixed(v, int64(0), true, mp))
				ids, err := svc.InsertValues(ctx, 30, 2, op, []*vector.Vector{v}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 31, ids.Last)

				// Failed reset statement rolls back and must restore rs.private at epoch 2.
				rollbackStmt := op.checkpoint(store)
				require.NoError(t, svc.SetOffset(WithAutoIncrementEpoch(ctx, 3, op), 30, "k", 499, op))
				rollbackStmt()

				require.EqualValues(t, 31, AlterCopyOffset(svc, 30, 2, 0, 10030, op))
				got, authoritative := ReclaimUnusedOffset(svc, 30, 2, "k", 0, 10030, op)
				require.EqualValues(t, 31, got)
				require.True(t, authoritative)
			})

			t.Run("restore_warm_base_after_failed_insert", func(t *testing.T) {
				store := NewMemStore().(*memStore)
				svc := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
				defer svc.Close()
				require.NoError(t, store.Create(ctx, 31, []AutoColumn{{TableID: 31, ColName: "id", ColIndex: 0, Offset: 30, Step: 1}}, nil))
				v1 := vector.NewVec(types.T_int64.ToType())
				defer v1.Free(mp)
				require.NoError(t, vector.AppendFixed(v1, int64(0), true, mp))
				ids, err := svc.InsertValues(ctx, 31, 0, nil, []*vector.Vector{v1}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 31, ids.Last)

				rawOp, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				op := &statementTestTxn{TxnOperator: rawOp, workspace: &statementTestWorkspace{}}
				defer op.Rollback(ctx)
				_ = op.checkpoint(store)
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 31, "id", "k", 0, op))

				// Failed insert builds rs.private, then statement rollback restores warm base transfer.
				rollbackStmt := op.checkpoint(store)
				v2 := vector.NewVec(types.T_int64.ToType())
				defer v2.Free(mp)
				require.NoError(t, vector.AppendFixed(v2, int64(0), true, mp))
				_, err = svc.InsertValues(ctx, 31, 1, op, []*vector.Vector{v2}, 1, 0)
				require.NoError(t, err)
				rollbackStmt()

				require.EqualValues(t, 31, AlterCopyOffset(svc, 31, 1, 0, 10030, op))
				got, authoritative := ReclaimUnusedOffset(svc, 31, 1, "k", 0, 10030, op)
				require.EqualValues(t, 31, got)
				require.True(t, authoritative)
			})
		})
	})
}

func TestReclaimUnusedOffsetPrivateRenameConcurrentLifecycle(t *testing.T) {
	for _, mode := range []string{"rollback", "commit", "reset_discard", "close", "second_rename"} {
		t.Run(mode, func(t *testing.T) {
			client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(
					defines.AttachAccountId(context.Background(), catalog.System_Account),
					10*time.Second,
				)
				defer cancel()

				store := NewMemStore()
				svc := NewIncrService("", store, Config{CountPerAllocate: 100}).(*service)
				closed := false
				defer func() {
					if !closed {
						svc.Close()
					}
				}()

				op, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				txnClosed := false
				defer func() {
					if !txnClosed {
						_ = op.Rollback(ctx)
					}
				}()

				const tableID, epoch = uint64(40), uint32(2)
				const persisted = uint64(130)
				require.NoError(t, store.Create(ctx, tableID, []AutoColumn{
					{TableID: tableID, ColName: "id", ColIndex: 0, Offset: 30, Step: 1},
				}, nil))
				require.NoError(t, svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, epoch, op), tableID, "id", "k", 0, op))

				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				input := vector.NewVec(types.T_int64.ToType())
				defer input.Free(mp)
				require.NoError(t, vector.AppendFixed(input, int64(0), true, mp))
				ids, err := svc.InsertValues(ctx, tableID, epoch, op, []*vector.Vector{input}, 1, 0)
				require.NoError(t, err)
				require.EqualValues(t, 31, ids.Last)

				key := privateResetKey{txnID: string(op.Txn().ID), tableID: tableID}
				svc.mu.Lock()
				priv := svc.mu.renameStates[key].private.(*tableCache)
				svc.mu.Unlock()
				cc := priv.getColumnCache("k")
				require.NotNil(t, cc)

				// Block column inspection inside both concurrent reclaimers after they pin priv.
				var wg sync.WaitGroup
				defer wg.Wait()
				cc.Lock()
				locked := true
				defer func() {
					if locked {
						cc.Unlock()
					}
				}()

				copyResult := make(chan uint64, 1)
				type reclaimResult struct {
					offset        uint64
					authoritative bool
				}
				reclaim := make(chan reclaimResult, 1)
				wg.Add(2)
				go func() {
					defer wg.Done()
					copyResult <- AlterCopyOffset(svc, tableID, epoch, 0, persisted, op)
				}()
				go func() {
					defer wg.Done()
					off, auth := ReclaimUnusedOffset(svc, tableID, epoch, "k", 0, persisted, op)
					reclaim <- reclaimResult{off, auth}
				}()

				require.Eventually(t, func() bool {
					priv.lifecycle.Lock()
					defer priv.lifecycle.Unlock()
					return priv.lifecycle.users == 2
				}, 5*time.Second, time.Millisecond)

				started := make(chan struct{})
				mutErr := make(chan error, 1)
				wg.Add(1)
				go func() {
					defer wg.Done()
					close(started)
					switch mode {
					case "rollback":
						mutErr <- op.Rollback(ctx)
					case "commit":
						mutErr <- op.Commit(ctx)
					case "reset_discard":
						if err := svc.SetOffset(WithAutoIncrementEpoch(ctx, epoch+1, op), tableID, "k", 499, op); err != nil {
							mutErr <- err
							return
						}
						mutErr <- svc.DiscardOffsetReset(ctx, tableID, op)
					case "close":
						svc.Close()
						mutErr <- nil
					case "second_rename":
						mutErr <- svc.RenameColumn(WithAutoIncrementRenameEpoch(ctx, epoch, epoch+1, op), tableID, "k", "m", 0, op)
					}
				}()

				<-started
				if mode == "rollback" || mode == "reset_discard" || mode == "close" {
					// These paths detach priv under s.mu before calling priv.retire() (which
					// waits on cc.Lock()), so waiting on s.mu guarantees priv is detached while
					// both reclaimers still hold active pins.
					require.Eventually(t, func() bool {
						svc.mu.Lock()
						defer svc.mu.Unlock()
						if mode == "close" {
							return svc.mu.closed
						}
						rs := svc.mu.renameStates[key]
						return rs == nil || rs.private == nil
					}, 5*time.Second, time.Millisecond)
				}

				cc.Unlock()
				locked = false
				wg.Wait()

				require.NoError(t, <-mutErr)
				switch mode {
				case "rollback", "commit":
					txnClosed = true
				case "close":
					closed = true
				}

				require.Contains(t, []uint64{31, persisted}, <-copyResult)
				require.Contains(t, []reclaimResult{{31, true}, {persisted, false}}, <-reclaim)

				priv.lifecycle.Lock()
				users, retired, isClosed := priv.lifecycle.users, priv.lifecycle.retired, priv.lifecycle.closed
				priv.lifecycle.Unlock()
				require.Zero(t, users)
				if mode == "commit" {
					require.False(t, retired)
					require.False(t, isClosed)
					require.EqualValues(t, 31, AlterCopyOffset(svc, tableID, epoch, 0, persisted, nil))
				} else {
					require.True(t, retired)
					require.True(t, isClosed)
					require.EqualValues(t, persisted, AlterCopyOffset(svc, tableID, epoch, 0, persisted, op))
					if mode == "second_rename" {
						require.EqualValues(t, 31, AlterCopyOffset(svc, tableID, epoch+1, 0, persisted, op))
						got, auth := ReclaimUnusedOffset(svc, tableID, epoch+1, "m", 0, persisted, op)
						require.EqualValues(t, 31, got)
						require.True(t, auth)
					}
				}
			})
		})
	}
}

func TestNarrowAutoColumnLimitIssuanceReclaim(t *testing.T) {
	t.Run("int8", func(t *testing.T) { testNarrowLimitReclaim[int8](t, types.T_int8, math.MaxInt8) })
	t.Run("uint8", func(t *testing.T) { testNarrowLimitReclaim[uint8](t, types.T_uint8, math.MaxUint8) })
	t.Run("int16", func(t *testing.T) { testNarrowLimitReclaim[int16](t, types.T_int16, math.MaxInt16) })
	t.Run("uint16", func(t *testing.T) { testNarrowLimitReclaim[uint16](t, types.T_uint16, math.MaxUint16) })
}

func testNarrowLimitReclaim[T constraints.Integer](t *testing.T, typ types.T, limit uint64) {
	for _, target := range []uint64{limit - 1, limit} {
		for _, mode := range []string{"generated", "mixed", "explicit"} {
			t.Run(fmt.Sprintf("%d/%s", target, mode), func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
				mem := NewMemStore()
				require.NoError(t, mem.Create(ctx, 1, []AutoColumn{
					{TableID: 1, ColName: "id", Step: 1, Offset: target - 1, onDemand: true},
				}, nil))
				local := NewIncrService("", mem, Config{CountPerAllocate: 10})
				defer local.Close()
				remote := NewIncrService("", mem, Config{CountPerAllocate: 10})
				defer remote.Close()
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				input := vector.NewVec(typ.ToType())
				defer input.Free(mp)
				switch mode {
				case "generated":
					require.NoError(t, vector.AppendFixed(input, T(0), true, mp))
				case "mixed":
					require.NoError(t, vector.AppendFixed(input, T(1), false, mp))
					require.NoError(t, vector.AppendFixed(input, T(0), true, mp))
				case "explicit":
					require.NoError(t, vector.AppendFixed(input, T(target), false, mp))
				}
				ids, err := local.InsertValues(ctx, 1, 0, nil, []*vector.Vector{input}, input.Length(), 0)
				require.NoError(t, err)
				if mode == "explicit" {
					require.Zero(t, ids.Last)
				} else {
					require.Equal(t, target, ids.First)
					require.Equal(t, target, ids.Last)
				}
				cols, err := mem.GetColumns(ctx, 1, nil)
				require.NoError(t, err)
				require.Equal(t, target, cols[0].Offset)
				got, authoritative := ReclaimUnusedOffset(local, 1, 0, "id", 0, target, nil)
				require.Equal(t, target, got)
				require.Equal(t, mode != "explicit", authoritative)

				// Neither a cold remote service nor one warmed by SHOW has
				// generated the durable high-water value.
				for _, warm := range []bool{false, true} {
					if warm {
						_, err := remote.CurrentValueByIndex(ctx, 1, 0)
						require.NoError(t, err)
					}
					got, authoritative = ReclaimUnusedOffset(remote, 1, 0, "id", 0, target, nil)
					require.Equal(t, target, got)
					require.False(t, authoritative)
				}
				if target == limit {
					// A failed generation on a cache with only explicit
					// or remote issuance cannot certify the saturated offset.
					failed := vector.NewVec(typ.ToType())
					defer failed.Free(mp)
					require.NoError(t, vector.AppendFixed(failed, T(0), true, mp))
					require.NoError(t, vector.AppendFixed(failed, T(1), false, mp))
					_, err = remote.InsertValues(ctx, 1, 0, nil, []*vector.Vector{failed}, 2, 0)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
					got, authoritative = ReclaimUnusedOffset(remote, 1, 0, "id", 0, target, nil)
					require.Equal(t, target, got)
					require.False(t, authoritative)
				}
			})
		}
	}
}
