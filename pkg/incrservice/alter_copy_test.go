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

package incrservice

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"

	"github.com/stretchr/testify/require"
)

func TestAlterCopyOffset(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []uint64
		want   uint64
	}{
		{"after first insert", []uint64{32, 10031}, 31},
		{"empty copy with start", []uint64{31, 10031}, 30},
		{"prefetched", []uint64{32, 5031, 5031, 10031}, 31},
		{"other CN intervened", []uint64{32, 101, 5031, 10031}, 5030},
		{"other CN owns tail", []uint64{32, 5031}, 10030},
		{"exhausted", nil, 10030},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := AutoColumn{ColIndex: 1, ColName: "id", Step: 1}
			cc := &columnCache{col: col, committed: true, ranges: &ranges{step: 1, values: tc.values}}
			table := &tableCache{tableID: 8, epochID: 2, cols: []AutoColumn{col}}
			table.mu.cols = map[string]*columnCache{"id": cc}
			s := &service{}
			s.mu.tables = map[uint64]incrTableCache{8: table}
			alter := func() uint64 {
				t.Helper()
				got := AlterCopyOffset(s, 8, 2, 1, 10030, nil)
				require.Zero(t, table.lifecycle.users)
				return got
			}
			require.Equal(t, tc.want, alter())
			require.EqualValues(t, 10030, AlterCopyOffset(s, 8, 3, 1, 10030, nil))
			require.EqualValues(t, 10030, AlterCopyOffset(s, 8, 2, 0, 10030, nil))
			require.EqualValues(t, 10030, AlterCopyOffset(s, 7, 2, 1, 10030, nil))

			cc.allocation = newAllocationAttempt()
			require.EqualValues(t, 10030, alter())
			cc.allocation = nil
			cc.pending = &pendingAllocation{}
			require.EqualValues(t, 10030, alter())
			cc.pending = nil
			cc.retired = true
			require.EqualValues(t, 10030, alter())
			cc.retired = false
			cc.overflow = true
			require.EqualValues(t, 10030, alter())
			cc.overflow = false
			cc.col.Step = 2
			require.EqualValues(t, 10030, alter())
			cc.col.Step = 1
			s.mu.closed = true
			require.EqualValues(t, 10030, alter())
		})
	}

	for _, legacy := range []bool{false, true} {
		name := "source_slots"
		if legacy {
			name = "legacy_physical_key"
		}
		t.Run(name, func(t *testing.T) {
			a := AutoColumn{ColIndex: 1, ColName: "a", Step: 1}
			b := AutoColumn{ColIndex: 2, ColName: "b", Step: 1}
			if legacy {
				a.ColName, a.catalogName = "old_a", "a"
			}
			table := &tableCache{tableID: 8, cols: []AutoColumn{a, b}}
			table.mu.cols = map[string]*columnCache{
				a.ColName: {col: a, committed: true, hasIssued: true, lastIssued: 2, ranges: &ranges{step: 1, values: []uint64{3, 10001}}},
				b.ColName: {col: b, committed: true, hasIssued: true, lastIssued: 1, ranges: &ranges{step: 1, values: []uint64{2, 10001}}},
			}
			s := &service{}
			s.mu.tables = map[uint64]incrTableCache{8: table}
			const persisted = uint64(10000)
			// In a COPY rename a -> b or a swap a <-> b, the
			// destination names refer to the other source slot.
			require.EqualValues(t, 2, AlterCopyOffset(s, 8, 0, 1, persisted, nil))
			swapped := map[string]uint64{
				"b": AlterCopyOffset(s, 8, 0, 1, persisted, nil),
				"a": AlterCopyOffset(s, 8, 0, 2, persisted, nil),
			}
			require.Equal(t, map[string]uint64{"b": 2, "a": 1}, swapped)
			// Partition DDL still uses the caller's name before its index.
			got, authoritative := ReclaimUnusedOffset(s, 8, 0, "B", 1, persisted, nil)
			require.EqualValues(t, 1, got)
			require.True(t, authoritative)
			got, authoritative = ReclaimUnusedOffset(s, 8, 0, "missing", 1, persisted, nil)
			require.EqualValues(t, 2, got)
			require.True(t, authoritative)

			require.Equal(t, persisted, AlterCopyOffset(s, 8, 0, 0, persisted, nil), "missing slot")
			internal := AutoColumn{ColIndex: 1, ColName: "hidden", Step: 1, isInternal: true}
			table.cols = append(table.cols, internal)
			require.EqualValues(t, 2, AlterCopyOffset(s, 8, 0, 1, persisted, nil), "ignore internal slot")
			duplicate := AutoColumn{ColIndex: 1, ColName: "duplicate", Step: 1}
			table.cols = append(table.cols, duplicate)
			require.Equal(t, persisted, AlterCopyOffset(s, 8, 0, 1, persisted, nil), "ambiguous slot even if one cache is missing")
			table.mu.cols[duplicate.ColName] = &columnCache{col: duplicate, committed: true, ranges: &ranges{step: 1, values: []uint64{4, 10001}}}
			require.Equal(t, persisted, AlterCopyOffset(s, 8, 0, 1, persisted, nil), "ambiguous slot")
			require.Zero(t, table.lifecycle.users)
		})
	}
}

func TestAlterCopyOffsetSameTransaction(t *testing.T) {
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
		defer createTxn.Rollback(ctx)
		defer otherTxn.Rollback(ctx)

		col := AutoColumn{TableID: 8, ColIndex: 1, ColName: "id", Offset: 30, Step: 1}
		otherCol := AutoColumn{TableID: 8, ColIndex: 2, ColName: "b", Offset: 30, Step: 1}
		require.NoError(t, svc.Create(ctx, 8, []AutoColumn{col, otherCol}, createTxn))
		const persisted = uint64(10030)
		alter := func(op client.TxnOperator) uint64 {
			return AlterCopyOffset(svc, 8, 0, 1, persisted, op)
		}
		require.EqualValues(t, 30, alter(createTxn), "untouched creator-owned suffix")
		require.EqualValues(t, persisted, alter(otherTxn), "foreign transaction")
		require.EqualValues(t, persisted, alter(nil), "missing transaction")
		require.EqualValues(t, persisted, AlterCopyOffset(svc, 8, 1, 1, persisted, createTxn), "stale epoch")

		table := svc.getTableCache(8).(*tableCache)
		cc := table.getColumnCache("id")
		var issued uint64
		require.NoError(t, cc.applyAutoValues(ctx, 1, 1, nil,
			func(int) bool { return false },
			func(_ int, v uint64, _ timestamp.Timestamp) error { issued = v; return nil }, nil))
		require.EqualValues(t, 31, issued)
		require.EqualValues(t, 31, alter(createTxn), "partially issued creator-owned suffix")
		require.EqualValues(t, persisted, alter(otherTxn))
		require.EqualValues(t, persisted, alter(nil))
		next, err := cc.current(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 32, next, "reclaim must not consume or rewind the source cache")
		// Both columns reserved the same end, but only slot 1 issued 31.
		// A COPY mapping id -> b must keep slot 1's own mark.
		require.EqualValues(t, 31, alter(createTxn))
		require.EqualValues(t, 30, AlterCopyOffset(svc, 8, 0, 2, persisted, createTxn))
		got, authoritative := ReclaimUnusedOffset(svc, 8, 0, "b", 1, persisted, createTxn)
		require.EqualValues(t, 30, got)
		require.False(t, authoritative)
		require.EqualValues(t, persisted, AlterCopyOffset(svc, 8, 0, 2, persisted, otherTxn))
		require.EqualValues(t, persisted, AlterCopyOffset(svc, 8, 0, 2, persisted, nil))
		require.Zero(t, table.lifecycle.users)
		require.NoError(t, createTxn.Commit(ctx))
		require.NoError(t, otherTxn.Rollback(ctx))
	})
}

func TestAlterCopyOffsetTerminal(t *testing.T) {
	const last = uint64(math.MaxUint64)
	cc := &columnCache{col: AutoColumn{Step: 1}, committed: true,
		terminal: true, terminalValue: last,
		ranges: &ranges{step: 1, values: []uint64{last - 1, last}}}
	require.Equal(t, last-2, cc.alterCopyOffset(last))
	// A stale catalog bound cannot prove ownership.
	require.Equal(t, last-1, cc.alterCopyOffset(last-1))
	issue := func(want uint64) {
		t.Helper()
		var issued uint64
		require.NoError(t, cc.applyAutoValues(context.Background(), 1, 1, nil,
			func(int) bool { return false }, func(_ int, v uint64, _ timestamp.Timestamp) error { issued = v; return nil }, nil))
		require.Equal(t, want, issued)
	}
	issue(last - 1)
	require.Equal(t, last-1, cc.alterCopyOffset(last))
	issue(last)
	require.Equal(t, last, cc.alterCopyOffset(last))
}
