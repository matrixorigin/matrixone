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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

func TestPartitionResizeOffsetRanges(t *testing.T) {
	for _, tc := range []struct {
		name                                                            string
		persisted, lastIssued                                           uint64
		ranges                                                          []uint64
		committed, ownedCreate, retired, allocating, overflow, terminal bool
		terminalValue, step                                             uint64
		want                                                            uint64
		authoritative                                                   bool
	}{
		{name: "contiguous unused suffix", persisted: 20, lastIssued: 5, ranges: []uint64{6, 11, 11, 21}, committed: true, step: 1, want: 5, authoritative: true},
		{name: "terminal unused endpoint", persisted: math.MaxUint64, lastIssued: math.MaxUint64 - 3, ranges: []uint64{math.MaxUint64 - 2, math.MaxUint64}, committed: true, terminal: true, terminalValue: math.MaxUint64, step: 1, want: math.MaxUint64 - 3, authoritative: true},
		{name: "terminal different reservation", persisted: 20, committed: true, terminal: true, terminalValue: 19, step: 1, want: 20},
		{name: "terminal zero", committed: true, terminal: true, step: 1},
		{name: "gap", persisted: 20, lastIssued: 4, ranges: []uint64{5, 10, 15, 21}, committed: true, step: 1, want: 14},
		{name: "manual watermark", persisted: 30, lastIssued: 5, ranges: []uint64{6, 21}, committed: true, step: 1, want: 30},
		{name: "zero residual", persisted: 10, ranges: []uint64{1, 11}, committed: true, step: 1, authoritative: true},
		{name: "other transaction private create", persisted: 20, ranges: []uint64{1, 21}, step: 1, want: 20},
		{name: "owned private create", persisted: 20, ranges: []uint64{1, 21}, ownedCreate: true, step: 1, authoritative: true},
		{name: "retired", persisted: 20, ranges: []uint64{1, 21}, committed: true, retired: true, step: 1, want: 20},
		{name: "allocating", persisted: 20, ranges: []uint64{1, 21}, committed: true, allocating: true, step: 1, want: 20},
		{name: "overflow", persisted: 20, ranges: []uint64{1, 21}, committed: true, overflow: true, step: 1, want: 20},
		{name: "legacy stride", persisted: 20, ranges: []uint64{1, 21}, committed: true, step: 2, want: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := &columnCache{
				col:       AutoColumn{Step: tc.step},
				ranges:    &ranges{values: tc.ranges},
				committed: tc.committed, retired: tc.retired, allocating: tc.allocating,
				overflow: tc.overflow, terminal: tc.terminal, terminalValue: tc.terminalValue,
				lastIssued: tc.lastIssued,
			}
			offset, authoritative := col.partitionResizeOffset(tc.persisted, tc.ownedCreate)
			require.Equal(t, tc.want, offset)
			require.Equal(t, tc.authoritative, authoritative)
			require.Equal(t, tc.ranges, col.ranges.values)
		})
	}
}

func TestPartitionResizeOffsetPrivateReset(t *testing.T) {
	runServiceTests(t, 2, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
		s := ss[0]
		cols := newTestTableDef(1)
		require.NoError(t, s.Create(ctx, 42, cols, ops[0]))
		require.NoError(t, ops[0].Commit(ctx))
		require.NoError(t, s.SetOffset(ctx, 42, cols[0].ColIndex, cols[0].ColName, 100, ops[1]))
		offset, authoritative, err := PartitionResizeOffset(ctx, s, 42, 0, 0, cols[0].ColIndex, ops[1])
		require.NoError(t, err)
		require.GreaterOrEqual(t, offset, uint64(100))
		require.False(t, authoritative)
		require.NoError(t, ops[1].Rollback(ctx))
	})
}

func TestPartitionResizeOffsetDemandOnly(t *testing.T) {
	for _, tc := range []struct {
		name             string
		oid              types.T
		cacheSize, limit uint64
		authoritative    bool
	}{
		{name: "tinyint", oid: types.T_int8, limit: math.MaxInt8, authoritative: true},
		{name: "tinyint unsigned", oid: types.T_uint8, limit: math.MaxUint8, authoritative: true},
		{name: "smallint", oid: types.T_int16, limit: math.MaxInt16, authoritative: true},
		{name: "smallint unsigned", oid: types.T_uint16, limit: math.MaxUint16, authoritative: true},
		{name: "explicit cache one", oid: types.T_int32, cacheSize: 1, limit: math.MaxInt32, authoritative: true},
		{name: "explicit speculative cache", oid: types.T_int8, cacheSize: 1000, limit: math.MaxInt8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runServiceTests(t, 1, func(ctx context.Context, ss []*service, ops []client.TxnOperator) {
				const tableID = 42
				s := ss[0]
				cols := GetAutoColumnFromDef(&plan.TableDef{TblId: tableID, AutoIdCache: tc.cacheSize, Cols: []*plan.ColDef{
					{Name: "id", Typ: plan.Type{Id: int32(tc.oid), AutoIncr: true}},
				}})
				require.Len(t, cols, 1)
				require.Equal(t, tc.authoritative, cols[0].demandOnly())
				require.NoError(t, s.store.Create(ctx, tableID, cols, nil))
				// Model a DDL snapshot taken before the peer advances the durable
				// offset. This CN has no local allocator cache for the table.
				require.NoError(t, s.store.SetOffset(ctx, tableID, "id", tc.limit-1, ops[0]))
				require.NoError(t, s.store.SetOffset(ctx, tableID, "id", tc.limit, nil))
				defer func() { require.NoError(t, ops[0].Rollback(ctx)) }()
				offset, authoritative, err := PartitionResizeOffset(ctx, s, tableID, 0, tc.cacheSize, cols[0].ColIndex, ops[0])
				require.NoError(t, err)
				require.Equal(t, tc.limit, offset)
				require.Equal(t, tc.authoritative, authoritative)
			})
		})
	}
}
