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

package disttae

import (
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

type countedReplayDeletes struct {
	engine.Tombstoner
	calls int
}

func (d *countedReplayDeletes) ApplyInMemTombstones(bid *types.Blockid, rows *bitmap.Bitmap, deleted *objectio.Bitmap) {
	d.calls++
	d.Tombstoner.ApplyInMemTombstones(bid, rows, deleted)
}

func TestReplayFilterReader(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	op, closeOp := client.NewTestTxnOperator(ctx)
	defer closeOp()
	packer := types.NewPacker()
	defer packer.Close()
	state := logtailreplay.NewPartitionState("", false, 22, false)
	attrs := []string{"rowid", "time", "id", "c", catalog.FakePrimaryKeyColName}
	b := batch.NewWithSize(5)
	defer b.Clean(mp)
	for i, k := range []types.T{types.T_Rowid, types.T_TS, types.T_int32, types.T_char, types.T_uint64} {
		b.Vecs[i] = vector.NewVec(k.ToType(), mp)
	}
	wide := []byte(strings.Repeat("x", 120))
	for i := range 80000 {
		block := testBlockID(uint16(i/8192 + 1))
		require.NoError(t, vector.AppendFixed(b.Vecs[0], types.NewRowid(&block, uint32(i%8192)), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[1], types.BuildTS(3, 0), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[2], int32(i+1), i == 4, mp))
		require.NoError(t, vector.AppendBytes(b.Vecs[3], wide, false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[4], uint64(i+1), false, mp))
	}
	state.HandleRowsInsert(ctx, mustMarshalVectors(b.Vecs...), attrs, 2, packer, mp)
	typ := plan.Type{Id: int32(types.T_int32)}
	def := &plan.TableDef{Name: "t", Name2ColIndex: map[string]int32{"id": 0, "c": 1, catalog.FakePrimaryKeyColName: 2},
		Cols: []*plan.ColDef{{Name: "id", Typ: typ}, {Name: "c", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_char)}}, {Name: catalog.FakePrimaryKeyColName, Seqnum: 2, Hidden: true, Typ: plan.Type{Id: int32(types.T_uint64)}}},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName, Names: []string{catalog.FakePrimaryKeyColName}}}
	fold := &plan.FoldVal{IsConst: true}
	expr := &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "="}, Args: []*plan.Expr{
		{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "t.id"}}},
		{Typ: typ, Expr: &plan.Expr_Fold{Fold: fold}},
	}}}}
	for _, tc := range []struct {
		key          int32
		calls, bytes int
	}{{-1, 0, 0}, {5, 0, 0}, {80000, 1, 120}, {1, 1, 0}} {
		t.Run(fmt.Sprint(tc.key), func(t *testing.T) {
			extra := readutil.NewEmptyTombstoneData()
			block := testBlockID(1)
			extra.AppendInMemory(types.NewRowid(&block, 0))
			deletes := &countedReplayDeletes{Tombstoner: extra}
			ls := &LocalDisttaeDataSource{ctx: ctx, mp: mp, pState: state, snapshotTS: types.MaxTs(), table: &txnTable{db: &txnDatabase{op: op}, tableId: 22, tableDef: def},
				category: engine.ShardingRemoteDataSource, extraTombstones: deletes, tombstonePolicy: engine.Policy_SkipAll, iteratePhase: engine.InMem}
			fold.Data = types.EncodeInt32(&tc.key)
			rd, err := readutil.NewReader(ctx, mp, nil, nil, def, timestamp.Timestamp{}, expr, ls, engine.FilterHint{AllowReplayFilter: true})
			require.NoError(t, err)
			defer func() { require.NoError(t, rd.Close()); require.Nil(t, ls.replay.batch); require.Nil(t, ls.replay.vec) }()
			require.Equal(t, tc.key, ls.replay.pred.Value)
			out := batch.NewWithSize(1)
			out.Vecs[0] = vector.NewVec(types.T_char.ToType(), mp)
			defer out.Clean(mp)
			end, err := rd.Read(ctx, []string{"c"}, nil, mp, out)
			require.NoError(t, err)
			require.Equal(t, tc.bytes == 0, end)
			require.Equal(t, tc.calls, deletes.calls)
			require.Equal(t, tc.bytes, len(out.Vecs[0].GetArea()))
			if !end {
				require.Equal(t, wide, out.Vecs[0].GetBytesAt(0))
				_, hit := ls.memPKFilter.Exact()
				require.False(t, hit)
			}
		})
	}
}

func TestReplayFilterDeleteSources(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	op, closeOp := client.NewTestTxnOperator(ctx)
	defer closeOp()
	txn := &Transaction{op: op, deletedBlocks: &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}}
	op.AddWorkspace(txn)
	ls := &LocalDisttaeDataSource{ctx: ctx, mp: mp, table: &txnTable{db: &txnDatabase{op: op}, tableId: 22}}
	defer ls.Close()
	block := testBlockID(2)
	txn.deletedBlocks.addDeletedBlocks(23, &block, []int64{0})
	require.False(t, ls.hasUncommittedDeletes())
	txn.deletedBlocks.addDeletedBlocks(22, &block, []int64{1})
	require.True(t, ls.hasUncommittedDeletes())
	ls.tombstonePolicy = engine.Policy_SkipUncommitedInMemory
	require.False(t, ls.hasUncommittedDeletes())
	txn.flushedTombstones.tables = map[uint64]map[objectio.ObjectStats]int{22: {testTombstoneStats(2, 2): 1}}
	require.True(t, ls.hasUncommittedDeletes())
	ls.tombstonePolicy = engine.Policy_SkipAll
	require.False(t, ls.hasUncommittedDeletes())
	extra := readutil.NewEmptyTombstoneData()
	extra.AppendInMemory(types.NewRowid(&block, 2))
	ls.category = engine.ShardingRemoteDataSource
	ls.extraTombstones = extra
	require.True(t, ls.hasUncommittedDeletes())
	ls.tombstonePolicy = engine.Policy_SkipUncommitedS3
	del := batch.NewWithSize(1)
	defer del.Clean(mp)
	del.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	require.NoError(t, vector.AppendFixed(del.Vecs[0], types.NewRowid(&block, 3), false, mp))
	del.SetRowCount(1)
	txn.writes = []Entry{{typ: DELETE, tableId: 22, bat: del}}
	ls.txnOffset = 1
	rows := make([]testMaterializedSnapshotRow, 0, 4)
	for i := range 4 {
		rows = append(rows, testMaterializedSnapshotRow{rowID: types.NewRowid(&block, uint32(i)), ts: types.BuildTS(2, 0), id: int64(i + 10)})
	}
	ls.pState = newTestMaterializedSnapshotPartitionState(t, mp, rows)
	ls.snapshotTS = types.MaxTs()
	ls.memPKFilter = &readutil.MemPKFilter{}
	typ := types.T_int64.ToType()
	out := batch.NewWithSize(1)
	defer out.Clean(mp)
	out.Vecs[0] = vector.NewVec(typ, mp)
	require.NoError(t, vector.AppendFixed(out.Vecs[0], int64(99), false, mp))
	out.SetRowCount(1)
	require.NoError(t, ls.filterInMemCommittedInserts(ctx, []types.Type{typ}, []uint16{0}, mp, out))
	require.Equal(t, []int64{99, 10}, vector.MustFixedColWithTypeCheck[int64](out.Vecs[0]))
	ls.extraTombstones = nil
	txn.deletedBlocks.clean()
	require.True(t, ls.hasUncommittedDeletes())
	ls.txnOffset = 0
	require.False(t, ls.hasUncommittedDeletes())
}

func TestReplayFilterLayoutFallback(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := batch.NewWithSize(3)
	defer b.Clean(mp)
	b.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed(b.Vecs[2], int32(10), false, mp))
	b.SetRowCount(1)
	f := replayFilter{pred: readutil.ReplayInt32Equal{Name: "id", Value: 11}}
	e := &logtailreplay.RowEntry{}
	for _, name := range []string{"id", "", "old", "id"} {
		e.Batch = &logtailreplay.ReplayBatch{Batch: b, Attrs: []string{"r", "ts", name}}
		require.Equal(t, name == "id", f.rejects(e))
	}
	e.Offset = 1
	require.False(t, f.rejects(e))
	e.Batch = nil
	require.False(t, f.rejects(e))
}
