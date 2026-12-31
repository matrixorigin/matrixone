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
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/stretchr/testify/require"

	rt "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"

	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

type fixedObjectIter struct {
	entries []objectio.ObjectEntry
	pos     int
}

func (i *fixedObjectIter) Next() bool {
	if i.pos >= len(i.entries) {
		return false
	}
	i.pos++
	return true
}

func (i *fixedObjectIter) Entry() objectio.ObjectEntry {
	return i.entries[i.pos-1]
}

func (i *fixedObjectIter) Close() error {
	return nil
}

func TestReusableObjectStatsIterAllocations(t *testing.T) {
	const count = 10_000
	entries := make([]objectio.ObjectEntry, count)

	var visited int
	allocs := testing.AllocsPerRun(10, func() {
		visited = 0
		iter := reusableObjectStatsIter{
			iter: &fixedObjectIter{entries: entries},
		}
		for {
			stats, err := iter.next()
			if err != nil {
				t.Fatal(err)
			}
			if stats == nil {
				break
			}
			visited++
		}
	})

	require.Equal(t, count, visited)
	require.LessOrEqual(t, allocs, float64(2))
}

func TestLocalDisttaeDataSourceUsesTombstoneObjectIndex(t *testing.T) {
	pState := logtailreplay.NewPartitionState("", true, 0, false)
	pState.UpdateDuration(types.BuildTS(0, 0), types.MaxTs())

	stats := testTombstoneStats(10, 20)
	require.NoError(t, objectio.SetObjectStatsObjectName(
		&stats,
		objectio.BuildObjectName(objectio.NewSegmentid(), 0),
	))
	require.NoError(t, objectio.SetObjectStatsSize(&stats, 1))
	require.NoError(t, pState.HandleObjectEntry(
		context.Background(),
		nil,
		objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  types.BuildTS(1, 0),
		},
		true,
	))

	ls := LocalDisttaeDataSource{
		ctx:        context.Background(),
		pState:     pState,
		snapshotTS: types.BuildTS(2, 0),
		rangeSlice: readutil.NewBlockListRelationData(
			tombstoneRangeIndexMinBlocks,
		).GetBlockInfoSlice(),
	}
	block := testBlockID(5)
	offsets := []int64{7}

	rows := rowsMask(t, offsets, 0)
	err := ls.applyPStateTombstoneObjects(&block, rows, nil)
	require.NoError(t, err)
	require.Equal(t, offsets, maskRows(rows))
	require.True(t, ls.pStateTombstoneObjects.initialized)
	require.Len(t, ls.pStateTombstoneObjects.index.objects, 1)
	require.Empty(t, ls.pStateTombstoneObjects.candidates)

	require.NoError(t, ls.initPStateTombstoneObjectIndex())
	require.Len(t, ls.pStateTombstoneObjects.index.objects, 1)
}

type countedReplayRows struct {
	logtailreplay.RowsIter
	calls int
}

func (it *countedReplayRows) Next() bool {
	it.calls++
	return it.RowsIter.Next()
}

func TestCommittedReplayAdmitsOutputBeforeAdvancing(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	block, stamp := testBlockID(7), types.BuildTS(4, 0)
	rows := []testMaterializedSnapshotRow{
		{rowID: types.NewRowid(&block, 0), ts: stamp, id: 42},
		{rowID: types.NewRowid(&block, 1), ts: stamp, id: 43},
		{rowID: types.NewRowid(&block, 2), ts: stamp.Next(), id: 44},
	}
	state := newTestMaterializedSnapshotPartitionState(t, mp, rows)
	typ := types.T_int64.ToType()
	for _, tc := range []struct {
		name   string
		budget uint64
		calls  int
	}{
		{"first-row-denied", 7, 1},
		{"growth-denied", 23, 2},
		{"fits", 24, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			it := &countedReplayRows{RowsIter: state.NewRowsIter(stamp, nil, false)}
			ls := &LocalDisttaeDataSource{mp: mp, ctx: ctx, pState: state, snapshotTS: stamp,
				tombstonePolicy: engine.Policy_SkipAll, memPKFilter: &readutil.MemPKFilter{}}
			ls.pStateRows.insIter = it
			defer ls.Close()

			registry, err := mpool.NewAllocationAccountRegistry(1, 32)
			require.NoError(t, err)
			account, err := registry.Open(tc.budget)
			require.NoError(t, err)
			defer func() {
				require.Zero(t, account.Snapshot().Used)
				_, _, err := registry.CompleteTerminal(account)
				require.NoError(t, err)
			}()
			selection, err := mp.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)
			out := batch.NewWithSize(1)
			defer out.Clean(selection)
			out.Vecs[0] = vector.NewVec(typ, selection)

			err = ls.filterInMemCommittedInserts(ctx, []types.Type{typ}, []uint16{0}, selection, out)
			if tc.name == "fits" {
				require.NoError(t, err)
				require.Equal(t, []int64{42, 43}, vector.MustFixedColWithTypeCheck[int64](out.Vecs[0]))
			} else {
				require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
			}
			require.Equal(t, tc.calls, it.calls)
		})
	}
}

func TestLocalCommittedInsertReadsTimeFromRowEntry(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	commitTS := types.BuildTS(12, 0)
	pState := newTestMaterializedSnapshotPartitionState(t, mp, []testMaterializedSnapshotRow{
		{rowID: buildTestMaterializedSnapshotRowID(t, 3), ts: commitTS, id: 7, payload: 42},
	})
	ls := &LocalDisttaeDataSource{
		mp:              mp,
		ctx:             context.Background(),
		pState:          pState,
		snapshotTS:      types.BuildTS(13, 0),
		tombstonePolicy: engine.Policy_SkipAll,
		memPKFilter:     &readutil.MemPKFilter{},
	}
	defer ls.Close()
	out := batch.NewWithSize(2)
	out.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	out.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
	defer out.Clean(mp)

	require.NoError(t, ls.filterInMemCommittedInserts(
		context.Background(),
		[]types.Type{types.T_int64.ToType(), types.T_TS.ToType()},
		[]uint16{0, objectio.SEQNUM_COMMITTS}, mp, out,
	))
	require.Equal(t, 1, out.RowCount())
	require.Equal(t, int64(7), vector.GetFixedAtNoTypeCheck[int64](out.Vecs[0], 0))
	require.Equal(t, commitTS, vector.GetFixedAtNoTypeCheck[types.TS](out.Vecs[1], 0))
}

func TestRelationDataV2_MarshalAndUnMarshal(t *testing.T) {
	location := objectio.NewRandomLocation(0, 0)
	objID := location.ObjectId()
	metaLoc := objectio.ObjectLocation(location)

	relData := readutil.NewBlockListRelationData(0)
	blkNum := 10
	for i := 0; i < blkNum; i++ {
		blkID := types.NewBlockidWithObjectID(&objID, uint16(blkNum))
		blkInfo := objectio.BlockInfo{
			BlockID: blkID,
			MetaLoc: metaLoc,
		}
		blkInfo.ObjectFlags |= objectio.ObjectFlag_Appendable
		relData.AppendBlockInfo(&blkInfo)
	}

	tombstone := readutil.NewEmptyTombstoneData()
	for i := 0; i < 3; i++ {
		rowid := types.RandomRowid()
		tombstone.AppendInMemory(rowid)
	}
	var stats1, stats2 objectio.ObjectStats
	location1 := objectio.NewRandomLocation(1, 1111)
	location2 := objectio.NewRandomLocation(2, 1111)

	objectio.SetObjectStatsLocation(&stats1, location1)
	objectio.SetObjectStatsLocation(&stats2, location2)
	tombstone.AppendFiles(stats1, stats2)
	relData.AttachTombstones(tombstone)

	buf, err := relData.MarshalBinary()
	require.NoError(t, err)

	newRelData, err := readutil.UnmarshalRelationData(buf)
	require.NoError(t, err)
	require.Equal(t, relData.String(), newRelData.String())
}

func TestLocalDatasource_ApplyWorkspaceFlushedS3Deletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	txnOp, closeFunc := client.NewTestTxnOperator(ctx)
	defer closeFunc()

	txn := &Transaction{}
	txnOp.AddWorkspace(txn)

	txnDB := txnDatabase{
		op: txnOp,
	}

	txnTbl := txnTable{
		db: &txnDB,
	}

	pState := logtailreplay.NewPartitionState("", true, 0, false)

	proc := testutil.NewProc(t)

	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	ls := &LocalDisttaeDataSource{
		fs:     fs,
		ctx:    ctx,
		table:  &txnTbl,
		pState: pState,
	}

	int32Type := types.T_int32.ToType()
	var tombstoneRowIds []types.Rowid
	for i := 0; i < 3; i++ {
		writer := colexec.NewCNS3TombstoneWriter(proc.Mp(), fs, int32Type, -1)
		require.NoError(t, err)

		bat := readutil.NewCNTombstoneBatch(
			&int32Type,
			objectio.HiddenColumnSelection_None, proc.Mp(),
		)

		for j := 0; j < 10; j++ {
			row := types.RandomRowid()
			tombstoneRowIds = append(tombstoneRowIds, row)
			vector.AppendFixed[types.Rowid](bat.Vecs[0], row, false, proc.GetMPool())
			vector.AppendFixed[int32](bat.Vecs[1], int32(j), false, proc.GetMPool())
		}

		bat.SetRowCount(bat.Vecs[0].Length())

		err = writer.Write(ctx, bat)
		require.NoError(t, err)

		ss, err := writer.Sync(proc.Ctx)
		require.NoError(t, err)
		require.Equal(t, 1, len(ss))
		require.False(t, ss[0].IsZero())

		stats := vector.NewVec(types.T_blob.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(stats, ss[0][:], false, proc.Mp()))
		txn.flushedTombstones.adjust(txnTbl.tableId, stats, 1)
		stats.Free(proc.Mp())
	}

	deletedMask := objectio.GetReusableBitmap()
	defer deletedMask.Release()
	for i := range tombstoneRowIds {
		deletedMask.Clear()
		bid := tombstoneRowIds[i].BorrowBlockID()
		err := ls.applyWorkspaceFlushedS3Deletes(bid, nil, &deletedMask)
		require.NoError(t, err)

		require.True(t, deletedMask.Contains(uint64(tombstoneRowIds[i].GetRowOffset())))
	}
}

func TestBigS3WorkspaceIterMissingData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	txnOp, closeFunc := client.NewTestTxnOperator(ctx)
	defer closeFunc()

	// This batch can be obtained by 'insert into db.t1 select result from generate_series(1, 67117056) g;'
	s3Bat := batch.NewWithSize(2)
	s3Bat.SetRowCount(8193)
	s3BatAttrs := []string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats}
	txn := &Transaction{
		proc:          testutil.NewProc(t),
		op:            txnOp,
		deletedBlocks: &deletedBlocks{},
		writes: []Entry{
			{
				typ:        INSERT,
				databaseId: 11,
				tableId:    22,
				fileName:   "a-s3-file-name",
				bat:        s3Bat,
				attrs:      s3BatAttrs,
			},
		},
	}

	// This batch can be obtained by 'insert into db.t2 values (1);'
	normalBat := batch.NewWithSize(1)
	normalBat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), txn.proc.Mp())
	m := mpool.MustNewZero()
	normalBat.SetRowCount(1)
	require.NoError(t, vector.AppendFixed(normalBat.Vecs[0], int32(1), false, txn.proc.Mp()))
	_, err := txn.WriteBatch(INSERT, "", 0, 11, 23, "db", "t2", normalBat, nil, DNStore{})
	require.NoError(t, err)

	txnOp.AddWorkspace(txn)

	// query t2 table
	ls := &LocalDisttaeDataSource{
		mp:        txn.proc.Mp(),
		ctx:       ctx,
		txnOffset: len(txn.writes),
		table: &txnTable{
			db: &txnDatabase{
				databaseId: 11,
				op:         txnOp,
			},
			tableId: 23,
		},
		memPKFilter: &readutil.MemPKFilter{},
	}

	outBatch := batch.NewWithSize(1)
	outBatch.Vecs[0] = vector.NewVec(types.T_int32.ToType(), m)
	err = ls.filterInMemUnCommittedInserts(ctx, []uint16{0}, -1, m, outBatch)
	require.NoError(t, err)
	require.Equal(t, 1, outBatch.RowCount())
	require.Equal(t, 1, outBatch.Vecs[0].Length())
}

// Membership must not change which workspace vector ordinary centroid pruning
// reads: workspace batches prepend rowid to the physical column sequence.
func TestIvfWorkspaceReaderPreservesPhysicalPK(t *testing.T) {
	for _, tc := range []struct {
		name        string
		membership  bool
		memberStart int32
		centroid    int64
		wantRows    int
	}{
		{"without_membership", false, 1, 0, 1},
		{"matching_membership", true, 1, 0, 1},
		{"excluded_source_key", true, 100, 0, 0},
		{"excluded_centroid", true, 1, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mp := mpool.MustNewZero()
			defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
			txnOp, closeTxn := client.NewTestTxnOperator(ctx)
			defer closeTxn()
			tableDef := &plan.TableDef{
				Name:      "__mo_index_ivf_workspace_entries",
				TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
				Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName,
					Names: []string{"version", "centroid", catalog.IndexTablePrimaryColName}},
				Name2ColIndex: make(map[string]int32),
				Cols: []*plan.ColDef{
					{Name: "version", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
					{Name: "centroid", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
					{Name: catalog.IndexTablePrimaryColName, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int32)}},
					{Name: "entry", Seqnum: 3, Typ: plan.Type{Id: int32(types.T_array_float32)}},
					{Name: catalog.CPrimaryKeyColName, Seqnum: 4, Typ: plan.Type{Id: int32(types.T_varchar)}},
				},
			}
			cols := make([]string, len(tableDef.Cols))
			in := batch.NewWithSize(len(cols) + 1)
			defer in.Clean(mp)
			out := batch.NewWithSize(len(cols))
			defer out.Clean(mp)
			in.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
			require.NoError(t, vector.AppendFixed(in.Vecs[0], types.Rowid{}, false, mp))
			for i, col := range tableDef.Cols {
				cols[i] = col.Name
				tableDef.Name2ColIndex[col.Name] = int32(i)
				typ := plan2.ExprType2Type(&col.Typ)
				in.Vecs[i+1] = vector.NewVec(typ, mp)
				out.Vecs[i] = vector.NewVec(typ, mp)
			}
			inAttrs := append([]string{catalog.Row_ID}, cols...)
			require.NoError(t, vector.AppendFixed(in.Vecs[1], int64(0), false, mp))
			require.NoError(t, vector.AppendFixed(in.Vecs[2], int64(0), false, mp))
			require.NoError(t, vector.AppendFixed(in.Vecs[3], int32(42), false, mp))
			require.NoError(t, vector.AppendBytes(in.Vecs[4], types.ArrayToBytes([]float32{1, 0}), false, mp))
			packer := types.NewPacker()
			defer packer.Close()
			packer.EncodeInt64(0)
			packer.EncodeInt64(0)
			packer.EncodeInt32(42)
			require.NoError(t, vector.AppendBytes(in.Vecs[5], packer.GetBuf(), false, mp))
			in.SetRowCount(1)
			packer.Reset()
			packer.EncodeInt64(0)
			packer.EncodeInt64(tc.centroid)
			prefixes := vector.NewVec(types.T_varchar.ToType(), mp)
			defer prefixes.Free(mp)
			require.NoError(t, vector.AppendBytes(prefixes, packer.GetBuf(), false, mp))
			data, err := prefixes.MarshalBinary()
			require.NoError(t, err)
			expr := sqlutil.MakeInExpr(ctx, &plan.Expr{
				Typ:  tableDef.Cols[4].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 4, Name: catalog.CPrimaryKeyColName}},
			}, 1, data, true)
			pool := fileservice.NewPool(1, func() *types.Packer { return packer },
				func(p *types.Packer) { p.Reset() }, func(*types.Packer) {})
			txn := &Transaction{op: txnOp, engine: &Engine{packerPool: pool},
				writes: []Entry{{typ: INSERT, databaseId: 11, tableId: 22, bat: in, attrs: inAttrs}}}
			txnOp.AddWorkspace(txn)
			source := &LocalDisttaeDataSource{mp: mp, ctx: ctx, txnOffset: len(txn.writes),
				table:    &txnTable{db: &txnDatabase{op: txnOp, databaseId: 11}, tableId: 22},
				category: engine.ShardingLocalDataSource, iteratePhase: engine.InMem,
				tombstonePolicy: engine.Policy_SkipAll,
				rangeSlice:      readutil.NewBlockListRelationData(0).GetBlockInfoSlice()}
			hint := engine.FilterHint{}
			if tc.membership {
				keys := vector.NewVec(types.T_int32.ToType(), mp)
				defer keys.Free(mp)
				for i := int32(0); i < 101; i++ {
					require.NoError(t, vector.AppendFixed(keys, tc.memberStart+i, false, mp))
				}
				payload, err := docfilter.Build(keys)
				require.NoError(t, err)
				hint.BF, err = docfilter.New(payload)
				require.NoError(t, err)
			}
			// NewReader consumes source and the membership filter on all paths.
			r, err := readutil.NewReader(ctx, mp, pool, nil, tableDef,
				types.MaxTs().ToTimestamp(), expr, source, hint)
			require.NoError(t, err)
			defer r.Close()
			end, err := r.Read(ctx, cols, nil, mp, out)
			require.NoError(t, err)
			require.Equal(t, tc.wantRows == 0, end)
			require.Equal(t, tc.wantRows, out.RowCount())
			if tc.wantRows > 0 {
				require.Equal(t, []int32{42}, vector.MustFixedColWithTypeCheck[int32](out.Vecs[2]))
			}
		})
	}
}

func TestLocalDatasourceWorkspaceDeleteEntriesSortsWithoutMutatingBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	txnOp, closeFunc := client.NewTestTxnOperator(ctx)
	defer closeFunc()

	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	blk2 := types.NewBlockidWithObjectID(&oid, 2)
	blk3 := types.NewBlockidWithObjectID(&oid, 3)
	rows1 := []types.Rowid{
		types.NewRowid(&blk, 3),
		types.NewRowid(&blk, 1),
	}
	rows2 := []types.Rowid{
		types.NewRowid(&blk2, 2),
	}

	m := mpool.MustNewZero()
	delVec := vector.NewVec(types.T_Rowid.ToType(), m)
	for _, row := range rows1 {
		require.NoError(t, vector.AppendFixed(delVec, row, false, m))
	}
	require.False(t, delVec.GetSorted())

	delBat := batch.NewWithSize(1)
	delBatAttrs := []string{catalog.Row_ID}
	delBat.Vecs[0] = delVec
	delBat.SetRowCount(len(rows1))

	delVec2 := vector.NewVec(types.T_Rowid.ToType(), m)
	for _, row := range rows2 {
		require.NoError(t, vector.AppendFixed(delVec2, row, false, m))
	}
	delBat2 := batch.NewWithSize(1)
	delBat2Attrs := []string{catalog.Row_ID}
	delBat2.Vecs[0] = delVec2
	delBat2.SetRowCount(len(rows2))

	txn := &Transaction{
		op: txnOp,
		writes: []Entry{
			{
				typ:        DELETE,
				databaseId: 11,
				tableId:    22,
				bat:        delBat,
				attrs:      delBatAttrs,
			},
			{
				typ:        DELETE,
				databaseId: 11,
				tableId:    22,
				bat:        delBat2,
				attrs:      delBat2Attrs,
			},
		},
	}
	txnOp.AddWorkspace(txn)

	ls := &LocalDisttaeDataSource{
		ctx:       ctx,
		txnOffset: len(txn.writes),
		table: &txnTable{
			db: &txnDatabase{
				databaseId: 11,
				op:         txnOp,
			},
			tableId: 22,
		},
	}

	// A reader opened before these writes must not build the delete index
	// or hide the later deletion. A new offset must see the deletion.
	ls.txnOffset = 0
	require.Equal(t, []int64{1}, applyWSEntryDeletes(t, ls, &blk, []int64{1}))
	require.False(t, ls.workspaceDeletes.initialized)
	ls.txnOffset = len(txn.writes)
	require.Empty(t, applyWSEntryDeletes(t, ls, &blk, []int64{1}))

	entries := ls.workspaceDeleteEntriesLocked()
	require.Len(t, entries, 2)
	for _, entry := range entries {
		require.True(t, entry.sorted)
		require.True(t, slices.IsSortedFunc(entry.rowIds, func(a, b types.Rowid) int { return a.Compare(&b) }))
	}
	blkEntries := ls.workspaceDeleteEntriesForBlockLocked(&blk)
	require.Len(t, blkEntries, 1)
	require.Equal(t, []types.Rowid{types.NewRowid(&blk, 1), types.NewRowid(&blk, 3)}, blkEntries[0].rowIds)
	blk2Entries := ls.workspaceDeleteEntriesForBlockLocked(&blk2)
	require.Len(t, blk2Entries, 1)
	require.Equal(t, rows2, blk2Entries[0].rowIds)
	require.Empty(t, ls.workspaceDeleteEntriesForBlockLocked(&blk3))
	require.Equal(t, []int64{4}, applyWSEntryDeletes(t, ls, &blk, []int64{1, 3, 4}))
	require.Equal(t, []int64{4}, applyWSEntryDeletes(t, ls, &blk2, []int64{2, 4}))
	require.Equal(t, []int64{1, 4}, applyWSEntryDeletes(t, ls, &blk3, []int64{1, 4}))

	original := vector.MustFixedColNoTypeCheck[types.Rowid](delVec)
	require.Equal(t, rows1, original)
	require.False(t, delVec.GetSorted())
	require.Equal(t, rows2, vector.MustFixedColNoTypeCheck[types.Rowid](delVec2))
}

func TestLocalDatasourceWorkspaceDeleteEntriesMergesLargeDeleteSet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	txnOp, closeFunc := client.NewTestTxnOperator(ctx)
	defer closeFunc()

	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	blk2 := types.NewBlockidWithObjectID(&oid, 2)

	// Cross the merge threshold and mix blocks/order so the test exercises the
	// flatten-sort-then-split path, not just the small-entry cache path.
	writes := make([]Entry, 0, mergeWorkspaceDeleteEntriesThreshold+1)
	for i := 0; i < mergeWorkspaceDeleteEntriesThreshold+1; i++ {
		bid := &blk
		offset := uint32(i)
		if i%2 == 0 {
			bid = &blk2
			offset = uint32(mergeWorkspaceDeleteEntriesThreshold - i)
		}
		writes = append(writes, Entry{
			typ:        DELETE,
			databaseId: 11,
			tableId:    22,
			bat:        newWorkspaceDeleteBatch(t, []types.Rowid{types.NewRowid(bid, offset)}),
			attrs:      []string{catalog.Row_ID},
		})
	}

	txn := &Transaction{op: txnOp, writes: writes}
	txnOp.AddWorkspace(txn)

	ls := &LocalDisttaeDataSource{
		ctx:       ctx,
		txnOffset: len(txn.writes),
		table: &txnTable{
			db: &txnDatabase{
				databaseId: 11,
				op:         txnOp,
			},
			tableId: 22,
		},
	}

	entries := ls.workspaceDeleteEntriesLocked()
	require.Len(t, entries, 1)
	require.True(t, entries[0].sorted)
	require.Len(t, entries[0].rowIds, mergeWorkspaceDeleteEntriesThreshold+1)
	require.True(t, slices.IsSortedFunc(entries[0].rowIds, func(a, b types.Rowid) int { return a.Compare(&b) }))

	blkEntries := ls.workspaceDeleteEntriesForBlockLocked(&blk)
	require.Len(t, blkEntries, 1)
	require.True(t, blkEntries[0].sorted)
	for _, rowID := range blkEntries[0].rowIds {
		require.Equal(t, blk, *rowID.BorrowBlockID())
	}

	blk2Entries := ls.workspaceDeleteEntriesForBlockLocked(&blk2)
	require.Len(t, blk2Entries, 1)
	require.True(t, blk2Entries[0].sorted)
	for _, rowID := range blk2Entries[0].rowIds {
		require.Equal(t, blk2, *rowID.BorrowBlockID())
	}
}

func TestLocalDatasourceWorkspaceDeleteEntriesIndexesHotBlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	txnOp, closeFunc := client.NewTestTxnOperator(ctx)
	defer closeFunc()

	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	otherBlk := types.NewBlockidWithObjectID(&oid, 2)
	writes := make([]Entry, 0, indexWorkspaceDeleteEntriesForBlockThreshold+1)
	for i := indexWorkspaceDeleteEntriesForBlockThreshold - 1; i >= 0; i-- {
		writes = append(writes, Entry{
			typ:        DELETE,
			databaseId: 11,
			tableId:    22,
			bat:        newWorkspaceDeleteBatch(t, []types.Rowid{types.NewRowid(&blk, uint32(i))}),
			attrs:      []string{catalog.Row_ID},
		})
	}
	writes = append(writes, Entry{
		typ:        DELETE,
		databaseId: 11,
		tableId:    22,
		bat:        newWorkspaceDeleteBatch(t, []types.Rowid{types.NewRowid(&otherBlk, 7)}),
		attrs:      []string{catalog.Row_ID},
	})
	txn := &Transaction{op: txnOp, writes: writes}
	txnOp.AddWorkspace(txn)
	ls := &LocalDisttaeDataSource{
		ctx:       ctx,
		txnOffset: indexWorkspaceDeleteEntriesForBlockThreshold - 1,
		table: &txnTable{
			db:      &txnDatabase{databaseId: 11, op: txnOp},
			tableId: 22,
		},
	}

	require.Len(t, ls.workspaceDeleteEntriesForBlockLocked(&blk), indexWorkspaceDeleteEntriesForBlockThreshold-1)
	require.Equal(t, []int64{0}, applyWSEntryDeletes(t, ls, &blk, []int64{0}))
	require.Equal(t, []int64{indexWorkspaceDeleteEntriesForBlockThreshold},
		applyWSEntryDeletes(t, ls, &blk, []int64{indexWorkspaceDeleteEntriesForBlockThreshold}))
	require.Empty(t, ls.workspaceDeletes.pointRows)
	ls.txnOffset = len(txn.writes)
	require.Len(t, ls.workspaceDeleteEntriesForBlockLocked(&blk), indexWorkspaceDeleteEntriesForBlockThreshold)
	require.Empty(t, ls.workspaceDeletes.pointRows)
	require.Equal(t, []int64{indexWorkspaceDeleteEntriesForBlockThreshold},
		applyWSEntryDeletes(t, ls, &blk, []int64{indexWorkspaceDeleteEntriesForBlockThreshold}))
	_, seen := ls.workspaceDeletes.pointRows[blk]
	require.True(t, seen)
	require.Nil(t, ls.workspaceDeletes.pointRows[blk])
	require.Empty(t, applyWSEntryDeletes(t, ls, &blk, []int64{indexWorkspaceDeleteEntriesForBlockThreshold - 1}))
	require.Nil(t, ls.workspaceDeletes.pointRows[blk])
	require.Equal(t, []int64{indexWorkspaceDeleteEntriesForBlockThreshold},
		applyWSEntryDeletes(t, ls, &blk, []int64{indexWorkspaceDeleteEntriesForBlockThreshold}))
	require.Len(t, ls.workspaceDeletes.pointRows[blk], objectio.BlockMaxRows/64)
	require.Len(t, ls.workspaceDeleteEntriesForBlockLocked(&blk), indexWorkspaceDeleteEntriesForBlockThreshold)
	require.Empty(t, applyWSEntryDeletes(t, ls, &blk, []int64{indexWorkspaceDeleteEntriesForBlockThreshold - 1}))
	require.Equal(t, []int64{indexWorkspaceDeleteEntriesForBlockThreshold},
		applyWSEntryDeletes(t, ls, &blk, []int64{0, 1, indexWorkspaceDeleteEntriesForBlockThreshold - 1, indexWorkspaceDeleteEntriesForBlockThreshold}))
	require.Empty(t, applyWSEntryDeletes(t, ls, &otherBlk, []int64{7}))

	// A later workspace delete invalidates the point index. The row that was
	// a miss above must now be filtered.
	txn.writes = append(txn.writes, Entry{
		typ: DELETE, databaseId: 11, tableId: 22,
		bat:   newWorkspaceDeleteBatch(t, []types.Rowid{types.NewRowid(&blk, indexWorkspaceDeleteEntriesForBlockThreshold)}),
		attrs: []string{catalog.Row_ID},
	})
	ls.txnOffset = len(txn.writes)
	require.Len(t, ls.workspaceDeleteEntriesForBlockLocked(&blk), indexWorkspaceDeleteEntriesForBlockThreshold+1)
	require.Empty(t, ls.workspaceDeletes.pointRows)
	require.Empty(t, applyWSEntryDeletes(t, ls, &blk, []int64{indexWorkspaceDeleteEntriesForBlockThreshold}))
}

func TestLocalDatasourceWorkspaceDeleteEntriesKeepsLargeBlockBatches(t *testing.T) {
	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	for _, tc := range []struct {
		name      string
		totalRows int
		wantIndex bool
	}{
		{name: "at cap", totalRows: maxIndexedWorkspaceDeleteRowsPerBlock, wantIndex: true},
		{name: "above cap", totalRows: maxIndexedWorkspaceDeleteRowsPerBlock + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls := &LocalDisttaeDataSource{txnOffset: 1}
			ls.rc.WorkspaceLocked = true
			ls.workspaceDeletes.initialized = true
			ls.workspaceDeletes.txnOffset = 1
			ls.workspaceDeletes.entries = make([]workspaceDeleteEntry, indexWorkspaceDeleteEntriesForBlockThreshold)
			firstRows := tc.totalRows - len(ls.workspaceDeletes.entries) + 1
			rows := make([]types.Rowid, firstRows)
			for i := range rows {
				rows[i] = types.NewRowid(&blk, uint32(i))
			}
			ls.workspaceDeletes.entries[0] = workspaceDeleteEntry{rowIds: rows, sorted: true}
			for i := 1; i < len(ls.workspaceDeletes.entries); i++ {
				ls.workspaceDeletes.entries[i] = workspaceDeleteEntry{
					rowIds: []types.Rowid{types.NewRowid(&blk, uint32(len(rows)+i))},
					sorted: true,
				}
			}
			require.Len(t, ls.workspaceDeleteEntriesForBlockLocked(&blk), indexWorkspaceDeleteEntriesForBlockThreshold)
			for i := 0; i < 2; i++ {
				require.Equal(t, []int64{int64(tc.totalRows + 1)},
					applyWSEntryDeletes(t, ls, &blk, []int64{int64(tc.totalRows + 1)}))
			}
			require.Len(t, ls.workspaceDeleteEntriesForBlockLocked(&blk), indexWorkspaceDeleteEntriesForBlockThreshold)
			require.Equal(t, tc.wantIndex, len(ls.workspaceDeletes.pointRows[blk]) > 0)
		})
	}
}

func TestLocalDatasourceWorkspaceDeleteColdReadsKeepBatches(t *testing.T) {
	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	for _, rowsPerEntry := range []int{2, 32} {
		t.Run(fmt.Sprint(rowsPerEntry), func(t *testing.T) {
			entries := make([]workspaceDeleteEntry, indexWorkspaceDeleteEntriesForBlockThreshold)
			for i := range entries {
				rows := make([]types.Rowid, rowsPerEntry)
				for j := range rows {
					rows[j] = types.NewRowid(&blk, uint32((len(entries)-1-i)*len(rows)+j))
				}
				entries[i] = workspaceDeleteEntry{rowIds: rows, sorted: true}
			}
			ls := &LocalDisttaeDataSource{txnOffset: 1}
			ls.rc.WorkspaceLocked = true
			ls.workspaceDeletes.initialized = true
			ls.workspaceDeletes.txnOffset = 1
			ls.workspaceDeletes.entries = entries
			ls.workspaceDeletes.byBlock = map[objectio.Blockid][]workspaceDeleteEntry{blk: entries}

			rowCount := len(entries) * rowsPerEntry
			mask := objectio.GetReusableBitmap()
			defer mask.Release()
			ls.applyWorkspaceEntryDeletes(&blk, nil, &mask)
			require.True(t, mask.Contains(0))
			require.True(t, mask.Contains(uint64(rowCount-1)))
			require.Len(t, ls.workspaceDeletes.byBlock[blk], len(entries))

			require.Equal(t, []int64{int64(rowCount)}, applyWSEntryDeletes(t, ls, &blk, []int64{0, int64(rowCount)}))
			require.Len(t, ls.workspaceDeletes.byBlock[blk], len(entries))

			require.Empty(t, applyWSEntryDeletes(t, ls, &blk, []int64{int64(rowCount - rowsPerEntry)}))
			require.Len(t, ls.workspaceDeletes.byBlock[blk], len(entries))
			require.Empty(t, ls.workspaceDeletes.pointRows)

			require.Equal(t, []int64{int64(rowCount)}, applyWSEntryDeletes(t, ls, &blk, []int64{int64(rowCount)}))
			require.Len(t, ls.workspaceDeletes.byBlock[blk], len(entries))
			if rowsPerEntry > maxIndexedWorkspaceDeleteRowsPerBlock/len(entries) {
				require.Empty(t, ls.workspaceDeletes.pointRows)
			} else {
				_, seen := ls.workspaceDeletes.pointRows[blk]
				require.True(t, seen)
				require.Nil(t, ls.workspaceDeletes.pointRows[blk])
			}
		})
	}
}

func TestLocalDatasourceWorkspaceDeletePointIndexOffsetBoundary(t *testing.T) {
	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	for _, target := range []uint32{objectio.BlockMaxRows - 1, objectio.BlockMaxRows} {
		t.Run(fmt.Sprint(target), func(t *testing.T) {
			entries := make([]workspaceDeleteEntry, indexWorkspaceDeleteEntriesForBlockThreshold)
			for i := range entries {
				offset := uint32(i)
				if i == 0 {
					offset = target
				}
				entries[i] = workspaceDeleteEntry{
					rowIds: []types.Rowid{types.NewRowid(&blk, offset)}, sorted: true,
				}
			}
			ls := &LocalDisttaeDataSource{txnOffset: 1}
			ls.rc.WorkspaceLocked = true
			ls.workspaceDeletes.initialized = true
			ls.workspaceDeletes.txnOffset = 1
			ls.workspaceDeletes.entries = entries
			ls.workspaceDeletes.byBlock = map[objectio.Blockid][]workspaceDeleteEntry{blk: entries}

			miss := int64(objectio.BlockMaxRows - 2)
			for i := 0; i < 2; i++ {
				require.Equal(t, []int64{miss},
					applyWSEntryDeletes(t, ls, &blk, []int64{miss}))
			}
			require.Equal(t, target < objectio.BlockMaxRows, len(ls.workspaceDeletes.pointRows[blk]) > 0)
			require.Empty(t, applyWSEntryDeletes(t, ls, &blk, []int64{int64(target)}))
		})
	}
}

func TestLocalDatasourceWorkspaceDeletePointSearchSortedBatch(t *testing.T) {
	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	for _, count := range []int{31, 32, 33} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			rows := make([]types.Rowid, count)
			for i := range rows {
				rows[i] = types.NewRowid(&blk, uint32(i*17))
			}
			entries := []workspaceDeleteEntry{{rowIds: rows, sorted: true}}
			ls := &LocalDisttaeDataSource{txnOffset: 1}
			ls.rc.WorkspaceLocked = true
			ls.workspaceDeletes.initialized = true
			ls.workspaceDeletes.txnOffset = 1
			ls.workspaceDeletes.entries = entries
			ls.workspaceDeletes.byBlock = map[objectio.Blockid][]workspaceDeleteEntry{blk: entries}
			for _, offset := range []int64{0, int64((count / 2) * 17), int64((count - 1) * 17)} {
				require.Empty(t, applyWSEntryDeletes(t, ls, &blk, []int64{offset}))
			}
			require.Equal(t, []int64{1}, applyWSEntryDeletes(t, ls, &blk, []int64{1}))
			require.Equal(t, []int64{int64(count * 17)}, applyWSEntryDeletes(t, ls, &blk, []int64{int64(count * 17)}))
			require.Equal(t, rows, entries[0].rowIds)
		})
	}
}

func TestLocalDatasourceWorkspaceDeleteEntriesInvalidatesCacheWhenTxnOffsetChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	txnOp, closeFunc := client.NewTestTxnOperator(ctx)
	defer closeFunc()

	oid := types.NewObjectid()
	blk := types.NewBlockidWithObjectID(&oid, 1)
	blk2 := types.NewBlockidWithObjectID(&oid, 2)
	row := types.NewRowid(&blk, 1)
	row2 := types.NewRowid(&blk2, 2)

	txn := &Transaction{
		op: txnOp,
		writes: []Entry{
			{
				typ:        DELETE,
				databaseId: 11,
				tableId:    22,
				bat:        newWorkspaceDeleteBatch(t, []types.Rowid{row}),
				attrs:      []string{catalog.Row_ID},
			},
			{
				typ:        DELETE,
				databaseId: 11,
				tableId:    22,
				bat:        newWorkspaceDeleteBatch(t, []types.Rowid{row2}),
				attrs:      []string{catalog.Row_ID},
			},
		},
	}
	txnOp.AddWorkspace(txn)

	ls := &LocalDisttaeDataSource{
		ctx:       ctx,
		txnOffset: 1,
		table: &txnTable{
			db: &txnDatabase{
				databaseId: 11,
				op:         txnOp,
			},
			tableId: 22,
		},
	}

	require.Equal(t, []workspaceDeleteEntry{{rowIds: []types.Rowid{row}, sorted: true}}, ls.workspaceDeleteEntriesForBlockLocked(&blk))
	require.Empty(t, ls.workspaceDeleteEntriesForBlockLocked(&blk2))
	require.Equal(t, 1, ls.workspaceDeletes.txnOffset)
	require.NotNil(t, ls.workspaceDeletes.byBlock)

	ls.txnOffset = 2
	entries := ls.workspaceDeleteEntriesLocked()
	require.Len(t, entries, 2)
	require.Equal(t, 2, ls.workspaceDeletes.txnOffset)
	// Changing txnOffset must invalidate the block index built for the previous
	// view of txn writes, otherwise later deletes can be silently skipped.
	require.Nil(t, ls.workspaceDeletes.byBlock)
	require.Equal(t, []workspaceDeleteEntry{{rowIds: []types.Rowid{row2}, sorted: true}}, ls.workspaceDeleteEntriesForBlockLocked(&blk2))
	require.Equal(t, []workspaceDeleteEntry{{rowIds: []types.Rowid{row}, sorted: true}}, ls.workspaceDeleteEntriesForBlockLocked(&blk))
}

func newWorkspaceDeleteBatch(t *testing.T, rows []types.Rowid) *batch.Batch {
	t.Helper()

	m := mpool.MustNewZero()
	delVec := vector.NewVec(types.T_Rowid.ToType(), m)
	for _, row := range rows {
		require.NoError(t, vector.AppendFixed(delVec, row, false, m))
	}

	delBat := batch.NewWithSize(1)
	delBat.Vecs[0] = delVec
	delBat.SetRowCount(len(rows))
	return delBat
}

// TestLocalDisttaeDataSource_getBlockZMs tests the fix for the bug where
// ColPos in JOIN scenarios points to projection list position instead of table column position.
// This test verifies that getBlockZMs correctly finds columns by name.
func TestLocalDisttaeDataSource_getBlockZMs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	// Create a table definition with multiple columns
	// Simulating the bug scenario: created_at is at seqnum 9, but ColPos might point to position 8 (remark)
	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 0},
			{Name: "organization_id", Typ: plan.Type{Id: int32(types.T_varchar)}, Seqnum: 1},
			{Name: "trx_id", Typ: plan.Type{Id: int32(types.T_varchar)}, Seqnum: 2},
			{Name: "record_sn", Typ: plan.Type{Id: int32(types.T_varchar)}, Seqnum: 3},
			{Name: "coupon_id", Typ: plan.Type{Id: int32(types.T_varchar)}, Seqnum: 4},
			{Name: "bill_id", Typ: plan.Type{Id: int32(types.T_varchar)}, Seqnum: 5},
			{Name: "amount", Typ: plan.Type{Id: int32(types.T_decimal128)}, Seqnum: 6},
			{Name: "after_amount", Typ: plan.Type{Id: int32(types.T_decimal128)}, Seqnum: 7},
			{Name: "remark", Typ: plan.Type{Id: int32(types.T_varchar)}, Seqnum: 8},      // Position 8: VARCHAR
			{Name: "created_at", Typ: plan.Type{Id: int32(types.T_datetime)}, Seqnum: 9}, // Position 9: DATETIME (ORDER BY column)
			{Name: "__mo_rowid", Typ: plan.Type{Id: int32(types.T_Rowid)}, Seqnum: 10},
		},
		Name2ColIndex: map[string]int32{
			"id":              0,
			"organization_id": 1,
			"trx_id":          2,
			"record_sn":       3,
			"coupon_id":       4,
			"bill_id":         5,
			"amount":          6,
			"after_amount":    7,
			"remark":          8,
			"created_at":      9,
			"__mo_rowid":      10,
		},
	}

	txnDB := txnDatabase{
		op: nil,
	}

	txnTbl := txnTable{
		db:       &txnDB,
		tableDef: tableDef,
	}

	ls := &LocalDisttaeDataSource{
		fs:    fs,
		ctx:   ctx,
		table: &txnTbl,
		OrderBy: []*plan.OrderBySpec{
			{
				Expr: &plan.Expr{
					Typ: plan.Type{Id: int32(types.T_datetime)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							Name:   "coupon_usage_detail_logs.created_at", // Full qualified name
							ColPos: 8,                                     // This points to projection list position 8 (remark), not table position 9 (created_at)
							RelPos: 0,
						},
					},
				},
				Flag: plan.OrderBySpec_DESC,
			},
		},
		Limit: 0, // No limit to trigger getBlockZMs
	}

	// Create an empty rangeSlice to avoid loading non-existent block metadata
	// This test focuses on column lookup logic, not block loading
	ls.rangeSlice = readutil.NewBlockListRelationData(0).GetBlockInfoSlice()

	// Test case 1: Column name lookup should find created_at (seqnum 9) instead of remark (seqnum 8)
	// This simulates the bug scenario where ColPos=8 would incorrectly point to remark
	// but we should find created_at by name.
	// With empty rangeSlice, getBlockZMs should complete without trying to load blocks
	zms, _, err := ls.getBlockZMs(ctx)
	require.NoError(t, err)

	// Verify that blockZMS was initialized (even if empty)
	require.NotNil(t, zms)
	require.Empty(t, zms)

	// Test case 2: Test with simple column name (without table prefix)
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.Name = "created_at"
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.ColPos = 8 // Still wrong ColPos
	_, _, err = ls.getBlockZMs(ctx)
	require.NoError(t, err)

	// Test case 3: A name that is not resolved is not an error. See
	// TestLocalOrderedScanFindsDottedNames for the zone maps of this case.
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.Name = "nonexistent_column"
	_, _, err = ls.getBlockZMs(ctx)
	require.NoError(t, err)

	// Test case 4: Test with Name2ColIndex (O(1) lookup)
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.Name = "created_at"
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.ColPos = 8 // Wrong ColPos
	_, _, err = ls.getBlockZMs(ctx)
	require.NoError(t, err)
}

// TestLocalDisttaeDataSource_getBlockZMs_ColumnNameExtraction tests column name extraction
// from qualified names like "table.column".
func TestLocalDisttaeDataSource_getBlockZMs_ColumnNameExtraction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()

	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 0},
			{Name: "created_at", Typ: plan.Type{Id: int32(types.T_datetime)}, Seqnum: 1},
		},
		Name2ColIndex: map[string]int32{
			"id":         0,
			"created_at": 1,
		},
	}

	txnTbl := txnTable{
		tableDef: tableDef,
	}

	ls := &LocalDisttaeDataSource{
		fs:    fs,
		ctx:   ctx,
		table: &txnTbl,
		OrderBy: []*plan.OrderBySpec{
			{
				Expr: &plan.Expr{
					Typ: plan.Type{Id: int32(types.T_datetime)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							Name:   "db.table.created_at", // Multiple dots
							ColPos: 0,
							RelPos: 0,
						},
					},
				},
			},
		},
		Limit: 0,
	}

	// Create an empty rangeSlice to avoid loading non-existent block metadata
	// This test focuses on column name extraction logic, not block loading
	ls.rangeSlice = readutil.NewBlockListRelationData(0).GetBlockInfoSlice()

	// Should extract "created_at" from "db.table.created_at"
	// Since rangeSlice is empty, getBlockZMs should complete without trying to load blocks
	zms, _, err := ls.getBlockZMs(ctx)
	require.NoError(t, err)

	// Verify that blockZMS was initialized (even if empty)
	require.NotNil(t, zms)
	require.Empty(t, zms)
}

type filteredPrefetchFS struct {
	fileservice.FileService
	calls   atomic.Int32
	done    chan struct{}
	evicted bool
}

func (fs *filteredPrefetchFS) WholeObjectPreloadSkipped(string, uint64) bool { return fs.evicted }

func (fs *filteredPrefetchFS) PrefetchFile(context.Context, string) error {
	fs.calls.Add(1)
	fs.done <- struct{}{}
	return nil
}
func TestLocalDataSourceFilteredPrefetch(t *testing.T) {
	proc := testutil.NewProc(t)
	table := &txnTable{db: &txnDatabase{}}
	table.proc.Store(proc)
	for _, count := range []int{3, 4} {
		for _, tc := range []struct {
			name           string
			skip           bool // the read policy skips whole-object preloads
			narrow         bool // the read is narrow
			evicted        bool // the disk cache reports the table thrashing
			wantPrefetches bool
		}{
			{name: "scan", wantPrefetches: true},
			{name: "skip", skip: true},
			{name: "narrow-kept", narrow: true, wantPrefetches: true},
			{name: "narrow-evicted", narrow: true, evicted: true},
			{name: "scan-evicted", evicted: true, wantPrefetches: true},
		} {
			t.Run(fmt.Sprintf("blocks=%d/%s", count, tc.name), func(t *testing.T) {
				data := readutil.NewBlockListRelationData(0)
				for i := 0; i < count; i++ {
					loc := objectio.NewRandomLocation(uint16(i), 1)
					oid := loc.ObjectId()
					block := objectio.BlockInfo{BlockID: types.NewBlockidWithObjectID(&oid, uint16(i)), MetaLoc: objectio.ObjectLocation(loc)}
					data.AppendBlockInfo(&block)
				}
				fs := &filteredPrefetchFS{done: make(chan struct{}, 4), evicted: tc.evicted}
				ls := &LocalDisttaeDataSource{table: table, fs: fs, rangeSlice: data.GetBlockInfoSlice(), iteratePhase: engine.Persisted, memPKFilter: &readutil.MemPKFilter{}}
				ls.rc.fewBlocks = count < 4
				ctx := proc.Ctx
				if tc.skip {
					ctx = fileservice.WithFileServicePolicy(ctx, fileservice.SkipFullFilePreloads)
				}
				if tc.narrow {
					ctx = fileservice.WithFileServicePolicy(ctx, fileservice.NarrowRead)
				}
				prefetches := count >= 4 && tc.wantPrefetches
				rt.SetupServiceBasedRuntime(t.Name(), rt.DefaultRuntime())
				proc.Base.LockService = &prefetchTestLockService{id: t.Name()}
				t.Cleanup(func() { proc.Base.LockService = nil })
				if prefetches {
					ioutil.Start(proc.GetService())
					t.Cleanup(func() { ioutil.Stop(proc.GetService()) })
				}
				for i := 0; i < count; i++ {
					blk, state, err := ls.Next(ctx, []string{"id"}, nil, nil, 0, nil, nil, nil)
					require.NoError(t, err)
					require.Equal(t, engine.Persisted, state)
					require.Equal(t, data.GetBlockInfo(i).BlockID, blk.BlockID)
				}
				if prefetches {
					for i := 0; i < count; i++ {
						select {
						case <-fs.done:
						case <-time.After(5 * time.Second):
							t.Fatal("data prefetch did not execute")
						}
					}
					ioutil.Stop(proc.GetService())
				}
				expected := int32(0)
				if prefetches {
					expected = int32(count)
				}
				require.Equal(t, expected, fs.calls.Load())
				if count >= 4 {
					require.Equal(t, count, ls.rc.batchPrefetchCursor)
				} else {
					require.Zero(t, ls.rc.batchPrefetchCursor)
				}
			})
		}
	}
}

// A filtered scan must not submit data prefetch: this service intentionally has no IO pipeline.
type prefetchTestLockService struct {
	lockservice.LockService
	id string
}

func (ls *prefetchTestLockService) GetConfig() lockservice.Config {
	return lockservice.Config{ServiceID: ls.id}
}

type columnPrefetchFS struct {
	fileservice.FileService
	reads    atomic.Int32
	mu       sync.Mutex
	reqs     []fileservice.ObjectPrefetch
	readVecs []fileservice.IOVector
}

func (fs *columnPrefetchFS) Read(ctx context.Context, vec *fileservice.IOVector) error {
	defer fs.reads.Add(1)
	cp := *vec
	cp.Entries = slices.Clone(vec.Entries)
	fs.mu.Lock()
	fs.readVecs = append(fs.readVecs, cp)
	fs.mu.Unlock()
	return fs.FileService.Read(ctx, vec)
}

func (fs *columnPrefetchFS) PrefetchObject(_ context.Context, req fileservice.ObjectPrefetch) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.reqs = append(fs.reqs, req)
	return nil
}

func (fs *columnPrefetchFS) requests() []fileservice.ObjectPrefetch {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return slices.Clone(fs.reqs)
}

func (fs *columnPrefetchFS) recordedReads() []fileservice.IOVector {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return slices.Clone(fs.readVecs)
}

// waitPrefetchesAhead waits for the metadata read of the prefetch ahead of ls, then ends
// the prefetches of ls, which waits for that prefetch.
func waitPrefetchesAhead(t *testing.T, ls *LocalDisttaeDataSource, fs *columnPrefetchFS) {
	require.Eventually(t, func() bool { return fs.reads.Load() > 0 }, 10*time.Second, time.Millisecond)
	ls.rc.prefetch.End()
}

// newColumnPrefetchSource writes one object of 3 blocks, a small int32 column 0 and a large
// vector column 1, recording their ranges in the object or not, and returns a data source
// over its blocks.
func newColumnPrefetchSource(t *testing.T, recordColumns bool) (*LocalDisttaeDataSource, *columnPrefetchFS, objectio.ObjectStats) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	ctx := context.Background()
	mem, err := fileservice.NewMemoryFS("mem", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	fs := &columnPrefetchFS{FileService: mem}

	id := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&id)
	writer, err := objectio.NewObjectWriter(name, mem, 0, []uint16{0, 1}, nil)
	require.NoError(t, err)
	const rows = 200
	for blk := 0; blk < 3; blk++ {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_array_float32.ToType(), mp)
		for row := 0; row < rows; row++ {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(blk*rows+row), false, mp))
			emb := make([]float32, 64)
			for i := range emb {
				emb[i] = float32(blk*rows + row + i)
			}
			require.NoError(t, vector.AppendArray(bat.Vecs[1], emb, false, mp))
		}
		bat.SetRowCount(rows)
		_, err := writer.Write(bat)
		require.NoError(t, err)
		bat.Clean(mp)
	}
	if recordColumns {
		writer.WriteObjectMeta(ctx, 3*rows, []objectio.ColumnMeta{objectio.BuildObjectColumnMeta(), objectio.BuildObjectColumnMeta()})
	}
	blocks, err := writer.WriteEnd(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()

	pState := logtailreplay.NewPartitionState("", true, 0, false)
	pState.UpdateDuration(types.BuildTS(0, 0), types.MaxTs())
	require.NoError(t, pState.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{ObjectStats: stats, CreateTime: types.BuildTS(1, 0)}, false))

	data := readutil.NewBlockListRelationData(0)
	for i, b := range blocks {
		loc := objectio.BuildLocation(name, b.GetExtent(), rows, uint16(i))
		block := objectio.BlockInfo{BlockID: *objectio.BuildObjectBlockid(name, uint16(i)), MetaLoc: objectio.ObjectLocation(loc)}
		data.AppendBlockInfo(&block)
	}
	ls := &LocalDisttaeDataSource{fs: fs, pState: pState, rangeSlice: data.GetBlockInfoSlice(), iteratePhase: engine.Persisted}
	return ls, fs, stats
}

// A column-prefetch scan downloads the ranges of the columns it reads, however much of the
// object they are, and never the whole object; other scans keep whole objects.
func TestColumnPrefetchRangesOrWholeObject(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   fileservice.Policy
		seqNums  []uint16
		ranges   int // ranges of the one request; -1 means the whole object; -2 no request
		bare     bool
		overHalf bool // the columns read are at least half of the object
	}{
		{name: "small column", policy: fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch, seqNums: []uint16{0}, ranges: 1},
		{name: "column over half of the object", policy: fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch, seqNums: []uint16{1}, ranges: 1, overHalf: true},
		{name: "all columns", policy: fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch, seqNums: []uint16{0, 1}, ranges: 2},
		{name: "columns not in the object", policy: fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch, seqNums: []uint16{7}, ranges: -2},
		{name: "column ranges not recorded", policy: fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch, seqNums: []uint16{0}, ranges: -2, bare: true},
		{name: "scan", seqNums: []uint16{0}, ranges: -1},
		{name: "whole preloads skipped", policy: fileservice.SkipFullFilePreloads, seqNums: []uint16{0}, ranges: -2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls, fs, stats := newColumnPrefetchSource(t, !tc.bare)
			ctx := fileservice.WithFileServicePolicy(context.Background(), tc.policy)
			ls.batchPrefetch(ctx, tc.seqNums)
			if tc.policy.Any(fileservice.ColumnPrefetch) {
				waitPrefetchesAhead(t, ls, fs)
			}
			reqs := fs.requests()
			if tc.ranges == -2 {
				require.Empty(t, reqs)
				return
			}
			require.Len(t, reqs, 1, "an object is asked for once")
			req := reqs[0]
			require.Equal(t, stats.ObjectName().String(), req.FilePath)
			if tc.ranges == -1 {
				require.Empty(t, req.Ranges)
				require.Equal(t, int64(stats.Size()), req.Size)
				require.Equal(t, 3, req.Reads)
				require.Equal(t, 3, req.Blocks)
				return
			}
			require.Len(t, req.Ranges, tc.ranges)
			var size int64
			for _, r := range req.Ranges {
				size += r.Size
			}
			require.Equal(t, size, req.Size)
			require.Less(t, req.Size, int64(stats.Size()), "the columns not read are not downloaded")
			if tc.overHalf {
				require.GreaterOrEqual(t, req.Size*2, int64(stats.Size()))
			}
		})
	}
}

func TestSmallLocalScanPrefetchesColumnsOnReach(t *testing.T) {
	for _, small := range []bool{false, true} {
		name := "four_blocks"
		if small {
			name = "three_blocks"
		}
		t.Run(name, func(t *testing.T) {
			ls, fs, stats := newColumnPrefetchSource(t, true)
			defer ls.Close()
			ctx := context.Background()
			if !small {
				other, otherFS, otherStats := newColumnPrefetchSource(t, true)
				defer other.Close()
				// Add a readable block from a second object to exceed the local window cutoff.
				vec := &fileservice.IOVector{FilePath: otherStats.ObjectName().String(), Entries: []fileservice.IOEntry{{Size: -1}}}
				defer vec.Release()
				require.NoError(t, otherFS.Read(ctx, vec))
				require.NoError(t, fs.Write(ctx, *vec))
				ls.rangeSlice.AppendBlockInfo(other.rangeSlice.Get(0))
			}
			ls.table = &txnTable{db: &txnDatabase{}}
			ls.SetOrderBy(nil) // Apply the same four-block cutoff as NewLocalDataSource.
			ctx = fileservice.WithFileServicePolicy(ctx, fileservice.ExactColumnsRead|fileservice.ColumnPrefetch)
			blk, state, err := ls.Next(ctx, []string{"key"}, nil, []uint16{0}, 0, &readutil.MemPKFilter{}, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.Persisted, state)
			require.NotNil(t, blk)
			var requests int
			for _, req := range fs.requests() {
				if req.FilePath == stats.ObjectName().String() {
					require.Len(t, req.Ranges, 1)
					requests++
				}
			}
			require.Positive(t, requests, "entering a narrow scan's first object should request its column range")
		})
	}
}

func TestSmallLocalScanPrefetchesColumnsAhead(t *testing.T) {
	for _, columns := range []bool{false, true} {
		name := "whole_object"
		if columns {
			name = "column_ranges"
		}
		t.Run(name, func(t *testing.T) {
			ls, fs, stats := newColumnPrefetchSource(t, true)
			defer ls.Close()
			ls.SetOrderBy(nil)
			var policy fileservice.Policy
			if columns {
				policy = fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch
			}
			ls.batchPrefetch(fileservice.WithFileServicePolicy(context.Background(), policy), []uint16{0})
			if columns {
				waitPrefetchesAhead(t, ls, fs)
			}
			var requests int
			for _, req := range fs.requests() {
				if req.FilePath == stats.ObjectName().String() {
					require.Len(t, req.Ranges, 1)
					requests++
				}
			}
			if columns {
				require.Equal(t, 1, requests, "a three-block scan prefetches its column ranges ahead")
			} else {
				require.Zero(t, requests, "a three-block scan does not prefetch whole objects")
			}
		})
	}
}

func TestOrderedLocalScanSkipsColumnPrefetch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit uint64
	}{
		{name: "unlimited_ordered_scan"},
		{name: "ordered_scan_with_limit", limit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls, fs, _ := newColumnPrefetchSource(t, true)
			defer ls.Close()
			typ := types.T_int32.ToType()
			ls.table = &txnTable{db: &txnDatabase{}, tableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(typ.Oid)}, Seqnum: 0}},
			}}
			ls.Limit = tc.limit
			ls.SetOrderBy([]*plan.OrderBySpec{{Expr: &plan.Expr{
				Typ:  plan.Type{Id: int32(typ.Oid)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "k"}},
			}}})
			ctx := fileservice.WithFileServicePolicy(context.Background(), fileservice.ColumnPrefetch|fileservice.SkipFullFilePreloads)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			out := batch.NewWithSize(1)
			defer out.Clean(mp)
			block, state, err := ls.Next(ctx, []string{"k"}, []types.Type{typ}, []uint16{0}, 0, &readutil.MemPKFilter{}, mp, out)
			require.NoError(t, err)
			require.Equal(t, engine.Persisted, state)
			require.NotNil(t, block)
			require.Empty(t, fs.requests(), "an ordered scan should issue zero column prefetches")
		})
	}
}

func TestSingleBlockLocalScanSkipsColumnPrefetch(t *testing.T) {
	for _, tc := range []struct {
		name           string
		blocks         int
		setSingleBlock bool
		singleBlock    bool
		shared         bool
		wantPrefetch   bool
	}{
		{name: "single_block_opt_in_skips", blocks: 1, setSingleBlock: true, singleBlock: true, wantPrefetch: false},
		{name: "single_block_default_fails_closed", blocks: 1, setSingleBlock: false, wantPrefetch: true},
		{name: "two_blocks_prefetches", blocks: 2, setSingleBlock: false, wantPrefetch: true},
		{name: "single_block_shared_queue_skips", blocks: 1, setSingleBlock: true, singleBlock: true, shared: true, wantPrefetch: false},
		{name: "multi_scan_shared_queue_one_block_shard_prefetches", blocks: 1, setSingleBlock: true, singleBlock: false, shared: true, wantPrefetch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls, fs, stats := newColumnPrefetchSource(t, true)
			defer ls.Close()
			ls.rangeSlice = ls.rangeSlice.Slice(0, tc.blocks)
			ls.table = &txnTable{db: &txnDatabase{}}
			if tc.setSingleBlock {
				ls.SetSingleBlockScan(tc.singleBlock)
			}
			ls.SetOrderBy(nil)
			if tc.shared {
				s := newSharedBlocks(1)
				s.attach(0, ls)
			}
			ctx := fileservice.WithFileServicePolicy(context.Background(), fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)
			if !tc.shared {
				ls.batchPrefetch(ctx, []uint16{0})
			}
			blk, state, err := ls.Next(ctx, []string{"key"}, nil, []uint16{0}, 0, &readutil.MemPKFilter{}, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.Persisted, state)
			require.NotNil(t, blk)
			if tc.wantPrefetch {
				require.True(t, ls.rc.prefetch.InitializedForTest())
				require.Eventually(t, func() bool { return len(fs.requests()) == 2 }, 10*time.Second, time.Millisecond,
					"both ahead and reach column prefetches must fire")
				for _, req := range fs.requests() {
					require.Equal(t, stats.ObjectName().String(), req.FilePath)
					require.Len(t, req.Ranges, 1)
				}
				return
			}
			// Assert before Close() so cancellation of async work cannot hide an accidental ahead prefetch.
			require.False(t, ls.rc.prefetch.InitializedForTest(), "confirmed single-block scan must never initialize prefetch state")
			require.Empty(t, fs.requests())
		})
	}
}

func TestTombstoneProbeRange(t *testing.T) {
	var block types.Blockid
	id := func(offset uint32) types.Rowid { return types.NewRowid(&block, offset) }
	lo, hi := id(255), id(256)
	zm := index.BuildZM(types.T_Rowid, lo[:])
	index.UpdateZM(zm, hi[:])
	for _, tc := range []struct {
		rows       []types.Rowid
		start, end int
	}{
		{nil, 0, 0},
		{[]types.Rowid{id(1), lo, lo, hi, hi, id(900)}, 1, 5},
		{[]types.Rowid{id(254), id(257)}, 1, 1},
		{[]types.Rowid{id(300), hi, id(1), lo}, 1, 4},
		{[]types.Rowid{id(300), id(1)}, 0, 0},
	} {
		sorted := slices.IsSortedFunc(tc.rows, types.RowidAscCompare)
		start, end := tombstoneProbeRange(tc.rows, sorted, zm)
		require.Equal(t, tc.start, start)
		require.Equal(t, tc.end, end)
		start, end = tombstoneProbeRange(tc.rows, sorted, nil)
		require.Zero(t, start)
		require.Equal(t, len(tc.rows), end)
	}
}
