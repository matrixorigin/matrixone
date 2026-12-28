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
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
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

	left, err := ls.applyPStateTombstoneObjects(&block, offsets, nil)
	require.NoError(t, err)
	require.Equal(t, offsets, left)
	require.True(t, ls.pStateTombstoneObjects.initialized)
	require.Len(t, ls.pStateTombstoneObjects.index.objects, 1)
	require.Empty(t, ls.pStateTombstoneObjects.candidates)

	require.NoError(t, ls.initPStateTombstoneObjectIndex())
	require.Len(t, ls.pStateTombstoneObjects.index.objects, 1)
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

	txnOp.AddWorkspace(&Transaction{})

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

	//var stats []objectio.ObjectStats
	int32Type := types.T_int32.ToType()
	var tombstoneRowIds []types.Rowid
	for i := 0; i < 3; i++ {
		writer := colexec.NewCNS3TombstoneWriter(proc.Mp(), fs, int32Type, -1)
		require.NoError(t, err)

		bat := readutil.NewCNTombstoneBatch(
			&int32Type,
			objectio.HiddenColumnSelection_None,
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

		//stats = append(stats, ss)
		stats := vector.NewVec(types.T_blob.ToType())
		require.NoError(t, vector.AppendBytes(stats, ss[0][:], false, proc.GetMPool()))
		txnOp.GetWorkspace().(*Transaction).flushedTombstones.adjust(txnTbl.tableId, stats, 1)
		stats.Free(proc.GetMPool())
	}

	deletedMask := objectio.GetReusableBitmap()
	defer deletedMask.Release()
	for i := range tombstoneRowIds {
		bid := tombstoneRowIds[i].BorrowBlockID()
		left, err := ls.applyWorkspaceFlushedS3Deletes(bid, nil, &deletedMask)
		require.NoError(t, err)
		require.Zero(t, len(left))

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
	s3Bat.SetAttributes([]string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats})
	txn := &Transaction{
		op:            txnOp,
		deletedBlocks: &deletedBlocks{},
		writes: []Entry{
			{
				typ:        INSERT,
				databaseId: 11,
				tableId:    22,
				fileName:   "a-s3-file-name",
				bat:        s3Bat,
			},
		},
	}

	// This batch can be obtained by 'insert into db.t2 values (1);'
	normalBat := batch.NewWithSize(1)
	normalBat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	m := mpool.MustNewZero()
	normalBat.SetRowCount(1)
	vector.AppendFixed(normalBat.Vecs[0], int32(1), false, m)
	txn.WriteBatch(INSERT, "", 0, 11, 23, "db", "t2", normalBat, DNStore{})

	txnOp.AddWorkspace(txn)

	// query t2 table
	ls := &LocalDisttaeDataSource{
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
	outBatch.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	err := ls.filterInMemUnCommittedInserts(ctx, []uint16{0}, -1, m, outBatch)
	require.NoError(t, err)
	require.Equal(t, 1, outBatch.RowCount())
	require.Equal(t, 1, outBatch.Vecs[0].Length())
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
	delVec := vector.NewVec(types.T_Rowid.ToType())
	for _, row := range rows1 {
		require.NoError(t, vector.AppendFixed(delVec, row, false, m))
	}
	require.False(t, delVec.GetSorted())

	delBat := batch.NewWithSize(1)
	delBat.SetAttributes([]string{catalog.Row_ID})
	delBat.Vecs[0] = delVec
	delBat.SetRowCount(len(rows1))

	delVec2 := vector.NewVec(types.T_Rowid.ToType())
	for _, row := range rows2 {
		require.NoError(t, vector.AppendFixed(delVec2, row, false, m))
	}
	delBat2 := batch.NewWithSize(1)
	delBat2.SetAttributes([]string{catalog.Row_ID})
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
			},
			{
				typ:        DELETE,
				databaseId: 11,
				tableId:    22,
				bat:        delBat2,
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
	require.Equal(t, []int64{4}, ls.applyWorkspaceEntryDeletes(&blk, []int64{1, 3, 4}, nil))
	require.Equal(t, []int64{4}, ls.applyWorkspaceEntryDeletes(&blk2, []int64{2, 4}, nil))
	require.Equal(t, []int64{1, 4}, ls.applyWorkspaceEntryDeletes(&blk3, []int64{1, 4}, nil))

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
			},
			{
				typ:        DELETE,
				databaseId: 11,
				tableId:    22,
				bat:        newWorkspaceDeleteBatch(t, []types.Rowid{row2}),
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
	delVec := vector.NewVec(types.T_Rowid.ToType())
	for _, row := range rows {
		require.NoError(t, vector.AppendFixed(delVec, row, false, m))
	}

	delBat := batch.NewWithSize(1)
	delBat.SetAttributes([]string{catalog.Row_ID})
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
	require.NotPanics(t, func() {
		ls.getBlockZMs()
	}, "getBlockZMs should find created_at by name, not panic on column lookup")

	// Verify that blockZMS was initialized (even if empty)
	require.NotNil(t, ls.blockZMS, "blockZMS should be initialized")
	require.Equal(t, 0, len(ls.blockZMS), "blockZMS should be empty when rangeSlice is empty")

	// Test case 2: Test with simple column name (without table prefix)
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.Name = "created_at"
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.ColPos = 8 // Still wrong ColPos
	ls.blockZMS = nil
	require.NotPanics(t, func() {
		ls.getBlockZMs()
	}, "getBlockZMs should work with simple column name")

	// Test case 3: An unresolved name must not guess a projection position.
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.Name = "nonexistent_column"
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.ColPos = 9 // Valid ColPos as fallback (points to created_at)
	ls.blockZMS = nil
	require.NotPanics(t, func() {
		ls.getBlockZMs()
	}, "getBlockZMs should retain unknown metadata when the name is unresolved")

	// Test case 4: An invalid position must not panic or select another column.
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.Name = "nonexistent_column"
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.ColPos = 999 // Invalid ColPos
	ls.blockZMS = nil
	require.NotPanics(t, func() {
		ls.getBlockZMs()
	}, "getBlockZMs should retain unknown metadata when the name is unresolved")

	// Test case 5: Test with Name2ColIndex (O(1) lookup)
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.Name = "created_at"
	ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col).Col.ColPos = 8 // Wrong ColPos
	ls.blockZMS = nil
	require.NotPanics(t, func() {
		ls.getBlockZMs()
	}, "getBlockZMs should use Name2ColIndex for O(1) lookup")

	t.Run("owned_zonemaps", func(t *testing.T) {
		writer := ioutil.ConstructWriter(0, []uint16{9}, -1, false, false, fs)
		// Three single-row blocks cover both sort directions and unknown metadata.
		for i, value := range []types.Datetime{1, 9, 0} {
			bat := batch.NewWithSize(1)
			t.Cleanup(func() { bat.Clean(proc.Mp()) })
			bat.Vecs[0] = vector.NewVec(types.T_datetime.ToType())
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, proc.Mp()))
			bat.SetRowCount(1)
			block, err := writer.WriteBatch(bat)
			require.NoError(t, err)
			if i == 2 {
				block.MustGetColumn(9).SetZoneMap(objectio.NewZM(types.T_datetime, 0))
			}
		}
		_, _, err := writer.Sync(ctx)
		require.NoError(t, err)
		stats := writer.GetObjectStats()
		require.EqualValues(t, 3, stats.BlkCnt())
		data := readutil.NewBlockListRelationData(0)
		for i := uint16(0); i < 3; i++ {
			block := stats.ConstructBlockInfo(i)
			data.AppendBlockInfo(&block)
		}
		location := stats.ObjectLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
		require.NoError(t, err)
		// Require the same cached allocation; a reload must not hide aliasing.
		cachedFS := upsertReadFS{FileService: fs, read: func(context.Context, *fileservice.IOVector) error {
			return errors.New("unexpected metadata reload")
		}}
		for _, tc := range []struct {
			name string
			flag plan.OrderBySpec_OrderByFlag
			want []uint16
		}{
			{name: "ascending", flag: plan.OrderBySpec_ASC, want: []uint16{2, 0, 1}},
			{name: "descending", flag: plan.OrderBySpec_DESC, want: []uint16{2, 1, 0}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ds := &LocalDisttaeDataSource{
					ctx: ctx, fs: cachedFS, table: &txnTbl, rangeSlice: data.GetBlockInfoSlice(),
				}
				defer ds.Close()
				ds.SetOrderBy([]*plan.OrderBySpec{{Expr: ls.OrderBy[0].Expr, Flag: tc.flag}})
				ds.handleOrderBy()
				require.True(t, ds.sorted)
				require.Len(t, ds.blockZMS, 3)
				for i, wantID := range tc.want {
					require.Equal(t, wantID, ds.rangeSlice.Get(i).MetaLocation().ID())
					source := meta.MustDataMeta().GetBlockMeta(uint32(wantID)).ColumnMeta(9).ZoneMap()
					zm := ds.blockZMS[i]
					require.Equal(t, source, zm, "preserve initialized and unknown zonemaps")
					require.Len(t, zm, objectio.ZoneMapSize)
					require.NotSame(t, &source[0], &zm[0], "local reader must not pin object metadata")
					require.Equal(t, objectio.ZoneMapSize, cap(zm))
				}
				ds.SetFilterZM(ds.blockZMS[1])
				require.True(t, ds.needReadBlkByZM(0), "retain unknown metadata")
				require.True(t, ds.needReadBlkByZM(1), "retain equal boundaries")
				require.False(t, ds.needReadBlkByZM(2), "prune the worse block")
				ds.rangesCursor = 2
				ds.handleOrderBy()
				require.Equal(t, 3, ds.rangesCursor)
				for i := 0; i < 3; i++ {
					block := data.GetBlockInfo(i)
					require.Equal(t, uint16(i), block.MetaLocation().ID())
				}
			})
		}
		t.Run("reject_incompatible_threshold", func(t *testing.T) {
			ds := &LocalDisttaeDataSource{ctx: ctx, fs: cachedFS, table: &txnTbl, rangeSlice: data.GetBlockInfoSlice()}
			defer ds.Close()
			ds.SetOrderBy([]*plan.OrderBySpec{{Expr: ls.OrderBy[0].Expr, Flag: plan.OrderBySpec_DESC}})
			wrong := objectio.NewZM(types.T_int64, 0)
			value := int64(9)
			index.UpdateZM(wrong, types.EncodeInt64(&value))
			ds.SetFilterZM(wrong)
			require.False(t, ds.filterZM.IsInited())
			ds.SetFilterZM(meta.MustDataMeta().GetBlockMeta(1).ColumnMeta(9).ZoneMap())
			require.True(t, ds.filterZM.IsInited())
		})
		t.Run("unresolved_name_retains_blocks", func(t *testing.T) {
			ds := &LocalDisttaeDataSource{ctx: ctx, fs: cachedFS, table: &txnTbl, rangeSlice: data.GetBlockInfoSlice()}
			defer ds.Close()
			expr := &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime)}, Expr: &plan.Expr_Col{
				Col: &plan.ColRef{Name: "missing", ColPos: 9},
			}}
			ds.SetOrderBy([]*plan.OrderBySpec{{Expr: expr, Flag: plan.OrderBySpec_DESC}})
			ds.handleOrderBy()
			require.Len(t, ds.blockZMS, 3)
			ds.SetFilterZM(meta.MustDataMeta().GetBlockMeta(1).ColumnMeta(9).ZoneMap())
			require.True(t, ds.filterZM.IsInited())
			for i := range ds.blockZMS {
				require.False(t, ds.blockZMS[i].IsInited())
				require.True(t, ds.needReadBlkByZM(i))
			}
		})
	})
	t.Run("missing_or_incompatible_column_metadata", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			seq  uint16
			typ  types.T
		}{
			{name: "column_added_after_block", seq: 0, typ: types.T_int64},
			{name: "physical_type_differs", seq: 9, typ: types.T_varchar},
		} {
			t.Run(tc.name, func(t *testing.T) {
				writer := ioutil.ConstructWriter(0, []uint16{tc.seq}, -1, false, false, fs)
				bat := batch.NewWithSize(1)
				t.Cleanup(func() { bat.Clean(proc.Mp()) })
				bat.Vecs[0] = vector.NewVec(tc.typ.ToType())
				if tc.typ == types.T_varchar {
					require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte("value"), false, proc.Mp()))
				} else {
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(5), false, proc.Mp()))
				}
				bat.SetRowCount(1)
				_, err := writer.WriteBatch(bat)
				require.NoError(t, err)
				_, _, err = writer.Sync(ctx)
				require.NoError(t, err)
				stats := writer.GetObjectStats()
				data := readutil.NewBlockListRelationData(0)
				block := stats.ConstructBlockInfo(0)
				data.AppendBlockInfo(&block)
				ds := &LocalDisttaeDataSource{ctx: ctx, fs: fs, table: &txnTbl, rangeSlice: data.GetBlockInfoSlice()}
				defer ds.Close()
				ds.SetOrderBy([]*plan.OrderBySpec{{Expr: ls.OrderBy[0].Expr, Flag: plan.OrderBySpec_DESC}})
				require.NotPanics(t, ds.getBlockZMs)
				require.Len(t, ds.blockZMS, 1)
				require.False(t, ds.blockZMS[0].IsInited(), "unknown metadata must not prune the block")
			})
		}
	})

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
	require.NotPanics(t, func() {
		ls.getBlockZMs()
	}, "getBlockZMs should extract column name from qualified name and handle empty rangeSlice")

	// Verify that blockZMS was initialized (even if empty)
	require.NotNil(t, ls.blockZMS, "blockZMS should be initialized")
	require.Equal(t, 0, len(ls.blockZMS), "blockZMS should be empty when rangeSlice is empty")
}

type localPrefetchLockService struct {
	lockservice.LockService
	sid string
}

func (s localPrefetchLockService) GetConfig() lockservice.Config {
	return lockservice.Config{ServiceID: s.sid}
}

type localPrefetchProbe struct {
	transferPrefetchFS
	metadata          chan string
	queryMetadataRead atomic.Bool
}

func (fs *localPrefetchProbe) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, query := ctx.Deadline(); query {
		fs.queryMetadataRead.Store(true)
	}
	fs.metadata <- v.FilePath
	return fs.readErr
}

// Stop the foreground after Next has chosen and queued prefetch so its
// metadata read cannot win the shared metadata loader with the background job.
type cancelAfterLocalNext struct {
	*LocalDisttaeDataSource
	cancel context.CancelFunc
}

func (s cancelAfterLocalNext) Next(
	ctx context.Context, cols []string, typs []types.Type, seqs []uint16,
	pk int32, filter any, mp *mpool.MPool, out *batch.Batch,
) (*objectio.BlockInfo, engine.DataState, error) {
	info, state, err := s.LocalDisttaeDataSource.Next(ctx, cols, typs, seqs, pk, filter, mp, out)
	s.cancel()
	return info, state, err
}

func TestLocalReaderPrefetchUsesBoundProjection(t *testing.T) {
	sid := t.Name()
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
	ioutil.Start(sid)
	t.Cleanup(func() { ioutil.Stop(sid) })
	proc := &process.Process{Base: &process.BaseProcess{LockService: localPrefetchLockService{sid: sid}}}
	table := &txnTable{tableName: "wide_table", db: &txnDatabase{databaseName: "test"}}
	table.proc.Store(proc)
	def := &plan.TableDef{
		Name: table.tableName, TableType: catalog.SystemOrdinaryRel,
		Name2ColIndex: map[string]int32{"id": 0, "embedding": 1},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Cols: []*plan.ColDef{
			{Name: "id", Seqnum: 0, Primary: true, Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "embedding", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_array_float32), Width: 1024}},
		},
	}
	for _, col := range []string{"id", "embedding"} {
		t.Run(col, func(t *testing.T) {
			obj := types.NewObjectid()
			name := objectio.BuildObjectNameWithObjectID(&obj)
			extent := objectio.NewExtent(compress.None, 16<<20, 64, 64)
			ranges := objectio.MakeBlockInfoSlice(0)
			for i := range uint16(4) {
				var blk objectio.BlockInfo
				blk.ConstructBlockID(name, i)
				blk.SetMetaLocation(objectio.BuildLocation(name, extent, 1, i))
				ranges.AppendBlockInfo(&blk)
			}
			fs := &localPrefetchProbe{
				transferPrefetchFS: transferPrefetchFS{calls: make(chan string, 8), readErr: errors.New("test object has no file")},
				metadata:           make(chan string, 8),
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			local := &LocalDisttaeDataSource{
				table: table, fs: fs, rangeSlice: ranges, iteratePhase: engine.Persisted,
				pState: logtailreplay.NewPartitionState(sid, false, 0, false), tombstonePolicy: engine.Policy_SkipAll,
			}
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			reader, err := readutil.NewReader(ctx, mp, nil, fs, def, timestamp.Timestamp{}, nil, cancelAfterLocalNext{local, cancel}, 0, engine.FilterHint{})
			require.NoError(t, err)
			defer reader.Close()
			out := batch.NewWithSize(1)
			out.Vecs[0] = vector.NewVec(types.T(def.Cols[def.Name2ColIndex[col]].Typ.Id).ToType())
			defer out.Clean(mp)
			_, err = reader.Read(ctx, []string{col}, nil, mp, out)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, fs.queryMetadataRead.Load(), "Next must not read the cold metadata synchronously")
			require.Equal(t, 1, local.rangesCursor)
			require.Equal(t, 4, local.rc.batchPrefetchCursor)

			wait, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			select {
			case file := <-fs.metadata:
				require.Equal(t, "id", col)
				require.Equal(t, name.String(), file)
			case file := <-fs.calls:
				require.Equal(t, "embedding", col)
				require.Equal(t, name.String(), file)
			case <-wait.Done():
				t.Fatal("local prefetch did not reach file service")
			}
		})
	}
}

// Count synchronous submissions to the prefetch pipeline independently of
// when its workers get scheduled.
type localTopPrefetchRuntime struct {
	runtime.Runtime
	submissions atomic.Int32
}

func (r *localTopPrefetchRuntime) GetGlobalVariables(name string) (any, bool) {
	if name == "blockio" {
		r.submissions.Add(1)
	}
	return r.Runtime.GetGlobalVariables(name)
}

func TestLocalTopPrefetch(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS(t.Name(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	sid := t.Name()
	rt := &localTopPrefetchRuntime{Runtime: runtime.DefaultRuntime()}
	runtime.SetupServiceBasedRuntime(sid, rt)
	ioutil.Start(sid)
	t.Cleanup(func() { ioutil.Stop(sid) })
	proc := &process.Process{Base: &process.BaseProcess{LockService: localPrefetchLockService{sid: sid}}}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := plan.Type{Id: int32(types.T_int64)}
	key := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "k"}}}
	var blocks objectio.BlockInfoSlice
	for _, v := range []int64{1, 2, 3, 4} {
		writer := ioutil.ConstructWriter(0, []uint16{0}, -1, false, false, fs)
		bat := batch.NewWithSize(1)
		defer bat.Clean(mp)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], v, false, mp))
		bat.SetRowCount(1)
		_, err := writer.WriteBatch(bat)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		stats := writer.GetObjectStats()
		blk := stats.ConstructBlockInfo(0)
		blocks.AppendBlockInfo(&blk)
	}
	newSource := func(t *testing.T) *LocalDisttaeDataSource {
		rt.submissions.Store(0)
		def := &plan.TableDef{TableType: catalog.SystemOrdinaryRel, Cols: []*plan.ColDef{{Name: "k", Typ: typ}}}
		tbl := &txnTable{db: &txnDatabase{}, tableDef: def}
		tbl.proc.Store(proc)
		ds := &LocalDisttaeDataSource{ctx: ctx, table: tbl, fs: fs, rangeSlice: blocks, iteratePhase: engine.Persisted}
		t.Cleanup(ds.Close)
		ds.SetOrderBy([]*plan.OrderBySpec{{Expr: key, Flag: plan.OrderBySpec_DESC}})
		return ds
	}
	setBound := func(ds *LocalDisttaeDataSource, v int64) {
		zm := objectio.NewZM(types.T_int64, 0)
		index.UpdateZM(zm, types.EncodeInt64(&v))
		ds.SetFilterZM(zm)
	}

	for _, tc := range []struct {
		name     string
		flag     plan.OrderBySpec_OrderByFlag
		after    int
		bounds   []int64
		want     []int
		prefetch int32
	}{
		{"descending", plan.OrderBySpec_DESC, 1, []int64{4}, []int{3}, 0},
		{"ascending", plan.OrderBySpec_ASC, 1, []int64{1}, []int{0}, 0},
		{"equal key retained", plan.OrderBySpec_DESC, 1, []int64{3}, []int{3, 2}, 1},
		{"heap not full", plan.OrderBySpec_DESC, -1, nil, []int{3, 2, 1, 0}, 3},
		{"memory rows win", plan.OrderBySpec_DESC, 0, []int64{5}, nil, 0},
		// Top can tighten its bound over multiple memory batches before sorting.
		{"memory descending", plan.OrderBySpec_DESC, 0, []int64{1, 4, 2}, []int{3}, 0},
		{"memory ascending", plan.OrderBySpec_ASC, 0, []int64{4, 1, 3}, []int{0}, 0},
		{"memory excludes all", plan.OrderBySpec_DESC, 0, []int64{1, 5}, nil, 0},
		// Two blocks were scheduled after the first read. The next bound
		// stops the fourth block from being scheduled.
		{"late bound", plan.OrderBySpec_DESC, 2, []int64{3}, []int{3, 2}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := newSource(t)
			ds.OrderBy[0].Flag = tc.flag
			for i := 0; i <= len(tc.want); i++ {
				if i == tc.after {
					for _, bound := range tc.bounds {
						setBound(ds, bound)
					}
				}
				blk, state, err := ds.Next(ctx, []string{"k"}, nil, nil, -1, &readutil.MemPKFilter{}, mp, nil)
				require.NoError(t, err)
				if i == 0 {
					require.Zero(t, rt.submissions.Load())
				}
				if i == len(tc.want) {
					require.Equal(t, engine.End, state)
					require.Nil(t, blk)
				} else {
					require.Equal(t, engine.Persisted, state)
					require.Equal(t, blocks.Get(tc.want[i]), blk)
				}
			}
			require.Equal(t, tc.prefetch, rt.submissions.Load())
		})
	}

	t.Run("unknown bounds and interleaved objects", func(t *testing.T) {
		ds := newSource(t)
		ds.sorted = true
		ds.blockZMS = make([]index.ZM, blocks.Len())
		setBound(ds, 5)
		ds.rangeSlice = nil
		for _, i := range []int{0, 1, 0, 1} {
			ds.rangeSlice.AppendBlockInfo(blocks.Get(i))
		}
		ds.rangesCursor = 1
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		ds.batchPrefetch(cancelled)
		require.Zero(t, rt.submissions.Load())
		ds.batchPrefetch(ctx)
		require.Equal(t, int32(1), rt.submissions.Load())
		ds.rangesCursor++
		ds.batchPrefetch(ctx)
		require.Equal(t, blocks.Len(), ds.rc.batchPrefetchCursor)
		require.Equal(t, int32(1), rt.submissions.Load())
	})

	t.Run("bounded lookahead and deduplication", func(t *testing.T) {
		const n = readutil.BatchPrefetchSize
		ds := newSource(t)
		ds.sorted = true
		ds.rangeSlice = objectio.MakeBlockInfoSlice(2*n + 1)
		ds.blockZMS = make([]index.ZM, ds.rangeSlice.Len())
		for i := range ds.rangeSlice.Len() {
			ds.rangeSlice.Set(i, blocks.Get(0))
		}
		ds.rangesCursor = n
		ds.batchPrefetch(ctx)
		require.Zero(t, rt.submissions.Load())
		require.Equal(t, 2*n, ds.rc.batchPrefetchCursor)
		for range n {
			require.True(t, ds.markOrderedPrefetch(types.NewObjectid()))
		}
		require.LessOrEqual(t, len(ds.rc.orderedPrefetchObjects), n)
	})

	t.Run("unordered scan waits for the next batch", func(t *testing.T) {
		ds := newSource(t)
		ds.SetOrderBy(nil)
		ds.rangeSlice = objectio.MakeBlockInfoSlice(readutil.BatchPrefetchSize + 1)
		for i := range ds.rangeSlice.Len() {
			ds.rangeSlice.Set(i, blocks.Get(0))
		}
		ds.batchPrefetch(ctx)
		require.Equal(t, readutil.BatchPrefetchSize, ds.rc.batchPrefetchCursor)
		ds.rangesCursor++
		ds.batchPrefetch(ctx)
		require.Equal(t, int32(1), rt.submissions.Load())
	})

	t.Run("static limit and index scans keep the original batch", func(t *testing.T) {
		ds := newSource(t)
		ds.Limit = 1
		ds.batchPrefetch(ctx)
		require.Equal(t, int32(4), rt.submissions.Load())

		ds = newSource(t)
		ds.table.tableDef.TableType = catalog.SystemIndexRel
		ds.batchPrefetch(ctx)
		require.Equal(t, int32(4), rt.submissions.Load())
	})
}
