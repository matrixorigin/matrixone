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

package disttae

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/stretchr/testify/require"
)

// TestTableMetaReaderMaterializesEvolvedNonAppendableObjects verifies A1-Keep
// full materialization: evolved tables never zero-copy share pre-evolution or
// post-evolution data objects, synthesize missing historical tail columns as
// typed NULL through ColumnReadSpec, apply both committed and uncommitted
// tombstones, emit zero tombstones for the materialized output, and preserve
// zero-copy object sharing for ordinary non-evolved tables.
func TestTableMetaReaderMaterializesEvolvedNonAppendableObjects(t *testing.T) {
	ctx := context.Background()
	txn, _, fs, tbl := newR32MaterializingFixture(t)
	mp := txn.proc.Mp()
	disarm := issue25590ArmKeyedFault(t, objectio.FJ_CNFlushSmallObjs, 20, "")
	defer disarm()

	// Evolve tbl from (a int64 PK seq=0, b int64 seq=1) by appending nullable tail column c (int64 seq=3).
	tbl.tableDef.FeatureFlag |= features.SchemaEvolved
	tbl.tableDef.Cols = []*plan.ColDef{
		{
			Name: "a", OriginName: "a", Seqnum: 0, Primary: true,
			Typ:     plan.Type{Id: int32(types.T_int64), Width: 64},
			Default: &plan.Default{NullAbility: false},
		},
		{
			Name: "b", OriginName: "b", Seqnum: 1,
			Typ:     plan.Type{Id: int32(types.T_int64), Width: 64},
			Default: &plan.Default{NullAbility: true},
		},
		{
			Name: "c", OriginName: "c", Seqnum: 3,
			Typ: plan.Type{Id: int32(types.T_int64), Width: 64},
			Default: &plan.Default{
				NullAbility: true,
				Expr:        &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
			},
		},
		{
			Name: catalog.Row_ID, OriginName: catalog.Row_ID, Seqnum: uint32(objectio.SEQNUM_ROWID), Hidden: true,
			Typ: plan.Type{Id: int32(types.T_Rowid)},
		},
	}
	tbl.tableDef.Name2ColIndex = map[string]int32{"a": 0, "b": 1, "c": 2, catalog.Row_ID: 3}

	// Write a pre-evolution non-appendable data object containing ONLY (a seq=0, b seq=1).
	preObjID := objectio.NewObjectid()
	preObjName := objectio.BuildObjectNameWithObjectID(&preObjID)
	preWriter, err := ioutil.NewBlockWriterNew(fs, preObjName, 0, []uint16{0, 1}, false)
	require.NoError(t, err)
	preWriter.SetPrimaryKey(0)
	preBat := batch.NewWithSize(2)
	preBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	preBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(preBat.Vecs[0], []int64{1, 2}, nil, mp))
	require.NoError(t, vector.AppendFixedList(preBat.Vecs[1], []int64{10, 20}, nil, mp))
	preBat.SetRowCount(2)
	_, err = preWriter.WriteBatch(preBat)
	preBat.Clean(mp)
	require.NoError(t, err)
	_, _, err = preWriter.Sync(ctx)
	require.NoError(t, err)
	preStats := preWriter.GetObjectStats(objectio.WithCNCreated(), objectio.WithSorted())

	// Write a post-evolution non-appendable data object containing (a seq=0, b seq=1, c seq=3).
	postObjID := objectio.NewObjectid()
	postObjName := objectio.BuildObjectNameWithObjectID(&postObjID)
	postWriter, err := ioutil.NewBlockWriterNew(fs, postObjName, 0, []uint16{0, 1, 3}, false)
	require.NoError(t, err)
	postWriter.SetPrimaryKey(0)
	postBat := batch.NewWithSize(3)
	postBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	postBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	postBat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(postBat.Vecs[0], []int64{3, 4}, nil, mp))
	require.NoError(t, vector.AppendFixedList(postBat.Vecs[1], []int64{30, 40}, nil, mp))
	require.NoError(t, vector.AppendFixedList(postBat.Vecs[2], []int64{300, 400}, nil, mp))
	postBat.SetRowCount(2)
	_, err = postWriter.WriteBatch(postBat)
	postBat.Clean(mp)
	require.NoError(t, err)
	_, _, err = postWriter.Sync(ctx)
	require.NoError(t, err)
	postStats := postWriter.GetObjectStats(objectio.WithCNCreated(), objectio.WithSorted())

	// Seed PartitionState with both committed data objects plus a real persisted
	// tombstone object deleting pre-evolution row (a=2, row offset 1).
	pState := logtailreplay.NewPartitionState("", true, 0, false)
	commitTS := types.BuildTS(1, 0)
	require.NoError(t, pState.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
		ObjectStats: preStats,
		CreateTime:  commitTS,
	}, false))
	require.NoError(t, pState.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
		ObjectStats: postStats,
		CreateTime:  commitTS,
	}, false))

	preSegID := preStats.ObjectName().SegmentId()
	preBlkID := objectio.NewBlockid(&preSegID, preStats.ObjectName().Num(), 0)
	deletedPreRowID := objectio.NewRowid(preBlkID, 1)
	tombWriter := colexec.NewCNS3TombstoneWriterForService("", mp, fs, types.T_int64.ToType(), -1)
	tombBat := batch.NewWithSize(2)
	tombBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	tombBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(tombBat.Vecs[0], deletedPreRowID, false, mp))
	require.NoError(t, vector.AppendFixed(tombBat.Vecs[1], int64(2), false, mp))
	tombBat.SetRowCount(1)
	require.NoError(t, tombWriter.Write(ctx, tombBat))
	tombBat.Clean(mp)
	tombStatsList, err := tombWriter.Sync(ctx)
	require.NoError(t, err)
	require.NoError(t, tombWriter.Close())
	require.Len(t, tombStatsList, 1)
	require.NoError(t, pState.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
		ObjectStats: tombStatsList[0],
		CreateTime:  commitTS,
	}, true))

	// Add an uncommitted workspace delete for post-evolution row (a=4, row offset 1).
	postSegID := postStats.ObjectName().SegmentId()
	postBlkID := objectio.NewBlockid(&postSegID, postStats.ObjectName().Num(), 0)
	deletedPostRowID := objectio.NewRowid(postBlkID, 1)
	delBat := batch.NewWithSize(2)
	t.Cleanup(func() { delBat.Clean(txn.workspaceMP()) })
	delBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	delBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(delBat.Vecs[0], deletedPostRowID, false, mp))
	require.NoError(t, vector.AppendFixed(delBat.Vecs[1], int64(4), false, mp))
	delBat.SetRowCount(1)
	appendWorkspaceEntryForTest(t, txn, Entry{
		typ: DELETE, accountId: 1, databaseId: tbl.db.databaseId, tableId: tbl.tableId,
		databaseName: "db", tableName: "r32tbl", bat: delBat,
		attrs: []string{objectio.PhysicalAddr_Attr, "a"},
	})

	// 1) ReadForClone() (the production TableClone path) on an evolved table must
	// ALWAYS materialize into a fresh full-column non-appendable S3 object (never
	// zero-copy share pre/post objects, never defer into cloneTail.data, never
	// use UseCloneRowWrites, and emit zero tombstones).
	cloneReader := &TableMetaReader{
		table:        tbl,
		fs:           fs,
		snapshot:     types.BuildTS(2, 0),
		txnOffset:    len(txn.writes),
		pState:       pState,
		sinkerOption: txn.SinkerCapacityOption(),
	}
	defer cloneReader.Close()
	cloneReader.UseCloneRowWrites(ctx, tbl)
	require.Nil(t, cloneReader.writeCloneRows, "evolved clone must opt out of UseCloneRowWrites")

	cloneDataOut := colexec.AllocCNS3ResultBat(false, mp)
	defer cloneDataOut.Clean(mp)
	_, err = cloneReader.ReadForClone(ctx, mp, cloneDataOut)
	require.NoError(t, err)
	require.Equal(t, 1, cloneDataOut.RowCount(), "ReadForClone must materialize evolved table directly into a fresh full-column S3 object")
	require.Empty(t, cloneReader.cloneTail.data, "evolved ReadForClone must not defer rows into in-memory cloneTail.data")

	cloneTombOut := colexec.AllocCNS3ResultBat(true, mp)
	defer cloneTombOut.Clean(mp)
	_, err = cloneReader.ReadForClone(ctx, mp, cloneTombOut)
	require.NoError(t, err)
	require.Equal(t, 0, cloneTombOut.RowCount(), "materialized evolved clone must emit zero tombstones")
	require.Empty(t, cloneReader.cloneTail.tombstones)

	outStats := r32FirstOutBatchStats(t, cloneDataOut)
	require.False(t, outStats.GetAppendable(), "materialized evolved clone object must be non-appendable")
	require.True(t, outStats.GetCNCreated(), "materialized evolved clone object must be CN-created")
	require.NotEqual(t, preStats.ObjectName().String(), outStats.ObjectName().String(), "must not zero-copy share pre-evolution object")
	require.NotEqual(t, postStats.ObjectName().String(), outStats.ObjectName().String(), "must not zero-copy share post-evolution object")
	require.Equal(t, uint32(2), outStats.Rows(), "only rows a=1 and a=3 survive deletions")

	// Verify ObjectDataMeta header consistency (B5) and full-column contents.
	loc := outStats.BlockLocation(0, objectio.BlockMaxRows)
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	require.NoError(t, err)
	blocks, ok := meta.CheckedDataBlocks(uint16(outStats.BlkCnt()))
	require.True(t, ok)
	objHdr := meta.MustDataMeta().BlockHeader()
	require.Equal(t, uint16(3), objHdr.MaxSeqnum())
	require.Equal(t, uint32(2), objHdr.Rows())
	require.Equal(t, uint16(3), objHdr.ColumnCount())
	require.Equal(t, uint16(4), objHdr.MetaColumnCount())
	require.Equal(t, blocks[0].GetColumnCount(), objHdr.ColumnCount())
	require.Equal(t, blocks[0].GetMetaColumnCount(), objHdr.MetaColumnCount())

	objReader, err := ioutil.NewObjectReader(fs, outStats.ObjectLocation())
	require.NoError(t, err)
	loaded, release, err := objReader.LoadColumns(ctx, []uint16{0, 1, 3}, nil, 0, mp)
	require.NoError(t, err)
	defer release()
	require.Equal(t, 2, loaded.RowCount())
	gotA := vector.MustFixedColWithTypeCheck[int64](loaded.Vecs[0])
	gotB := vector.MustFixedColWithTypeCheck[int64](loaded.Vecs[1])
	gotC := vector.MustFixedColWithTypeCheck[int64](loaded.Vecs[2])
	require.Equal(t, []int64{1, 3}, gotA)
	require.Equal(t, []int64{10, 30}, gotB)
	require.True(t, loaded.Vecs[2].IsNull(0), "pre-evolution row must materialize NULL for added tail column")
	require.False(t, loaded.Vecs[2].IsNull(1), "post-evolution row must retain its added column value")
	require.Equal(t, int64(300), gotC[1])

	// Control: ordinary non-evolved table keeps UseCloneRowWrites and zero-copy object sharing
	// with the exact original object identities preserved.
	tbl.tableDef.FeatureFlag &^= features.SchemaEvolved
	plainReader := &TableMetaReader{
		table:        tbl,
		fs:           fs,
		snapshot:     types.BuildTS(2, 0),
		txnOffset:    0,
		pState:       pState,
		sinkerOption: txn.SinkerCapacityOption(),
	}
	defer plainReader.Close()
	plainReader.UseCloneRowWrites(ctx, tbl)
	require.NotNil(t, plainReader.writeCloneRows, "ordinary non-evolved table must keep UseCloneRowWrites")
	plainReader.writeCloneRows = nil
	plainOut := colexec.AllocCNS3ResultBat(false, mp)
	defer plainOut.Clean(mp)
	_, err = plainReader.ReadForClone(ctx, mp, plainOut)
	require.NoError(t, err)
	require.Equal(t, 2, plainOut.RowCount(), "non-evolved table must stay on zero-copy object sharing")
	col, area := vector.MustVarlenaRawData(plainOut.Vecs[1])
	sharedNames := map[string]struct{}{}
	for i := range col {
		st := objectio.ObjectStats(col[i].GetByteSlice(area))
		sharedNames[st.ObjectName().String()] = struct{}{}
	}
	require.Equal(t, map[string]struct{}{
		preStats.ObjectName().String():  {},
		postStats.ObjectName().String(): {},
	}, sharedNames, "ordinary non-evolved table must share exact original objects")
}
