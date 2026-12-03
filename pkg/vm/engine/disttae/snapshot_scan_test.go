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
	"sync"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

func TestBuildSnapshotBlockFilter(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	tableDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 7},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 9},
		},
		Name2ColIndex: map[string]int32{
			"a": 0,
			"b": 1,
		},
	}

	t.Run("nil expr", func(t *testing.T) {
		filter, seqnum, typ, ok, err := buildSnapshotBlockFilter(tableDef, nil, mp)
		require.NoError(t, err)
		require.False(t, ok)
		require.False(t, filter.Valid)
		require.Zero(t, seqnum)
		require.Equal(t, types.Type{}, typ)
	})

	t.Run("non pk expr", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		defer vec.Free(mp)
		for _, v := range []int64{1, 3, 5} {
			require.NoError(t, vector.AppendFixed(vec, v, false, mp))
		}
		expr, cerr := readutil.ConstructInExpr(context.Background(), "b", vec)
		require.NoError(t, cerr)

		filter, seqnum, typ, ok, err := buildSnapshotBlockFilter(tableDef, expr, mp)
		require.NoError(t, err)
		require.False(t, ok)
		require.False(t, filter.Valid)
		require.Zero(t, seqnum)
		require.Equal(t, types.Type{}, typ)
	})

	t.Run("pk in expr", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		defer vec.Free(mp)
		for _, v := range []int64{1, 3, 5} {
			require.NoError(t, vector.AppendFixed(vec, v, false, mp))
		}
		require.NoError(t, vec.InplaceSort(mp))
		expr, cerr := readutil.ConstructInExpr(context.Background(), "a", vec)
		require.NoError(t, cerr)

		filter, seqnum, typ, ok, err := buildSnapshotBlockFilter(tableDef, expr, mp)
		if filter.Cleanup != nil {
			defer filter.Cleanup()
		}

		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, filter.Valid)
		require.NotNil(t, filter.DecideSearchFunc(true))
		require.NotNil(t, filter.DecideSearchFunc(false))
		require.Equal(t, uint16(7), seqnum)
		require.Equal(t, types.T_int64, typ.Oid)
	})
}

func TestNormalizeSnapshotScanParallelism(t *testing.T) {
	t.Run("nil rel data", func(t *testing.T) {
		require.Equal(t, 1, normalizeSnapshotScanParallelism(nil, 0))
	})

	t.Run("serial on small scan", func(t *testing.T) {
		relData := newTestSnapshotRelData(snapshotScanMinBlocksPerReader*2 - 1)
		require.Equal(t, 1, normalizeSnapshotScanParallelism(relData, 0))
		require.Equal(t, 1, normalizeSnapshotScanParallelism(relData, 1))
	})

	t.Run("auto parallelism on large scan", func(t *testing.T) {
		relData := newTestSnapshotRelData(snapshotScanMinBlocksPerReader * 4)
		actual := normalizeSnapshotScanParallelism(relData, 0)
		require.GreaterOrEqual(t, actual, 2)
		require.LessOrEqual(t, actual, snapshotScanMaxParallelism)
	})

	t.Run("respect requested cap", func(t *testing.T) {
		relData := newTestSnapshotRelData(snapshotScanMinBlocksPerReader * 4)
		require.Equal(t, 2, normalizeSnapshotScanParallelism(relData, 2))
	})
}

func TestSplitSnapshotScanShards(t *testing.T) {
	t.Run("nil rel data", func(t *testing.T) {
		shards := splitSnapshotScanShards(nil, 4)
		require.Len(t, shards, 1)
		require.Nil(t, shards[0])
	})

	relData := newTestSnapshotRelData(snapshotScanMinBlocksPerReader*4 + 3)
	shards := splitSnapshotScanShards(relData, 4)
	require.Len(t, shards, 4)

	totalBlocks := 0
	for _, shard := range shards {
		require.NotNil(t, shard)
		require.Greater(t, shard.DataCnt(), 0)
		totalBlocks += shard.DataCnt()
	}
	require.Equal(t, relData.DataCnt(), totalBlocks)
}

// TestSplitSnapshotScanShards_TombstoneInheritance pins the ordering invariant
// that callers must AttachTombstones BEFORE splitting. BlockListRelData.DataSlice
// snapshots the parent's tombstones pointer at split time, so attaching
// afterwards leaves shards with nil tombstones and silently drops tombstone
// filtering in the parallel snapshot scan.
func TestSplitSnapshotScanShards_TombstoneInheritance(t *testing.T) {
	tombstones := &recordingTombstoner{}

	t.Run("attach before split: shards inherit tombstones", func(t *testing.T) {
		relData := newTestSnapshotRelData(snapshotScanMinBlocksPerReader*4 + 1)
		require.NoError(t, relData.AttachTombstones(tombstones))
		shards := splitSnapshotScanShards(relData, 4)
		require.Greater(t, len(shards), 1)
		for i, shard := range shards {
			require.NotNil(t, shard.GetTombstones(), "shard[%d] missing tombstones", i)
			require.Same(t, tombstones, shard.GetTombstones(),
				"shard[%d] tombstones pointer mismatch", i)
		}
	})

	t.Run("attach after split: shards do NOT see tombstones", func(t *testing.T) {
		// This locks the documented hazard: if a future caller reorders these
		// two operations, this test starts passing the inverse assertion below
		// and surfaces the regression.
		relData := newTestSnapshotRelData(snapshotScanMinBlocksPerReader*4 + 1)
		shards := splitSnapshotScanShards(relData, 4)
		require.NoError(t, relData.AttachTombstones(tombstones))
		for i, shard := range shards {
			require.Nil(t, shard.GetTombstones(),
				"shard[%d] should NOT have tombstones when attached after split", i)
		}
	})
}

func TestAttrsToSeqnums(t *testing.T) {
	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Seqnum: 3},
		},
		Name2ColIndex: map[string]int32{
			"id": 0,
		},
	}

	seqnums := attrsToSeqnums([]string{"id", objectio.DefaultCommitTS_Attr, objectio.PhysicalAddr_Attr}, tableDef)
	require.Equal(t, []uint16{3, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ROWID}, seqnums)
}

func TestReadSnapshotWithSource_SkipsEmptyBatchAndEmitsRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	source := &stubSnapshotDataSource{
		steps: []snapshotDataSourceStep{
			{state: engine.InMem, values: nil},
			{state: engine.InMem, values: []int64{7, 9}},
			{state: engine.End},
		},
	}

	var got []int64
	err := readSnapshotWithSource(
		context.Background(),
		nil,
		source,
		types.BuildTS(20, 0),
		snapshotScanReaderConfig{
			attrs:    []string{"id"},
			seqnums:  []uint16{1},
			colTypes: []types.Type{types.T_int64.ToType()},
		},
		mp,
		func(bat *batch.Batch) error {
			got = append(got, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []int64{7, 9}, got)
	require.True(t, source.closed)
}

func TestReadSnapshotWithSource_PropagatesOnBatchError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	source := &stubSnapshotDataSource{
		steps: []snapshotDataSourceStep{
			{state: engine.InMem, values: []int64{1}},
		},
	}
	wantErr := moerr.NewInternalErrorNoCtx("emit failed")

	err := readSnapshotWithSource(
		context.Background(),
		nil,
		source,
		types.BuildTS(20, 0),
		snapshotScanReaderConfig{
			attrs:    []string{"id"},
			seqnums:  []uint16{1},
			colTypes: []types.Type{types.T_int64.ToType()},
		},
		mp,
		func(*batch.Batch) error {
			return wantErr
		},
	)
	require.ErrorIs(t, err, wantErr)
	require.True(t, source.closed)
}

func TestBuildSnapshotScanReaderConfig(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	tableDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "id",
		},
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 5},
			{Name: "payload", Typ: plan.Type{Id: int32(types.T_varchar)}, Seqnum: 6},
		},
		Name2ColIndex: map[string]int32{
			"id":      0,
			"payload": 1,
		},
	}

	filterVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer filterVec.Free(mp)
	require.NoError(t, vector.AppendFixed(filterVec, int64(3), false, mp))
	filterExpr, cerr := readutil.ConstructInExpr(context.Background(), "id", filterVec)
	require.NoError(t, cerr)

	cfg, err := buildSnapshotScanReaderConfig(
		tableDef,
		[]string{"ID", "payload", objectio.DefaultCommitTS_Attr},
		[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_TS.ToType()},
		filterExpr,
		mp,
	)
	if cfg.blockFilter.Cleanup != nil {
		defer cfg.blockFilter.Cleanup()
	}

	require.NoError(t, err)
	require.Equal(t, []uint16{5, 6, objectio.SEQNUM_COMMITTS}, cfg.seqnums)
	require.True(t, cfg.hasBlockFilter)
	require.Equal(t, uint16(5), cfg.filterSeqnum)
	require.Equal(t, types.T_int64, cfg.filterType.Oid)

	cfg, err = buildSnapshotScanReaderConfig(
		tableDef,
		[]string{"id", "payload"},
		[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
		nil,
		mp,
	)
	require.NoError(t, err)
	require.Equal(t, []uint16{5, 6}, cfg.seqnums)
	require.False(t, cfg.hasBlockFilter)
}

func TestUnwrapTxnTable(t *testing.T) {
	tbl := &txnTable{}
	require.Same(t, tbl, unwrapTxnTable(tbl))
	require.Same(t, tbl, unwrapTxnTable(&txnTableDelegate{origin: tbl}))
	require.Nil(t, unwrapTxnTable(&mockRelation{}))
}

func TestGetSnapshotScanSubmitPool(t *testing.T) {
	t.Cleanup(releaseSnapshotScanSubmitPoolForTest)

	pool1, err := getSnapshotScanSubmitPool()
	require.NoError(t, err)
	require.NotNil(t, pool1)

	pool2, err := getSnapshotScanSubmitPool()
	require.NoError(t, err)
	require.Same(t, pool1, pool2)
}

func TestScanSnapshotShardsParallel_SkipsEmptyShards(t *testing.T) {
	t.Cleanup(releaseSnapshotScanSubmitPoolForTest)

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	err := scanSnapshotShardsParallel(
		context.Background(),
		nil,
		types.BuildTS(20, 0),
		[]engine.RelData{nil, newTestSnapshotRelData(0)},
		snapshotScanReaderConfig{
			attrs:    []string{"id"},
			seqnums:  []uint16{1},
			colTypes: []types.Type{types.T_int64.ToType()},
		},
		mp,
		func(*batch.Batch) error {
			t.Fatal("empty shards should not emit batches")
			return nil
		},
	)
	require.NoError(t, err)
}

func TestScanSnapshotShardsParallel_ContextCanceled(t *testing.T) {
	t.Cleanup(releaseSnapshotScanSubmitPoolForTest)

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := scanSnapshotShardsParallel(
		ctx,
		nil,
		types.BuildTS(20, 0),
		[]engine.RelData{newTestSnapshotRelData(1)},
		snapshotScanReaderConfig{
			attrs:    []string{"id"},
			seqnums:  []uint16{1},
			colTypes: []types.Type{types.T_int64.ToType()},
		},
		mp,
		func(*batch.Batch) error { return nil },
	)
	require.ErrorIs(t, err, context.Canceled)
}

func TestScanSnapshotWithCurrentRanges_EarlyValidation(t *testing.T) {
	t.Run("attrs type mismatch", func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)

		err := ScanSnapshotWithCurrentRanges(
			context.Background(),
			"unit-test",
			&mockRelation{},
			nil,
			types.BuildTS(40, 0),
			[]string{"id"},
			[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
			nil,
			0,
			mp,
			func(*batch.Batch) error { return nil },
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "attrs/colTypes length mismatch")
	})

	t.Run("nil mpool", func(t *testing.T) {
		err := ScanSnapshotWithCurrentRanges(
			context.Background(),
			"unit-test",
			&mockRelation{},
			nil,
			types.BuildTS(40, 0),
			[]string{"id"},
			[]types.Type{types.T_int64.ToType()},
			nil,
			0,
			nil,
			func(*batch.Batch) error { return nil },
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "non-nil mpool")
	})

	t.Run("non disttae relation", func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)

		err := ScanSnapshotWithCurrentRanges(
			context.Background(),
			"unit-test",
			&mockRelation{},
			nil,
			types.BuildTS(40, 0),
			[]string{"id"},
			[]types.Type{types.T_int64.ToType()},
			nil,
			0,
			mp,
			func(*batch.Batch) error { return nil },
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "snapshot scan requires disttae relation")
	})

	t.Run("non disttae engine", func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)

		err := ScanSnapshotWithCurrentRanges(
			context.Background(),
			"unit-test",
			&txnTable{eng: &engine.EntireEngine{}},
			nil,
			types.BuildTS(40, 0),
			[]string{"id"},
			[]types.Type{types.T_int64.ToType()},
			nil,
			0,
			mp,
			func(*batch.Batch) error { return nil },
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "requires disttae engine")
	})
}

func TestScanSnapshotWithCurrentRangesUsesRangePartitionState(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	rowID := buildTestMaterializedSnapshotRowID(t, 1)
	pState := newTestMaterializedSnapshotPartitionState(t, mp, []testMaterializedSnapshotRow{
		{rowID: rowID, ts: types.BuildTS(10, 0), id: 7, payload: 70},
	})
	// A later in-memory delete must not hide the row in this older snapshot.
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), mp)
	tsVec := vector.NewVec(types.T_TS.ToType(), mp)
	pkVec := vector.NewVec(types.T_int64.ToType(), mp)
	tombstoneRowIDVec := vector.NewVec(types.T_Rowid.ToType(), mp)
	defer rowIDVec.Free(mp)
	defer tsVec.Free(mp)
	defer pkVec.Free(mp)
	defer tombstoneRowIDVec.Free(mp)
	require.NoError(t, vector.AppendFixed(rowIDVec, rowID, false, mp))
	require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(25, 0), false, mp))
	require.NoError(t, vector.AppendFixed(pkVec, int64(7), false, mp))
	require.NoError(t, vector.AppendFixed(tombstoneRowIDVec, types.RandomRowid(), false, mp))

	packer := types.NewPacker()
	defer packer.Close()
	pState.HandleRowsDelete(context.Background(),
		mustMarshalVectors(rowIDVec, tsVec, pkVec, tombstoneRowIDVec), packer, mp)
	relData := readutil.NewBlockListRelationData(
		0,
		readutil.WithPartitionState(pState),
	)
	relData.AppendBlockInfo(&objectio.EmptyBlockInfo)

	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(30, 0).ToTimestamp()).AnyTimes()

	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 0},
			{Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 1},
		},
		Name2ColIndex: map[string]int32{"id": 0, "payload": 1},
	}
	tbl := &txnTable{
		tableId:   42,
		tableName: "test_table",
		tableDef:  tableDef,
		db: &txnDatabase{
			databaseName: "test_db",
			op:           txnOp,
		},
		eng: &Engine{},
	}

	var gotIDs []int64
	err := ScanSnapshotWithCurrentRanges(
		context.Background(),
		"unit-test",
		tbl,
		relData,
		types.BuildTS(20, 0),
		[]string{"id", "payload"},
		[]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		nil,
		1,
		mp,
		func(bat *batch.Batch) error {
			gotIDs = append(gotIDs, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []int64{7}, gotIDs)
}

func TestScanSnapshotWithCurrentRangesColumnReadSpec(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs, err := fileservice.NewLocalFS(ctx, "snapshot", t.TempDir(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	intType, boolType := types.T_int64.ToType(), types.T_bool.ToType()
	def := &plan.TableDef{
		FeatureFlag: features.SchemaEvolved,
		Cols: []*plan.ColDef{
			{Name: "id", Typ: intType.PlanType()},
			{Name: "payload", Seqnum: 1, Typ: intType.PlanType()},
			{Name: "extra", Seqnum: 2, Typ: boolType.PlanType(), Default: &plan.Default{NullAbility: true}},
		},
		Name2ColIndex: map[string]int32{"id": 0, "payload": 1, "extra": 2},
	}
	snapshotTS := types.BuildTS(20, 0)
	op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
	op.EXPECT().SnapshotTS().Return(types.BuildTS(30, 0).ToTimestamp()).AnyTimes()
	tbl := &txnTable{tableId: 42, tableDef: def, db: &txnDatabase{op: op}, eng: &Engine{fs: fs}}

	for _, tc := range []struct {
		name      string
		persisted bool
		hole      bool
	}{
		{name: "persisted_tail", persisted: true},
		{name: "persisted_hole", persisted: true, hole: true},
		{name: "committed_tail"},
		{name: "committed_hole", hole: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attr, typ := "extra", boolType
			if tc.hole {
				attr, typ = "payload", intType
			}
			var relData *readutil.BlockListRelData
			if tc.persisted {
				data := batch.NewWithSize(2)
				defer data.Clean(mp)
				data.Vecs[0] = vector.NewVec(intType, mp)
				require.NoError(t, vector.AppendFixed(data.Vecs[0], int64(7), false, mp))
				seq := uint16(1)
				if tc.hole {
					seq = 2
					data.Vecs[1] = vector.NewVec(boolType, mp)
					require.NoError(t, vector.AppendFixed(data.Vecs[1], true, false, mp))
				} else {
					data.Vecs[1] = vector.NewVec(intType, mp)
					require.NoError(t, vector.AppendFixed(data.Vecs[1], int64(70), false, mp))
				}
				data.SetRowCount(1)
				writer := ioutil.ConstructWriter(0, []uint16{0, seq}, -1, false, false, fs)
				_, err := writer.WriteBatch(data)
				require.NoError(t, err)
				_, _, err = writer.Sync(ctx)
				require.NoError(t, err)
				stats := writer.GetObjectStats()
				relData = readutil.NewBlockListRelationData(0, readutil.WithPartitionState(newTestMaterializedSnapshotPartitionState(t, mp, nil)))
				relData.SetBlockList(objectio.ObjectStatsToBlockInfoSlice(&stats, false))
			} else {
				state := newTestMaterializedSnapshotPartitionState(t, mp, []testMaterializedSnapshotRow{
					{rowID: buildTestMaterializedSnapshotRowID(t, 1), ts: types.BuildTS(10, 0), id: 7, payload: 70},
				})
				iter := state.NewRowsIter(snapshotTS, nil, false)
				defer iter.Close()
				require.True(t, iter.Next())
				entry := iter.Entry()
				defer entry.Batch.Clean(mp)
				if tc.hole {
					entry.Batch.Attrs[3] = ""
				}
				relData = readutil.NewBlockListRelationData(0, readutil.WithPartitionState(state))
			}

			rows := 0
			err := ScanSnapshotWithCurrentRanges(ctx, t.Name(), tbl, relData, snapshotTS,
				[]string{"id", attr}, []types.Type{intType, typ}, nil, 1, mp,
				func(bat *batch.Batch) error {
					rows += bat.RowCount()
					require.Equal(t, []int64{7}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
					require.Equal(t, typ, *bat.Vecs[1].GetType())
					require.True(t, bat.Vecs[1].IsNull(0))
					return nil
				})
			if tc.hole {
				require.ErrorContains(t, err, "layout")
				require.Zero(t, rows)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, rows)
			}
		})
	}
}

func TestCollectSnapshotScanTombstonesUsesProvidedState(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	rowID := buildTestMaterializedSnapshotRowID(t, 3)
	pState := newTestMaterializedSnapshotPartitionState(t, mp, []testMaterializedSnapshotRow{
		{rowID: rowID, ts: types.BuildTS(10, 0), id: 7, payload: 70},
	})

	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), mp)
	tsVec := vector.NewVec(types.T_TS.ToType(), mp)
	pkVec := vector.NewVec(types.T_int64.ToType(), mp)
	tombstoneRowIDVec := vector.NewVec(types.T_Rowid.ToType(), mp)
	defer rowIDVec.Free(mp)
	defer tsVec.Free(mp)
	defer pkVec.Free(mp)
	defer tombstoneRowIDVec.Free(mp)
	require.NoError(t, vector.AppendFixed(rowIDVec, rowID, false, mp))
	require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(15, 0), false, mp))
	require.NoError(t, vector.AppendFixed(pkVec, int64(7), false, mp))
	require.NoError(t, vector.AppendFixed(tombstoneRowIDVec, types.RandomRowid(), false, mp))

	packer := types.NewPacker()
	defer packer.Close()
	pState.HandleRowsDelete(context.Background(), mustMarshalVectors(rowIDVec, tsVec, pkVec, tombstoneRowIDVec), packer, mp)

	tombstones, err := collectSnapshotScanTombstones(pState, types.BuildTS(20, 0))
	require.NoError(t, err)
	require.True(t, tombstones.HasAnyInMemoryTombstone())
	rows := rowsMask(t, []int64{int64(rowID.GetRowOffset())}, 0)
	tombstones.ApplyInMemTombstones(rowID.BorrowBlockID(), rows, nil)
	require.Empty(t, maskRows(rows))

	empty, err := collectSnapshotScanTombstones(nil, types.BuildTS(20, 0))
	require.NoError(t, err)
	require.False(t, empty.HasAnyInMemoryTombstone())
}

func TestReadSnapshotWithSource_ReaderError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	wantErr := moerr.NewInternalErrorNoCtx("reader failed")
	source := &stubSnapshotDataSource{
		steps: []snapshotDataSourceStep{
			{state: engine.InMem, err: wantErr},
		},
	}

	err := readSnapshotWithSource(
		context.Background(),
		nil,
		source,
		types.BuildTS(20, 0),
		snapshotScanReaderConfig{
			attrs:    []string{"id"},
			seqnums:  []uint16{1},
			colTypes: []types.Type{types.T_int64.ToType()},
		},
		mp,
		func(*batch.Batch) error { return nil },
	)
	require.ErrorIs(t, err, wantErr)
	require.True(t, source.closed)
}

func TestBuildSnapshotBlockFilter_MissingPrimaryKeyColumn(t *testing.T) {
	mp := mpool.MustNew(t.Name())

	tableDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "missing_pk",
		},
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 1},
		},
		Name2ColIndex: map[string]int32{
			"id": 0,
		},
	}

	filterVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer filterVec.Free(mp)
	require.NoError(t, vector.AppendFixed(filterVec, int64(3), false, mp))
	expr, cerr := readutil.ConstructInExpr(context.Background(), "missing_pk", filterVec)
	require.NoError(t, cerr)

	_, _, _, _, err := buildSnapshotBlockFilter(tableDef, expr, mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot resolve primary key column")
}

type snapshotDataSourceStep struct {
	state  engine.DataState
	values []int64
	err    error
}

type stubSnapshotDataSource struct {
	steps   []snapshotDataSourceStep
	idx     int
	closed  bool
	orderBy []*plan.OrderBySpec
}

func (s *stubSnapshotDataSource) Next(
	_ context.Context,
	_ []string,
	_ []types.Type,
	_ []uint16,
	_ int32,
	_ any,
	mp *mpool.MPool,
	bat *batch.Batch,
) (*objectio.BlockInfo, engine.DataState, error) {
	if s.idx >= len(s.steps) {
		return nil, engine.End, nil
	}
	step := s.steps[s.idx]
	s.idx++
	if step.err != nil {
		return nil, step.state, step.err
	}
	if step.state != engine.InMem {
		return nil, step.state, nil
	}
	for _, value := range step.values {
		if err := vector.AppendFixed(bat.Vecs[0], value, false, mp); err != nil {
			return nil, engine.End, err
		}
	}
	bat.SetRowCount(len(step.values))
	return nil, engine.InMem, nil
}

func (s *stubSnapshotDataSource) ApplyTombstones(
	_ context.Context,
	_ *objectio.Blockid,
	rows *bitmap.Bitmap,
	_ engine.TombstoneApplyPolicy,
) error {
	if rows != nil {
		rows.Clear()
	}
	return nil
}

func (s *stubSnapshotDataSource) GetTombstones(context.Context, *objectio.Blockid) (objectio.Bitmap, error) {
	return objectio.Bitmap{}, nil
}

func (s *stubSnapshotDataSource) SetOrderBy(orderBy []*plan.OrderBySpec) {
	s.orderBy = orderBy
}

func (s *stubSnapshotDataSource) GetOrderBy() []*plan.OrderBySpec {
	return s.orderBy
}

func (s *stubSnapshotDataSource) SetFilterZM(objectio.ZoneMap) {}

func (s *stubSnapshotDataSource) Close() {
	s.closed = true
}

func (s *stubSnapshotDataSource) String() string {
	return "stubSnapshotDataSource"
}

func newTestSnapshotRelData(blockCnt int) *readutil.BlockListRelData {
	relData := readutil.NewBlockListRelationData(0)
	for i := 0; i < blockCnt; i++ {
		blk := objectio.BlockInfo{}
		relData.AppendBlockInfo(&blk)
	}
	return relData
}

// releaseSnapshotScanSubmitPoolForTest releases the global snapshot scan pool
// and resets the sync.Once so that subsequent tests or leaktest checks do not
// observe lingering goroutines from the pool.
func releaseSnapshotScanSubmitPoolForTest() {
	if snapshotScanSubmitPool != nil {
		snapshotScanSubmitPool.Release()
		snapshotScanSubmitPool = nil
	}
	snapshotScanSubmitPoolOnce = sync.Once{}
	snapshotScanSubmitPoolErr = nil
}
