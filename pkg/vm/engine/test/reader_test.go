// Copyright 2024 Matrix Origin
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

package test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/shard"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	testutil3 "github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	testutil2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/test/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func newVisibilityTestPack(t *testing.T, opts testutil.TestOptions) *testutil.EnginePack {
	t.Helper()
	p := testutil.InitEnginePack(opts, t)
	t.Cleanup(func() { mpool.DeleteMPool(p.Mp) })
	t.Cleanup(p.Close)
	return p
}

func withVisibilityRelation(t *testing.T, ctx context.Context, tn *testutil.TestTxnStorage, dbName, tableName string, fn func(handle.Relation)) {
	t.Helper()
	txn, err := tn.StartTxn()
	require.NoError(t, err)
	committed := false
	defer func() {
		if !committed {
			rollbackWorkspaceTestTxn(t, context.WithoutCancel(ctx), txn.Rollback)
		}
	}()
	txn.BindAccessInfo(catalog.System_Account, 0, 0)
	db, err := txn.GetDatabase(dbName)
	require.NoError(t, err)
	rel, err := db.GetRelationByName(tableName)
	require.NoError(t, err)
	fn(rel)
	require.NoError(t, txn.Commit(ctx))
	committed = true
}

// Close before commit on success and during unwinding on a failed assertion.
func closeReaderOnce(t *testing.T, closeFn func() error) func() {
	return func() {
		t.Helper()
		if closeFn != nil {
			fn := closeFn
			closeFn = nil
			require.NoError(t, fn())
		}
	}
}

func Test_ReaderCanReadRangesBlocksWithoutDeletes(t *testing.T) {
	const primaryKeyIdx = 3
	const databaseName, tableName = "test_reader_database", "test_reader_table"
	schema := catalog2.MockSchemaAll(4, primaryKeyIdx)
	schema.Name = tableName
	fault.Enable()
	defer fault.Disable()
	rmFault, err := objectio.InjectLog1(tableName, 0)
	require.NoError(t, err)
	defer rmFault()

	p := newVisibilityTestPack(t, testutil.TestOptions{Timeout: time.Minute})
	ctx, disttaeEngine, mp := p.Ctx, p.D, p.Mp
	hbMonkeyJob := testutil.MakeTxnHeartbeatMonkeyJob(p.T, 10*time.Millisecond)
	hbMonkeyJob.Start()
	defer hbMonkeyJob.Stop()

	_, _, err = disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	blockCnt := 10
	rowsCount := int(objectio.BlockMaxRows) * blockCnt
	bat := catalog2.MockBatch(schema, rowsCount)
	defer bat.Close()
	bats := bat.Split(blockCnt)

	// write table
	{
		_, relation, txn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)

		for idx := 0; idx < blockCnt; idx++ {
			require.NoError(t, relation.Write(ctx, containers.ToCNBatch(bats[idx])))
		}

		require.NoError(t, txn.Commit(ctx))
	}

	var exes []colexec.ExpressionExecutor
	proc := testutil3.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	expr := []*plan.Expr{
		readutil.MakeFunctionExprForTest("=", []*plan.Expr{
			readutil.MakeColExprForTest(int32(primaryKeyIdx), schema.ColDefs[primaryKeyIdx].Type.Oid, schema.ColDefs[primaryKeyIdx].Name),
			plan2.MakePlan2Int64ConstExprWithType(bats[0].Vecs[primaryKeyIdx].Get(0).(int64)),
		}),
	}
	for _, e := range expr {
		plan2.ReplaceFoldExpr(proc, e, &exes)
	}
	for _, e := range expr {
		plan2.EvalFoldExpr(proc, e, &exes)
	}
	for _, exe := range exes {
		defer exe.Free()
	}

	_, rel, txn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, ctx, txn)
	reader, err := testutil.GetRelationReader(ctx, disttaeEngine, txn, rel, expr, mp, t)
	require.NoError(t, err)
	closeReader := closeReaderOnce(t, reader.Close)
	defer closeReader()

	resultHit := 0
	ret := testutil.EmptyBatchFromSchema(schema, primaryKeyIdx)
	defer ret.Clean(mp)
	for idx := 0; idx < blockCnt; idx++ {
		_, err = reader.Read(ctx, ret.Attrs, expr[0], mp, ret)
		require.NoError(t, err)

		resultHit += int(ret.RowCount())
		ret.CleanOnlyData()
	}

	closeReader()
	require.Equal(t, 1, resultHit)
	require.NoError(t, txn.Commit(ctx))
}

func TestReaderCanReadUncommittedInMemInsertAndDeletes(t *testing.T) {
	p := newVisibilityTestPack(t, testutil.TestOptions{Timeout: time.Minute})
	ctx, mp := p.Ctx, p.Mp
	const pk = 3
	schema := catalog2.MockSchemaAll(4, pk)
	schema.Name = "test_reader_table"
	_, _, err := p.D.CreateDatabaseAndTable(ctx, "test_reader_database", schema.Name, schema)
	require.NoError(t, err)
	_, rel, txn, err := p.D.GetTable(ctx, "test_reader_database", schema.Name)
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, ctx, txn)

	rows := catalog2.MockBatch(schema, 10)
	defer rows.Close()
	require.NoError(t, testutil.WriteToRelation(ctx, txn, rel, containers.ToCNBatch(rows), false, true))
	deletes := batch.NewWithSize(1)
	deletes.Attrs = []string{catalog.Row_ID}
	deletes.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	defer deletes.Clean(mp)
	ws := txn.GetWorkspace().(*disttae.Transaction)
	ws.ForEachTableWrites(rel.GetDBID(ctx), rel.GetTableID(ctx), ws.GetSnapshotWriteOffset(), func(entry disttae.Entry) {
		ids := vector.MustFixedColWithTypeCheck[types.Rowid](entry.Bat().Vecs[0])
		require.Len(t, ids, 10)
		require.NoError(t, vector.AppendFixedList(deletes.Vecs[0], ids[:5], nil, mp))
	})
	require.Equal(t, 5, deletes.Vecs[0].Length())
	deletes.SetRowCount(5)
	require.NoError(t, testutil.WriteToRelation(ctx, txn, rel, deletes, true, true))
	requireStarCount(t, ctx, rel, 5)

	// Workspace readers return candidate rows. Check visibility directly,
	// without relying on the SQL layer to evaluate a predicate.
	reader, err := testutil.GetRelationReader(ctx, p.D, txn, rel, nil, mp, t)
	require.NoError(t, err)
	closeReader := closeReaderOnce(t, reader.Close)
	defer closeReader()
	ret := testutil.EmptyBatchFromSchema(schema, pk)
	defer ret.Clean(mp)
	var got, want []int64
	for i := 5; i < 10; i++ {
		want = append(want, rows.Vecs[pk].Get(i).(int64))
	}
	for {
		ret.CleanOnlyData()
		done, err := reader.Read(ctx, ret.Attrs, nil, mp, ret)
		require.NoError(t, err)
		if done {
			break
		}
		got = append(got, vector.MustFixedColWithTypeCheck[int64](ret.Vecs[0])...)
	}
	closeReader()
	require.ElementsMatch(t, want, got)
	require.NoError(t, txn.Commit(ctx))
}

func Test_ReaderCanReadCommittedInMemInsertAndDeletes(t *testing.T) {
	const primaryKeyIdx = 3
	fault.Enable()
	defer fault.Disable()
	rmFault, err := objectio.InjectLogPartitionState(objectio.FJ_EmptyDB, catalog.MO_TABLES, 0)
	require.NoError(t, err)
	defer rmFault()

	p, schema := newReaderTestTable(t)
	ctx, disttaeEngine, mp := p.Ctx, p.D, p.Mp
	{
		_, rel, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)
		reader, err := testutil.GetRelationReader(ctx, disttaeEngine, txn, rel, nil, mp, t)
		require.NoError(t, err)
		closeReader := closeReaderOnce(t, reader.Close)
		defer closeReader()

		ret := testutil.EmptyBatchFromSchema(schema, primaryKeyIdx)
		defer ret.Clean(mp)
		done, err := reader.Read(ctx, ret.Attrs, nil, mp, ret)
		require.NoError(t, err)
		require.False(t, done)
		require.Positive(t, ret.Allocated())
		require.Equal(t, 2, ret.RowCount())
		closeReader()
		require.NoError(t, txn.Commit(ctx))
	}
	{
		_, relation, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)

		rowsCnt := 4000
		bat := catalog2.MockBatch(schema, rowsCnt)
		defer bat.Close()
		pk := bat.Vecs[primaryKeyIdx]
		pkVec, allocator := pk.GetDownstreamVector(), pk.GetAllocator()
		pkVec.CleanOnlyData()
		for i := 0; i < rowsCnt; i++ {
			buf := fmt.Sprintf("%s:%d", strings.Repeat("a", 200), i)
			require.NoError(t, vector.AppendBytes(pkVec, []byte(buf), false, allocator))
		}
		require.NoError(
			t,
			testutil.WriteToRelation(
				ctx, txn, relation, containers.ToCNBatch(bat), false, true,
			),
		)

		nmp, err := mpool.NewMPool("test", mpool.MB, mpool.NoFixed)
		require.NoError(t, err)
		defer mpool.DeleteMPool(nmp)

		reader, err := testutil.GetRelationReader(
			ctx,
			disttaeEngine,
			txn,
			relation,
			nil,
			mp,
			t,
		)
		require.NoError(t, err)
		closeReader := closeReaderOnce(t, reader.Close)
		defer closeReader()

		ret := testutil.EmptyBatchFromSchema(schema, primaryKeyIdx)
		defer ret.Clean(nmp)
		done, err := reader.Read(ctx, ret.Attrs, nil, nmp, ret)
		require.NoError(t, err)
		require.False(t, done)
		require.Positive(t, ret.RowCount())
		closeReader()
		require.NoError(t, txn.Commit(ctx))
	}

}

const readerTestDB = "test_reader_database"

func newReaderTestPack(t *testing.T) *testutil.EnginePack {
	t.Helper()
	return newVisibilityTestPack(t, testutil.TestOptions{
		Timeout: time.Minute,
		DisttaeOptions: []testutil.TestDisttaeEngineOptions{
			testutil.WithDisttaeEngineCommitWorkspaceThreshold(mpool.MB * 2),
			testutil.WithDisttaeEngineInsertEntryMaxCount(10000),
		},
	})
}

func newReaderTestTable(t *testing.T) (*testutil.EnginePack, *catalog2.Schema) {
	t.Helper()
	p := newReaderTestPack(t)
	schema := catalog2.MockSchemaEnhanced(4, 3, 9)
	schema.Name = "test_reader_table"
	_, _, err := p.D.CreateDatabaseAndTable(p.Ctx, readerTestDB, schema.Name, schema)
	require.NoError(t, err)
	appendReaderRows(t, p, schema)
	deleteReaderRows(t, p, schema, 7, true)
	return p, schema
}

func appendReaderRows(t *testing.T, p *testutil.EnginePack, schema *catalog2.Schema) {
	t.Helper()
	bat := catalog2.MockBatch(schema, 10)
	defer bat.Close()
	withVisibilityRelation(t, p.Ctx, p.T, readerTestDB, schema.Name, func(rel handle.Relation) {
		require.NoError(t, rel.Append(p.Ctx, bat))
	})
}

func deleteReaderRows(t *testing.T, p *testutil.EnginePack, schema *catalog2.Schema, last uint32, appendable bool) {
	t.Helper()
	withVisibilityRelation(t, p.Ctx, p.T, readerTestDB, schema.Name, func(rel handle.Relation) {
		var id *common.ID
		func() {
			it := rel.MakeObjectIt(false)
			defer it.Close()
			for it.Next() {
				obj := it.GetObject()
				if obj.IsAppendable() == appendable {
					id = obj.GetMeta().(*catalog2.ObjectEntry).AsCommonID()
					break
				}
			}
		}()
		require.NotNil(t, id)
		require.NoError(t, rel.RangeDelete(id, 0, last, handle.DT_Normal))
	})
}

func newShardingTestTable(t *testing.T) (*testutil.EnginePack, *catalog2.Schema) {
	t.Helper()
	p, schema := newReaderTestTable(t)
	// Delete the remaining two rows after compaction, then leave two new rows in memory.
	testutil2.CompactBlocks(t, catalog.System_Account, p.T.GetDB(), readerTestDB, schema, false)
	deleteReaderRows(t, p, schema, 1, false)
	appendReaderRows(t, p, schema)
	deleteReaderRows(t, p, schema, 7, true)
	return p, schema
}

func Test_ShardingHandler(t *testing.T) {
	fault.Enable()
	defer fault.Disable()
	rmFault, err := objectio.InjectLogPartitionState(catalog.MO_CATALOG, catalog.MO_TABLES, 0)
	require.NoError(t, err)
	defer rmFault()
	p, schema := newShardingTestTable(t)
	ctx, disttaeEngine := p.Ctx, p.D

	//handle collect tombstones.
	{
		_, rel, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)

		pInfo, err := process.MockProcessInfoWithPro("", rel.GetProcess())
		require.NoError(t, err)
		readerBuildParam := shard.ReadParam{
			Process: pInfo,
			TxnTable: shard.TxnTable{
				DatabaseID:   rel.GetDBID(ctx),
				DatabaseName: readerTestDB,
				AccountID:    uint64(catalog.System_Account),
				TableName:    schema.Name,
			},
		}
		readerBuildParam.CollectTombstonesParam.CollectPolicy =
			engine.Policy_CollectCommittedTombstones

		res, err := disttae.HandleShardingReadCollectTombstones(
			ctx,
			shard.TableShard{},
			disttaeEngine.Engine,
			readerBuildParam,
			timestamp.Timestamp{},
			morpc.NewBuffer(),
		)
		require.NoError(t, err)

		tombstones, err := readutil.UnmarshalTombstoneData(res)
		require.NoError(t, err)

		require.True(t, tombstones.HasAnyInMemoryTombstone())

		readerBuildParam.GetColumMetadataScanInfoParam.ColumnName =
			schema.GetPrimaryKey().Name

		var m plan.MetadataScanInfos
		res, err = disttae.HandleShardingReadGetColumMetadataScanInfo(
			ctx,
			shard.TableShard{},
			disttaeEngine.Engine,
			readerBuildParam,
			timestamp.Timestamp{},
			morpc.NewBuffer(),
		)
		require.NoError(t, err)

		err = m.Unmarshal(res)
		require.NoError(t, err)

		require.NoError(t, txn.Commit(ctx))
	}

}

func Test_ShardingRemoteReader(t *testing.T) {
	fault.Enable()
	defer fault.Disable()
	rmFault, err := objectio.InjectLogPartitionState(catalog.MO_CATALOG, objectio.FJ_EmptyTBL, 0)
	require.NoError(t, err)
	defer rmFault()
	p, schema := newShardingTestTable(t)
	ctx, disttaeEngine := p.Ctx, p.D
	mp := p.Mp

	{
		_, rel, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)
		reader, err := testutil.GetRelationReader(ctx, disttaeEngine, txn, rel, nil, mp, t)
		require.NoError(t, err)
		closeReader := closeReaderOnce(t, reader.Close)
		defer closeReader()

		ret := testutil.EmptyBatchFromSchema(schema, schema.GetPrimaryKey().Idx)
		defer ret.Clean(mp)
		done, err := reader.Read(ctx, ret.Attrs, nil, mp, ret)
		require.NoError(t, err)
		require.False(t, done)
		require.Positive(t, ret.Allocated())
		require.Equal(t, 2, ret.RowCount())
		closeReader()
		require.NoError(t, txn.Commit(ctx))
	}

	{
		_, rel, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)

		pInfo, err := process.MockProcessInfoWithPro("", rel.GetProcess())
		require.NoError(t, err)
		readerBuildParam := shard.ReadParam{
			Process: pInfo,
			TxnTable: shard.TxnTable{
				DatabaseID:   rel.GetDBID(ctx),
				DatabaseName: readerTestDB,
				AccountID:    uint64(catalog.System_Account),
				TableName:    schema.Name,
			},
		}
		relData, err := rel.Ranges(ctx, engine.DefaultRangesParam)
		require.NoError(t, err)
		data, err := relData.MarshalBinary()
		require.NoError(t, err)
		readerBuildParam.ReaderBuildParam.RelData = data
		readerBuildParam.ReaderBuildParam.TombstoneApplyPolicy =
			int32(engine.Policy_SkipUncommitedInMemory | engine.Policy_SkipUncommitedS3)
		res, err := disttae.HandleShardingReadBuildReader(
			ctx,
			shard.TableShard{},
			disttaeEngine.Engine,
			readerBuildParam,
			timestamp.Timestamp{},
			morpc.NewBuffer(),
		)
		require.NoError(t, err)
		streamID := types.DecodeUuid(res)
		closeParam := shard.ReadParam{Process: pInfo, TxnTable: readerBuildParam.TxnTable}
		closeParam.ReadCloseParam.Uuid = types.EncodeUuid(&streamID)
		closeStream := func() error {
			_, err := disttae.HandleShardingReadClose(
				ctx, shard.TableShard{}, disttaeEngine.Engine, closeParam, timestamp.Timestamp{}, morpc.NewBuffer(),
			)
			return err
		}
		release := closeReaderOnce(t, closeStream)
		defer release()

		readNextParam := shard.ReadParam{Process: pInfo, TxnTable: readerBuildParam.TxnTable}
		readNextParam.ReadNextParam.Uuid = types.EncodeUuid(&streamID)
		readNextParam.ReadNextParam.Columns = []string{schema.GetPrimaryKey().Name}
		rows := 0
		for {
			res, err := disttae.HandleShardingReadNext(
				ctx,
				shard.TableShard{},
				disttaeEngine.Engine,
				readNextParam,
				timestamp.Timestamp{},
				morpc.NewBuffer(),
			)
			require.NoError(t, err)
			require.NotEmpty(t, res)
			if types.DecodeBool(res) {
				break
			}
			require.GreaterOrEqual(t, len(res), 5)
			size := types.DecodeUint32(res[1:])
			require.Len(t, res[5:], int(size))
			bat := testutil.EmptyBatchFromSchema(schema, schema.GetPrimaryKey().Idx)
			err = bat.UnmarshalBinary(res[5:])
			rows += bat.RowCount()
			bat.Clean(mp)
			require.NoError(t, err)
		}
		require.Equal(t, 2, rows)

		release()

		_, err = disttae.HandleShardingReadNext(
			ctx,
			shard.TableShard{},
			disttaeEngine.Engine,
			readNextParam,
			timestamp.Timestamp{},
			morpc.NewBuffer(),
		)
		require.Error(t, err)

		require.Error(t, closeStream())

		require.NoError(t, txn.Commit(ctx))
	}

}

func checkShardReaders(t *testing.T, p *testutil.EnginePack, schema *catalog2.Schema, readers []engine.Reader) {
	t.Helper()
	for _, r := range readers {
		defer func() { assert.NoError(t, r.Close()) }()
	}
	bat := testutil.EmptyBatchFromSchema(schema, schema.GetPrimaryKey().Idx)
	defer bat.Clean(p.Mp)
	rows := 0
	for _, r := range readers {
		for {
			bat.CleanOnlyData()
			done, err := r.Read(p.Ctx, bat.Attrs, nil, p.Mp, bat)
			require.NoError(t, err)
			if done {
				break
			}
			rows += bat.RowCount()
		}
	}
	require.Equal(t, 2, rows)
}

func Test_ShardingTableDelegate(t *testing.T) {
	p, schema := newShardingTestTable(t)
	ctx, disttaeEngine := p.Ctx, p.D

	//start to build sharding readers.
	_, rel, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, ctx, txn)

	shardSvr := testutil.MockShardService()
	delegate, _ := disttae.MockTableDelegate(rel, shardSvr)

	relData, err := delegate.Ranges(ctx, engine.DefaultRangesParam)
	require.NoError(t, err)

	tomb, err := delegate.CollectTombstones(ctx, 0, engine.Policy_CollectAllTombstones)
	require.NoError(t, err)
	require.True(t, tomb.HasAnyInMemoryTombstone())

	bat := batch.NewWithSize(1)
	bat.SetVector(0, vector.NewVec(types.T_int64.ToType()))
	defer bat.Clean(p.Mp)
	_, err = delegate.PrimaryKeysMayBeUpserted(ctx, types.TS{}, types.MaxTs(), bat, 0)
	require.NoError(t, err)

	readers, err := delegate.BuildReaders(
		ctx,
		rel.GetProcess(),
		nil,
		relData,
		1,
		0,
		false,
		0,
		engine.FilterHint{},
	)
	require.NoError(t, err)
	checkShardReaders(t, p, schema, readers)
	require.NoError(t, txn.Commit(ctx))
}

func Test_ShardingLocalReader(t *testing.T) {
	fault.Enable()
	defer fault.Disable()
	rmFault1, err := objectio.InjectLogPartitionState(catalog.MO_CATALOG, objectio.FJ_EmptyTBL, 0)
	require.NoError(t, err)
	defer rmFault1()
	rmFault2, err := objectio.InjectLogRanges(context.WithValue(t.Context(), defines.TenantIDKey{}, catalog.System_Account), catalog.MO_TABLES)
	require.NoError(t, err)
	defer rmFault2()

	rmFault5, err := objectio.InjectPrefetchThreshold(0)
	require.NoError(t, err)
	defer rmFault5()
	p, schema := newShardingTestTable(t)
	ctx, disttaeEngine := p.Ctx, p.D
	// test build reader using nil relData
	{
		//start to build sharding readers.
		_, rel, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)

		shardSvr := testutil.MockShardService()
		delegate, _ := disttae.MockTableDelegate(rel, shardSvr)
		num := 10
		readers, err := delegate.BuildShardingReaders(
			ctx,
			rel.GetProcess(),
			nil,
			nil,
			num,
			0,
			false,
			0,
		)

		require.NoError(t, err)
		checkShardReaders(t, p, schema, readers)
		require.NoError(t, txn.Commit(ctx))
	}

	{
		//start to build sharding readers.
		_, rel, txn, err := disttaeEngine.GetTable(ctx, readerTestDB, schema.Name)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, txn)

		relData, err := rel.Ranges(ctx, engine.DefaultRangesParam)
		require.NoError(t, err)

		require.NotNil(t, relData)
		// Range diagnostics must identify the partition that supplied the rows.
		require.Contains(t, relData.String(), fmt.Sprintf("tid= %d,", rel.GetTableID(ctx)))

		shardSvr := testutil.MockShardService()
		delegate, _ := disttae.MockTableDelegate(rel, shardSvr)
		num := 10
		rds, err := delegate.BuildShardingReaders(
			ctx,
			rel.GetProcess(),
			nil,
			relData,
			num,
			0,
			false,
			0,
		)
		require.NoError(t, err)

		checkShardReaders(t, p, schema, rds)
		err = txn.Commit(ctx)
		require.Nil(t, err)
	}

	shardingLRD := disttae.MockShardingLocalReader()
	shardingLRD.SetOrderBy(nil)
	require.Empty(t, shardingLRD.GetOrderBy())
	shardingLRD.SetFilterZM(nil)
}

func Test_SimpleReader(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	proc := testutil3.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	pkType := types.T_int32.ToType()
	bat1 := readutil.NewCNTombstoneBatch(
		&pkType,
		objectio.HiddenColumnSelection_None,
	)
	defer bat1.Clean(mp)
	obj := types.NewObjectid()
	blk0 := types.NewBlockidWithObjectID(&obj, 0)
	blk1 := types.NewBlockidWithObjectID(&obj, 1)
	idx := int32(0)
	for i := 0; i < 10; i++ {
		vector.AppendFixed[int32](
			bat1.Vecs[1],
			idx,
			false,
			mp,
		)
		idx++
		rowid := types.NewRowid(&blk0, uint32(i))
		vector.AppendFixed[types.Rowid](
			bat1.Vecs[0],
			rowid,
			false,
			mp,
		)
	}
	for i := 0; i < 10; i++ {
		vector.AppendFixed[int32](
			bat1.Vecs[1],
			idx,
			false,
			mp,
		)
		idx++
		rowid := types.NewRowid(&blk1, uint32(i))
		vector.AppendFixed[types.Rowid](
			bat1.Vecs[0],
			rowid,
			false,
			mp,
		)
	}
	bat1.SetRowCount(bat1.Vecs[0].Length())

	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	w := colexec.NewCNS3TombstoneWriter(
		proc.Mp(), fs, types.T_int32.ToType(), -1,
	)
	defer w.Close()

	err = w.Write(proc.Ctx, bat1)
	require.NoError(t, err)

	stats, err := w.Sync(proc.Ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(stats))
	require.Equal(t, uint32(20), stats[0].Rows())
	t.Logf("stats: %s", stats[0].String())

	ioutil.Start("")
	defer ioutil.Stop("")
	r := readutil.SimpleTombstoneObjectReader(
		context.Background(), fs, &stats[0], timestamp.Timestamp{},
		readutil.WithColumns(
			[]uint16{0, 1},
			[]types.Type{objectio.RowidType, pkType},
		),
	)
	defer closeReaderOnce(t, r.Close)()
	bat2 := readutil.NewCNTombstoneBatch(
		&pkType,
		objectio.HiddenColumnSelection_None,
	)
	defer bat2.Clean(mp)
	done, err := r.Read(context.Background(), bat1.Attrs, nil, mp, bat2)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, 20, bat2.RowCount())
	pks := vector.MustFixedColWithTypeCheck[int32](bat2.Vecs[1])
	require.Equal(t, []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, pks)
	rowids1 := vector.MustFixedColWithTypeCheck[types.Rowid](bat1.Vecs[0])
	rowids2 := vector.MustFixedColWithTypeCheck[types.Rowid](bat2.Vecs[0])
	for i := 0; i < bat1.RowCount(); i++ {
		require.Equal(t, rowids1[i], rowids2[i])
	}

	done, err = r.Read(context.Background(), bat1.Attrs, nil, mp, bat2)
	require.NoError(t, err)
	require.True(t, done)

	r = readutil.SimpleMultiObjectsReader(
		context.Background(), fs,
		[]objectio.ObjectStats{stats[0], stats[0]}, timestamp.Timestamp{},
		readutil.WithColumns(
			[]uint16{0, 1},
			[]types.Type{objectio.RowidType, pkType},
		),
	)
	defer closeReaderOnce(t, r.Close)()

	done, err = r.Read(context.Background(), bat1.Attrs, nil, mp, bat2)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, 20, bat2.RowCount())

	pks = vector.MustFixedColWithTypeCheck[int32](bat2.Vecs[1])
	require.Equal(t, []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, pks)
	rowids2 = vector.MustFixedColWithTypeCheck[types.Rowid](bat2.Vecs[0])
	for i := 0; i < bat1.RowCount(); i++ {
		require.Equal(t, rowids1[i], rowids2[i])
	}

	done, err = r.Read(context.Background(), bat1.Attrs, nil, mp, bat2)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, 20, bat2.RowCount())

	pks = vector.MustFixedColWithTypeCheck[int32](bat2.Vecs[1])
	require.Equal(t, []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, pks)
	rowids2 = vector.MustFixedColWithTypeCheck[types.Rowid](bat2.Vecs[0])
	for i := 0; i < bat1.RowCount(); i++ {
		require.Equal(t, rowids1[i], rowids2[i])
	}

	done, err = r.Read(context.Background(), bat1.Attrs, nil, mp, bat2)
	require.NoError(t, err)
	require.True(t, done)
}

func TestGetStats(t *testing.T) {
	const databaseName, tableName = "test_stats_database", "test_stats_table"
	p := newReaderTestPack(t)
	schema := catalog2.MockSchemaEnhanced(4, 3, 9)
	schema.Name = tableName
	_, _, err := p.D.CreateDatabaseAndTable(p.Ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	bat := catalog2.MockBatch(schema, 8192*2)
	defer bat.Close()
	withVisibilityRelation(t, p.Ctx, p.T, databaseName, tableName, func(rel handle.Relation) {
		require.NoError(t, rel.Append(p.Ctx, bat))
	})
	testutil2.CompactBlocks(t, catalog.System_Account, p.T.GetDB(), databaseName, schema, false)

	_, rel, txn, err := p.D.GetTable(p.Ctx, databaseName, tableName)
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, p.Ctx, txn)
	stats, err := rel.Stats(p.Ctx, true)
	require.NoError(t, err)
	require.Equal(t, 2, int(stats.GetBlockNumber()))
}

func TestHandleShardingReadPrimaryKeysMayBeModified(t *testing.T) {
	var (
		err          error
		accountId    = catalog.System_Account
		tableName    = "test_reader_table"
		databaseName = "test_reader_database"

		primaryKeyIdx int = 3

		taeEngine     *testutil.TestTxnStorage
		rpcAgent      *testutil.MockRPCAgent
		disttaeEngine *testutil.TestDisttaeEngine
		mp            *mpool.MPool
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	schema := catalog2.MockSchemaAll(4, primaryKeyIdx)
	schema.Name = tableName

	disttaeEngine, taeEngine, rpcAgent, mp = testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(mp)
	defer func() {
		disttaeEngine.Close(ctx)
		taeEngine.Close(true)
		rpcAgent.Close()
	}()

	ctx, cancel = context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, _, err = disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	// Get table and create process info
	_, rel, txn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, ctx, txn)

	pInfo, err := process.MockProcessInfoWithPro("", rel.GetProcess())
	require.NoError(t, err)

	// Create test timestamps
	fromTS := types.BuildTS(1, 1)
	toTS := types.BuildTS(2, 2)
	fromBytes, err := fromTS.Marshal()
	require.NoError(t, err)
	toBytes, err := toTS.Marshal()
	require.NoError(t, err)

	// Create a test vector and serialize it
	keyVector := vector.NewVec(schema.ColDefs[primaryKeyIdx].Type)
	defer keyVector.Free(mp)
	err = vector.AppendFixed[int64](keyVector, 1, false, mp)
	require.NoError(t, err)
	keyVectorBytes, err := keyVector.MarshalBinary()
	require.NoError(t, err)

	// Create test ReadParam
	param := shard.ReadParam{
		Process: pInfo,
		TxnTable: shard.TxnTable{
			DatabaseID:   rel.GetDBID(ctx),
			DatabaseName: databaseName,
			AccountID:    uint64(catalog.System_Account),
			TableName:    tableName,
		},
		PrimaryKeysMayBeModifiedParam: shard.PrimaryKeysMayBeModifiedParam{
			From:      fromBytes,
			To:        toBytes,
			KeyVector: keyVectorBytes,
		},
	}

	// Test HandleShardingReadPrimaryKeysMayBeModified
	res, err := disttae.HandleShardingReadPrimaryKeysMayBeModified(
		ctx,
		shard.TableShard{},
		disttaeEngine.Engine,
		param,
		timestamp.Timestamp{},
		morpc.NewBuffer(),
	)
	require.NoError(t, err)

	// Verify the result
	require.NotNil(t, res)
	require.NoError(t, txn.Commit(ctx))
}
