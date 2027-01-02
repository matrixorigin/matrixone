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
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	cmd_util "github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	testutil2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/test/testutil"
)

func TestGetErrorMsg(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId = catalog.System_Account
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	err := mock_mo_indexes(disttaeEngine, ctxWithTimeout)
	require.NoError(t, err)
	err = exec_sql(disttaeEngine, ctxWithTimeout, frontend.MoCatalogMoCdcWatermarkDDL)
	require.NoError(t, err)
	taskID := uuid.New().String()
	// Only the task identity participates in the late error write fence.
	require.NoError(t, exec_sql(disttaeEngine, ctxWithTimeout,
		"create table mo_catalog.mo_cdc_task (account_id bigint unsigned, task_id uuid, reserved2 text, primary key(account_id, task_id))"))
	require.NoError(t, exec_sql(disttaeEngine, ctxWithTimeout,
		fmt.Sprintf("insert into mo_catalog.mo_cdc_task values (%d, '%s', '')", accountId, taskID)))

	ie := &mockCDCIE{de: disttaeEngine}
	hasError, err := frontend.GetTableErrMsg(ctxWithTimeout, accountId, ie, taskID, &cdc.DbTableInfo{
		SourceDbName:  "test_db",
		SourceTblName: "test_table",
	})
	require.False(t, hasError)
	require.NoError(t, err)
	insert_sql := cdc.CDCSQLBuilder.InsertWatermarkSQL(uint64(accountId), taskID, "test_db", "test_table", "1000")
	err = exec_sql(disttaeEngine, ctxWithTimeout, insert_sql)
	require.NoError(t, err)

	ie = &mockCDCIE{de: disttaeEngine}
	hasError, err = frontend.GetTableErrMsg(ctxWithTimeout, accountId, ie, taskID, &cdc.DbTableInfo{
		SourceDbName:  "test_db",
		SourceTblName: "test_table",
	})
	require.False(t, hasError)
	require.NoError(t, err)

	values := fmt.Sprintf("(%d, '%s', '%s', '%s', '%s', '')", accountId, taskID, "test_db", "test_table", "error_msg")
	dropped := uuid.New().String()
	rows := "ROW" + values + fmt.Sprintf(",ROW(%d, '%s', 'test_db', 'test_table', 'late', ''),ROW(%d, '%s', 'test_db', 'test_table', 'other', '')",
		accountId, dropped, accountId+1, taskID)
	err = exec_sql(disttaeEngine, ctxWithTimeout, cdc.CDCSQLBuilder.UpsertLiveWatermarkErrorsSQL(rows))
	require.NoError(t, err)
	for _, key := range []struct {
		account uint32
		id      string
	}{{accountId, dropped}, {accountId + 1, taskID}} {
		res := ie.Query(ctxWithTimeout, cdc.CDCSQLBuilder.GetTaskWatermarksSQL(uint64(key.account), key.id), internalExecutor.SessionOverrideOptions{})
		require.NoError(t, res.Error())
		require.Zero(t, res.RowCount(), "stale error must not recreate a watermark")
	}

	hasError, err = frontend.GetTableErrMsg(ctxWithTimeout, accountId, ie, taskID, &cdc.DbTableInfo{
		SourceDbName:  "test_db",
		SourceTblName: "test_table",
	})
	require.True(t, hasError)
	require.NoError(t, err)

	ie.setError(moerr.NewInternalErrorNoCtx("debug"))

	hasError, err = frontend.GetTableErrMsg(ctxWithTimeout, accountId, ie, taskID, &cdc.DbTableInfo{
		SourceDbName:  "test_db",
		SourceTblName: "test_table",
	})
	require.False(t, hasError)
	require.Error(t, err)

	ie.setError(nil)
	ie.setStringError(moerr.NewInternalErrorNoCtx("debug"))

	hasError, err = frontend.GetTableErrMsg(ctxWithTimeout, accountId, ie, taskID, &cdc.DbTableInfo{
		SourceDbName:  "test_db",
		SourceTblName: "test_table",
	})
	require.False(t, hasError)
	require.Error(t, err)

	ie.setStringError(nil)

	values = fmt.Sprintf("(%d, '%s', '%s', '%s', '%s')", accountId, taskID, "test_db", "test_table", cdc.RetryableErrorPrefix+"debug")
	err = exec_sql(disttaeEngine, ctxWithTimeout, cdc.CDCSQLBuilder.OnDuplicateUpdateWatermarkErrMsgSQL(values))
	require.NoError(t, err)

	hasError, err = frontend.GetTableErrMsg(ctxWithTimeout, accountId, ie, taskID, &cdc.DbTableInfo{
		SourceDbName:  "test_db",
		SourceTblName: "test_table",
	})
	require.False(t, hasError)
	require.NoError(t, err)
}

type iscpFixture struct {
	t      *testing.T
	ctx    context.Context
	sqlCtx context.Context
	cn     *testutil.TestDisttaeEngine
	tn     *testutil.TestTxnStorage
}

func newISCPFixture(t *testing.T, opts testutil.TestOptions) *iscpFixture {
	t.Helper()
	catalog.SetupDefines("")
	// Engine lifetime is independent of the timeout on SQL work.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	sqlCtx, stop := context.WithTimeout(ctx, 5*time.Minute)
	t.Cleanup(stop)
	cn, tn, agent, engineMP := testutil.CreateEngines(ctx, opts, t)
	t.Cleanup(func() { mpool.DeleteMPool(engineMP) })
	t.Cleanup(func() {
		cn.Close(ctx)
		tn.Close(true)
		agent.Close()
	})
	require.NoError(t, mock_mo_indexes(cn, sqlCtx))
	require.NoError(t, mock_mo_foreign_keys(cn, sqlCtx))
	require.NoError(t, mock_mo_intra_system_change_propagation_log(cn, sqlCtx))
	return &iscpFixture{t: t, ctx: ctx, sqlCtx: sqlCtx, cn: cn, tn: tn}
}

func cnConsumerSpec() *iscp.JobSpec {
	return &iscp.JobSpec{
		ConsumerInfo: iscp.ConsumerInfo{ConsumerType: int8(iscp.ConsumerType_CNConsumer)},
	}
}

func sourceJob(name string) *iscp.JobID {
	return &iscp.JobID{JobName: name, DBName: "srcdb", TableName: "src_table"}
}

func (f *iscpFixture) registerSourceJob(name string) types.TS {
	f.t.Helper()
	txn, err := f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(f.t, err)
	defer rollbackActiveEngineTxn(f.t, f.ctx, txn)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob(name), false)
	require.NoError(f.t, err)
	require.True(f.t, ok)
	require.NoError(f.t, txn.Commit(f.sqlCtx))
	return types.TimestampToTS(txn.Txn().CommitTS)
}

func (f *iscpFixture) appendSource(bat *containers.Batch) types.TS {
	f.t.Helper()
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.NoError(f.t, err)
	defer rollbackActiveEngineTxn(f.t, f.sqlCtx, txn)
	require.NoError(f.t, rel.Write(f.sqlCtx, containers.ToCNBatch(bat)))
	require.NoError(f.t, txn.Commit(f.sqlCtx))
	return types.TimestampToTS(txn.Txn().CommitTS)
}

func stubISCPLease() *gostub.Stubs {
	return gostub.Stub(&iscp.CheckLeaseWithRetry,
		func(context.Context, string, engine.Engine, client.TxnClient) (bool, error) {
			return true, nil
		})
}

func iscpTestOptions(syncInterval, flushInterval time.Duration) *iscp.ISCPExecutorOption {
	return &iscp.ISCPExecutorOption{
		GCInterval:             time.Hour,
		GCTTL:                  time.Hour,
		SyncTaskInterval:       syncInterval,
		FlushWatermarkInterval: flushInterval,
		RetryTimes:             1,
	}
}

func (f *iscpFixture) newExecutor(opts *iscp.ISCPExecutorOption) *iscp.ISCPTaskExecutor {
	f.t.Helper()
	exec, err := newTestISCPTaskExecutor(f.sqlCtx, f.cn.Engine, f.cn.GetTxnClient(), "", opts, common.DebugAllocator)
	require.NoError(f.t, err)
	exec.SetRpcHandleFn(f.tn.GetRPCHandle().HandleGetChangedTableList)
	return exec
}

func (f *iscpFixture) waitForWatermark(exec *iscp.ISCPTaskExecutor, account uint32, table uint64, job string, target types.TS, timeout time.Duration) {
	f.t.Helper()
	waitForISCPWatermark(f.t, func() (types.TS, bool) {
		return exec.GetWatermark(account, table, job)
	}, target, iscpWaitBudget(f.sqlCtx, timeout), 10*time.Millisecond, account, table, job)
}

func (f *iscpFixture) waitForRemoval(exec *iscp.ISCPTaskExecutor, account uint32, table uint64, job string, timeout time.Duration) {
	f.t.Helper()
	waitForISCPWatermarkAbsent(f.t, func() (types.TS, bool) {
		return exec.GetWatermark(account, table, job)
	}, iscpWaitBudget(f.sqlCtx, timeout), 10*time.Millisecond, account, table, job)
}

func TestFlushErrorMsg(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	spec := iscp.JobSpec{}
	specStr, err := iscp.MarshalJobSpec(&spec)
	require.NoError(t, err)
	status := iscp.JobStatus{LSN: 1}
	statusStr, err := iscp.MarshalJobStatus(&status)
	require.NoError(t, err)
	sql := cdc.CDCSQLBuilder.ISCPLogInsertSQL(uint32(catalog.System_Account), 1, "test", 1, specStr, 2, types.TS{}, statusStr)
	err = exec_sql(f.cn, f.sqlCtx, sql)
	require.NoError(t, err)
	err = iscp.FlushJobStatusOnIterationState(
		f.ctx, "", f.cn.Engine, f.cn.GetTxnClient(), uint32(catalog.System_Account), 1,
		[]string{"test"}, []uint64{1}, []uint64{1},
		[]*iscp.JobStatus{{LSN: 1, ErrorCode: iscp.PermanentErrorThreshold, ErrorMsg: "test"}},
		types.TS{}, iscp.ISCPJobState_Error, []uint64{1},
	)
	require.NoError(t, err)
	txn, err := f.cn.GetTxnClient().New(f.sqlCtx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, f.sqlCtx, txn)
	require.NoError(t, f.cn.Engine.New(f.sqlCtx, txn))
	result, err := iscp.ExecWithResult(f.sqlCtx, "select job_state, watermark, job_status from mo_catalog.mo_iscp_log where table_id = 1 and job_name = 'test' and job_id = 1", "", txn)
	require.NoError(t, err)
	defer result.Close()
	rowsRead := 0
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		rowsRead += rows
		require.Equal(t, iscp.ISCPJobState_Error, vector.GetFixedAtNoTypeCheck[int8](cols[0], 0))
		require.Equal(t, (types.TS{}).ToString(), cols[1].GetStringAt(0))
		got, err := iscp.UnmarshalJobStatus([]byte(cols[2].GetStringAt(0)))
		require.NoError(t, err)
		require.Equal(t, uint64(1), got.LSN)
		require.Equal(t, iscp.PermanentErrorThreshold, got.ErrorCode)
		require.Equal(t, "test", got.ErrorMsg)
		return true
	})
	require.Equal(t, 1, rowsRead)
	require.NoError(t, txn.Commit(f.sqlCtx))
}

func TestChangesHandle1(t *testing.T) {
	checkChangesAfterDelete(t, 20, false)
}

func TestChangesHandle2(t *testing.T) {
	checkChangesAfterDelete(t, 10, true)
}

func checkChangesAfterDelete(t *testing.T, cols int, compact bool) {
	t.Helper()
	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test1"
		databaseName = "db1"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	startTS := taeHandler.GetDB().TxnMgr.Now()
	schema := catalog2.MockSchemaAll(cols, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 10)
	defer bat.Close()
	mp := common.DebugAllocator

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)
	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bat))
	require.Nil(t, txn.Commit(ctx))

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	obj := testutil2.GetOneBlockMeta(rel)
	err = rel.RangeDelete(obj.AsCommonID(), 0, 0, handle.DT_Normal)
	require.Nil(t, err)
	require.Nil(t, txn.Commit(ctx))

	if compact {
		testutil2.CompactBlocks(t, accountId, taeHandler.GetDB(), databaseName, schema, true)
	}

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	_, readRel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { assert.NoError(t, readTxn.Rollback(ctx)) }()
	reader := changeReader{t: t, ctx: ctx, rel: readRel, mp: mp, source: bat}
	reader.requireTotal(types.TS{}, taeHandler.GetDB().TxnMgr.Now(), changeRows{inserts: 9})
	require.Equal(t, []changeRows{{inserts: 9}}, reader.read(startTS, taeHandler.GetDB().TxnMgr.Now()))
}

type changeRows struct {
	inserts, deletes int
}

type changeReader struct {
	t      *testing.T
	ctx    context.Context
	rel    engine.Relation
	mp     *mpool.MPool
	source *containers.Batch
	pk     types.T
}

func (r changeReader) read(from, to types.TS) []changeRows {
	t := r.t
	t.Helper()
	h, err := r.rel.CollectChanges(r.ctx, from, to, true, r.mp)
	require.NoError(t, err)
	defer func() { assert.NoError(t, h.Close()) }()

	var batches []changeRows
	for {
		rows, ok := r.next(h, from.IsEmpty())
		if !ok {
			return batches
		}
		batches = append(batches, rows)
	}
}

func (r changeReader) next(h engine.ChangesHandle, snapshot bool) (changeRows, bool) {
	t := r.t
	t.Helper()
	data, tombstone, hint, err := h.Next(r.ctx, r.mp)
	if data != nil {
		defer data.Clean(r.mp)
	}
	if tombstone != nil {
		defer tombstone.Clean(r.mp)
	}
	// Next can fail with two nil batches. Check the error before EOF.
	require.NoError(t, err)
	if !snapshot {
		require.Equal(t, engine.ChangesHandle_Tail_done, hint)
	}
	if data == nil && tombstone == nil {
		return changeRows{}, false
	}
	if snapshot {
		require.Equal(t, engine.ChangesHandle_Snapshot, hint)
		require.Nil(t, tombstone)
	}
	var rows changeRows
	if data != nil {
		checkInsertBatch(r.source, data, t)
		rows.inserts = data.RowCount()
		require.Positive(t, rows.inserts)
	}
	if tombstone != nil {
		require.Len(t, tombstone.Vecs, 2)
		if r.pk != types.T_any {
			require.Equal(t, r.pk, tombstone.Vecs[0].GetType().Oid)
		}
		require.Equal(t, types.T_TS, tombstone.Vecs[1].GetType().Oid)
		rows.deletes = tombstone.RowCount()
		require.Positive(t, rows.deletes)
		require.Equal(t, rows.deletes, tombstone.Vecs[0].Length())
		require.Equal(t, rows.deletes, tombstone.Vecs[1].Length())
	}
	return rows, true
}

func (r changeReader) requireTotal(from, to types.TS, want changeRows) {
	r.t.Helper()
	var total changeRows
	for _, rows := range r.read(from, to) {
		total.inserts += rows.inserts
		total.deletes += rows.deletes
	}
	require.Equal(r.t, want, total)
}

func checkInsertBatch(userBatch *containers.Batch, bat *batch.Batch, t *testing.T) {
	t.Helper()
	length := bat.RowCount()
	require.GreaterOrEqual(t, len(bat.Vecs), len(userBatch.Vecs)+1)
	for i, vec := range userBatch.Vecs {
		assert.Equal(t, vec.GetType().Oid, bat.Vecs[i].GetType().Oid)
		assert.Equal(t, length, bat.Vecs[i].Length())
	}
	commitPos := -1
	for pos, attr := range bat.Attrs {
		if attr == objectio.DefaultCommitTS_Attr {
			commitPos = pos
			break
		}
	}
	if commitPos == -1 {
		for pos := len(bat.Vecs) - 1; pos >= len(userBatch.Vecs); pos-- {
			if bat.Vecs[pos].GetType().Oid == types.T_TS {
				commitPos = pos
				break
			}
		}
	}
	require.NotEqual(t, -1, commitPos)
	require.Less(t, commitPos, len(bat.Vecs))
	commitTS := bat.Vecs[commitPos]
	require.Equal(t, types.T_TS, commitTS.GetType().Oid)
	require.Equal(t, length, commitTS.Length())
	for _, ts := range vector.MustFixedColWithTypeCheck[types.TS](commitTS) {
		if ts.IsEmpty() {
			t.Fatal("missing insert commit timestamp")
		}
	}
}

func changesHandleTestRowCount() int {
	if testing.Short() {
		// Four blocks still cover compaction plus snapshot/tail iteration while
		// keeping the race-enabled PR test bounded.
		return objectio.BlockMaxRows * 4
	}
	return objectio.BlockMaxRows * 20
}

func TestChangesHandle3(t *testing.T) {
	// Read a snapshot before requesting the corresponding change history.
	checkCompactedChanges(t, config.WithLongScanAndCKPOpts(nil), true)
}

func checkCompactedChanges(t *testing.T, opts *options.Options, readSnapshot bool) {
	t.Helper()
	catalog.SetupDefines("")
	const databaseName, tableName = "db1", "test1"
	p := newVisibilityTestPack(t, testutil.TestOptions{TaeEngineOptions: opts})
	ctx, db := p.Ctx, p.T.GetDB()
	start := db.TxnMgr.Now()
	schema := catalog2.MockSchemaAll(23, 9)
	schema.Name = tableName
	rowCount := changesHandleTestRowCount()
	bat := catalog2.MockBatch(schema, rowCount)
	defer bat.Close()

	_, _, err := p.D.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)
	withVisibilityRelation(t, p.Ctx, p.T, databaseName, tableName, func(rel handle.Relation) {
		require.NoError(t, rel.Append(ctx, bat))
	})

	var id *common.ID
	deletedRows := 0
	withVisibilityRelation(t, p.Ctx, p.T, databaseName, tableName, func(rel handle.Relation) {
		id = rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
		iter := rel.MakeObjectIt(false)
		defer iter.Close()
		for iter.Next() {
			require.NoError(t, rel.RangeDelete(iter.GetObject().Fingerprint(), 0, 0, handle.DT_Normal))
			deletedRows++
		}
		require.Positive(t, deletedRows)
	})

	testutil2.CompactBlocks(t, catalog.System_Account, db, databaseName, schema, false)
	require.NoError(t, p.D.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false))
	_, readRel, readTxn, err := p.D.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, ctx, readTxn)
	reader := changeReader{
		t: t, ctx: ctx, rel: readRel, mp: common.DebugAllocator,
		source: bat, pk: schema.GetPrimaryKey().Type.Oid,
	}
	if readSnapshot {
		reader.requireTotal(types.TS{}, db.TxnMgr.Now(), changeRows{inserts: rowCount - deletedRows})
	}
	reader.requireTotal(start, db.TxnMgr.Now(), changeRows{inserts: rowCount, deletes: deletedRows})
}

func TestChangesHandleForCNWrite(t *testing.T) {
	var (
		err          error
		txn          client.TxnOperator
		mp           *mpool.MPool
		accountId    = catalog.System_Account
		tableName    = "test_reader_table"
		databaseName = "test_reader_database"

		primaryKeyIdx int = 3

		relation engine.Relation
		_        engine.Database

		taeEngine     *testutil.TestTxnStorage
		rpcAgent      *testutil.MockRPCAgent
		disttaeEngine *testutil.TestDisttaeEngine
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
	startTS := taeEngine.GetDB().TxnMgr.Now()

	ctx, cancel = context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, _, err = disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	blockCnt := 10
	rowsCount := objectio.BlockMaxRows * blockCnt
	bat := catalog2.MockBatch(schema, rowsCount)
	defer bat.Close()
	bats := bat.Split(blockCnt)

	// write table
	{
		_, relation, txn, err = disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)

		for idx := 0; idx < blockCnt; idx++ {
			require.NoError(t, relation.Write(ctx, containers.ToCNBatch(bats[idx])))
		}

		require.NoError(t, txn.Commit(ctx))
	}
	dnTxn, dnRel := testutil2.GetRelation(t, accountId, taeEngine.GetDB(), databaseName, tableName)
	id := dnRel.GetMeta().(*catalog2.TableEntry).AsCommonID()

	assert.NoError(t, dnTxn.Commit(ctx))
	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	_, readRel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { assert.NoError(t, readTxn.Rollback(ctx)) }()
	reader := changeReader{t: t, ctx: ctx, rel: readRel, mp: mp, source: bat}
	reader.requireTotal(types.TS{}, taeEngine.GetDB().TxnMgr.Now(), changeRows{inserts: bat.Length()})
	tail := reader.read(startTS, taeEngine.GetDB().TxnMgr.Now())
	require.Len(t, tail, 5)
	for _, rows := range tail {
		require.Equal(t, changeRows{inserts: 16384}, rows)
	}
}

func TestChangesHandle4(t *testing.T) {
	var (
		err          error
		txn          client.TxnOperator
		mp           *mpool.MPool
		accountId    = catalog.System_Account
		tableName    = "test_reader_table"
		databaseName = "test_reader_database"

		primaryKeyIdx int = 3

		relation engine.Relation
		_        engine.Database

		taeEngine     *testutil.TestTxnStorage
		rpcAgent      *testutil.MockRPCAgent
		disttaeEngine *testutil.TestDisttaeEngine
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
	startTS := taeEngine.GetDB().TxnMgr.Now()

	ctx, cancel = context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, _, err = disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	blockCnt := 10
	batchCount := blockCnt * 2
	rowsCount := objectio.BlockMaxRows * blockCnt
	bat := catalog2.MockBatch(schema, rowsCount)
	defer bat.Close()
	bats := bat.Split(batchCount)

	dntxn, dnrel := testutil2.GetRelation(t, accountId, taeEngine.GetDB(), databaseName, tableName)
	assert.NoError(t, dnrel.Append(ctx, bats[0]))
	assert.NoError(t, dntxn.Commit(ctx))

	testutil2.CompactBlocks(t, accountId, taeEngine.GetDB(), databaseName, schema, true)

	dntxn, dnrel = testutil2.GetRelation(t, accountId, taeEngine.GetDB(), databaseName, tableName)
	assert.NoError(t, dnrel.Append(ctx, bats[1]))
	assert.NoError(t, dntxn.Commit(ctx))
	// write table
	{
		_, relation, txn, err = disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)

		for idx := 3; idx < batchCount; idx++ {
			require.NoError(t, relation.Write(ctx, containers.ToCNBatch(bats[idx])))
		}

		require.NoError(t, txn.Commit(ctx))
	}
	dnTxn, dnRel := testutil2.GetRelation(t, accountId, taeEngine.GetDB(), databaseName, tableName)
	id := dnRel.GetMeta().(*catalog2.TableEntry).AsCommonID()

	assert.NoError(t, dnTxn.Commit(ctx))
	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	dntxn, dnrel = testutil2.GetRelation(t, accountId, taeEngine.GetDB(), databaseName, tableName)
	assert.NoError(t, dnrel.Append(ctx, bats[2]))
	assert.NoError(t, dntxn.Commit(ctx))

	_, readRel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { assert.NoError(t, readTxn.Rollback(ctx)) }()
	reader := changeReader{t: t, ctx: ctx, rel: readRel, mp: mp, source: bat}
	reader.requireTotal(startTS, taeEngine.GetDB().TxnMgr.Now(), changeRows{inserts: rowsCount})
}

func TestChangesHandle5(t *testing.T) {
	checkChangesDuringFlush(t, false)
}

func TestChangesHandle6(t *testing.T) {
	checkChangesDuringFlush(t, true)
}

func checkChangesDuringFlush(t *testing.T, compact bool) {
	t.Helper()
	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test1"
		databaseName = "db1"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	opts := config.WithLongScanAndCKPOpts(nil)
	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{TaeEngineOptions: opts}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	startTS := taeHandler.GetDB().TxnMgr.Now()
	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 10)
	defer bat.Close()

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)
	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.Nil(t, rel.Append(ctx, bat))
	require.Nil(t, txn.Commit(ctx))

	flushTxn, flushRel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	obj := testutil2.GetOneBlockMeta(flushRel)
	{
		txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
		obj := testutil2.GetOneBlockMeta(rel)
		err = rel.RangeDelete(obj.AsCommonID(), 0, 0, handle.DT_Normal)
		require.Nil(t, err)
		require.Nil(t, txn.Commit(ctx))
	}
	task, err := jobs.NewFlushTableTailTask(nil, flushTxn, []*catalog2.ObjectEntry{obj}, nil, taeHandler.GetDB().Runtime)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	assert.NoError(t, flushTxn.Commit(context.Background()))

	if compact {
		testutil2.CompactBlocks(t, accountId, taeHandler.GetDB(), databaseName, schema, true)
	}

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	_, readRel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { assert.NoError(t, readTxn.Rollback(ctx)) }()
	reader := changeReader{t: t, ctx: ctx, rel: readRel, mp: mp, source: bat}
	reader.requireTotal(types.TS{}, taeHandler.GetDB().TxnMgr.Now(), changeRows{inserts: 9})
	require.Equal(t, []changeRows{{inserts: 9}}, reader.read(startTS, taeHandler.GetDB().TxnMgr.Now()))
}

func TestChangesHandleStaleFiles1(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test1"
		databaseName = "db1"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	opts := config.WithLongScanAndCKPOpts(nil)
	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{TaeEngineOptions: opts}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	startTS := taeHandler.GetDB().TxnMgr.Now()
	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 10)

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)
	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.Nil(t, rel.Append(ctx, bat))
	require.Nil(t, txn.Commit(ctx))

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, schema.Name)
	obj := testutil2.GetOneBlockMeta(rel)
	txn.Commit(ctx)
	assert.NoError(t, err)

	testutil2.CompactBlocks(t, accountId, taeHandler.GetDB(), databaseName, schema, true)

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	fs := taeHandler.GetDB().Runtime.Fs
	deleteFileName := obj.ObjectStats.ObjectName().String()
	err = fs.Delete(ctx, []string{string(deleteFileName)}...)
	assert.NoError(t, err)
	gcTS := taeHandler.GetDB().TxnMgr.Now()
	gcTSFileName := ioutil.EncodeCompactCKPMetadataFullName(
		types.TS{}, gcTS,
	)
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, gcTSFileName, fs)
	assert.NoError(t, err)
	_, err = writer.Write(containers.ToCNBatch(bat))
	assert.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	assert.NoError(t, err)

	{
		_, rel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, readTxn)

		h, err := rel.CollectChanges(ctx, startTS, taeHandler.GetDB().TxnMgr.Now(), true, mp)
		if h != nil {
			defer func() { assert.NoError(t, h.Close()) }()
		}
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrStaleRead))

	}
}

func TestChangesHandleStaleFiles2(t *testing.T) {
	var (
		err          error
		txn          client.TxnOperator
		mp           *mpool.MPool
		accountId    = catalog.System_Account
		tableName    = "test_reader_table"
		databaseName = "test_reader_database"

		primaryKeyIdx int = 3

		relation engine.Relation
		_        engine.Database

		taeEngine     *testutil.TestTxnStorage
		rpcAgent      *testutil.MockRPCAgent
		disttaeEngine *testutil.TestDisttaeEngine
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
	startTS := taeEngine.GetDB().TxnMgr.Now()

	ctx, cancel = context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, _, err = disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	// Two full blocks retain the CN multi-block and stale-file paths without
	// writing ten blocks for a test whose error is independent of that count.
	blockCnt := 2
	rowsCount := objectio.BlockMaxRows * blockCnt
	bat := catalog2.MockBatch(schema, rowsCount)
	defer bat.Close()
	bats := bat.Split(blockCnt)

	// write table
	{
		_, relation, txn, err = disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)

		for idx := 0; idx < blockCnt; idx++ {
			require.NoError(t, relation.Write(ctx, containers.ToCNBatch(bats[idx])))
		}

		require.NoError(t, txn.Commit(ctx))
	}
	dnTxn, dnRel := testutil2.GetRelation(t, accountId, taeEngine.GetDB(), databaseName, tableName)
	id := dnRel.GetMeta().(*catalog2.TableEntry).AsCommonID()

	assert.NoError(t, dnTxn.Commit(ctx))
	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	// check partition state, before flush
	{

		_, rel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, readTxn)
		changes, err := rel.CollectChanges(ctx, startTS, taeEngine.GetDB().TxnMgr.Now(), true, mp)
		require.NoError(t, err)
		defer func() { assert.NoError(t, changes.Close()) }()
		{
			var objs []*catalog2.ObjectEntry
			withVisibilityRelation(t, ctx, taeEngine, databaseName, tableName, func(dnRel handle.Relation) {
				iter := dnRel.MakeObjectItOnSnap(false)
				defer iter.Close()
				for iter.Next() {
					obj := iter.GetObject().GetMeta().(*catalog2.ObjectEntry)
					if obj.ObjectStats.GetCNCreated() {
						objs = append(objs, obj)
					}
				}
			})
			require.Len(t, objs, 1, "the committed batch must be one CN-created object")
			require.EqualValues(t, rowsCount, objs[0].ObjectStats.Rows())
			require.EqualValues(t, 2, objs[0].ObjectStats.BlkCnt(), "the CN object must have two blocks")
			fs := taeEngine.GetDB().Runtime.Fs
			for _, obj := range objs {
				deleteFileName := obj.ObjectStats.ObjectName().String()
				err = fs.Delete(ctx, deleteFileName)
				assert.NoError(t, err)
			}
			gcTS := taeEngine.GetDB().TxnMgr.Now()
			gcTSFileName := ioutil.EncodeCompactCKPMetadataFullName(
				types.TS{}, gcTS,
			)
			writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, gcTSFileName, fs)
			assert.NoError(t, err)
			_, err = writer.Write(containers.ToCNBatch(bat))
			assert.NoError(t, err)
			_, err = writer.WriteEnd(ctx)
			assert.NoError(t, err)
		}
		data, tombstone, _, err := changes.Next(ctx, mp)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
		assert.Nil(t, tombstone)
		assert.Nil(t, data)
	}
}

func TestChangesHandleStaleFiles5(t *testing.T) {
	// Read the tail directly. Keep the background flusher from racing the
	// explicit compaction on the same appendable objects during a long run.
	opts := &options.Options{CheckpointCfg: &options.CheckpointCfg{ScanInterval: time.Hour}}
	checkCompactedChanges(t, opts, false)
}

func TestChangeHandleFilterBatch1(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test1"
		databaseName = "db1"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	startTS := taeHandler.GetDB().TxnMgr.Now()
	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 1)
	defer bat.Close()

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	assert.NoError(t, txn.Commit(ctx))

	appendFn := func() {
		txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
		require.Nil(t, rel.Append(ctx, bat))
		require.Nil(t, txn.Commit(ctx))
	}

	deleteFn := func() {
		txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
		pkVal := bat.Vecs[0].Get(0)
		filter := handle.NewEQFilter(pkVal)
		err = rel.DeleteByFilter(ctx, filter)
		require.Nil(t, err)
		require.Nil(t, txn.Commit(ctx))
	}

	appendFn()
	deleteFn()
	ts1 := taeHandler.GetDB().TxnMgr.Now()

	appendFn()
	ts2 := taeHandler.GetDB().TxnMgr.Now()
	deleteFn()
	appendFn()
	ts3 := taeHandler.GetDB().TxnMgr.Now()
	deleteFn()
	ts4 := taeHandler.GetDB().TxnMgr.Now()

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	_, readRel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { assert.NoError(t, readTxn.Rollback(ctx)) }()
	reader := changeReader{t: t, ctx: ctx, rel: readRel, mp: mp, source: bat}
	require.Empty(t, reader.read(startTS, ts1))
	require.Equal(t, []changeRows{{inserts: 1}}, reader.read(startTS, ts3))
	require.Equal(t, []changeRows{{inserts: 1}}, reader.read(ts2, ts3))
	require.Equal(t, []changeRows{{deletes: 1}}, reader.read(ts2, ts4))
}

func TestChangeHandleFilterBatch2(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test1"
		databaseName = "db1"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	startTS := taeHandler.GetDB().TxnMgr.Now()
	schema := catalog2.MockSchemaAll(20, -1)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 1)
	defer bat.Close()

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	assert.NoError(t, txn.Commit(ctx))

	appendFn := func() {
		txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
		require.Nil(t, rel.Append(ctx, bat))
		require.Nil(t, txn.Commit(ctx))
	}

	deleteFn := func() {
		withVisibilityRelation(t, ctx, taeHandler, databaseName, tableName, func(rel handle.Relation) {
			schema := rel.GetMeta().(*catalog2.TableEntry).GetLastestSchemaLocked(false)
			pkIdx := schema.GetPrimaryKey().Idx
			rowIDIdx := schema.GetColIdx(catalog2.PhyAddrColumnName)
			it := rel.MakeObjectIt(false)
			defer it.Close()
			for it.Next() {
				blk := it.GetObject()
				defer blk.Close()
				blkCnt := uint16(blk.BlkCnt())
				for i := uint16(0); i < blkCnt; i++ {
					var view *containers.Batch
					err := blk.HybridScan(ctx, &view, i, []int{rowIDIdx, pkIdx}, common.DefaultAllocator)
					require.NoError(t, err)
					defer view.Close()
					view.Compact()
					err = rel.DeleteByPhyAddrKeys(view.Vecs[0], view.Vecs[1], handle.DT_Normal)
					require.NoError(t, err)
				}
			}
		})
	}

	appendFn()
	deleteFn()
	appendFn()
	deleteFn()
	appendFn()
	deleteFn()
	end := taeHandler.GetDB().TxnMgr.Now()

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	_, readRel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { assert.NoError(t, readTxn.Rollback(ctx)) }()
	reader := changeReader{t: t, ctx: ctx, rel: readRel, mp: mp, source: bat}
	// Each inserted row is deleted in the same range. Net changes cancel
	// out, while a history reader must observe all six operations.
	require.Empty(t, reader.read(startTS, end))
	reader.ctx = engine.WithCollectChangesPreserveAllVersions(ctx)
	reader.requireTotal(startTS, end, changeRows{inserts: 3, deletes: 3})
}

func TestChangesHandle7(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test1"
		databaseName = "db1"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	startTS := taeHandler.GetDB().TxnMgr.Now()
	schema := catalog2.MockSchemaAll(20, -1)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 8192)
	t.Cleanup(bat.Close)

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)
	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bat))
	require.Nil(t, rel.Append(ctx, bat))
	require.Nil(t, txn.Commit(ctx))

	testutil2.CompactBlocks(t, accountId, taeHandler.GetDB(), databaseName, schema, true)

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.Nil(t, txn.Commit(ctx))

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	_, readRel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { assert.NoError(t, readTxn.Rollback(ctx)) }()
	reader := changeReader{t: t, ctx: ctx, rel: readRel, mp: mp, source: bat}
	reader.requireTotal(startTS, taeHandler.GetDB().TxnMgr.Now(), changeRows{inserts: 8192 * 2})
}

func TestPartitionChangesHandle(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test1"
		databaseName = "db1"
	)

	engineCtx := defines.AttachAccountId(t.Context(), accountId)
	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(engineCtx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(engineCtx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()
	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 2)
	defer bat.Close()
	bats := bat.Split(2)

	ssStub := gostub.Stub(
		&disttae.RequestSnapshotRead,
		disttae.GetSnapshotReadFnWithHandler(
			taeHandler.GetRPCHandle().HandleSnapshotRead,
		),
	)
	defer ssStub.Reset()

	ctx, cancel := context.WithTimeout(engineCtx, 5*time.Minute)
	defer cancel()
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)
	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.NoError(t, rel.Append(ctx, bats[0]))
	require.NoError(t, txn.Commit(ctx))
	t1 := txn.GetCommitTS()

	// The first checkpoint flushes the appendable object. The second covers
	// its deletion. Keep the second insert beyond that GC cutoff.
	db := taeHandler.GetDB()
	require.NoError(t, db.ForceCheckpoint(ctx, db.TxnMgr.Now()))
	cutoff := db.TxnMgr.Now()
	require.NoError(t, db.ForceCheckpoint(ctx, cutoff))

	txn, rel = testutil2.GetRelation(t, accountId, db, databaseName, tableName)
	require.NoError(t, rel.Append(ctx, bats[1]))
	require.NoError(t, txn.Commit(ctx))
	t2 := txn.GetCommitTS()

	require.NoError(t, disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false))
	disttaeEngine.Engine.ForceGC(ctx, cutoff)
	_, table, read, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
	require.NoError(t, err)
	defer func() { require.NoError(t, read.Rollback(ctx)) }()
	start, err := disttae.GetPartitionStateStart(ctx, table)
	require.NoError(t, err)
	require.True(t, start.GT(&t1), "the first insert must require checkpoint replay")
	require.True(t, start.LE(&t2), "the second insert must remain in the partition")

	mp := common.DebugAllocator
	handle, err := table.CollectChanges(ctx, t1.Prev(), t2.Next(), true, mp)
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	var commits []types.TS
	for {
		data, tombstone, hint, err := handle.Next(ctx, mp)
		require.NoError(t, err)
		if tombstone != nil {
			tombstone.Clean(mp)
			t.Error("unexpected tombstone for insert-only changes")
		}
		if data == nil {
			break
		}
		assert.Equal(t, engine.ChangesHandle_Tail_done, hint)
		ts := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[len(data.Vecs)-1])
		assert.Len(t, ts, data.Vecs[0].Length())
		commits = append(commits, ts...)
		data.Clean(mp)
	}
	require.Equal(t, []types.TS{t1, t2}, commits)
}

func TestGetObjectsFromCheckpointEntriesDedup(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			catalog.SetupDefines("")
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			fs, err := fileservice.NewMemoryFS(
				"checkpoint-entry-dedup", fileservice.DisabledCacheConfig, nil,
			)
			require.NoError(t, err)

			ctx := context.Background()
			start := types.BuildTS(1, 0)
			end := types.BuildTS(2, 0)

			dataAppendable := newObjectEntryForCheckpointTest(t, 1, true, false, types.BuildTS(3, 0), types.TS{})
			dataCN := newObjectEntryForCheckpointTest(t, 2, false, true, types.BuildTS(4, 0), types.TS{})
			tombstoneAppendable := newObjectEntryForCheckpointTest(t, 3, true, false, types.BuildTS(5, 0), types.BuildTS(6, 0))
			tombstoneCN := newObjectEntryForCheckpointTest(t, 4, false, true, types.BuildTS(7, 0), types.BuildTS(8, 0))

			fakeReaders := []*checkpointReaderStub{
				{
					objects: []checkpointObject{
						{entry: dataAppendable, isTombstone: false},
						{entry: dataCN, isTombstone: false},
						{entry: tombstoneAppendable, isTombstone: true},
						{entry: tombstoneCN, isTombstone: true},
					},
				},
				{
					objects: []checkpointObject{
						{entry: dataAppendable, isTombstone: false},
						{entry: tombstoneAppendable, isTombstone: true},
					},
				},
			}

			readerIdx := 0
			restore := logtailreplay.SetCheckpointReaderFactoryForTest(func(uint32, objectio.Location, uint64, *mpool.MPool, fileservice.FileService) logtailreplay.CheckpointEntryReader {
				r := fakeReaders[readerIdx]
				readerIdx++
				return r
			})
			defer restore()

			entry1 := checkpoint.NewCheckpointEntry("", start, end, checkpoint.ET_Global)
			entry2 := checkpoint.NewCheckpointEntry("", start, end, checkpoint.ET_Global)

			dataAobjs, dataCNObjs, tombstoneAobjs, tombstoneCNObjs, err := logtailreplay.TestGetObjectsFromCheckpointEntries(ctx, 1, "", start, end, []*checkpoint.CheckpointEntry{entry1, entry2}, mp, fs)
			require.NoError(t, err)

			require.Len(t, dataAobjs, 1)
			require.Equal(t, dataAppendable.ObjectShortName().ShortString(), dataAobjs[0].ObjectShortName().ShortString())

			require.Len(t, dataCNObjs, 1)
			require.Equal(t, dataCN.ObjectShortName().ShortString(), dataCNObjs[0].ObjectShortName().ShortString())

			require.Len(t, tombstoneAobjs, 1)
			require.Equal(t, tombstoneAppendable.ObjectShortName().ShortString(), tombstoneAobjs[0].ObjectShortName().ShortString())

			require.Len(t, tombstoneCNObjs, 1)
			require.Equal(t, tombstoneCN.ObjectShortName().ShortString(), tombstoneCNObjs[0].ObjectShortName().ShortString())
		},
	)
}

func TestGetObjectsFromCheckpointRange(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			catalog.SetupDefines("")
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			fs, err := fileservice.NewMemoryFS(
				"checkpoint-range", fileservice.DisabledCacheConfig, nil,
			)
			require.NoError(t, err)

			ctx := context.Background()
			start := types.BuildTS(10, 0)
			end := types.BuildTS(20, 0)

			appendableOverlap := newObjectEntryForCheckpointTest(t, 1, true, false, types.BuildTS(5, 0), types.BuildTS(25, 0))
			appendableStillVisible := newObjectEntryForCheckpointTest(t, 2, true, false, types.BuildTS(6, 0), types.TS{})
			appendableDeletedBeforeRange := newObjectEntryForCheckpointTest(t, 3, true, false, types.BuildTS(4, 0), types.BuildTS(9, 0))
			appendableCreatedAfterRange := newObjectEntryForCheckpointTest(t, 4, true, false, types.BuildTS(21, 0), types.TS{})
			cnInRange := newObjectEntryForCheckpointTest(t, 5, false, true, types.BuildTS(12, 0), types.TS{})
			cnBeforeRange := newObjectEntryForCheckpointTest(t, 6, false, true, types.BuildTS(8, 0), types.TS{})
			mergedTNObject := newObjectEntryForCheckpointTest(t, 7, false, false, types.BuildTS(13, 0), types.TS{})
			mergedTNTombstone := newObjectEntryForCheckpointTest(t, 8, false, false, types.BuildTS(14, 0), types.TS{})

			fakeReaders := []*checkpointReaderStub{
				{
					objects: []checkpointObject{
						{entry: appendableOverlap, isTombstone: false},
						{entry: appendableStillVisible, isTombstone: false},
						{entry: appendableDeletedBeforeRange, isTombstone: false},
						{entry: appendableCreatedAfterRange, isTombstone: false},
						{entry: cnInRange, isTombstone: false},
						{entry: cnBeforeRange, isTombstone: false},
						{entry: mergedTNObject, isTombstone: false},
						{entry: appendableOverlap, isTombstone: true},
						{entry: cnInRange, isTombstone: true},
						{entry: mergedTNTombstone, isTombstone: true},
					},
				},
			}

			readerIdx := 0
			restore := logtailreplay.SetCheckpointReaderFactoryForTest(func(uint32, objectio.Location, uint64, *mpool.MPool, fileservice.FileService) logtailreplay.CheckpointEntryReader {
				r := fakeReaders[readerIdx]
				readerIdx++
				return r
			})
			defer restore()

			entry := checkpoint.NewCheckpointEntry("", start, end, checkpoint.ET_Global)

			dataAobjs, dataCNObjs, tombstoneAobjs, tombstoneCNObjs, err := logtailreplay.TestGetObjectsFromCheckpointRange(ctx, 1, "", start, end, []*checkpoint.CheckpointEntry{entry}, mp, fs)
			require.NoError(t, err)

			require.Len(t, dataCNObjs, 1)
			require.Equal(t, cnInRange.ObjectShortName().ShortString(), dataCNObjs[0].ObjectShortName().ShortString())

			require.Len(t, dataAobjs, 3)
			require.Equal(t, appendableOverlap.ObjectShortName().ShortString(), dataAobjs[0].ObjectShortName().ShortString())
			require.Equal(t, appendableStillVisible.ObjectShortName().ShortString(), dataAobjs[1].ObjectShortName().ShortString())
			require.Equal(t, mergedTNObject.ObjectShortName().ShortString(), dataAobjs[2].ObjectShortName().ShortString())

			require.Len(t, tombstoneAobjs, 2)
			require.Equal(t, appendableOverlap.ObjectShortName().ShortString(), tombstoneAobjs[0].ObjectShortName().ShortString())
			require.Equal(t, mergedTNTombstone.ObjectShortName().ShortString(), tombstoneAobjs[1].ObjectShortName().ShortString())

			require.Len(t, tombstoneCNObjs, 1)
			require.Equal(t, cnInRange.ObjectShortName().ShortString(), tombstoneCNObjs[0].ObjectShortName().ShortString())
		},
	)
}

func TestCheckpointObjectReuseAcrossRanges(t *testing.T) {
	ioutil.RunPipelineTest(func() {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		fs, err := fileservice.NewMemoryFS("checkpoint-object-reuse", fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)

		start := types.BuildTS(10, 0)
		fork := types.BuildTS(20, 0)
		end := types.BuildTS(30, 0)
		beforeFork := newObjectEntryForCheckpointTest(t, 1, false, true, types.BuildTS(12, 0), types.TS{})
		afterFork := newObjectEntryForCheckpointTest(t, 2, false, true, types.BuildTS(24, 0), types.TS{})
		zone := index.NewZM(types.T_int64, 0)
		index.UpdateZMAny(zone, int64(42))
		require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&afterFork.ObjectStats, zone))
		deletion := newObjectEntryForCheckpointTest(t, 3, false, true, types.BuildTS(25, 0), types.TS{})
		otherTable := newObjectEntryForCheckpointTest(t, 4, false, true, types.BuildTS(26, 0), types.TS{})

		failure := moerr.NewInternalErrorNoCtx("checkpoint metadata read unavailable")
		var failRead bool
		restore := logtailreplay.SetCheckpointReaderFactoryForTest(func(_ uint32, _ objectio.Location, tableID uint64, _ *mpool.MPool, _ fileservice.FileService) logtailreplay.CheckpointEntryReader {
			if tableID == 2 {
				return &checkpointReaderStub{objects: []checkpointObject{{entry: otherTable}}}
			}
			if failRead {
				return &checkpointReaderStub{err: failure}
			}
			return &checkpointReaderStub{objects: []checkpointObject{
				{entry: beforeFork},
				{entry: afterFork},
				{entry: deletion, isTombstone: true},
			}}
		})
		defer restore()
		entry := checkpoint.NewCheckpointEntry("", start, end, checkpoint.ET_Global)
		entry.SetLocation(objectio.NewRandomLocation(0, 1), nil)
		entries := []*checkpoint.CheckpointEntry{entry}

		ctx := logtailreplay.WithCheckpointObjectReuse(context.Background())
		_, data, _, tombstones, err := logtailreplay.TestGetObjectsFromCheckpointRange(ctx, 1, "", start, fork, entries, mp, fs)
		require.NoError(t, err)
		require.Equal(t, []*objectio.ObjectEntry{&beforeFork}, data)
		require.Empty(t, tombstones)

		failRead = true
		_, data, _, tombstones, err = logtailreplay.TestGetObjectsFromCheckpointRange(ctx, 1, "", fork, end, entries, mp, fs)
		require.NoError(t, err)
		require.Equal(t, []*objectio.ObjectEntry{&afterFork}, data)
		require.Equal(t, []*objectio.ObjectEntry{&deletion}, tombstones)

		_, data, _, tombstones, err = logtailreplay.TestGetObjectsFromCheckpointRange(ctx, 2, "", fork, end, entries, mp, fs)
		require.NoError(t, err)
		require.Equal(t, []*objectio.ObjectEntry{&otherTable}, data)
		require.Empty(t, tombstones)

		pk := index.NewZM(types.T_int64, 0)
		index.UpdateZMAny(pk, int64(7))
		filtered := engine.WithPKFilter(ctx, &engine.PKFilter{ObjectZMIsPK: true, Segments: [][]byte{pk}})
		_, data, _, tombstones, err = logtailreplay.TestGetObjectsFromCheckpointRange(filtered, 1, "", fork, end, entries, mp, fs)
		require.NoError(t, err)
		require.Empty(t, data)
		require.Equal(t, []*objectio.ObjectEntry{&deletion}, tombstones)

		nextStatement := logtailreplay.WithCheckpointObjectReuse(context.Background())
		_, _, _, _, err = logtailreplay.TestGetObjectsFromCheckpointRange(nextStatement, 1, "", fork, end, entries, mp, fs)
		require.ErrorIs(t, err, failure)
		failRead = false
		_, data, _, tombstones, err = logtailreplay.TestGetObjectsFromCheckpointRange(nextStatement, 1, "", fork, end, entries, mp, fs)
		require.NoError(t, err)
		require.Equal(t, []*objectio.ObjectEntry{&afterFork}, data)
		require.Equal(t, []*objectio.ObjectEntry{&deletion}, tombstones)
	})
}

type checkpointObject struct {
	entry       objectio.ObjectEntry
	isTombstone bool
}

type checkpointReaderStub struct {
	objects []checkpointObject
	err     error
}

func (f *checkpointReaderStub) ReadMeta(context.Context) error {
	return f.err
}

func (f *checkpointReaderStub) PrefetchData(string) {}

func (f *checkpointReaderStub) ConsumeCheckpointWithTableID(ctx context.Context, fn func(context.Context, fileservice.FileService, objectio.ObjectEntry, bool) error) error {
	for _, obj := range f.objects {
		if err := fn(ctx, nil, obj.entry, obj.isTombstone); err != nil {
			return err
		}
	}
	return nil
}

func newObjectEntryForCheckpointTest(t *testing.T, id byte, appendable bool, cnCreated bool, create types.TS, delete types.TS) objectio.ObjectEntry {
	t.Helper()

	var uuid types.Uuid
	uuid[15] = id
	seg := objectio.Segmentid(uuid)
	name := objectio.BuildObjectName(&seg, uint16(id))

	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(stats, name))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
	if appendable {
		objectio.WithAppendable()(stats)
	}
	if cnCreated {
		objectio.WithCNCreated()(stats)
	}

	return objectio.ObjectEntry{
		ObjectStats: *stats,
		CreateTime:  create,
		DeleteTime:  delete,
	}
}

func TestISCPExecutor1(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	const jobName = "hnsw_idx"
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)

	// append 1 row
	_, rel, txn, err = f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[1]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	target := types.TimestampToTS(txn.Txn().CommitTS)
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, target, 10*time.Second)
	t.Logf("watermark reached %v", target.ToString())

	cdcExecutor.Stop()
	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.UnregisterJob(
		f.ctx,
		"",
		txn,
		sourceJob("hnsw_idx"),
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	f.waitForRemoval(cdcExecutor, catalog.System_Account, tableID, jobName, 10*time.Second)

	CheckTableData(t, f.cn, f.sqlCtx, "srcdb", "src_table", tableID, "hnsw_idx")

}

func TestISCPRegisterUnregisterIdempotence(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bats := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	defer bats.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	opts := GetTestISCPExecutorOption()
	opts.GCTTL = time.Hour
	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(opts)
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	// unregister a job that not exist
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.UnregisterJob(f.ctx, "", txn,
		sourceJob("hnsw_idx"),
	)
	require.False(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	firstRegisterTarget := types.TimestampToTS(txn.Txn().CommitTS)
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx", firstRegisterTarget, 30*time.Second)

	// register duplicate job
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.RegisterJob(f.ctx, "", txn,
		cnConsumerSpec(),
		sourceJob("hnsw_idx"),
		false,
	)
	require.False(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.UnregisterJob(f.ctx, "", txn,
		sourceJob("hnsw_idx"),
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	// unregister droppend job
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.UnregisterJob(f.ctx, "", txn,
		sourceJob("hnsw_idx"),
	)
	require.False(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	f.waitForRemoval(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx", 30*time.Second)

	// register job again
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.RegisterJob(f.ctx, "", txn,
		cnConsumerSpec(),
		sourceJob("hnsw_idx"),
		false,
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	registerTarget := types.TimestampToTS(txn.Txn().CommitTS)

	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx", registerTarget, 30*time.Second)
}

// test error handle
func TestISCPExecutor3(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(10*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	require.True(t, fault.Enable(), "fault injection was already enabled before TestISCPExecutor3")
	t.Cleanup(func() {
		fault.Disable()
	})

	unregisterFn := func(indexName string) types.TS {
		txn, err := f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
		require.NoError(t, err)
		ok, err := iscp.UnregisterJob(f.ctx, "", txn, sourceJob(indexName))
		require.True(t, ok)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(f.sqlCtx))
		return types.TimestampToTS(txn.Txn().CommitTS)
	}

	waitForWatermark := func(indexName string, target types.TS) {
		f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, indexName, target, 30*time.Second)
	}
	// The executor must recover after applying the job-log entry fails. The
	// phase barrier proves that the worker reached the injected branch before
	// the test inspects the watermark.
	applyLogFault := newISCPFaultBarrier(t, f.ctx, "applyISCPLog")
	registerTarget := f.registerSourceJob("hnsw_idx_0")
	applyLogFault.WaitUntilHit(time.Now().Add(30 * time.Second))
	_, found := cdcExecutor.GetWatermark(catalog.System_Account, tableID, "hnsw_idx_0")
	require.False(t, found)
	applyLogFault.Remove()
	waitForWatermark("hnsw_idx_0", registerTarget)

	// Removing the job must remove both its durable watermark and runtime
	// fence state. Re-register it after publishing data so the initial replay
	// path remains covered as a distinct contract from incremental replay.
	unregisterFn("hnsw_idx_0")
	f.waitForRemoval(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx_0", 30*time.Second)
	f.appendSource(bats[0])
	waitForWatermark("hnsw_idx_0", f.registerSourceJob("hnsw_idx_0"))

	exerciseInitialReplayFault := func(faultName, jobName string) {
		deadline := time.Now().Add(30 * time.Second)
		faultBarrier := newISCPFaultBarrier(t, f.ctx, faultName)
		target := f.registerSourceJob(jobName)
		faultBarrier.WaitUntilHit(deadline)
		current, found := cdcExecutor.GetWatermark(catalog.System_Account, tableID, jobName)
		require.Truef(
			t,
			!found || current.LT(&target),
			"fault %s did not stop %s before registration target: found=%t current=%s target=%s",
			faultName,
			jobName,
			found,
			current.ToString(),
			target.ToString(),
		)
		faultBarrier.Remove()
		waitForWatermark(jobName, target)
	}

	// Preserve initial replay coverage for each recoverable iteration phase;
	// TestISCPExecutor4 separately covers the same faults during incremental
	// replay of already-running jobs.
	exerciseInitialReplayFault("changesNext", "hnsw_idx_1")
	exerciseInitialReplayFault("collectChanges", "hnsw_idx_2")
	exerciseInitialReplayFault("consume", "hnsw_idx_3")

	// A dirty-table discovery failure is recoverable: the executor falls back
	// to running the candidate iteration. Block the exact branch, publish a
	// committed data target, then release it and require progress to that TS.
	dirtyTablesFault := newISCPFaultBarrier(t, f.ctx, "getDirtyTables")
	appendTarget := f.appendSource(bats[1])
	dirtyTablesFault.WaitUntilHit(time.Now().Add(30 * time.Second))
	current, found := cdcExecutor.GetWatermark(catalog.System_Account, tableID, "hnsw_idx_0")
	require.True(t, found)
	require.Truef(
		t,
		current.LT(&appendTarget),
		"getDirtyTables fault did not stop watermark before target: current=%s target=%s",
		current.ToString(),
		appendTarget.ToString(),
	)
	dirtyTablesFault.Remove()
	waitForWatermark("hnsw_idx_0", appendTarget)
	for i := 0; i < 4; i++ {
		CheckTableData(
			t,
			f.cn,
			f.sqlCtx,
			"srcdb",
			"src_table",
			tableID,
			fmt.Sprintf("hnsw_idx_%d", i),
		)
	}
}

// test error handle
func TestISCPExecutor4(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(10*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	require.True(t, fault.Enable(), "fault injection was already enabled before TestISCPExecutor4")
	t.Cleanup(func() {
		fault.Disable()
	})

	const (
		indexCount = 3
		// Observable state transitions, rather than this duration, are the
		// correctness oracle. This only bounds a broken asynchronous phase;
		// successful phases return as soon as every watermark is durable.
		iscpPhaseHangGuard = 30 * time.Second
	)
	waitForAllWatermarks := func(target types.TS, deadline time.Time) {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			require.FailNowf(
				t,
				"ISCP phase budget exhausted before watermark wait",
				"account=%d table=%d target=%s",
				catalog.System_Account,
				tableID,
				target.ToString(),
			)
		}

		reached := assert.Eventually(t, func() bool {
			for i := 0; i < indexCount; i++ {
				current, found := cdcExecutor.GetWatermark(
					catalog.System_Account,
					tableID,
					fmt.Sprintf("hnsw_idx_%d", i),
				)
				if !found || current.LT(&target) {
					return false
				}
			}
			return true
		}, remaining, 10*time.Millisecond)
		if reached {
			return
		}

		for i := 0; i < indexCount; i++ {
			indexName := fmt.Sprintf("hnsw_idx_%d", i)
			current, found := cdcExecutor.GetWatermark(catalog.System_Account, tableID, indexName)
			t.Logf(
				"ISCP watermark timeout: account=%d table=%d job=%s found=%t current=%s target=%s",
				catalog.System_Account,
				tableID,
				indexName,
				found,
				current.ToString(),
				target.ToString(),
			)
		}
		require.FailNow(t, "not all ISCP watermarks reached the target")
	}

	exerciseFaultRecovery := func(name string, batchIndex int) {
		deadline := time.Now().Add(iscpPhaseHangGuard)
		faultBarrier := newISCPFaultBarrier(t, f.ctx, name)
		target := f.appendSource(bats[batchIndex])
		faultBarrier.WaitUntilHit(deadline)

		current, found := cdcExecutor.GetWatermark(catalog.System_Account, tableID, "hnsw_idx_0")
		require.True(t, found)
		require.Truef(
			t,
			current.LT(&target),
			"fault %s did not stop hnsw_idx_0 before target: current=%s target=%s",
			name,
			current.ToString(),
			target.ToString(),
		)

		faultBarrier.Remove()
		waitForAllWatermarks(target, deadline)
	}

	for i := 0; i < indexCount; i++ {
		f.registerSourceJob(fmt.Sprintf("hnsw_idx_%d", i))
	}

	f.appendSource(bats[0])
	f.appendSource(bats[1])

	// insertAsyncIndexIterations failed
	deadline := time.Now().Add(iscpPhaseHangGuard)
	target := f.appendSource(bats[2])
	waitForAllWatermarks(target, deadline)

	// collectChanges failed
	exerciseFaultRecovery("collectChanges", 3)

	// changesNext failed
	exerciseFaultRecovery("changesNext", 6)

	// consume failed
	exerciseFaultRecovery("consume", 7)

	// consume, firstTxn failed
	exerciseFaultRecovery("consumeWithJobName:hnsw_idx_0", 8)

	for i := 0; i < indexCount; i++ {
		CheckTableData(t, f.cn, f.sqlCtx, "srcdb", "src_table", tableID, fmt.Sprintf("hnsw_idx_%d", i))
	}
}

// test multiple indexes with same table
func TestISCPExecutor5(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{TaeEngineOptions: config.WithLongScanAndCKPOpts(nil)})

	dbName := "db"
	rows := 3
	tableCount := 2
	tableIDs := make([]uint64, tableCount)
	bats := make([]*containers.Batch, tableCount)
	for i := 0; i < tableCount; i++ {

		tableName := fmt.Sprintf("src_table_%d", i)
		bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, dbName, tableName, rows)
		bats[i] = bat
		defer bat.Close()
	}

	for i := 0; i < tableCount; i++ {
		tableName := fmt.Sprintf("src_table_%d", i)
		_, rel, txn, err := f.cn.GetTable(f.sqlCtx, dbName, tableName)
		require.Nil(t, err)

		tableIDs[i] = rel.GetTableID(f.sqlCtx)

		require.NoError(t, txn.Commit(f.sqlCtx))
	}

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(10*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	registerFn := func(indexName string, tableName string) {
		txn, err := f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
		require.NoError(t, err)
		ok, err := iscp.RegisterJob(
			f.ctx, "", txn,
			cnConsumerSpec(),
			&iscp.JobID{
				JobName:   indexName,
				DBName:    dbName,
				TableName: tableName,
			},
			false,
		)
		require.True(t, ok)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(f.sqlCtx))
	}

	waitForWatermark := func(indexName string, target types.TS, tableIdx int) {
		f.waitForWatermark(cdcExecutor, catalog.System_Account, tableIDs[tableIdx], indexName, target, 30*time.Second)
	}

	indexCount := 3
	updateTimes := 10

	for j := 0; j < tableCount; j++ {
		for i := 0; i < indexCount; i++ {
			registerFn(fmt.Sprintf("hnsw_idx_%d", i), fmt.Sprintf("src_table_%d", j))
		}
	}

	deleted := make([]bool, tableCount)
	targets := make([]types.TS, tableCount)
	for i := 0; i < updateTimes; i++ {
		for j := 0; j < tableCount; j++ {
			if deleted[j] {
				targets[j] = testutil2.AppendWithCommitTS(t, catalog.System_Account, f.tn.GetDB(), dbName, fmt.Sprintf("src_table_%d", j), bats[j])
				deleted[j] = false
			} else {
				targets[j] = testutil2.DeleteAllWithCommitTS(t, catalog.System_Account, f.tn.GetDB(), dbName, fmt.Sprintf("src_table_%d", j))
				deleted[j] = true
			}
		}
	}

	for j := 0; j < tableCount; j++ {
		for i := 0; i < indexCount; i++ {
			waitForWatermark(fmt.Sprintf("hnsw_idx_%d", i), targets[j], j)
			CheckTableData(t, f.cn, f.sqlCtx, dbName, fmt.Sprintf("src_table_%d", j), tableIDs[j], fmt.Sprintf("hnsw_idx_%d", i))
		}
	}

}

func TestISCPExecutor6(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	account2 := uint32(2)
	ctxAccountID2 := context.WithValue(f.ctx, defines.TenantIDKey{}, account2)
	ctxAccountID2, cancel2 := context.WithTimeout(ctxAccountID2, time.Minute*5)
	err := mock_mo_indexes(f.cn, ctxAccountID2)
	require.NoError(t, err)
	err = mock_mo_foreign_keys(f.cn, ctxAccountID2)
	require.NoError(t, err)
	defer cancel2()
	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, ctxAccountID2, "srcdb", "src_table", 10)
	defer bat.Close()

	_, rel, txn, err := f.cn.GetTable(ctxAccountID2, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(ctxAccountID2)

	require.NoError(t, txn.Commit(ctxAccountID2))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(10*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(ctxAccountID2, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(ctxAccountID2, "", txn, cnConsumerSpec(), sourceJob("idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctxAccountID2))
	f.waitForWatermark(cdcExecutor, account2, tableID, "idx", types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)
	t.Log(cdcExecutor.String())

}

// test flush watermark for all tables
func TestISCPExecutor7(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	const jobName = "hnsw_idx"
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)

}

type iscpFaultBarrier struct {
	t          *testing.T
	name       string
	waitersKey string
	removeOnce sync.Once
	removers   []func() (bool, error)
}

func newISCPFaultBarrier(t *testing.T, ctx context.Context, name string) *iscpFaultBarrier {
	t.Helper()
	b := &iscpFaultBarrier{
		t:          t,
		name:       name,
		waitersKey: objectio.ISCPExecutorFaultWaitKey(name) + ":waiters",
	}
	t.Cleanup(b.Remove)

	addFault := func(faultName, action, arg string) {
		require.NoError(t, fault.AddFaultPoint(
			ctx,
			faultName,
			":::",
			action,
			0,
			arg,
			false,
		))
		b.removers = append(b.removers, func() (bool, error) {
			return fault.RemoveFaultPoint(context.Background(), faultName)
		})
	}

	waitKey := objectio.ISCPExecutorFaultWaitKey(name)
	addFault(waitKey, "wait", "")
	addFault(b.waitersKey, "getwaiters", waitKey)
	removeInjection, err := objectio.InjectCDCExecutor(name)
	require.NoError(t, err)
	b.removers = append(b.removers, removeInjection)
	return b
}

func (b *iscpFaultBarrier) WaitUntilHit(deadline time.Time) {
	b.t.Helper()
	remaining := time.Until(deadline)
	if remaining <= 0 {
		require.FailNowf(b.t, "ISCP fault phase budget exhausted", "fault=%s", b.name)
	}
	require.Eventuallyf(
		b.t,
		func() bool {
			waiters, _, ok := fault.TriggerFault(b.waitersKey)
			return ok && waiters > 0
		},
		remaining,
		10*time.Millisecond,
		"ISCP worker did not reach injected fault %s",
		b.name,
	)
}

func (b *iscpFaultBarrier) Remove() {
	b.t.Helper()
	b.removeOnce.Do(func() {
		// Remove the injected failure first, then release the worker parked at
		// its exact phase barrier. Remove in reverse installation order so no
		// new worker can enter while the existing waiter is being released.
		for i := len(b.removers) - 1; i >= 0; i-- {
			removed, err := b.removers[i]()
			require.NoError(b.t, err)
			require.True(b.t, removed)
		}
	})
}

type iscpWatermarkSnapshot struct {
	current types.TS
	found   bool
}

// iscpWaitBudget derives the budget for waiting on an ISCP state transition
// from the test's own context deadline, falling back to a fixed duration when
// ctx carries none. A fixed seconds budget silently assumes scheduler speed:
// the chain making a watermark visible (logtail pickup, iteration DDL,
// durable flush, in-memory republish) consists of operations each bounded by
// the same ctx deadline, so a slow-but-progressing executor must be judged
// against that shared budget rather than wall clock (#30350).
func iscpWaitBudget(ctx context.Context, fallback time.Duration) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return fallback
	}
	if remaining := time.Until(deadline); remaining > fallback {
		return remaining
	}
	return fallback
}

// iscpWaitBudget must never silently shrink back to the fallback when the
// caller meant to wait on the test's deadline context: passing a context that
// carries no deadline (a common WithCancel/WithValue root in these tests)
// would otherwise reintroduce #30350 undetected by passing smoke runs.
func TestISCPWaitBudgetHonorsContextDeadline(t *testing.T) {
	fallback := 10 * time.Second

	deadlineCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	require.Greater(t, iscpWaitBudget(deadlineCtx, fallback), fallback)

	plainCtx, cancelPlain := context.WithCancel(context.Background())
	defer cancelPlain()
	require.Equal(t, fallback, iscpWaitBudget(plainCtx, fallback))

	shortDeadlineCtx, cancelShort := context.WithTimeout(context.Background(), time.Second)
	defer cancelShort()
	require.Equal(t, fallback, iscpWaitBudget(shortDeadlineCtx, fallback))
}

func waitForISCPWatermark(
	t require.TestingT,
	getWatermark func() (types.TS, bool),
	target types.TS,
	waitFor time.Duration,
	tick time.Duration,
	accountID uint32,
	tableID uint64,
	jobName string,
) {
	waitForISCPWatermarkState(
		t,
		getWatermark,
		func(current types.TS, found bool) bool {
			return found && current.GE(&target)
		},
		fmt.Sprintf("reach %s", target.ToString()),
		waitFor,
		tick,
		accountID,
		tableID,
		jobName,
	)
}

func waitForISCPWatermarkAbsent(
	t require.TestingT,
	getWatermark func() (types.TS, bool),
	waitFor time.Duration,
	tick time.Duration,
	accountID uint32,
	tableID uint64,
	jobName string,
) {
	waitForISCPWatermarkState(
		t,
		getWatermark,
		func(_ types.TS, found bool) bool {
			return !found
		},
		"be removed",
		waitFor,
		tick,
		accountID,
		tableID,
		jobName,
	)
}

func waitForISCPWatermarkState(
	t require.TestingT,
	getWatermark func() (types.TS, bool),
	reachedState func(types.TS, bool) bool,
	expectation string,
	waitFor time.Duration,
	tick time.Duration,
	accountID uint32,
	tableID uint64,
	jobName string,
) {
	var lastCompleted atomic.Pointer[iscpWatermarkSnapshot]
	reached := assert.Eventually(t, func() bool {
		current, found := getWatermark()
		lastCompleted.Store(&iscpWatermarkSnapshot{
			current: current,
			found:   found,
		})
		return reachedState(current, found)
	}, waitFor, tick)
	if reached {
		return
	}

	var (
		current  types.TS
		found    bool
		observed bool
	)
	if snapshot := lastCompleted.Load(); snapshot != nil {
		current = snapshot.current
		found = snapshot.found
		observed = true
	}
	require.FailNowf(
		t,
		"ISCP watermark did not reach expected state",
		"account=%d table=%d job=%s expectation=%s observed=%t found=%t current=%s",
		accountID,
		tableID,
		jobName,
		expectation,
		observed,
		found,
		current.ToString(),
	)
}

type failNowPanicTestingT struct{}

func (failNowPanicTestingT) Errorf(string, ...any) {}

func (failNowPanicTestingT) FailNow() {
	panic("fail now")
}

func TestWaitForISCPWatermarkTimeoutDoesNotWaitForBlockedGetter(t *testing.T) {
	var tableMu sync.RWMutex
	tableMu.Lock()
	var unlockOnce sync.Once
	unlockTable := func() {
		unlockOnce.Do(tableMu.Unlock)
	}
	defer unlockTable()

	conditionEntered := make(chan struct{})
	conditionExited := make(chan struct{})
	var calls atomic.Int32

	getWatermark := func() (types.TS, bool) {
		calls.Add(1)
		close(conditionEntered)
		tableMu.RLock()
		defer tableMu.RUnlock()
		close(conditionExited)
		return types.BuildTS(1, 0), true
	}

	helperResult := make(chan any, 1)
	go func() {
		defer func() {
			helperResult <- recover()
		}()
		waitForISCPWatermark(
			failNowPanicTestingT{},
			getWatermark,
			types.BuildTS(2, 0),
			100*time.Millisecond,
			time.Millisecond,
			1,
			2,
			"blocked-job",
		)
	}()

	select {
	case <-conditionEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("watermark condition did not enter the blocked getter")
	}
	select {
	case recovered := <-helperResult:
		require.Equal(t, "fail now", recovered)
		require.Equal(t, int32(1), calls.Load())
	case <-time.After(5 * time.Second):
		t.Fatal("watermark timeout waited for the blocked getter")
	}

	unlockTable()
	select {
	case <-conditionExited:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked watermark condition did not exit after lock release")
	}
}

// test delete
func TestISCPExecutor8(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	const jobName = "hnsw_idx"
	waitForWatermark := func(target types.TS) {
		f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, target, 10*time.Second)
	}

	waitForWatermark(types.TimestampToTS(txn.Txn().CommitTS))

	deleteCommitTS := testutil2.DeleteAllWithCommitTS(t, catalog.System_Account, f.tn.GetDB(), "srcdb", "src_table")
	waitForWatermark(deleteCommitTS)

}

func TestUpdateJobSpec(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(&iscp.ISCPExecutorOption{
		SyncTaskInterval:       time.Millisecond * 10,
		FlushWatermarkInterval: time.Millisecond * 10,
		FlushWatermarkTTL:      time.Hour,
		GCTTL:                  time.Hour,
		GCInterval:             time.Hour,
		RetryTimes:             1,
	})
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())
	jobName := "job1"
	dbName := "srcdb"
	tableName := "src_table"

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(
		f.ctx, "", txn,
		cnConsumerSpec(),
		&iscp.JobID{
			JobName:   jobName,
			DBName:    dbName,
			TableName: tableName,
		},
		false,
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	appendFn := func(idx int) types.TS {
		_, rel, txn, err := f.cn.GetTable(f.sqlCtx, dbName, tableName)
		require.NoError(t, err)

		err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[idx]))
		require.NoError(t, err)

		require.NoError(t, txn.Commit(f.sqlCtx))
		return types.TimestampToTS(txn.Txn().CommitTS)
	}

	waitForWatermark := func(target types.TS) {
		f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, target, 10*time.Second)
	}

	waitForJobType := func(expected uint16) {
		reached := assert.Eventually(t, func() bool {
			jobType, found := cdcExecutor.GetJobType(catalog.System_Account, tableID, jobName)
			return found && jobType == expected
		}, 10*time.Second, 10*time.Millisecond)
		if reached {
			return
		}
		jobType, found := cdcExecutor.GetJobType(catalog.System_Account, tableID, jobName)
		require.FailNowf(
			t,
			"ISCP job type did not reach target",
			"account=%d table=%d job=%s found=%t current=%d target=%d",
			catalog.System_Account,
			tableID,
			jobName,
			found,
			jobType,
			expected,
		)
	}
	waitForWatermark(appendFn(0))

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	err = iscp.UpdateJobSpec(
		f.ctx, "", txn,
		&iscp.JobID{
			JobName:   jobName,
			DBName:    dbName,
			TableName: tableName,
		},
		&iscp.JobSpec{
			ConsumerInfo: iscp.ConsumerInfo{
				ConsumerType: int8(iscp.ConsumerType_CNConsumer),
			},
			TriggerSpec: iscp.TriggerSpec{
				JobType: iscp.TriggerType_AlwaysUpdate,
			},
		},
	)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	waitForJobType(iscp.TriggerType_AlwaysUpdate)
	waitForWatermark(appendFn(1))
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	err = iscp.UpdateJobSpec(
		f.ctx, "", txn,
		&iscp.JobID{
			JobName:   jobName,
			DBName:    dbName,
			TableName: tableName,
		},
		&iscp.JobSpec{
			ConsumerInfo: iscp.ConsumerInfo{
				ConsumerType: int8(iscp.ConsumerType_CNConsumer),
			},
			TriggerSpec: iscp.TriggerSpec{
				JobType: iscp.TriggerType_Timed,
				Schedule: iscp.Schedule{
					Interval: time.Millisecond * 10,
				},
			},
		},
	)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	waitForJobType(iscp.TriggerType_Timed)
	waitForWatermark(appendFn(2))

	CheckTableData(t, f.cn, f.sqlCtx, dbName, tableName, tableID, jobName)
}

func TestFlushWatermark(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	defer bat.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(&iscp.ISCPExecutorOption{
		SyncTaskInterval:       time.Millisecond * 10,
		FlushWatermarkInterval: time.Hour,
		FlushWatermarkTTL:      time.Hour,
		GCTTL:                  time.Hour,
		GCInterval:             time.Hour,
		RetryTimes:             1,
	})
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())
	jobName := "job1"
	dbName := "srcdb"
	tableName := "src_table"

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(
		f.ctx, "", txn,
		cnConsumerSpec(),
		&iscp.JobID{
			JobName:   jobName,
			DBName:    dbName,
			TableName: tableName,
		},
		false,
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)

	require.NoError(t, cdcExecutor.FlushWatermarkForAllTables(0))
}

func TestGCInMemoryJob(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	const jobName = "hnsw_idx"
	target := types.TimestampToTS(txn.Txn().CommitTS)
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, target, 10*time.Second)
	t.Logf("watermark reached %v", target.ToString())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.UnregisterJob(
		f.ctx,
		"",
		txn,
		sourceJob("hnsw_idx"),
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	f.waitForRemoval(cdcExecutor, catalog.System_Account, tableID, jobName, 10*time.Second)
	cdcExecutor.GCInMemoryJob(0)
}

func TestIteration(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(10*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	fault.Enable()
	defer fault.Disable()

	bat1 := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table1", 10)
	defer bat1.Close()

	bat2 := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table2", 10)
	defer bat2.Close()

	rmFn, err := objectio.InjectCDCExecutor("iteration:src_table1")
	require.NoError(t, err)
	defer rmFn()

	registerFn := func(tableName string) {
		txn, err := f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
		require.NoError(t, err)
		ok, err := iscp.RegisterJob(
			f.ctx, "", txn,
			cnConsumerSpec(),
			&iscp.JobID{
				JobName:   "job1",
				DBName:    "srcdb",
				TableName: tableName,
			},
			false,
		)
		require.True(t, ok)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(f.sqlCtx))
	}

	registerFn("src_table1")
	registerFn("src_table2")

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table1")
	require.Nil(t, err)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bat1))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	_, rel, txn, err = f.cn.GetTable(f.sqlCtx, "srcdb", "src_table2")
	require.Nil(t, err)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bat2))
	require.NoError(t, err)

	tableID2 := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	const jobName = "job1"
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID2, jobName, types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)
}

func TestDropJobsByDBName(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	defer bat.Close()

	bat2 := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table2", 10)
	defer bat2.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	_, rel, txn, err = f.cn.GetTable(f.sqlCtx, "srcdb", "src_table2")
	require.Nil(t, err)

	tableID2 := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	registerFn := func(tableName string, jobName string) types.TS {
		txn, err := f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
		require.NoError(t, err)
		ok, err := iscp.RegisterJob(
			f.ctx, "", txn,
			cnConsumerSpec(),
			&iscp.JobID{
				JobName:   jobName,
				DBName:    "srcdb",
				TableName: tableName,
			},
			false,
		)
		require.True(t, ok)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(f.sqlCtx))
		return types.TimestampToTS(txn.Txn().CommitTS)
	}

	target1 := registerFn("src_table", "job1")
	target2 := registerFn("src_table2", "job2")
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, "job1", target1, 10*time.Second)
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID2, "job2", target2, 10*time.Second)

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	err = iscp.UnregisterJobsByDBName(
		f.ctx, "", txn, "srcdb",
	)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	f.waitForRemoval(cdcExecutor, catalog.System_Account, tableID, "job1", 10*time.Second)
	f.waitForRemoval(cdcExecutor, catalog.System_Account, tableID2, "job2", 10*time.Second)
}

func TestInvalidTimestamp(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})
	const jobName = "hnsw_idx"

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.Nil(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	require.True(t, fault.Enable(), "fault injection was already enabled before TestInvalidTimestamp")
	t.Cleanup(func() {
		fault.Disable()
	})
	invalidTimestampFault := newISCPFaultBarrier(t, f.ctx, "invalid timestamp")

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob(jobName), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	target := types.TimestampToTS(txn.Txn().CommitTS)

	invalidTimestampFault.WaitUntilHit(time.Now().Add(30 * time.Second))
	_, found := cdcExecutor.GetWatermark(catalog.System_Account, tableID, jobName)
	require.False(t, found)
	invalidTimestampFault.Remove()
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, target, 10*time.Second)
}

func TestCancelIteration1(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId = catalog.System_Account
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Minute*5)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	cancelCh := make(chan struct{})

	stub := gostub.Stub(
		&iscp.GetJobSpecs,
		func(
			context.Context,
			string,
			client.TxnOperator,
			uint32,
			uint64,
			[]string,
			[]uint64,
		) (jobSpec []*iscp.JobSpec, prevStatus []*iscp.JobStatus, prevStates []int8, err error) {
			cancelCh <- struct{}{}
			<-cancelCh
			jobSpec = []*iscp.JobSpec{{
				ConsumerInfo: iscp.ConsumerInfo{
					ConsumerType: int8(iscp.ConsumerType_CNConsumer),
					SrcTable: iscp.TableInfo{
						DBName:    "srcdb",
						TableName: "src_table",
					},
				},
			}}
			prevStatus = []*iscp.JobStatus{{Stage: iscp.JobStage_Running}}
			prevStates = []int8{iscp.ISCPJobState_Completed}
			return
		},
	)
	defer stub.Reset()

	err := mock_mo_indexes(disttaeEngine, ctxWithTimeout)
	require.NoError(t, err)
	err = mock_mo_foreign_keys(disttaeEngine, ctxWithTimeout)
	require.NoError(t, err)
	err = mock_mo_intra_system_change_propagation_log(disttaeEngine, ctxWithTimeout)
	require.NoError(t, err)
	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, disttaeEngine, ctxWithTimeout, "srcdb", "src_table", 10)
	defer bat.Close()

	_, rel, txn, err := disttaeEngine.GetTable(ctxWithTimeout, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(ctxWithTimeout)

	txn.Commit(ctxWithTimeout)

	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		err = iscp.ExecuteIteration(
			ctxWithTimeout,
			"",
			disttaeEngine.Engine,
			disttaeEngine.GetTxnClient(),
			iscp.NewIterationContext(accountId, tableID, []string{"job1"}, []uint64{1}, []uint64{1}, types.TS{}, types.TS{}),
			common.DebugAllocator,
		)
		assert.Error(t, err)
	}()
	<-cancelCh
	cancel()
	close(cancelCh)
	wg.Wait()
}

func TestCancelIteration2(t *testing.T) {
	catalog.SetupDefines("")

	var (
		accountId = catalog.System_Account
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Minute*5)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	cancelCh := make(chan struct{})

	defer stubISCPLease().Reset()
	stub := gostub.Stub(
		&iscp.GetJobSpecs,
		func(
			context.Context,
			string,
			client.TxnOperator,
			uint32,
			uint64,
			[]string,
			[]uint64,
		) (jobSpec []*iscp.JobSpec, prevStatus []*iscp.JobStatus, prevStates []int8, err error) {
			jobSpec = []*iscp.JobSpec{{
				ConsumerInfo: iscp.ConsumerInfo{
					ConsumerType: int8(iscp.ConsumerType_CNConsumer),
					SrcTable: iscp.TableInfo{
						DBName:    "srcdb",
						TableName: "src_table",
					},
				},
			}}
			prevStatus = []*iscp.JobStatus{{Stage: iscp.JobStage_Running}}
			prevStates = []int8{iscp.ISCPJobState_Completed}
			return
		},
	)
	defer stub.Reset()

	var flushCount int
	stub2 := gostub.Stub(
		&iscp.FlushJobStatusOnIterationState,
		func(
			context.Context,
			string,
			engine.Engine,
			client.TxnClient,
			uint32,
			uint64,
			[]string,
			[]uint64,
			[]uint64,
			[]*iscp.JobStatus,
			types.TS,
			int8,
			[]uint64,
		) error {
			if flushCount == 0 {
				flushCount++
				cancelCh <- struct{}{}
				<-cancelCh
				return nil
			}
			flushCount++
			return nil
		},
	)
	defer stub2.Reset()

	err := mock_mo_indexes(disttaeEngine, ctxWithTimeout)
	require.NoError(t, err)
	err = mock_mo_foreign_keys(disttaeEngine, ctxWithTimeout)
	require.NoError(t, err)
	err = mock_mo_intra_system_change_propagation_log(disttaeEngine, ctxWithTimeout)
	require.NoError(t, err)
	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, disttaeEngine, ctxWithTimeout, "srcdb", "src_table", 10)
	defer bat.Close()

	_, rel, txn, err := disttaeEngine.GetTable(ctxWithTimeout, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(ctxWithTimeout)

	txn.Commit(ctxWithTimeout)

	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		err = iscp.ExecuteIteration(
			ctxWithTimeout,
			"",
			disttaeEngine.Engine,
			disttaeEngine.GetTxnClient(),
			iscp.NewIterationContext(accountId, tableID, []string{"job1"}, []uint64{1}, []uint64{1}, types.TS{}, types.TS{}),
			common.DebugAllocator,
		)
		assert.ErrorIs(t, err, context.Canceled)
	}()
	<-cancelCh
	cancel()
	close(cancelCh)
	wg.Wait()

}

func TestStartFromNow(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.Nil(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), true)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx", types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)
}

func TestApplyISCPLog(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.Nil(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), true)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx", types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err = iscp.UnregisterJob(f.ctx, "", txn,
		sourceJob("hnsw_idx"),
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	f.waitForRemoval(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx", 10*time.Second)
}

func TestISCPResumeRecoversAcceptedIteration(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.NoError(t, err)
	tableID := rel.GetTableID(f.sqlCtx)
	require.NoError(t, rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0])))
	require.NoError(t, txn.Commit(f.sqlCtx))
	minimumRecoveredWatermark := f.tn.GetDB().TxnMgr.Now()

	// Fail after admission but before FlushJobStatusOnIterationState persists
	// Running. This creates the original divergence deterministically: memory is
	// Pending at LSN 1 while storage is still Completed at LSN 0.
	fault.Enable()
	defer fault.Disable()
	rmFault, err := objectio.InjectCDCExecutor("iteration:src_table")
	require.NoError(t, err)
	faultRemoved := false
	defer func() {
		if !faultRemoved {
			_, _ = rmFault()
		}
	}()

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, time.Hour))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(
		f.ctx,
		"",
		txn,
		cnConsumerSpec(),
		&iscp.JobID{JobName: "replay_job", DBName: "srcdb", TableName: "src_table"},
		false,
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	require.Eventually(t, func() bool {
		lsn, state, found := cdcExecutor.GetJobState(catalog.System_Account, tableID, "replay_job")
		return found && lsn == 1 && state == iscp.ISCPJobState_Pending
	}, 4*time.Second, 10*time.Millisecond)

	readPersistedState := func() (int8, uint64) {
		readTxn, readErr := f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
		require.NoError(t, readErr)
		result, readErr := iscp.ExecWithResult(
			f.sqlCtx,
			fmt.Sprintf(
				"SELECT job_state, job_status FROM `mo_catalog`.`mo_iscp_log` WHERE account_id = %d AND table_id = %d AND job_name = 'replay_job'",
				catalog.System_Account,
				tableID,
			),
			"",
			readTxn,
		)
		require.NoError(t, readErr)
		defer result.Close()

		var state int8
		var lsn uint64
		result.ReadRows(func(rows int, cols []*vector.Vector) bool {
			require.Equal(t, 1, rows)
			state = vector.MustFixedColWithTypeCheck[int8](cols[0])[0]
			status, statusErr := iscp.UnmarshalJobStatus(cols[1].GetBytesAt(0))
			require.NoError(t, statusErr)
			lsn = status.LSN
			return true
		})
		require.NoError(t, readTxn.Commit(f.sqlCtx))
		return state, lsn
	}

	persistedState, persistedLSN := readPersistedState()
	require.Equal(t, iscp.ISCPJobState_Completed, persistedState)
	require.Zero(t, persistedLSN)

	cdcExecutor.Stop()
	_, err = rmFault()
	require.NoError(t, err)
	faultRemoved = true
	require.NoError(t, cdcExecutor.Resume())

	require.Eventually(t, func() bool {
		lsn, state, found := cdcExecutor.GetJobState(catalog.System_Account, tableID, "replay_job")
		watermark, watermarkFound := cdcExecutor.GetWatermark(catalog.System_Account, tableID, "replay_job")
		return found && watermarkFound &&
			lsn == 1 && state == iscp.ISCPJobState_Completed &&
			watermark.GE(&minimumRecoveredWatermark)
	}, 10*time.Second, 10*time.Millisecond)

	persistedState, persistedLSN = readPersistedState()
	require.Equal(t, iscp.ISCPJobState_Completed, persistedState)
	require.Equal(t, uint64(1), persistedLSN)
}

func TestRenameSrcTable(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	bats := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	defer bats.Close()

	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(f.sqlCtx))

	defer stubISCPLease().Reset()
	opts := &iscp.ISCPExecutorOption{
		GCInterval:             time.Hour,
		GCTTL:                  time.Hour,
		SyncTaskInterval:       time.Millisecond * 100,
		FlushWatermarkInterval: time.Hour,
		RetryTimes:             1,
	}
	opts.GCTTL = time.Hour
	cdcExecutor := f.newExecutor(opts)
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())
	registerFn := func(indexName string) types.TS {
		txn, err := f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
		require.NoError(t, err)
		ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob(indexName), false)
		require.True(t, ok)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(f.sqlCtx))
		return types.TimestampToTS(txn.Txn().CommitTS)
	}
	var target types.TS
	for i := 0; i < 10; i++ {
		target = registerFn(fmt.Sprintf("hnsw_idx_%d", i))
	}

	require.Eventually(
		t,
		func() bool {
			for i := 0; i < 10; i++ {
				ts, ok := cdcExecutor.GetWatermark(catalog.System_Account, tableID, fmt.Sprintf("hnsw_idx_%d", i))
				if !ok || !ts.GE(&target) {
					return false
				}
			}
			return true
		},
		30*time.Second,
		10*time.Millisecond,
	)
	for i := 0; i < 10; i++ {
		ts, ok := cdcExecutor.GetWatermark(catalog.System_Account, tableID, fmt.Sprintf("hnsw_idx_%d", i))
		require.True(t, ok)
		require.True(t, ts.GE(&target))
	}
	cdcExecutor.Stop()

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	iscp.RenameSrcTable(
		f.sqlCtx,
		"",
		txn,
		rel.GetDBID(f.sqlCtx),
		tableID,
		"src_table",
		"src_table_new",
	)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	selectJobSql := fmt.Sprintf("SELECT job_spec FROM `mo_catalog`.`mo_iscp_log` WHERE account_id = %d AND table_id = %d", catalog.System_Account, tableID)
	execResult, err := iscp.ExecWithResult(f.sqlCtx, selectJobSql, "", txn)
	require.NoError(t, err)
	defer execResult.Close()
	execResult.ReadRows(func(rows int, cols []*vector.Vector) bool {
		require.Equal(t, 10, rows)
		for i := 0; i < rows; i++ {
			jobSpec, err := iscp.UnmarshalJobSpec(cols[0].GetBytesAt(i))
			require.NoError(t, err)
			require.Equal(t, "src_table_new", jobSpec.SrcTable.TableName)
			require.Equal(t, "src_table_new", jobSpec.TableName)
		}
		return true
	})
	require.NoError(t, txn.Commit(f.sqlCtx))
}

func TestISCPExecutorStartError(t *testing.T) {

	f := newISCPFixture(t, testutil.TestOptions{})

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	err := cdcExecutor.Restart()
	require.NoError(t, err)

	cdcExecutor.Stop()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectCDCExecutor("replay")
	assert.NoError(t, err)
	err = cdcExecutor.Resume()
	require.Error(t, err)
	require.False(t, cdcExecutor.IsRunning())
	rmFn()
	err = cdcExecutor.Resume()
	require.NoError(t, err)
	require.True(t, cdcExecutor.IsRunning())
}

func TestStaleRead(t *testing.T) {

	f := newISCPFixture(t, testutil.TestOptions{})

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectCDCExecutor("stale read")
	require.NoError(t, err)
	defer rmFn()

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	const jobName = "hnsw_idx"
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, types.TimestampToTS(txn.Txn().CommitTS), 10*time.Second)
}

func TestInitSql(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})
	tableAccountID := uint32(1)

	ctxWithAccount := context.WithValue(f.sqlCtx, defines.TenantIDKey{}, tableAccountID)
	err := mock_mo_indexes(f.cn, ctxWithAccount)
	require.NoError(t, err)
	err = mock_mo_foreign_keys(f.cn, ctxWithAccount)
	require.NoError(t, err)
	bats := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, ctxWithAccount, "srcdb", "src_table", 10)
	defer bats.Close()

	_, rel, txn, err := f.cn.GetTable(ctxWithAccount, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	require.NoError(t, txn.Commit(ctxWithAccount))

	opts := &iscp.ISCPExecutorOption{
		GCInterval:             time.Hour,
		GCTTL:                  time.Hour,
		SyncTaskInterval:       time.Millisecond * 100,
		FlushWatermarkInterval: time.Hour,
		RetryTimes:             1,
	}
	opts.GCTTL = time.Hour
	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(opts)
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	const jobName = "idx"
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(
		ctxWithAccount, "", txn,
		&iscp.JobSpec{
			ConsumerInfo: iscp.ConsumerInfo{
				ConsumerType: int8(iscp.ConsumerType_CNConsumer),
				InitSQL:      "create database t;",
			},
		},
		sourceJob(jobName),
		false,
	)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	target := types.TimestampToTS(txn.Txn().CommitTS)
	f.waitForWatermark(cdcExecutor, tableAccountID, tableID, jobName, target, 10*time.Second)

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Now())
	require.NoError(t, err)

	_, err = f.cn.Engine.Database(ctxWithAccount, "t", txn)
	require.NoError(t, err)
	err = txn.Commit(f.sqlCtx)
	require.NoError(t, err)

	txn2, rel2 := testutil2.GetRelation(t, tableAccountID, f.tn.GetDB(), "srcdb", "src_table")
	require.NoError(t, rel2.Append(f.ctx, bats))
	require.NoError(t, txn2.Commit(f.ctx))

	target = txn2.GetCommitTS()
	f.waitForWatermark(cdcExecutor, tableAccountID, tableID, jobName, target, 10*time.Second)

	CheckTableData(t, f.cn, ctxWithAccount, "srcdb", "src_table", tableID, jobName)

}

func TestCheckLeaseFailed(t *testing.T) {

	f := newISCPFixture(t, testutil.TestOptions{})

	leaseRejected := make(chan struct{}, 1)
	checkLeaseStub := gostub.Stub(
		&iscp.CheckLeaseWithRetry,
		func(
			context.Context,
			string,
			engine.Engine,
			client.TxnClient,
		) (bool, error) {
			if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "check lease" {
				select {
				case leaseRejected <- struct{}{}:
				default:
				}
				return false, nil
			}
			return true, nil
		},
	)
	defer checkLeaseStub.Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.Nil(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob("hnsw_idx"), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, "hnsw_idx", types.TimestampToTS(txn.Txn().CommitTS), 30*time.Second)

	require.True(t, fault.Enable(), "fault injection was already enabled before TestCheckLeaseFailed")
	t.Cleanup(func() {
		fault.Disable()
	})
	rmFn, err := objectio.InjectCDCExecutor("check lease")
	require.NoError(t, err)
	t.Cleanup(func() {
		removed, removeErr := rmFn()
		require.NoError(t, removeErr)
		require.True(t, removed)
	})

	_, rel, txn, err = f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.Nil(t, err)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[1]))
	require.Nil(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))

	select {
	case <-leaseRejected:
	case <-time.After(10 * time.Second):
		t.Fatal("ISCP executor did not run the rejected lease check")
	}
	require.Eventually(
		t,
		func() bool { return !cdcExecutor.IsRunning() },
		10*time.Second,
		10*time.Millisecond,
		"ISCP executor did not stop after lease rejection",
	)
}

func TestPartitionChangesHandleStaleRead(t *testing.T) {
	/*
		This test verifies that when nextFrom is not in the checkpoint entry range (minTS, maxTS),
		it returns a stale read error. This tests the logic in change_handle.go:223-226:
		if nextFrom.LT(&minTS) || nextFrom.GT(&maxTS) {
			logutil.Infof("ChangesHandle-Split nextFrom is not in the checkpoint entry range: %s-%s", minTS.ToString(), maxTS.ToString())
			return false, moerr.NewErrStaleReadNoCtx(minTS.ToString(), nextFrom.ToString())
		}
	*/

	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test_stale_read"
		databaseName = "db_stale_read"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 3)
	defer bat.Close()
	bats := bat.Split(3)

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	// Create database and table
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	// Insert first batch and commit
	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[0]))
	require.Nil(t, txn.Commit(ctx))
	t1 := txn.GetCommitTS()

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.Nil(t, txn.Commit(ctx))

	// Force checkpoint to create a checkpoint entry
	now := taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)
	now = taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)

	// Insert second batch
	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[1]))
	require.Nil(t, txn.Commit(ctx))
	t2 := txn.GetCommitTS()

	// Force another checkpoint
	now = taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)

	// Insert third batch
	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[2]))
	require.Nil(t, txn.Commit(ctx))
	t3 := txn.GetCommitTS()

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	// Force GC to clean up old partition state, making t1 fall outside the current partition state range
	// This will force the code to use RequestSnapshotRead
	disttaeEngine.Engine.ForceGC(ctx, t2.Next())

	// Setup stub for RequestSnapshotRead to return a checkpoint entry with a range that doesn't include t1
	// The key is to return checkpoint entries where minTS > t1, which will trigger the stale read error
	ssStub := gostub.Stub(
		&disttae.RequestSnapshotRead,
		disttae.GetSnapshotReadFnWithHandler(
			func(ctx context.Context, meta pbtxn.TxnMeta, req *cmd_util.SnapshotReadReq, resp *cmd_util.SnapshotReadResp) (func(), error) {
				// Create a fake checkpoint entry with time range [t2, t3]
				// When we try to read from t1 (which is < t2), it will be less than minTS
				// This will trigger the stale read error at line 223-226
				t2Timestamp := t2.ToTimestamp()
				t3Timestamp := t3.ToTimestamp()

				resp.Succeed = true
				resp.Entries = []*cmd_util.CheckpointEntryResp{
					{
						Start:     &t2Timestamp,
						End:       &t3Timestamp,
						Location1: []byte("fake_location1"),
						Location2: []byte("fake_location2"),
						EntryType: 0,
						Version:   1,
					},
				}
				return func() {}, nil
			},
		),
	)
	defer ssStub.Reset()

	// Try to collect changes from t1 (which is now before the available checkpoint range)
	// This should trigger the stale read error at line 223-226
	{
		_, rel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, readTxn)

		// Try to collect changes starting from a time that's been GC'd
		// Since t1.Prev() < t2 (minTS of checkpoint entry), this should trigger the stale read error
		handle, err := rel.CollectChanges(ctx, t1.Prev(), t3.Next(), true, mp)
		if handle != nil {
			defer func() { assert.NoError(t, handle.Close()) }()
		}

		// We expect either:
		// 1. An error during CollectChanges (stale read error)
		// 2. Or an error when iterating through Next()
		if err != nil {
			// Check if it's a stale read error
			t.Logf("Got expected error during CollectChanges: %v", err)
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrStaleRead), "Expected stale read error, got: %v", err)
		} else {
			// Try to get data, should fail with stale read error
			gotError := false
			for {
				data, tombstone, _, err := handle.Next(ctx, mp)
				if err != nil {
					t.Logf("Got expected error during Next: %v", err)
					assert.True(t, moerr.IsMoErrCode(err, moerr.ErrStaleRead), "Expected stale read error, got: %v", err)
					gotError = true
					break
				}
				if data != nil {
					data.Clean(mp)
				}
				if tombstone != nil {
					tombstone.Clean(mp)
				}
				if data == nil && tombstone == nil {
					break
				}
			}
			// We expect to get the stale read error
			assert.True(t, gotError, "Expected to encounter stale read error")
		}
	}
}

func TestPartitionChangesHandleGCKPBoundaryStaleRead(t *testing.T) {
	/*
		This test reproduces a bug in FilterSortedMetaFilesByTimestamp (snapshot.go:51).
		Because FilterSortedMetaFilesByTimestamp uses LE (<=) instead of LT (<), when the request
		timestamp equals the end of a newer GCKP, it incorrectly returns the previous GCKP segment
		instead of the correct one.

		Test scenario:
		1. Insert data and create first global checkpoint (GCKP1) with range [0, gckp1End]
		2. Insert more data and create second global checkpoint (GCKP2) with range [0, gckp2End]
		3. Force GC to clean up old partition state, forcing RequestSnapshotRead to be used
		4. Try to read from a timestamp equal to gckp2End
		5. Due to the LE bug in FilterSortedMetaFilesByTimestamp, it will return GCKP1 instead of GCKP2
		6. This causes getNextChangeHandle to receive the wrong checkpoint entry, leading to stale read error
	*/

	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test_gckp_boundary"
		databaseName = "db_gckp_boundary"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 3)
	defer bat.Close()
	bats := bat.Split(3)

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	// Create database and table
	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	// Insert first batch
	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[0]))
	require.Nil(t, txn.Commit(ctx))
	t1 := txn.GetCommitTS()

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.Nil(t, txn.Commit(ctx))

	// Force first global checkpoint (GCKP1)
	gckp1TS := taeHandler.GetDB().TxnMgr.Now()
	err = taeHandler.GetDB().ForceGlobalCheckpoint(ctx, gckp1TS, 0)
	require.NoError(t, err)
	gckp1 := taeHandler.GetDB().BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, gckp1)
	gckp1End := gckp1.GetEnd()
	t.Logf("GCKP1: %s", gckp1.String())

	// Insert second batch
	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[1]))
	require.Nil(t, txn.Commit(ctx))

	// Force second global checkpoint (GCKP2)
	gckp2TS := taeHandler.GetDB().TxnMgr.Now()
	err = taeHandler.GetDB().ForceGlobalCheckpoint(ctx, gckp2TS, 0)
	require.NoError(t, err)
	gckp2 := taeHandler.GetDB().BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, gckp2)
	gckp2End := gckp2.GetEnd()
	t.Logf("GCKP2: %s", gckp2.String())

	// Verify we have two different global checkpoints
	require.True(t, gckp2End.GT(&gckp1End), "GCKP2 end should be greater than GCKP1 end")

	// Insert third batch
	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[2]))
	require.Nil(t, txn.Commit(ctx))

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	// Force GC to clean up old partition state
	// This forces the code path to use RequestSnapshotRead in getNextChangeHandle
	disttaeEngine.Engine.ForceGC(ctx, t1.Next())

	// Setup stub to use real HandleSnapshotRead from taeHandler
	// This will return real checkpoint entries from the TAE engine
	ssStub := gostub.Stub(
		&disttae.RequestSnapshotRead,
		disttae.GetSnapshotReadFnWithHandler(
			taeHandler.GetRPCHandle().HandleSnapshotRead,
		),
	)
	defer ssStub.Reset()

	// Try to collect changes from a timestamp that will trigger the bug
	// Due to the bug in FilterSortedMetaFilesByTimestamp using LE,
	// when nextFrom == gckp2End, it will return GCKP1 instead of GCKP2
	// This causes getNextChangeHandle to get the wrong checkpoint entry range
	{
		_, rel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, readTxn)

		// Start reading from just before t1, which will cause nextFrom to be around gckp2End
		// The bug occurs when the code tries to find the right checkpoint for a timestamp
		// that equals the end of the second GCKP
		readFromTS := t1.Prev()
		readToTS := taeHandler.GetDB().TxnMgr.Now()

		handle, err := rel.CollectChanges(ctx, readFromTS, readToTS, false, mp)

		require.NoError(t, err)
		require.NotNil(t, handle)
		defer func() { assert.NoError(t, handle.Close()) }()

		for {
			data, tombstone, _, err := handle.Next(ctx, mp)
			require.NoError(t, err)
			if data != nil {
				data.Clean(mp)
			}
			if tombstone != nil {
				tombstone.Clean(mp)
			}
			if data == nil && tombstone == nil {
				break
			}
		}
	}
}

func TestISCPTableIDChange(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})
	const jobName = "test_idx"

	bat := CreateDBAndTableForCNConsumerAndGetAppendData(t, f.cn, f.sqlCtx, "srcdb", "src_table", 10)
	bats := bat.Split(10)
	defer bat.Close()

	// append 1 row
	_, rel, txn, err := f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.NoError(t, err)

	tableID := rel.GetTableID(f.sqlCtx)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[0]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))
	initialTarget := types.TimestampToTS(txn.Txn().CommitTS)

	defer stubISCPLease().Reset()
	cdcExecutor := f.newExecutor(iscpTestOptions(100*time.Millisecond, 100*time.Millisecond))
	defer cdcExecutor.Cancel()

	require.NoError(t, cdcExecutor.Start())

	// register index job
	txn, err = f.cn.NewTxnOperator(f.ctx, f.cn.Engine.LatestLogtailAppliedTime())
	require.NoError(t, err)
	ok, err := iscp.RegisterJob(f.ctx, "", txn, cnConsumerSpec(), sourceJob(jobName), false)
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(f.sqlCtx))

	// Establish the initial replay and snapshot before simulating a table ID
	// change. Otherwise the fault can race the state it is meant to invalidate.
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, initialTarget, 10*time.Second)

	// enable injection to trigger table id change check
	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectCDCExecutor("tableIDChange")
	require.NoError(t, err)
	defer rmFn()

	// append more data to trigger synchronization
	_, rel, txn, err = f.cn.GetTable(f.sqlCtx, "srcdb", "src_table")
	require.NoError(t, err)

	err = rel.Write(f.sqlCtx, containers.ToCNBatch(bats[1]))
	require.NoError(t, err)

	require.NoError(t, txn.Commit(f.sqlCtx))
	target := types.TimestampToTS(txn.Txn().CommitTS)
	f.waitForWatermark(cdcExecutor, catalog.System_Account, tableID, jobName, target, 10*time.Second)
	CheckTableData(t, f.cn, f.sqlCtx, "srcdb", "src_table", tableID, jobName)
}

func TestIterationError(t *testing.T) {
	f := newISCPFixture(t, testutil.TestOptions{})

	t.Run("job lookup failure rolls back the iteration", func(t *testing.T) {
		lookupErr := errors.New("job lookup failed")
		var lookupTxn client.TxnOperator
		defer gostub.Stub(&iscp.ExecWithResult, func(_ context.Context, _, _ string, txn client.TxnOperator) (executor.Result, error) {
			lookupTxn = txn
			return executor.Result{}, lookupErr
		}).Reset()

		iter := iscp.NewIterationContext(catalog.System_Account, 1, []string{"job1"}, []uint64{1}, []uint64{1}, types.TS{}, types.TS{})
		err := iscp.ExecuteIteration(f.sqlCtx, "", f.cn.Engine, f.cn.GetTxnClient(), iter, common.DebugAllocator)
		require.ErrorIs(t, err, lookupErr)
		require.NotNil(t, lookupTxn)
		require.Equal(t, pbtxn.TxnStatus_Aborted, lookupTxn.Status())
	})

	fault.Enable()
	defer fault.Disable()
	ctx, cancel := context.WithTimeout(f.ctx, time.Minute*5)
	defer cancel()
	func() {
		rmFn, err := objectio.InjectCDCExecutor("processInitSQLNewTxn")
		require.NoError(t, err)
		defer rmFn()
		encoded := base64.StdEncoding.EncodeToString([]byte("invalid sql"))
		err = iscp.ProcessInitSQL(ctx, "", f.cn.Engine, f.cn.GetTxnClient(), encoded, "", "", "")
		require.Error(t, err)
	}()

	encoded := base64.StdEncoding.EncodeToString([]byte(`["create database init_sql_rollback", "invalid sql"]`))
	err := iscp.ProcessInitSQL(ctx, "", f.cn.Engine, f.cn.GetTxnClient(), encoded, "", "", "")
	require.Error(t, err)
	txn, err := f.cn.NewTxnOperator(ctx, f.cn.Now())
	require.NoError(t, err)
	defer func() { require.NoError(t, txn.Rollback(ctx)) }()
	_, err = f.cn.Engine.Database(ctx, "init_sql_rollback", txn)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "failed initialization must leave no database: %v", err)
}

func TestFileNotFoundFallbackToSnapshotRead(t *testing.T) {
	// When PartitionState references GC-ed object files, NewChangesHandler
	// returns ErrFileNotFound. getNextChangeHandle should fall back to the
	// snapshot read path and succeed.

	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test_fnf_fallback"
		databaseName = "db_fnf_fallback"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 3)
	defer bat.Close()
	bats := bat.Split(3)

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[0]))
	require.Nil(t, txn.Commit(ctx))
	t1 := txn.GetCommitTS()

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.Nil(t, txn.Commit(ctx))

	now := taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)
	now = taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[1]))
	require.Nil(t, txn.Commit(ctx))

	now = taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[2]))
	require.Nil(t, txn.Commit(ctx))

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	// Inject FileNotFound to simulate GC-ed object files while PartitionState
	// still references them. The partition state path will fail, and the code
	// should fall back to snapshot read.
	chStub := gostub.Stub(
		&disttae.NewPartitionStateChangesHandler,
		func(
			ctx context.Context,
			state *logtailreplay.PartitionState,
			start, end types.TS,
			skipDeletes bool,
			maxRow uint32,
			primarySeqnum int,
			mp *mpool.MPool,
			fs fileservice.FileService,
		) (*logtailreplay.ChangeHandler, error) {
			return nil, moerr.NewFileNotFoundNoCtx("simulated-gc-deleted-object")
		},
	)
	defer chStub.Reset()

	ssStub := gostub.Stub(
		&disttae.RequestSnapshotRead,
		disttae.GetSnapshotReadFnWithHandler(
			taeHandler.GetRPCHandle().HandleSnapshotRead,
		),
	)
	defer ssStub.Reset()

	{
		_, rel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, readTxn)

		readToTS := taeHandler.GetDB().TxnMgr.Now()
		handle, err := rel.CollectChanges(ctx, t1.Prev(), readToTS, false, mp)
		// Should succeed via snapshot read fallback, not return ErrFileNotFound
		assert.NoError(t, err, "expected fallback to snapshot read to succeed")
		if handle != nil {
			handle.Close()
		}
	}
}

func TestRealStaleReadStillReturnsError(t *testing.T) {
	// A real ErrStaleRead (state.start > start, logical range not covered)
	// must NOT be swallowed — it should propagate to the caller as error 22101.

	catalog.SetupDefines("")

	var (
		accountId    = catalog.System_Account
		tableName    = "test_real_stale"
		databaseName = "db_real_stale"
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountId)

	disttaeEngine, taeHandler, rpcAgent, engineMP := testutil.CreateEngines(ctx, testutil.TestOptions{}, t)
	defer mpool.DeleteMPool(engineMP)
	defer func() {
		disttaeEngine.Close(ctx)
		taeHandler.Close(true)
		rpcAgent.Close()
	}()

	schema := catalog2.MockSchemaAll(20, 0)
	schema.Name = tableName
	bat := catalog2.MockBatch(schema, 3)
	defer bat.Close()
	bats := bat.Split(3)

	ctx, cancel = context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	_, _, err := disttaeEngine.CreateDatabaseAndTable(ctx, databaseName, tableName, schema)
	require.NoError(t, err)

	txn, rel := testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[0]))
	require.Nil(t, txn.Commit(ctx))
	t1 := txn.GetCommitTS()

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	id := rel.GetMeta().(*catalog2.TableEntry).AsCommonID()
	require.Nil(t, txn.Commit(ctx))

	now := taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)
	now = taeHandler.GetDB().TxnMgr.Now()
	taeHandler.GetDB().ForceCheckpoint(ctx, now)

	txn, rel = testutil2.GetRelation(t, accountId, taeHandler.GetDB(), databaseName, tableName)
	require.Nil(t, rel.Append(ctx, bats[1]))
	require.Nil(t, txn.Commit(ctx))
	t2 := txn.GetCommitTS()

	err = disttaeEngine.SubscribeTable(ctx, id.DbID, id.TableID, databaseName, tableName, false)
	require.Nil(t, err)

	mp := common.DebugAllocator

	// Force GC so that state.start > t1, making the partition state unable
	// to serve the requested range. This is a real stale read.
	disttaeEngine.Engine.ForceGC(ctx, t2.Next())

	// Stub snapshot read to also fail (return entries that don't cover t1)
	ssStub := gostub.Stub(
		&disttae.RequestSnapshotRead,
		disttae.GetSnapshotReadFnWithHandler(
			func(ctx context.Context, meta pbtxn.TxnMeta, req *cmd_util.SnapshotReadReq, resp *cmd_util.SnapshotReadResp) (func(), error) {
				t2ts := t2.ToTimestamp()
				t2NextTs := t2.Next().ToTimestamp()
				resp.Succeed = true
				resp.Entries = []*cmd_util.CheckpointEntryResp{
					{
						Start:     &t2ts,
						End:       &t2NextTs,
						Location1: []byte("fake"),
						Location2: []byte("fake"),
						EntryType: 0,
						Version:   1,
					},
				}
				return func() {}, nil
			},
		),
	)
	defer ssStub.Reset()

	{
		_, rel, readTxn, err := disttaeEngine.GetTable(ctx, databaseName, tableName)
		require.NoError(t, err)
		defer rollbackActiveEngineTxn(t, ctx, readTxn)

		readToTS := taeHandler.GetDB().TxnMgr.Now()
		handle, err := rel.CollectChanges(ctx, t1.Prev(), readToTS, false, mp)
		// Real stale read: must return ErrStaleRead, not silently succeed
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrStaleRead),
			"expected ErrStaleRead (22101), got: %v", err)
		if handle != nil {
			handle.Close()
		}
	}
}
