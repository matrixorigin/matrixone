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

package iscp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
)

const testDeadlockAlgo = "test-deadlock-algo"

func stubIndexConsumerTxnRunner() *gostub.Stubs {
	return gostub.Stub(&runTxnWithSqlContext, func(
		ctx context.Context,
		_ engine.Engine,
		_ client.TxnClient,
		cnUUID string,
		accountID uint32,
		duration time.Duration,
		resolveVariableFunc func(string, bool, bool) (interface{}, error),
		data any,
		fn func(*sqlexec.SqlProcess, any) error,
	) error {
		txnCtx := context.WithValue(ctx, defines.TenantIDKey{}, accountID)
		txnCtx, cancel := context.WithTimeout(txnCtx, duration)
		defer cancel()
		return fn(sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(
			txnCtx, cnUUID, nil, accountID, resolveVariableFunc,
		)), data)
	})
}

type flushEveryRowHooks struct{}

func (flushEveryRowHooks) NewSqlWriter(JobID, *ConsumerInfo, *plan.TableDef, []*plan.IndexDef) (IndexSqlWriter, error) {
	return &flushEveryRowWriter{}, nil
}

func (flushEveryRowHooks) Run(c *IndexConsumer, ctx context.Context, errch chan error, r DataRetriever) {
	runIndex(c, ctx, errch, r)
}

type flushEveryRowWriter struct {
	rows      int
	seq       int
	toSqlErr  error
	failAtSeq int
	neverFull bool
}

func (w *flushEveryRowWriter) CheckLastOp(string) bool { return true }

func (w *flushEveryRowWriter) Upsert(context.Context, []any) error {
	w.rows++
	return nil
}

func (w *flushEveryRowWriter) Insert(context.Context, []any) error {
	w.rows++
	return nil
}

func (w *flushEveryRowWriter) Delete(context.Context, []any) error {
	w.rows++
	return nil
}

func (w *flushEveryRowWriter) Full() bool { return w.rows > 0 && !w.neverFull }

func (w *flushEveryRowWriter) ToSql() ([]byte, error) {
	if w.toSqlErr != nil {
		return nil, w.toSqlErr
	}
	if w.failAtSeq > 0 && w.seq+1 == w.failAtSeq {
		return nil, fmt.Errorf("flush failure at sql-%d", w.failAtSeq)
	}
	w.seq++
	return []byte(fmt.Sprintf("sql-%d", w.seq)), nil
}

func (w *flushEveryRowWriter) Reset() { w.rows = 0 }

func (w *flushEveryRowWriter) Empty() bool { return w.rows == 0 }

func (w *flushEveryRowWriter) SnapshotTarget() (string, string) { return "db", "sink" }

const testSnapshotDelete = "DELETE FROM `db`.`sink` LIMIT 8192"
const testSnapshotRemaining = "SELECT 1 FROM `db`.`sink` LIMIT 1"

func snapshotRowsRemain() executor.Result {
	rows := batch.NewWithSize(0)
	rows.SetRowCount(1)
	return executor.Result{Batches: []*batch.Batch{rows}}
}

func init() {
	Register(testDeadlockAlgo, flushEveryRowHooks{})
}

type MockRetriever struct {
	insertBatch     *AtomicBatch
	deleteBatch     *AtomicBatch
	noMoreData      bool
	dtype           int8
	updateWatermark func(context.Context, string, client.TxnOperator) error
}

func (r *MockRetriever) Next() *ISCPData {
	logutil.Infof("TxRetriever Next()")
	if !r.noMoreData {
		r.noMoreData = true
		d := &ISCPData{insertBatch: r.insertBatch, deleteBatch: r.deleteBatch, noMoreData: false, err: nil}
		d.Set(0) // never close
		return d
	}
	d := &ISCPData{insertBatch: nil, deleteBatch: nil, noMoreData: r.noMoreData, err: nil}
	d.Set(0) // never close
	return d
}

func (r *MockRetriever) UpdateWatermark(ctx context.Context, cnUUID string, txn client.TxnOperator) error {
	logutil.Infof("TxnRetriever.UpdateWatermark()")
	if r.updateWatermark != nil {
		return r.updateWatermark(ctx, cnUUID, txn)
	}
	return nil
}

func (r *MockRetriever) GuardSnapshot(context.Context, string, client.TxnOperator) error {
	return nil
}

func (r *MockRetriever) GetDataType() int8 {
	return r.dtype
}

func (r *MockRetriever) GetAccountID() uint32 {
	return uint32(0)
}

func (r *MockRetriever) GetTableID() uint64 {
	return uint64(0)
}

var _ DataRetriever = new(MockRetriever)

type blockingAfterFirstRetriever struct {
	first   *ISCPData
	errCh   chan error
	errOnce sync.Once
	err     error
	dtype   int8
}

func (r *blockingAfterFirstRetriever) Next() *ISCPData {
	if r.first != nil {
		data := r.first
		r.first = nil
		return data
	}
	err := <-r.errCh
	return &ISCPData{noMoreData: true, err: err}
}

func (r *blockingAfterFirstRetriever) UpdateWatermark(context.Context, string, client.TxnOperator) error {
	return nil
}

func (r *blockingAfterFirstRetriever) GuardSnapshot(context.Context, string, client.TxnOperator) error {
	return nil
}

func (r *blockingAfterFirstRetriever) GetDataType() int8 { return r.dtype }
func (r *blockingAfterFirstRetriever) GetAccountID() uint32 {
	return 0
}
func (r *blockingAfterFirstRetriever) GetTableID() uint64 {
	return 0
}
func (r *blockingAfterFirstRetriever) SetError(err error) {
	r.errOnce.Do(func() {
		r.err = err
		r.errCh <- err
	})
}

var _ DataRetriever = new(blockingAfterFirstRetriever)

func newTestTableDef(pkName string, pkType types.T, vecColName string, vecType types.T, vecWidth int32) *plan.TableDef {
	return &plan.TableDef{
		Name: "test_orig_tbl",
		Name2ColIndex: map[string]int32{
			pkName:     0,
			vecColName: 1,
			"dummy":    2, // Add another col to make sure pk/vec col indices are used
		},
		Cols: []*plan.ColDef{
			{Name: pkName, Typ: plan.Type{Id: int32(pkType)}},
			{Name: vecColName, Typ: plan.Type{Id: int32(vecType), Width: vecWidth}},
			{Name: "dummy", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{pkName},
			PkeyColName: pkName,
		},
		Indexes: []*plan.IndexDef{
			{
				IndexName:          "hnsw_idx",
				TableExist:         true,
				IndexAlgo:          catalog.MoIndexHnswAlgo.ToString(),
				IndexAlgoTableType: catalog.Hnsw_TblType_Metadata,
				IndexTableName:     "meta_tbl",
				Parts:              []string{vecColName},
				IndexAlgoParams:    `{"m":"16","ef_construction":"200","ef_search":"100","op_type":"vector_l2_ops"}`,
			},
			{
				IndexName:          "hnsw_idx",
				TableExist:         true,
				IndexAlgo:          catalog.MoIndexHnswAlgo.ToString(),
				IndexAlgoTableType: catalog.Hnsw_TblType_Storage,
				IndexTableName:     "storage_tbl",
				Parts:              []string{vecColName},
				IndexAlgoParams:    `{"m":"16","ef_construction":"200","ef_search":"100","op_type":"vector_l2_ops"}`,
			},
		},
	}
}

func newTestIvfTableDef(pkName string, pkType types.T, vecColName string, vecType types.T, vecWidth int32) *plan.TableDef {
	return &plan.TableDef{
		Name: "test_orig_tbl",
		Name2ColIndex: map[string]int32{
			pkName:     0,
			vecColName: 1,
			"dummy":    2, // Add another col to make sure pk/vec col indices are used
		},
		Cols: []*plan.ColDef{
			{Name: pkName, Typ: plan.Type{Id: int32(pkType)}},
			{Name: vecColName, Typ: plan.Type{Id: int32(vecType), Width: vecWidth}},
			{Name: "dummy", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{pkName},
			PkeyColName: pkName,
		},
		Indexes: []*plan.IndexDef{
			{
				IndexName:          "ivf_idx",
				TableExist:         true,
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Metadata,
				IndexTableName:     "meta_tbl",
				Parts:              []string{vecColName},
				IndexAlgoParams:    `{"lists":"16","op_type":"vector_l2_ops"}`,
			},
			{
				IndexName:          "ivf_idx",
				TableExist:         true,
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Centroids,
				IndexTableName:     "centriods",
				Parts:              []string{vecColName},
				IndexAlgoParams:    `{"lists":"16","op_type":"vector_l2_ops"}`,
			},
			{
				IndexName:          "ivf_idx",
				TableExist:         true,
				IndexAlgo:          catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexAlgoTableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
				IndexTableName:     "entries",
				Parts:              []string{vecColName},
				IndexAlgoParams:    `{"lists":"16","op_type":"vector_l2_ops"}`,
			},
		},
	}
}

func newTestIvfConsumerInfo() *ConsumerInfo {
	return &ConsumerInfo{
		ConsumerType: 0,
		DBName:       "test_db",
		TableName:    "test_tbl",
		IndexName:    "ivf_idx",
	}
}

func newTestConsumerInfo() *ConsumerInfo {
	return &ConsumerInfo{
		ConsumerType: 0,
		DBName:       "test_db",
		TableName:    "test_tbl",
		IndexName:    "hnsw_idx",
	}
}

func newTestJobID() JobID {
	return JobID{
		DBName:    "test_db",
		TableName: "test_tbl",
		JobName:   "index_hnsw_idx",
	}
}

func TestConsumer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sqls := make([]string, 0, 1)
	stub1 := gostub.Stub(&ExecWithResult, func(_ context.Context, sql string, _ string, _ client.TxnOperator) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{AffectedRows: 1}, nil
	})
	defer stub1.Reset()

	r := &MockRetriever{
		insertBatch: nil,
		deleteBatch: nil,
		noMoreData:  true,
		dtype:       ISCPDataType_Snapshot,
	}

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 4)
	cnUUID := "a-b-c-d"
	info := newTestIvfConsumerInfo()
	job := newTestJobID()

	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()

	consumer, err := NewConsumer(cnUUID, nil, nil, tblDef, job, info)
	require.NoError(t, err)
	err = consumer.Consume(ctx, r)
	require.NoError(t, err)
}

func TestRunIndexSnapshotResetFailureStopsBeforeWriting(t *testing.T) {
	failure := errors.New("snapshot reset failed")
	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()
	calls := 0
	stubExec := gostub.Stub(&ExecWithResult, func(_ context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
		calls++
		switch calls {
		case 1:
			require.Equal(t, testSnapshotDelete, sql)
			return executor.Result{}, nil
		case 2:
			require.Equal(t, testSnapshotRemaining, sql)
			return snapshotRowsRemain(), nil
		}
		require.Equal(t, testSnapshotDelete, sql)
		return executor.Result{}, failure
	})
	defer stubExec.Reset()
	consumer := &IndexConsumer{sqlWriter: &flushEveryRowWriter{}, sqlBufSendCh: make(chan []byte, 1)}
	consumer.sqlBufSendCh <- []byte("row batch")
	close(consumer.sqlBufSendCh)
	errs := make(chan error, 1)
	runIndex(consumer, context.Background(), errs, &MockRetriever{dtype: ISCPDataType_Snapshot})
	require.ErrorIs(t, <-errs, failure)
	require.Equal(t, 3, calls)
}

func TestRunIndexSnapshotResetCompletesBeforeWriting(t *testing.T) {
	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()
	var sqls []string
	stubExec := gostub.Stub(&ExecWithResult, func(_ context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
		sqls = append(sqls, sql)
		if len(sqls) == 2 && sql == testSnapshotRemaining {
			return snapshotRowsRemain(), nil
		}
		return executor.Result{}, nil
	})
	defer stubExec.Reset()
	consumer := &IndexConsumer{sqlWriter: &flushEveryRowWriter{}, sqlBufSendCh: make(chan []byte, 1)}
	consumer.sqlBufSendCh <- []byte("row batch")
	close(consumer.sqlBufSendCh)
	errs := make(chan error, 1)
	runIndex(consumer, context.Background(), errs, &MockRetriever{dtype: ISCPDataType_Snapshot})
	require.Empty(t, errs)
	require.Equal(t, []string{testSnapshotDelete, testSnapshotRemaining, testSnapshotDelete, testSnapshotRemaining, "row batch"}, sqls)
}

func TestIndexConsumerConsumeReturnsExecErrorAfterRunnerExit(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	injectedErr := errors.New("injected index SQL failure")
	stub1 := gostub.Stub(&ExecWithResult, func(_ context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
		if sql == testSnapshotDelete || sql == testSnapshotRemaining {
			return executor.Result{}, nil
		}
		return executor.Result{}, injectedErr
	})
	defer stub1.Reset()

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	cnUUID := "a-b-c-d"
	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()

	consumer := &IndexConsumer{
		cnUUID:    cnUUID,
		info:      newTestIvfConsumerInfo(),
		tableDef:  tblDef,
		sqlWriter: &flushEveryRowWriter{},
		rowdata:   make([]any, len(tblDef.Cols)),
		rowdelete: make([]any, 1),
		algo:      testDeadlockAlgo,
	}

	bat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(2, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2}),
			testutil.NewVector(2, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}, {0.3, 0.4}}),
			testutil.NewVector(2, types.T_int32.ToType(), proc.Mp(), false, []int32{1, 2}),
		}, nil)
	defer bat.Clean(proc.Mp())

	insertAtomicBat := &AtomicBatch{
		Mp:      nil,
		Batches: []*batch.Batch{bat},
		Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}

	output := &MockRetriever{
		dtype:       ISCPDataType_Snapshot,
		insertBatch: insertAtomicBat,
		deleteBatch: nil,
		noMoreData:  false,
	}

	done := make(chan error, 1)
	go func() {
		done <- consumer.Consume(ctx, output)
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, injectedErr)
	case <-ctx.Done():
		t.Fatal("Consume deadlocked after index SQL executor returned an error")
	}
}

func TestIndexConsumerSinkTailReturnsFinalFlushError(t *testing.T) {
	ctx := context.Background()
	injectedErr := errors.New("final flush failure")
	emptyBatch := &AtomicBatch{
		Rows: btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}

	consumer := &IndexConsumer{
		sqlBufSendCh: make(chan []byte, 1),
		sqlWriter: &flushEveryRowWriter{
			rows:     1,
			toSqlErr: injectedErr,
		},
	}

	err := consumer.sinkTail(ctx, make(chan error, 1), emptyBatch, emptyBatch)
	require.ErrorIs(t, err, injectedErr)
}

func TestIndexConsumerSendSqlReturnsContextErrorWhenBlocked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	consumer := &IndexConsumer{
		sqlBufSendCh: make(chan []byte),
	}
	err := consumer.sendSql(ctx, make(chan error, 1), &flushEveryRowWriter{rows: 1})
	require.ErrorIs(t, err, context.Canceled)
}

func TestIndexConsumerSendSqlCtxFaultReturnsContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fault.Enable()
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_ISCPCancelLongBeforeSend, ":::", "wait", 0, "", false))
	require.NoError(t, fault.AddFaultPoint(ctx, "get-send-waiters", ":::", "getwaiters", 0, objectio.FJ_ISCPCancelLongBeforeSend, false))

	consumer := &IndexConsumer{
		info:         newTestIvfConsumerInfo(),
		sqlBufSendCh: make(chan []byte),
	}
	done := make(chan error, 1)
	go func() {
		done <- consumer.sendSql(ctx, make(chan error, 1), &flushEveryRowWriter{rows: 1})
	}()

	require.Eventually(t, func() bool {
		cnt, _, ok := fault.TriggerFault("get-send-waiters")
		return ok && cnt == 1
	}, time.Second, 10*time.Millisecond)

	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("sendSql stayed blocked in ctx-aware fault wait after context cancellation")
	}
}

func TestIndexConsumerSendSqlCtxFaultMatchesIndexName(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	info := newTestIvfConsumerInfo()
	key := objectio.FJ_ISCPCancelLongBeforeSend + ":" + info.IndexName
	waitersKey := "get-send-index-waiters"

	fault.Enable()
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(ctx, key, ":::", "wait", 0, "", false))
	require.NoError(t, fault.AddFaultPoint(ctx, waitersKey, ":::", "getwaiters", 0, key, false))

	consumer := &IndexConsumer{
		info:         info,
		sqlBufSendCh: make(chan []byte),
	}
	done := make(chan error, 1)
	go func() {
		done <- consumer.sendSql(ctx, make(chan error, 1), &flushEveryRowWriter{rows: 1})
	}()

	require.Eventually(t, func() bool {
		cnt, _, ok := fault.TriggerFault(waitersKey)
		return ok && cnt == 1
	}, time.Second, 10*time.Millisecond)

	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("sendSql stayed blocked in index-specific ctx-aware fault wait after context cancellation")
	}
}

func TestRunIndexBeforeExecCtxFaultReturnsContextError(t *testing.T) {
	for _, dtype := range []int8{ISCPDataType_Snapshot, ISCPDataType_Tail} {
		t.Run(fmt.Sprintf("type-%d", dtype), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			info := newTestIvfConsumerInfo()
			key := objectio.FJ_ISCPCancelLongBeforeExec + ":" + info.IndexName
			waitersKey := fmt.Sprintf("get-before-exec-waiters-%d", dtype)

			fault.Enable()
			defer fault.Disable()
			require.NoError(t, fault.AddFaultPoint(ctx, key, ":::", "wait", 0, "", false))
			require.NoError(t, fault.AddFaultPoint(ctx, waitersKey, ":::", "getwaiters", 0, key, false))

			stubRunTxn := gostub.Stub(&runTxnWithSqlContext, func(
				ctx context.Context,
				_ engine.Engine,
				_ client.TxnClient,
				cnUUID string,
				accountID uint32,
				_ time.Duration,
				resolveVariableFunc func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error),
				cbdata any,
				f func(sqlproc *sqlexec.SqlProcess, data any) error,
			) error {
				sqlproc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(ctx, cnUUID, nil, accountID, resolveVariableFunc))
				return f(sqlproc, cbdata)
			})
			defer stubRunTxn.Reset()

			consumer := &IndexConsumer{
				info:         info,
				sqlWriter:    &flushEveryRowWriter{},
				sqlBufSendCh: make(chan []byte),
			}
			stubExec := gostub.Stub(&ExecWithResult, func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
				return executor.Result{}, nil
			})
			defer stubExec.Reset()
			retriever := &MockRetriever{dtype: dtype}
			errch := make(chan error, 2)
			done := make(chan struct{})
			go func() {
				runIndex(consumer, ctx, errch, retriever)
				close(done)
			}()

			consumer.sqlBufSendCh <- []byte("select 1")
			require.Eventually(t, func() bool {
				cnt, _, ok := fault.TriggerFault(waitersKey)
				return ok && cnt == 1
			}, time.Second, 10*time.Millisecond)

			cancel()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("runIndex stayed blocked in before-exec ctx-aware fault wait after context cancellation")
			}
			require.ErrorIs(t, <-errch, context.Canceled)
		})
	}
}

func TestIndexConsumerWorkerErrorCancelsBlockedNext(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	execErr := errors.New("worker failed after first chunk")
	stubExec := gostub.Stub(&ExecWithResult, func(_ context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
		if sql == testSnapshotDelete || sql == testSnapshotRemaining {
			return executor.Result{}, nil
		}
		return executor.Result{}, execErr
	})
	defer stubExec.Reset()
	stubRunTxn := gostub.Stub(&runTxnWithSqlContext, func(
		ctx context.Context,
		_ engine.Engine,
		_ client.TxnClient,
		cnUUID string,
		accountID uint32,
		_ time.Duration,
		resolveVariableFunc func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error),
		cbdata any,
		f func(sqlproc *sqlexec.SqlProcess, data any) error,
	) error {
		sqlproc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(ctx, cnUUID, nil, accountID, resolveVariableFunc))
		return f(sqlproc, cbdata)
	})
	defer stubRunTxn.Reset()

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	consumer := &IndexConsumer{
		cnUUID:    "a-b-c-d",
		info:      newTestIvfConsumerInfo(),
		tableDef:  tblDef,
		sqlWriter: &flushEveryRowWriter{},
		rowdata:   make([]any, len(tblDef.Cols)),
		algo:      testDeadlockAlgo,
	}

	bat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(1, types.T_int64.ToType(), proc.Mp(), false, []int64{1}),
			testutil.NewVector(1, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}}),
			testutil.NewVector(1, types.T_int32.ToType(), proc.Mp(), false, []int32{1}),
		}, nil)
	defer bat.Clean(proc.Mp())

	first := &ISCPData{
		insertBatch: &AtomicBatch{
			Batches: []*batch.Batch{bat},
			Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
		},
		noMoreData: false,
	}
	first.Set(0)
	retriever := &blockingAfterFirstRetriever{
		first: first,
		errCh: make(chan error, 1),
		dtype: ISCPDataType_Snapshot,
	}

	done := make(chan error, 1)
	go func() {
		done <- consumer.Consume(ctx, retriever)
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, execErr)
	case <-ctx.Done():
		t.Fatal("Consume stayed blocked in DataRetriever.Next after worker failure")
	}
}

func TestIndexConsumerCanceledContextReturnsErrorWithEmptyWriter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	consumer := &IndexConsumer{
		sqlWriter: &flushEveryRowWriter{},
		algo:      testDeadlockAlgo,
	}
	retriever := &MockRetriever{
		dtype:      ISCPDataType_Snapshot,
		noMoreData: true,
	}

	err := consumer.Consume(ctx, retriever)
	require.ErrorIs(t, err, context.Canceled)
}

type notifyingDataRetriever struct {
	*DataRetrieverImpl
	enteredNext chan struct{}
}

func (r *notifyingDataRetriever) Next() *ISCPData {
	close(r.enteredNext)
	return r.DataRetrieverImpl.Next()
}

func TestIndexConsumerContextCancelUnblocksRetrieverNext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// This test supplies no rows or transaction client. Let the snapshot
	// reset complete without issuing SQL, even if the writer starts first.
	defer gostub.StubFunc(&runTxnWithSqlContext, nil).Reset()

	consumer := &IndexConsumer{
		sqlWriter: &flushEveryRowWriter{},
		algo:      testDeadlockAlgo,
	}
	retriever := &notifyingDataRetriever{
		DataRetrieverImpl: NewDataRetriever(ctx, 0, 0, "job", 0, &JobStatus{}, 0, ISCPDataType_Snapshot),
		enteredNext:       make(chan struct{}),
	}

	done := make(chan error, 1)
	go func() {
		done <- consumer.Consume(ctx, retriever)
	}()

	select {
	case <-retriever.enteredNext:
	case <-time.After(2 * time.Second):
		t.Fatal("Consume did not reach DataRetriever.Next")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Consume stayed blocked in DataRetriever.Next after context cancellation")
	}
}

func TestIndexConsumerInFlightSnapshotExecUsesParentContext(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stubExec := gostub.Stub(&ExecWithResult, func(execCtx context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
		if sql == testSnapshotDelete || sql == testSnapshotRemaining {
			return executor.Result{}, nil
		}
		cancel()
		select {
		case <-execCtx.Done():
			return executor.Result{}, execCtx.Err()
		case <-time.After(time.Second):
			return executor.Result{}, errors.New("sql execution context was not canceled")
		}
	})
	defer stubExec.Reset()

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()
	consumer := &IndexConsumer{
		cnUUID:    "a-b-c-d",
		info:      newTestIvfConsumerInfo(),
		tableDef:  tblDef,
		sqlWriter: &flushEveryRowWriter{},
		rowdata:   make([]any, len(tblDef.Cols)),
		algo:      testDeadlockAlgo,
	}

	bat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(1, types.T_int64.ToType(), proc.Mp(), false, []int64{1}),
			testutil.NewVector(1, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}}),
			testutil.NewVector(1, types.T_int32.ToType(), proc.Mp(), false, []int32{1}),
		}, nil)
	defer bat.Clean(proc.Mp())

	insertAtomicBat := &AtomicBatch{
		Batches: []*batch.Batch{bat},
		Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}
	retriever := &MockRetriever{
		dtype:       ISCPDataType_Snapshot,
		insertBatch: insertAtomicBat,
	}

	err := consumer.Consume(ctx, retriever)
	require.ErrorIs(t, err, context.Canceled)
}

func TestIndexConsumerTailFinalizationUsesParentContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()
	consumer := &IndexConsumer{
		cnUUID:    "a-b-c-d",
		info:      newTestIvfConsumerInfo(),
		tableDef:  tblDef,
		sqlWriter: &flushEveryRowWriter{},
		rowdata:   make([]any, len(tblDef.Cols)),
		rowdelete: make([]any, 1),
		algo:      testDeadlockAlgo,
	}

	insertAtomicBat := &AtomicBatch{
		Rows: btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}
	deleteAtomicBat := &AtomicBatch{
		Rows: btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}
	retriever := &MockRetriever{
		dtype:       ISCPDataType_Tail,
		insertBatch: insertAtomicBat,
		deleteBatch: deleteAtomicBat,
	}
	retriever.updateWatermark = func(watermarkCtx context.Context, _ string, _ client.TxnOperator) error {
		cancel()
		select {
		case <-watermarkCtx.Done():
			return watermarkCtx.Err()
		case <-time.After(time.Second):
			return errors.New("watermark context was not canceled")
		}
	}

	err := consumer.Consume(ctx, retriever)
	require.ErrorIs(t, err, context.Canceled)
}

func TestDataRetrieverSetNextBatchRejectsCanceledRetriever(t *testing.T) {
	ctx := context.Background()
	status := &JobStatus{}
	retriever := NewDataRetriever(ctx, 0, 0, "job", 0, status, 0, ISCPDataType_Snapshot)
	retriever.SetError(errors.New("consumer failed"))

	data := &ISCPData{
		insertBatch: &AtomicBatch{
			Rows: btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
		},
	}
	data.Set(1)

	accepted := retriever.SetNextBatch(data)
	require.False(t, accepted)
	data.Done()
	require.Nil(t, data.insertBatch)
}

func TestDataRetrieverCanceledWatermarkAndIsCanceledErrorPath(t *testing.T) {
	ctx := context.Background()
	retriever := NewDataRetriever(ctx, 0, 0, "job", 0, &JobStatus{}, 0, ISCPDataType_Tail)
	cancelErr := errors.New("consumer canceled")
	retriever.Cancel(cancelErr)

	require.True(t, retriever.IsCanceled())
	require.ErrorIs(t, retriever.UpdateWatermark(ctx, "", nil), cancelErr)
}

func TestDataRetrieverStatusJSONAndAccessors(t *testing.T) {
	status := &JobStatus{
		LSN:       7,
		Stage:     JobStage_Running,
		ErrorCode: 1,
		ErrorMsg:  "failed",
	}
	statusJSON, err := MarshalJobStatus(status)
	require.NoError(t, err)
	statusByteJSON, err := types.ParseStringToByteJson(statusJSON)
	require.NoError(t, err)
	encodedStatusJSON, err := types.EncodeJson(statusByteJSON)
	require.NoError(t, err)

	decoded, err := UnmarshalJobStatus(encodedStatusJSON)
	require.NoError(t, err)
	require.Equal(t, status.LSN, decoded.LSN)
	require.Equal(t, status.Stage, decoded.Stage)
	require.Equal(t, status.ErrorCode, decoded.ErrorCode)
	require.Equal(t, status.ErrorMsg, decoded.ErrorMsg)

	retriever := NewDataRetriever(context.Background(), 42, 99, "job", 3, status, 11, ISCPDataType_Tail)
	require.Equal(t, int8(ISCPDataType_Tail), retriever.GetDataType())
	require.Equal(t, uint32(42), retriever.GetAccountID())
	require.Equal(t, uint64(99), retriever.GetTableID())
}

func TestDataRetrieverPublishesSnapshotWatermark(t *testing.T) {
	status := &JobStatus{To: types.BuildTS(10, 1)}
	retriever := NewDataRetriever(context.Background(), 7, 8, "job", 9, status, 11, ISCPDataType_Snapshot)
	stub := gostub.Stub(&ExecWithResult, func(_ context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
		require.Contains(t, sql, "job_state = 2")
		require.Contains(t, sql, "10-1")
		return executor.Result{AffectedRows: 1}, nil
	})
	defer stub.Reset()
	require.NoError(t, retriever.UpdateWatermark(context.Background(), "", nil))
	require.Equal(t, uint64(11), status.LSN)
}

func TestDataRetrieverUpdateWatermarkTailUsesExecWithResult(t *testing.T) {
	ctx := context.Background()
	status := &JobStatus{To: types.BuildTS(10, 1)}
	retriever := NewDataRetriever(ctx, 7, 8, "job", 9, status, 11, ISCPDataType_Tail)

	var execSQL string
	stubExec := gostub.Stub(&ExecWithResult, func(execCtx context.Context, sql string, cnUUID string, txn client.TxnOperator) (executor.Result, error) {
		execSQL = sql
		require.Equal(t, "cn", cnUUID)
		require.Equal(t, catalog.System_Account, execCtx.Value(defines.TenantIDKey{}))
		return executor.Result{AffectedRows: 1}, nil
	})
	defer stubExec.Reset()

	require.NoError(t, retriever.UpdateWatermark(ctx, "cn", nil))
	require.Equal(t, uint64(11), status.LSN)
	require.Contains(t, execSQL, "UPDATE mo_catalog.mo_iscp_log")
	require.Contains(t, execSQL, "job")
}

func TestDataRetrieverUpdateWatermarkRejectsStaleJob(t *testing.T) {
	retriever := NewDataRetriever(context.Background(), 7, 8, "job", 9, &JobStatus{}, 11, ISCPDataType_Tail)
	stub := gostub.Stub(&ExecWithResult, func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
		return executor.Result{}, nil
	})
	defer stub.Reset()
	require.ErrorContains(t, retriever.UpdateWatermark(context.Background(), "cn", nil), "affected 0 rows")
}

func TestDataRetrieverUpdateWatermarkTailExecError(t *testing.T) {
	expected := errors.New("watermark update failed")
	retriever := NewDataRetriever(context.Background(), 7, 8, "job", 9, &JobStatus{}, 11, ISCPDataType_Tail)
	stubExec := gostub.Stub(&ExecWithResult, func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
		return executor.Result{}, expected
	})
	defer stubExec.Reset()

	require.ErrorIs(t, retriever.UpdateWatermark(context.Background(), "cn", nil), expected)
}

func TestISCPDataCloseReleasesBothBatches(t *testing.T) {
	data := &ISCPData{
		insertBatch: &AtomicBatch{
			Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
			Batches: []*batch.Batch{},
		},
		deleteBatch: &AtomicBatch{
			Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
			Batches: []*batch.Batch{},
		},
	}

	data.Close()

	require.Nil(t, data.insertBatch)
	require.Nil(t, data.deleteBatch)

	var nilData *ISCPData
	require.NotPanics(t, nilData.Close)
}

func TestDataRetrieverSetNextBatchDoesNotQueueAfterContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	status := &JobStatus{}
	retriever := NewDataRetriever(ctx, 0, 0, "job", 0, status, 0, ISCPDataType_Snapshot)
	cancel()

	data := &ISCPData{
		insertBatch: &AtomicBatch{
			Rows: btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
		},
	}
	data.Set(1)

	accepted := retriever.SetNextBatch(data)

	require.False(t, accepted)
	data.Done()
	require.Nil(t, data.insertBatch)
	select {
	case queued := <-retriever.insertDataCh:
		require.Nil(t, queued)
	default:
	}
}

func TestIndexConsumerTerminalFlushErrorDoesNotCloseChannel(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := context.Background()
	errch := make(chan error, 2)

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	consumer := &IndexConsumer{
		sqlBufSendCh: make(chan []byte),
		sqlWriter:    &flushEveryRowWriter{failAtSeq: 1, neverFull: true},
		rowdata:      make([]any, len(tblDef.Cols)),
	}

	bat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(1, types.T_int64.ToType(), proc.Mp(), false, []int64{1}),
			testutil.NewVector(1, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}}),
			testutil.NewVector(1, types.T_int32.ToType(), proc.Mp(), false, []int32{1}),
		}, nil)
	defer bat.Clean(proc.Mp())

	insertAtomicBat := &AtomicBatch{
		Batches: []*batch.Batch{bat},
		Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}

	done := consumer.processISCPData(ctx, &ISCPData{
		insertBatch: insertAtomicBat,
		deleteBatch: nil,
		noMoreData:  false,
	}, ISCPDataType_Snapshot, errch)
	require.False(t, done)

	done = consumer.processISCPData(ctx, &ISCPData{
		noMoreData: true,
	}, ISCPDataType_Snapshot, errch)
	require.True(t, done)

	select {
	case err := <-errch:
		require.ErrorContains(t, err, "flush failure at sql-1")
	default:
		t.Fatal("terminal flush failure was not reported")
	}

	select {
	case _, ok := <-consumer.sqlBufSendCh:
		require.True(t, ok, "terminal flush failure must not close sqlBufSendCh as a clean EOF")
	default:
	}
}

func TestIndexConsumerTailProducerErrorRollsBackPartialSQL(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	sqls := make([]string, 0, 1)
	watermarkAdvanced := false
	var callbackErr error

	stubExec := gostub.Stub(&ExecWithResult, func(_ context.Context, sql string, _ string, _ client.TxnOperator) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	})
	defer stubExec.Reset()

	stubRunTxn := gostub.Stub(&runTxnWithSqlContext, func(
		ctx context.Context,
		_ engine.Engine,
		_ client.TxnClient,
		cnUUID string,
		accountID uint32,
		_ time.Duration,
		resolveVariableFunc func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error),
		cbdata any,
		f func(sqlproc *sqlexec.SqlProcess, data any) error,
	) error {
		sqlproc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(ctx, cnUUID, nil, accountID, resolveVariableFunc))
		callbackErr = f(sqlproc, cbdata)
		return callbackErr
	})
	defer stubRunTxn.Reset()

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	consumer := &IndexConsumer{
		cnUUID:    "a-b-c-d",
		info:      newTestIvfConsumerInfo(),
		tableDef:  tblDef,
		sqlWriter: &flushEveryRowWriter{toSqlErr: nil, failAtSeq: 2},
		rowdata:   make([]any, len(tblDef.Cols)),
		rowdelete: make([]any, 1),
		algo:      testDeadlockAlgo,
	}

	bat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(2, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2}),
			testutil.NewVector(2, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}, {0.3, 0.4}}),
			testutil.NewVector(2, types.T_int32.ToType(), proc.Mp(), false, []int32{1, 2}),
		}, nil)
	defer bat.Clean(proc.Mp())

	insertAtomicBat := &AtomicBatch{
		Batches: []*batch.Batch{bat},
		Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}
	fromTs := types.BuildTS(1, 0)
	insertAtomicBat.Rows.Set(AtomicBatchRow{Ts: fromTs, Pk: []byte{1}, Offset: 0, Src: bat})
	insertAtomicBat.Rows.Set(AtomicBatchRow{Ts: fromTs, Pk: []byte{2}, Offset: 1, Src: bat})
	emptyDeleteBatch := &AtomicBatch{
		Rows: btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}

	output := &MockRetriever{
		dtype:       ISCPDataType_Tail,
		insertBatch: insertAtomicBat,
		deleteBatch: emptyDeleteBatch,
	}
	output.updateWatermark = func(context.Context, string, client.TxnOperator) error {
		watermarkAdvanced = true
		return nil
	}

	err := consumer.Consume(ctx, output)
	require.Error(t, err)
	require.ErrorContains(t, err, "flush failure at sql-2")
	require.ErrorContains(t, callbackErr, "flush failure at sql-2")
	require.Equal(t, []string{"sql-1"}, sqls)
	require.False(t, watermarkAdvanced, "tail producer failure must not advance watermark")
}

func TestIvfSnapshot(t *testing.T) {

	proc := testutil.NewProcess(t)

	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sqls := make([]string, 0, 1)
	stub1 := gostub.Stub(&ExecWithResult, func(_ context.Context, sql string, _ string, _ client.TxnOperator) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	})
	defer stub1.Reset()

	/*
	   sqlexecstub := gostub.Stub(&sqlExecutorFactory, mockSqlExecutorFactory)
	   defer sqlexecstub.Reset()
	*/

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	cnUUID := "a-b-c-d"
	info := newTestIvfConsumerInfo()
	job := newTestJobID()
	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()

	t.Run("snapshot", func(t *testing.T) {
		consumer, err := NewConsumer(cnUUID, nil, nil, tblDef, job, info)
		require.NoError(t, err)

		mp := mpool.MustNewZeroNoFixed()
		defer mpool.DeleteMPool(mp)

		bat := testutil.NewBatchWithVectors(
			[]*vector.Vector{
				testutil.NewVector(2, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2}),
				testutil.NewVector(2, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}, {0.3, 0.4}}),
				testutil.NewVector(2, types.T_int32.ToType(), proc.Mp(), false, []int32{1, 2}),
			}, nil)

		defer bat.Clean(mp)

		insertAtomicBat := &AtomicBatch{
			Mp:      nil,
			Batches: []*batch.Batch{bat},
			Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
		}

		output := &MockRetriever{
			dtype:       ISCPDataType_Snapshot,
			insertBatch: insertAtomicBat,
			deleteBatch: nil,
			noMoreData:  false,
		}
		err = consumer.Consume(ctx, output)
		require.NoError(t, err)
		require.Len(t, sqls, 3)
		require.Equal(t, "DELETE FROM `test_db`.`entries` LIMIT 8192", sqls[0])
		require.Equal(t, "SELECT 1 FROM `test_db`.`entries` LIMIT 1", sqls[1])
		sql := sqls[2]
		expected := "REPLACE INTO `test_db`.`entries` (`__mo_index_centroid_fk_version`, `__mo_index_centroid_fk_id`, `__mo_index_pri_col`, `__mo_index_centroid_fk_entry`) WITH centroid as (SELECT * FROM `test_db`.`centriods` WHERE `__mo_index_centroid_version` = (SELECT CAST(__mo_index_val as BIGINT) FROM `test_db`.`meta_tbl` WHERE `__mo_index_key` = 'version') ), src as (SELECT CAST(column_0 as BIGINT) as `src0`, CAST(column_1 as VECF32(2)) as `src1` FROM (VALUES ROW(1,CAST('[0.1, 0.2]' as VECF32(2))),ROW(2,CAST('[0.3, 0.4]' as VECF32(2)))) as __mo_iscp_values) SELECT `__mo_index_centroid_version`, `__mo_index_centroid_id`, src0, src1 FROM src CENTROIDX('vector_l2_ops') JOIN centroid using (`__mo_index_centroid`, `src1`)"

		require.Equal(t, string(sql), expected)

		sqls = sqls[:0]
		//fmt.Printf("Consume %p %v\n", consumer.(*IndexConsumer).exec.(*MockSQLExecutor).sqls, consumer.(*IndexConsumer).exec.(*MockSQLExecutor).sqls)
	})

	t.Run("noMoreData", func(t *testing.T) {
		sqls = sqls[:0]
		consumer, err := NewConsumer(cnUUID, nil, nil, tblDef, job, info)
		require.NoError(t, err)

		output := &MockRetriever{
			dtype:       ISCPDataType_Snapshot,
			insertBatch: nil,
			deleteBatch: nil,
			noMoreData:  true,
		}
		err = consumer.Consume(ctx, output)
		require.NoError(t, err)
		require.Equal(t, []string{"DELETE FROM `test_db`.`entries` LIMIT 8192", "SELECT 1 FROM `test_db`.`entries` LIMIT 1"}, sqls)
	})
}

func TestIvfTail(t *testing.T) {

	proc := testutil.NewProcess(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sqls := make([]string, 0, 1)
	stub1 := gostub.Stub(&ExecWithResult, func(_ context.Context, sql string, _ string, _ client.TxnOperator) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	})
	defer stub1.Reset()

	tblDef := newTestIvfTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	cnUUID := "a-b-c-d"
	info := newTestIvfConsumerInfo()
	job := newTestJobID()
	txnStub := stubIndexConsumerTxnRunner()
	defer txnStub.Reset()

	consumer, err := NewConsumer(cnUUID, nil, nil, tblDef, job, info)
	require.NoError(t, err)

	bat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(2, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2}),
			testutil.NewVector(2, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}, {0.3, 0.4}}),
			testutil.NewVector(2, types.T_int32.ToType(), proc.Mp(), false, []int64{1, 2}),
		}, nil)
	defer bat.Clean(proc.Mp())

	fromTs := types.BuildTS(1, 0)
	insertAtomicBat := &AtomicBatch{
		Mp:      nil,
		Batches: []*batch.Batch{bat},
		Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}
	insertAtomicBat.Rows.Set(AtomicBatchRow{Ts: fromTs, Pk: []byte{1}, Offset: 0, Src: bat})
	insertAtomicBat.Rows.Set(AtomicBatchRow{Ts: fromTs, Pk: []byte{2}, Offset: 1, Src: bat})

	delbat := testutil.NewBatchWithVectors(
		[]*vector.Vector{
			testutil.NewVector(2, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2}),
			testutil.NewVector(2, types.T_array_float32.ToType(), proc.Mp(), false, [][]float32{{0.1, 0.2}, {0.3, 0.4}}),
			testutil.NewVector(2, types.T_int32.ToType(), proc.Mp(), false, []int64{1, 2}),
		}, nil)

	defer delbat.Clean(proc.Mp())

	delfromTs := types.BuildTS(2, 0)
	delAtomicBat := &AtomicBatch{
		Mp:      nil,
		Batches: []*batch.Batch{delbat},
		Rows:    btree.NewBTreeGOptions(AtomicBatchRow.Less, btree.Options{Degree: 64}),
	}
	delAtomicBat.Rows.Set(AtomicBatchRow{Ts: delfromTs, Pk: []byte{1}, Offset: 0, Src: bat})
	delAtomicBat.Rows.Set(AtomicBatchRow{Ts: delfromTs, Pk: []byte{2}, Offset: 1, Src: bat})

	output := &MockRetriever{
		dtype:       ISCPDataType_Tail,
		insertBatch: insertAtomicBat,
		deleteBatch: delAtomicBat,
		noMoreData:  false,
	}

	err = consumer.Consume(ctx, output)
	require.NoError(t, err)

	//fmt.Printf("RES: %v\n", sqls)
	require.Equal(t, len(sqls), 2)

	row1 := []any{int64(1), []float32{0.1, 0.2}}
	row2 := []any{int64(2), []float32{0.3, 0.4}}

	writer, err := NewIvfflatSqlWriter("ivfflat", job, info, tblDef, tblDef.Indexes)
	require.NoError(t, err)
	writer.Insert(ctx, row1)
	writer.Insert(ctx, row2)
	writer.Delete(ctx, row1)
	writer.Delete(ctx, row2)
	expectedSqlBytes, _ := writer.ToSql()

	//fmt.Printf("EEEEEEEEEEEE %s %s\n", expectedSqlBytes, sqls[0])
	require.Equal(t, string(expectedSqlBytes), sqls[0])

}

func TestHnswConsumer(t *testing.T) {

	//proc := testutil.NewProcess(t)

	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sqls := make([]string, 0, 1)
	stub1 := gostub.Stub(&ExecWithResult, func(_ context.Context, sql string, _ string, _ client.TxnOperator) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	})
	defer stub1.Reset()

	tblDef := newTestTableDef("pk", types.T_int64, "vec", types.T_array_float32, 2)
	info := newTestConsumerInfo()
	job := newTestJobID()
	t.Run("HnswSqlWriter", func(t *testing.T) {

		row1 := []any{int64(1), []float32{0.1, 0.2}}
		row2 := []any{int64(2), []float32{0.3, 0.4}}

		writer, err := NewHnswSqlWriter("hnsw", job, info, tblDef, tblDef.Indexes)
		require.NoError(t, err)
		writer.Insert(ctx, row1)
		writer.Insert(ctx, row2)
		writer.Delete(ctx, row1)
		writer.Delete(ctx, row2)
		json, _ := writer.ToSql()

		expectedSqlBytes := `{"cdc":[{"t":"I","pk":1,"v":[0.1,0.2]},{"t":"I","pk":2,"v":[0.3,0.4]},{"t":"D","pk":1},{"t":"D","pk":2}]}`
		require.Equal(t, expectedSqlBytes, string(json))

	})
}
