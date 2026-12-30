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
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type iscpLogBatch struct {
	jobNames   []string
	jobIDs     []uint64
	jobSpecs   []string
	jobStatuss []string
	// watermarks mirrors the durable mo_iscp_log.watermark column, the
	// consumption boundary collectChangesCtxForJobs reads. An omitted entry
	// defaults to the zero TS a freshly registered row carries.
	watermarks []string
}

func TestGetJobSpecsReadsAcrossBatchesAndMatchesJobsByKey(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{"index_idx02"},
			jobIDs:     []uint64{2},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
			jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
		},
		{
			jobNames:   []string{"index_idx01"},
			jobIDs:     []uint64{3},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
			jobStatuss: []string{mustMarshalJobStatus(t, 33, JobStage_Init)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	jobSpecs, prevStatuses, _, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		nil,
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{101, 202},
		types.TS{},
		[]*JobStatus{{}, {}},
		[]uint64{3, 2},
	)
	require.NoError(t, err)
	require.Equal(t, "idx01", jobSpecs[0].IndexName)
	require.Equal(t, "idx02", jobSpecs[1].IndexName)
	require.Equal(t, uint64(33), prevStatuses[0].LSN)
	require.Equal(t, uint64(22), prevStatuses[1].LSN)
}

func TestGetJobSpecsEscapesJobNameLiteral(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	jobName := `index_'idx\01`
	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{jobName},
			jobIDs:     []uint64{3},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
			jobStatuss: []string{mustMarshalJobStatus(t, 33, JobStage_Running)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	var capturedSQL string
	ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		capturedSQL = sql
		return result, nil
	}

	jobSpecs, _, _, err := GetJobSpecs(
		context.Background(), "", nil, nil, nil, 0, 42,
		[]string{jobName}, []uint64{101}, types.TS{},
		[]*JobStatus{{}}, []uint64{3},
	)
	require.NoError(t, err)
	require.Equal(t, "idx01", jobSpecs[0].IndexName)
	require.Contains(t, capturedSQL, `job_name = 'index_''idx\\01'`)
}

func TestGetJobSpecsMissingJobFlushesPermanentErrorWithoutNilStatuses(t *testing.T) {
	oldExecWithResult := ExecWithResult
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		ExecWithResult = oldExecWithResult
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{"index_idx02"},
			jobIDs:     []uint64{2},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
			jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	var capturedStatuses []*JobStatus
	FlushJobStatusOnIterationState = func(
		_ context.Context,
		_ string,
		_ engine.Engine,
		_ client.TxnClient,
		_ uint32,
		_ uint64,
		_ []string,
		_ []uint64,
		_ []uint64,
		jobStatuses []*JobStatus,
		_ *types.TS,
		_ int8,
		_ []uint64,
	) error {
		capturedStatuses = jobStatuses
		return nil
	}

	_, _, _, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		nil,
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{101, 202},
		types.TS{},
		make([]*JobStatus, 2),
		[]uint64{3, 2},
	)
	require.Error(t, err)
	require.True(t, isPermanentError(err))
	require.Len(t, capturedStatuses, 2)
	require.NotNil(t, capturedStatuses[0])
	require.NotNil(t, capturedStatuses[1])
	require.Equal(t, uint64(101), capturedStatuses[0].LSN)
	require.Equal(t, uint64(202), capturedStatuses[1].LSN)
}

func TestGetJobSpecsFlushesPermanentErrorForInvalidRows(t *testing.T) {
	oldExecWithResult := ExecWithResult
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		ExecWithResult = oldExecWithResult
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	testCases := []struct {
		name    string
		batches []iscpLogBatch
	}{
		{
			name: "unexpected job",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx02"},
					jobIDs:     []uint64{2},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
					jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
				},
			},
		},
		{
			name: "duplicate job",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
					jobStatuss: []string{mustMarshalJobStatus(t, 11, JobStage_Running)},
				},
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
					jobStatuss: []string{mustMarshalJobStatus(t, 12, JobStage_Running)},
				},
			},
		},
		{
			name: "invalid job spec",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{`"invalid-job-spec"`},
					jobStatuss: []string{mustMarshalJobStatus(t, 11, JobStage_Running)},
				},
			},
		},
		{
			name: "invalid job status",
			batches: []iscpLogBatch{
				{
					jobNames:   []string{"index_idx01"},
					jobIDs:     []uint64{1},
					jobSpecs:   []string{mustMarshalJobSpec(t, "idx01")},
					jobStatuss: []string{`"invalid-job-status"`},
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result, mp := newISCPLogResult(t, tc.batches)
			defer func() {
				require.Equal(t, int64(0), mp.CurrNB())
				mpool.DeleteMPool(mp)
			}()

			ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
				return result, nil
			}

			var capturedStatuses []*JobStatus
			FlushJobStatusOnIterationState = func(
				_ context.Context,
				_ string,
				_ engine.Engine,
				_ client.TxnClient,
				_ uint32,
				_ uint64,
				_ []string,
				_ []uint64,
				_ []uint64,
				jobStatuses []*JobStatus,
				_ *types.TS,
				_ int8,
				_ []uint64,
			) error {
				capturedStatuses = jobStatuses
				return nil
			}

			jobSpecs, prevStatuses, _, err := GetJobSpecs(
				context.Background(),
				"",
				nil,
				nil,
				nil,
				0,
				42,
				[]string{"index_idx01"},
				[]uint64{101},
				types.TS{},
				[]*JobStatus{nil},
				[]uint64{1},
			)
			require.Error(t, err)
			require.True(t, isPermanentError(err))
			require.Nil(t, jobSpecs)
			require.Nil(t, prevStatuses)
			require.Len(t, capturedStatuses, 1)
			require.NotNil(t, capturedStatuses[0])
			require.Equal(t, uint64(101), capturedStatuses[0].LSN)
		})
	}
}

func TestNormalizeJobStatusesResizesAndFillsNilEntries(t *testing.T) {
	statuses := normalizeJobStatuses(
		[]*JobStatus{{Stage: JobStage_Running}},
		[]uint64{10, 20},
	)

	require.Len(t, statuses, 2)
	require.Equal(t, JobStage_Running, statuses[0].Stage)
	require.Equal(t, uint64(10), statuses[0].LSN)
	require.NotNil(t, statuses[1])
	require.Equal(t, uint64(20), statuses[1].LSN)
}

func TestFlushFinalJobStatusUsesCurrentJobLSNAsPrevLSN(t *testing.T) {
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	iterCtx := &IterationContext{
		accountID: 7,
		tableID:   42,
		jobNames:  []string{"job_first", "job_second"},
		jobIDs:    []uint64{101, 202},
		lsn:       []uint64{11, 22},
	}
	status := &JobStatus{From: types.BuildTS(100, 0), To: types.BuildTS(200, 0)}
	status.SetError(moerr.NewInternalErrorNoCtx("sink failed"))

	var capturedJobNames []string
	var capturedJobIDs []uint64
	var capturedLSNs []uint64
	var capturedPrevLSN []uint64
	var capturedStatuses []*JobStatus
	var capturedState int8
	FlushJobStatusOnIterationState = func(
		_ context.Context,
		_ string,
		_ engine.Engine,
		_ client.TxnClient,
		_ uint32,
		_ uint64,
		jobNames []string,
		jobIDs []uint64,
		lsns []uint64,
		jobStatuses []*JobStatus,
		_ *types.TS,
		state int8,
		prevLSN []uint64,
	) error {
		capturedJobNames = append([]string(nil), jobNames...)
		capturedJobIDs = append([]uint64(nil), jobIDs...)
		capturedLSNs = append([]uint64(nil), lsns...)
		capturedPrevLSN = append([]uint64(nil), prevLSN...)
		capturedStatuses = append([]*JobStatus(nil), jobStatuses...)
		capturedState = state
		return nil
	}

	err := flushFinalJobStatusOnIterationState(
		context.Background(),
		"",
		nil,
		nil,
		iterCtx,
		1,
		status,
		nil,
		ISCPJobState_Error,
	)
	require.NoError(t, err)
	require.Equal(t, []string{"job_second"}, capturedJobNames)
	require.Equal(t, []uint64{202}, capturedJobIDs)
	require.Equal(t, []uint64{22}, capturedLSNs)
	require.Equal(t, []uint64{22}, capturedPrevLSN)
	require.Same(t, status, capturedStatuses[0])
	require.Equal(t, ISCPJobState_Error, capturedState)
}

func newISCPLogResult(t *testing.T, batches []iscpLogBatch) (executor.Result, *mpool.MPool) {
	t.Helper()

	mp := mpool.MustNewZero()
	memRes := executor.NewMemResult(
		[]types.Type{
			types.T_varchar.ToType(),
			types.T_uint64.ToType(),
			types.T_json.ToType(),
			types.T_json.ToType(),
			types.T_varchar.ToType(),
		},
		mp,
	)
	for _, batch := range batches {
		memRes.NewBatchWithRowCount(len(batch.jobNames))
		require.NoError(t, executor.AppendStringRows(memRes, 0, batch.jobNames))
		require.NoError(t, executor.AppendFixedRows(memRes, 1, batch.jobIDs))
		require.NoError(t, executor.AppendBytesRows(memRes, 2, encodeJSONRows(t, batch.jobSpecs)))
		require.NoError(t, executor.AppendBytesRows(memRes, 3, encodeJSONRows(t, batch.jobStatuss)))
		require.NoError(t, executor.AppendStringRows(memRes, 4, iscpLogWatermarks(batch)))
	}
	return memRes.GetResult(), mp
}

func iscpLogWatermarks(batch iscpLogBatch) []string {
	watermarks := make([]string, len(batch.jobNames))
	zero := types.TS{}.ToString()
	for i := range watermarks {
		watermarks[i] = zero
		if i < len(batch.watermarks) && batch.watermarks[i] != "" {
			watermarks[i] = batch.watermarks[i]
		}
	}
	return watermarks
}

func mustMarshalJobSpec(t *testing.T, indexName string) string {
	t.Helper()
	jobSpec, err := MarshalJobSpec(&JobSpec{
		ConsumerInfo: ConsumerInfo{
			IndexName: indexName,
		},
	})
	require.NoError(t, err)
	return jobSpec
}

func mustMarshalJobStatus(t *testing.T, lsn uint64, stage int8) string {
	t.Helper()
	jobStatus, err := json.Marshal(&JobStatus{
		LSN:   lsn,
		Stage: stage,
	})
	require.NoError(t, err)
	return string(jobStatus)
}

func TestAtomicInitCompletionStatusCarriesDurableEvidence(t *testing.T) {
	previous := &JobStatus{
		LSN:              7,
		Stage:            JobStage_Init,
		LifecycleVersion: atomicInitLifecycleVersion + 1,
		TaskID:           9,
		ErrorCode:        2,
		ErrorMsg:         "old error",
	}

	completed := atomicInitCompletionStatus(previous, 8)

	require.Equal(t, uint64(8), completed.LSN)
	require.Equal(t, int8(JobStage_Running), completed.Stage)
	require.Equal(t, atomicInitLifecycleVersion+1, completed.LifecycleVersion)
	require.Equal(t, uint64(9), completed.TaskID)
	require.Zero(t, completed.ErrorCode)
	require.Empty(t, completed.ErrorMsg)
	// Building the completion must not mutate the snapshot read from catalog.
	require.Equal(t, uint64(7), previous.LSN)
	require.Equal(t, int8(JobStage_Init), previous.Stage)

	legacy := atomicInitCompletionStatus(&JobStatus{}, 1)
	require.Equal(t, atomicInitLifecycleVersion, legacy.LifecycleVersion)
}

func encodeJSONRows(t *testing.T, rows []string) [][]byte {
	t.Helper()
	encodedRows := make([][]byte, len(rows))
	for i, row := range rows {
		byteJSON, err := types.ParseStringToByteJson(row)
		require.NoError(t, err)
		encodedRows[i], err = types.EncodeJson(byteJSON)
		require.NoError(t, err)
	}
	return encodedRows
}

func TestFlushStatusSucceedsOnOneAffectedRow(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return executor.Result{AffectedRows: 1}, nil
	}

	err := FlushStatus(
		context.Background(),
		"",
		nil,
		0,
		0,
		"test_job",
		1,
		&JobStatus{Stage: JobStage_Running},
		nil,
		ISCPJobState_Error,
		0,
	)
	require.NoError(t, err)
}

func TestFlushStatusErrorsOnZeroAffectedRows(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return executor.Result{AffectedRows: 0}, nil
	}

	err := FlushStatus(
		context.Background(),
		"",
		nil,
		0,
		0,
		"test_job",
		1,
		&JobStatus{Stage: JobStage_Running},
		nil,
		ISCPJobState_Error,
		0,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, errISCPStatusCASLost)
	require.False(t, isPermanentError(err))
	require.Contains(t, err.Error(), "affected 0 rows")
}

// TestGetJobSpecsPermanentErrorFailsWhenFlushReturnsError verifies that when
// FlushPermanentErrorMessage fails (e.g. because the conditional UPDATE affects
// 0 rows), GetJobSpecs returns a non-permanent error so that ExecuteIteration
// does NOT swallow it as handled.
func TestGetJobSpecsPermanentErrorFailsWhenFlushReturnsError(t *testing.T) {
	oldExecWithResult := ExecWithResult
	oldFlushJobStatusOnIterationState := FlushJobStatusOnIterationState
	defer func() {
		ExecWithResult = oldExecWithResult
		FlushJobStatusOnIterationState = oldFlushJobStatusOnIterationState
	}()

	result, mp := newISCPLogResult(t, []iscpLogBatch{
		{
			jobNames:   []string{"index_idx02"},
			jobIDs:     []uint64{2},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
			jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	FlushJobStatusOnIterationState = func(
		_ context.Context,
		_ string,
		_ engine.Engine,
		_ client.TxnClient,
		_ uint32,
		_ uint64,
		_ []string,
		_ []uint64,
		_ []uint64,
		_ []*JobStatus,
		_ *types.TS,
		_ int8,
		_ []uint64,
	) error {
		return moerr.NewInternalErrorNoCtx("update affected 0 rows for job")
	}

	_, _, _, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		nil,
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{101, 202},
		types.TS{},
		make([]*JobStatus, 2),
		[]uint64{3, 2},
	)
	require.Error(t, err)
	require.False(t, isPermanentError(err))
}

func TestSharedIterationClaimAfterRetirement(t *testing.T) {
	for _, kind := range []ConsumerType{ConsumerType_IndexSync, ConsumerType_CNConsumer} {
		for _, retired := range []int{0, 1} {
			for _, cleanupErr := range []error{nil, fmt.Errorf("rollback cleanup failed")} {
				t.Run(fmt.Sprintf("consumer=%d/retired=%d/cleanup=%t", kind, retired, cleanupErr != nil), func(t *testing.T) {
					testSharedIterationClaimAfterRetirement(t, kind, retired, cleanupErr)
				})
			}
		}
	}
}

func testSharedIterationClaimAfterRetirement(t *testing.T, kind ConsumerType, retired int, cleanupErr error) {
	ctx := t.Context()
	def := makeEvolvedCompositePKTableDef()
	def.Indexes = []*plan.IndexDef{{IndexName: "idx", IndexAlgo: testDeadlockAlgo, TableExist: true}}
	spec := &JobSpec{
		ConsumerInfo: ConsumerInfo{ConsumerType: int8(kind), IndexName: "idx",
			SrcTable: TableInfo{DBName: "db", TableName: def.Name, TableID: def.TblId}},
		TriggerSpec: TriggerSpec{JobType: TriggerType_Default},
	}
	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 0, 1, def.TblId, "db", def.Name)
	exec.setTable(table)
	wm, to := types.BuildTS(100, 0), types.BuildTS(200, 0)
	for i, name := range []string{"a", "b"} {
		_, err := table.AddOrUpdateSinker(ctx, name, spec, &JobStatus{LSN: 5, Stage: JobStage_Running},
			uint64(i+1), wm, ISCPJobState_Completed, 0)
		require.NoError(t, err)
	}
	iters, _ := table.getCandidate()
	require.Len(t, iters, 1)
	iter := iters[0]
	require.Len(t, iter.jobNames, 2)
	iter.toTS = to
	require.NoError(t, table.markIterationPending(iter))
	// Pick by position after scheduling, independently of map iteration order.
	live := 1 - retired
	liveName, liveID := iter.jobNames[live], iter.jobIDs[live]

	ctrl := gomock.NewController(t)
	eng, txns := mock_frontend.NewMockEngine(ctrl), mock_frontend.NewMockTxnClient(ctrl)
	db, rel := mock_frontend.NewMockDatabase(ctrl), mock_frontend.NewMockRelation(ctrl)
	read, claim := &iscpTxnForTest{}, &iscpTxnForTest{rollbackErr: cleanupErr}
	eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{}).AnyTimes()
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	// No recovery transaction is available, even for a transient failure.
	for _, txn := range []*iscpTxnForTest{read, claim} {
		txns.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txn, nil)
	}
	eng.EXPECT().Database(gomock.Any(), "db", read).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), def.Name, nil).Return(rel, nil)
	rel.EXPECT().CopyTableDef(gomock.Any()).Return(def).Times(3)
	rel.EXPECT().GetTableID(gomock.Any()).Return(def.TblId)
	rel.EXPECT().CollectChanges(gomock.Any(), wm.Next(), to, false, nil).Return(nil, nil)
	sid := t.Name()
	rt := moruntime.DefaultRuntime()
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.SQLExecutor(targetDDLExecutor{}))
	moruntime.SetupServiceBasedRuntime(sid, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(sid, rt) })

	oldSpecs, oldExec := GetJobSpecs, ExecWithResult
	t.Cleanup(func() { GetJobSpecs, ExecWithResult = oldSpecs, oldExec })
	GetJobSpecs = func(context.Context, string, client.TxnClient, engine.Engine, client.TxnOperator,
		uint32, uint64, []string, []uint64, types.TS, []*JobStatus, []uint64,
	) ([]*JobSpec, []*JobStatus, []types.TS, error) {
		prev := []*JobStatus{
			{LSN: 5, Stage: JobStage_Running, ErrorCode: 7},
			{LSN: 5, Stage: JobStage_Running, ErrorCode: 7},
		}
		return []*JobSpec{spec, spec}, prev, []types.TS{wm, wm}, nil
	}
	ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		require.Contains(t, sql, "drop_at IS NULL")
		require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LSN') = '5'")
		require.NotContains(t, sql, "watermark =")
		require.Same(t, claim, txn)
		require.Contains(t, sql, "SET job_state = 2,")
		if strings.Contains(sql, "job_name = '"+iter.jobNames[retired]+"'") {
			return executor.Result{}, nil
		}
		require.Contains(t, sql, "job_name = '"+liveName+"'")
		require.Contains(t, sql, fmt.Sprintf("job_id = %d ", liveID))
		return executor.Result{AffectedRows: 1}, nil
	}
	if cleanupErr != nil {
		err := retryISCPTaskIteration(ctx, func() error {
			return ExecuteIterationWithRuntime(ctx, exec, sid, eng, txns, iter, nil)
		})
		require.ErrorIs(t, err, errISCPStatusCASLost)
		require.ErrorIs(t, err, cleanupErr)
	} else {
		w := worker{ctx: ctx, exec: exec, cnUUID: sid, cnEngine: eng, cnTxnClient: txns}
		w.onItem(iter)
	}
	require.True(t, claim.rolledBack)
	require.False(t, claim.committed)
	lsn, state, ok := table.getJobState(liveName)
	require.True(t, ok)
	require.Equal(t, uint64(5), lsn)
	require.Equal(t, ISCPJobState_Completed, state)

	// Replay retirement and the unchanged durable peer. The failed claim
	// never published LSN 6, so the next claim must still compare against 5.
	_, err := table.AddOrUpdateSinker(ctx, iter.jobNames[retired], spec, &JobStatus{LSN: 5, Stage: JobStage_Running},
		iter.jobIDs[retired], wm, ISCPJobState_Completed, 1)
	require.NoError(t, err)
	_, err = table.AddOrUpdateSinker(ctx, liveName, spec, &JobStatus{LSN: 5, Stage: JobStage_Running, ErrorCode: 7},
		liveID, wm, ISCPJobState_Completed, 0)
	require.NoError(t, err)
	next, _ := table.getCandidate()
	require.Len(t, next, 1)
	require.Equal(t, []string{liveName}, next[0].jobNames)
	require.Equal(t, []uint64{6}, next[0].lsn)
	require.Equal(t, wm.Next(), next[0].fromTS)
	require.NoError(t, table.markIterationPending(next[0]))

	// The live peer can claim the retry and publish its tail at that LSN.
	reclaim, output := &iscpTxnForTest{}, &iscpTxnForTest{}
	txns.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(reclaim, nil)
	ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		require.Contains(t, sql, "job_name = '"+liveName+"'")
		require.Contains(t, sql, fmt.Sprintf("job_id = %d ", liveID))
		if txn == reclaim {
			require.Contains(t, sql, "SET job_state = 2,")
			require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LSN') = '5'")
		} else {
			require.Same(t, output, txn)
			require.True(t, reclaim.committed)
			require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LSN') = '6'")
			require.Contains(t, sql, "drop_at IS NULL AND job_state = 2")
			require.Contains(t, sql, "watermark = '"+to.ToString()+"'")
		}
		return executor.Result{AffectedRows: 1}, nil
	}
	status := &JobStatus{Stage: JobStage_Running, From: next[0].fromTS, To: to}
	require.NoError(t, FlushJobStatusOnIterationState(ctx, sid, eng, txns, 0, def.TblId,
		next[0].jobNames, next[0].jobIDs, next[0].lsn, []*JobStatus{status}, nil, ISCPJobState_Running, []uint64{5}))
	r := NewDataRetriever(ctx, 0, def.TblId, liveName, liveID, status, next[0].lsn[0], ISCPDataType_Tail)
	defer r.Close()
	require.NoError(t, finishISCPTransaction(ctx, output, r.UpdateWatermark(ctx, sid, output)))
	require.True(t, output.committed)
}
