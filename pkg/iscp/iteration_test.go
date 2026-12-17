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
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type iscpLogBatch struct {
	jobNames   []string
	jobIDs     []uint64
	jobSpecs   []string
	jobStatuss []string
}

type catalogWriteTestEngine struct{ engine.Engine }

func (catalogWriteTestEngine) LatestLogtailAppliedTime() timestamp.Timestamp {
	return timestamp.Timestamp{}
}
func (catalogWriteTestEngine) New(context.Context, client.TxnOperator) error { return nil }

type catalogWriteTestClient struct {
	client.TxnClient
	newTxn func() client.TxnOperator
}

func (catalogWriteTestClient) GetLatestCommitTS() timestamp.Timestamp {
	return timestamp.Timestamp{}
}

func (c catalogWriteTestClient) New(context.Context, timestamp.Timestamp, ...client.TxnOption) (client.TxnOperator, error) {
	return c.newTxn(), nil
}

type catalogWriteTestTxn struct {
	client.TxnOperator
	commit        func() error
	rollbackCount int
}

func (txn *catalogWriteTestTxn) Commit(context.Context) error {
	return txn.commit()
}

func (txn *catalogWriteTestTxn) Rollback(context.Context) error {
	txn.rollbackCount++
	return nil
}

func TestExecuteIterationStopsAfterRejectingSharedInit(t *testing.T) {
	oldGet, oldExec := GetJobSpecs, ExecWithResult
	t.Cleanup(func() { GetJobSpecs, ExecWithResult = oldGet, oldExec })
	iter := testIterationContext("running_index", "init_index")
	GetJobSpecs = func(context.Context, string, client.TxnClient, engine.Engine, client.TxnOperator, uint32, uint64, []string, []uint64, types.TS, []*JobStatus, []uint64) ([]*JobSpec, []*JobStatus, error) {
		return []*JobSpec{{}, {ConsumerInfo: ConsumerInfo{InitSQL: "should not be executed"}}},
			[]*JobStatus{{Stage: JobStage_Running}, {Stage: JobStage_Init}}, nil
	}

	commitErr := errors.New("status commit failed")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "error status is committed"},
		{name: "error status commit fails", err: commitErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes, txns := 0, 0
			txnClient := catalogWriteTestClient{newTxn: func() client.TxnOperator {
				txns++
				require.LessOrEqual(t, txns, 2, "shared Init must never select the first job")
				if txns == 1 {
					return &catalogWriteTestTxn{commit: func() error { return nil }}
				}
				return &catalogWriteTestTxn{commit: func() error { return tc.err }}
			}}
			ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
				require.Contains(t, sql, "job_state = 4,")
				require.Contains(t, sql, "job_name = '"+iter.jobNames[writes]+"'")
				writes++
				return executor.Result{AffectedRows: 1}, nil
			}
			require.ErrorIs(t, ExecuteIteration(t.Context(), "cn", catalogWriteTestEngine{}, txnClient, iter, nil), tc.err)
			require.Equal(t, 2, txns)
			require.Equal(t, 2, writes)
		})
	}
}

func TestInitStatusCommitFailureKeepsPreviousStage(t *testing.T) {
	oldGet, oldExec := GetJobSpecs, ExecWithResult
	t.Cleanup(func() { GetJobSpecs, ExecWithResult = oldGet, oldExec })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	previous := JobStatus{LSN: 9, Stage: JobStage_Init}
	GetJobSpecs = func(context.Context, string, client.TxnClient, engine.Engine, client.TxnOperator, uint32, uint64, []string, []uint64, types.TS, []*JobStatus, []uint64) ([]*JobSpec, []*JobStatus, error) {
		return []*JobSpec{{ConsumerInfo: ConsumerInfo{InitSQL: base64.StdEncoding.EncodeToString([]byte("[]"))}}}, []*JobStatus{&previous}, nil
	}
	write := &catalogWriteTestTxn{commit: func() error {
		require.Equal(t, JobStatus{LSN: 9, Stage: JobStage_Init}, previous)
		cancel() // Stop the iteration retry after the failed commit.
		return errors.New("status commit failed")
	}}
	txns := 0
	txnClient := catalogWriteTestClient{newTxn: func() client.TxnOperator {
		txns++
		if txns == 3 {
			return write
		}
		return &catalogWriteTestTxn{commit: func() error { return nil }}
	}}
	ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator) (executor.Result, error) {
		require.Same(t, write, txn)
		require.Contains(t, sql, `"Stage":1`)
		return executor.Result{AffectedRows: 1}, nil
	}
	require.ErrorIs(t, ExecuteIteration(ctx, "cn", catalogWriteTestEngine{}, txnClient, testIterationContext("init_index"), nil), context.Canceled)
	require.Equal(t, 3, txns)
	require.Equal(t, JobStatus{LSN: 9, Stage: JobStage_Init}, previous)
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

	ExecWithResult = func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
		return result, nil
	}

	jobSpecs, prevStatuses, err := GetJobSpecs(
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

func TestGetJobSpecsLeavesRetiredGenerationOutOfIteration(t *testing.T) {
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	result, mp := newISCPLogResult(t, []iscpLogBatch{{
		jobNames: []string{"live"}, jobIDs: []uint64{2}, jobSpecs: []string{mustMarshalJobSpec(t, "idx02")},
		jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
	}})
	defer mpool.DeleteMPool(mp)
	ExecWithResult = func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
		return result, nil
	}
	iter := NewIterationContext(0, 42, []string{"retired", "live"}, []uint64{1, 2}, []uint64{3, 23}, types.TS{}, types.TS{})
	specs, previous, err := GetJobSpecs(t.Context(), "", nil, nil, nil, 0, 42, iter.jobNames, iter.lsn, types.TS{}, nil, iter.jobIDs)
	require.NoError(t, err)
	kept, specs, previous, err := skipPublishedJobs(t.Context(), "", nil, iter, specs, previous)
	require.NoError(t, err)
	require.Equal(t, []string{"live"}, kept.jobNames)
	require.Equal(t, "idx02", specs[0].IndexName)
	require.Equal(t, uint64(22), previous[0].LSN)
	require.Zero(t, mp.CurrNB())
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

			ExecWithResult = func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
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
				_ types.TS,
				_ int8,
				_ []uint64,
			) error {
				capturedStatuses = jobStatuses
				return nil
			}

			jobSpecs, prevStatuses, err := GetJobSpecs(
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
		_ types.TS,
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
		status.From,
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
		},
		mp,
	)
	for _, batch := range batches {
		memRes.NewBatchWithRowCount(len(batch.jobNames))
		require.NoError(t, executor.AppendStringRows(memRes, 0, batch.jobNames))
		require.NoError(t, executor.AppendFixedRows(memRes, 1, batch.jobIDs))
		require.NoError(t, executor.AppendBytesRows(memRes, 2, encodeJSONRows(t, batch.jobSpecs)))
		require.NoError(t, executor.AppendBytesRows(memRes, 3, encodeJSONRows(t, batch.jobStatuss)))
	}
	return memRes.GetResult(), mp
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

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator) (executor.Result, error) {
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
		types.TS{},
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

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator) (executor.Result, error) {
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
		types.TS{},
		ISCPJobState_Error,
		0,
	)
	require.Error(t, err)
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
			jobNames:   []string{"unexpected"},
			jobIDs:     []uint64{2},
			jobSpecs:   []string{mustMarshalJobSpec(t, "idx02")},
			jobStatuss: []string{mustMarshalJobStatus(t, 22, JobStage_Running)},
		},
	})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator) (executor.Result, error) {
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
		_ types.TS,
		_ int8,
		_ []uint64,
	) error {
		return moerr.NewInternalErrorNoCtx("update affected 0 rows for job")
	}

	_, _, err := GetJobSpecs(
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

func TestIndexSyncChangesContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sqlJob := &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_CNConsumer),
		InitSQL:      "U0VMRUNUIDE=",
	}}
	// An inline build can index rows written in its own transaction even
	// though the job has no InitSQL and the table was never replaced.
	inlineIndex := &JobSpec{ConsumerInfo: ConsumerInfo{ConsumerType: int8(ConsumerType_IndexSync)}}

	require.Same(t, ctx, indexSyncChangesContext(ctx, nil))
	require.Same(t, ctx, indexSyncChangesContext(ctx, []*JobSpec{nil, sqlJob}))
	for _, jobs := range [][]*JobSpec{{inlineIndex}, {sqlJob, inlineIndex}} {
		got := indexSyncChangesContext(ctx, jobs)
		require.True(t, engine.CollectChangesKeepTrailingDeletesFromContext(got))
		require.Equal(t, ctx.Done(), got.Done())
	}
}
