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
	"encoding/json"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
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

func TestIndexSyncChangesContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sqlJob := &JobSpec{ConsumerInfo: ConsumerInfo{ConsumerType: int8(ConsumerType_CNConsumer)}}
	indexJob := &JobSpec{ConsumerInfo: ConsumerInfo{ConsumerType: int8(ConsumerType_IndexSync)}}

	require.Same(t, ctx, indexSyncChangesContext(ctx, []*JobSpec{sqlJob}))
	for _, jobs := range [][]*JobSpec{{indexJob}, {sqlJob, indexJob}} {
		got := indexSyncChangesContext(ctx, jobs)
		require.True(t, engine.CollectChangesKeepTrailingDeletesFromContext(got))
		require.Equal(t, ctx.Done(), got.Done())
	}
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

	jobSpecs, prevStatuses, _, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{3, 2},
	)
	require.NoError(t, err)
	require.Equal(t, "idx01", jobSpecs[0].IndexName)
	require.Equal(t, "idx02", jobSpecs[1].IndexName)
	require.Equal(t, uint64(33), prevStatuses[0].LSN)
	require.Equal(t, uint64(22), prevStatuses[1].LSN)
}

func TestGetJobSpecsPrunesMissingSibling(t *testing.T) {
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

	ExecWithResult = func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
		return result, nil
	}

	flushed := false
	FlushJobStatusOnIterationState = func(context.Context, string, engine.Engine, client.TxnClient, uint32, uint64, []string, []uint64, []uint64, []*JobStatus, types.TS, int8, []uint64) error {
		flushed = true
		return nil
	}
	specs, statuses, states, err := GetJobSpecs(
		context.Background(),
		"",
		nil,
		0,
		42,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{3, 2},
	)
	require.NoError(t, err)
	require.Nil(t, statuses[0])
	require.NotNil(t, statuses[1])
	iter := NewIterationContext(0, 42, []string{"index_idx01", "index_idx02"}, []uint64{3, 2}, []uint64{101, 23}, types.TS{}, types.TS{})
	states[1] = ISCPJobState_Completed
	out, kept, _, err := unfinishedIteration(iter, specs, statuses, states)
	require.NoError(t, err)
	require.Equal(t, []string{"index_idx02"}, out.jobNames)
	require.Equal(t, "idx02", kept[0].IndexName)
	require.False(t, flushed, "a retired sibling must not permanently fail a surviving job")
}

func TestGetJobSpecsRejectsInvalidRowsWithoutPublication(t *testing.T) {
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

			jobSpecs, prevStatuses, _, err := GetJobSpecs(
				context.Background(),
				"",
				nil,
				0,
				42,
				[]string{"index_idx01"},
				[]uint64{1},
			)
			require.Error(t, err)
			require.False(t, isPermanentError(err))
			require.Nil(t, jobSpecs)
			require.Nil(t, prevStatuses)
			require.Nil(t, capturedStatuses, "invalid metadata grants no admission or publication rights")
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
			types.T_int8.ToType(),
		},
		mp,
	)
	for _, batch := range batches {
		memRes.NewBatchWithRowCount(len(batch.jobNames))
		require.NoError(t, executor.AppendStringRows(memRes, 0, batch.jobNames))
		require.NoError(t, executor.AppendFixedRows(memRes, 1, batch.jobIDs))
		require.NoError(t, executor.AppendBytesRows(memRes, 2, encodeJSONRows(t, batch.jobSpecs)))
		require.NoError(t, executor.AppendBytesRows(memRes, 3, encodeJSONRows(t, batch.jobStatuss)))
		states := make([]int8, len(batch.jobNames))
		for i := range states {
			states[i] = ISCPJobState_Completed
		}
		require.NoError(t, executor.AppendFixedRows(memRes, 4, states))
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
