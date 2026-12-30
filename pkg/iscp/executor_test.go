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

package iscp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type catalogWriteTestEngine struct{ engine.Engine }

func (catalogWriteTestEngine) LatestLogtailAppliedTime() timestamp.Timestamp {
	return timestamp.Timestamp{}
}
func (catalogWriteTestEngine) New(context.Context, client.TxnOperator) error { return nil }

type catalogWriteTestClient struct {
	client.TxnClient
	newTxn func() client.TxnOperator
}

func (c catalogWriteTestClient) New(context.Context, timestamp.Timestamp, ...client.TxnOption) (client.TxnOperator, error) {
	return c.newTxn(), nil
}

func (catalogWriteTestClient) GetLatestCommitTS() timestamp.Timestamp {
	return timestamp.Timestamp{}
}

type catalogWriteTestTxn struct {
	client.TxnOperator
	commit        func() error
	rollbackCount int
}

func (txn *catalogWriteTestTxn) Commit(context.Context) error {
	if txn.commit == nil {
		return nil
	}
	return txn.commit()
}

func (txn *catalogWriteTestTxn) Rollback(context.Context) error {
	txn.rollbackCount++
	return nil
}

func TestRetryReturnsCanceledContextBeforeFirstAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	called := false
	err := retry(ctx, func() error {
		called = true
		return nil
	}, 3, time.Millisecond, time.Second)

	require.False(t, called)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRetryReturnsCanceledContextWhenRetryTimesZero(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	called := false
	err := retry(ctx, func() error {
		called = true
		return nil
	}, 0, time.Millisecond, time.Second)

	require.False(t, called)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRetryReturnsCanceledContextDuringAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	called := false
	err := retry(ctx, func() error {
		called = true
		cancel()
		return errors.New("retryable")
	}, 3, time.Hour, time.Hour)

	require.True(t, called)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRetryBackoffInterruptedByContextCancellation(t *testing.T) {
	const firstInterval = 20 * time.Millisecond

	for _, cancelAfterCalls := range []int{1, 2} {
		t.Run(fmt.Sprintf("backoff-%d", cancelAfterCalls), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				type retryResult struct {
					err   error
					calls int
				}
				attemptC := make(chan int)
				resultC := make(chan retryResult, 1)
				start := time.Now()
				go func() {
					calls := 0
					err := retry(ctx, func() error {
						calls++
						attemptC <- calls
						return errors.New("retryable")
					}, 3, firstInterval, time.Hour)
					resultC <- retryResult{err: err, calls: calls}
				}()

				for completedCalls := 1; completedCalls <= cancelAfterCalls; completedCalls++ {
					require.Equal(t, completedCalls, <-attemptC)
					if completedCalls < cancelAfterCalls {
						time.Sleep(firstInterval << (completedCalls - 1))
					}
				}

				// Freeze virtual time after the target attempt has entered its
				// backoff, then cancel without allowing that timer to elapse.
				synctest.Wait()
				cancel()

				result := <-resultC
				require.Equal(t, cancelAfterCalls, result.calls)
				require.ErrorIs(t, result.err, context.Canceled)

				wantElapsed := time.Duration(0)
				for completedCalls := 1; completedCalls < cancelAfterCalls; completedCalls++ {
					wantElapsed += firstInterval << (completedCalls - 1)
				}
				require.Equal(t, wantElapsed, time.Since(start))
			})
		})
	}
}

func TestRegisterJobReturnsCanceledContextBeforeFirstAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ok, err := RegisterJob(ctx, "", nil, nil, nil, false)

	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)
}

func TestUnregisterJobReturnsCanceledContextBeforeFirstAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ok, err := UnregisterJob(ctx, "", nil, nil)

	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)
}

func TestNewJobEntryRestoresPersistedLSN(t *testing.T) {
	exec := &ISCPTaskExecutor{}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	spec := &JobSpec{}
	status := &JobStatus{LSN: 5}
	legacy := NewJobEntry(
		table, "legacy", spec, 3, types.BuildTS(9, 0), ISCPJobState_Completed, 0,
	)
	require.Zero(t, legacy.currentLSN)
	restored := NewJobEntryWithStatus(
		table, "restored", spec, status, 4, types.BuildTS(10, 0), ISCPJobState_Completed, 0,
	)
	require.Equal(t, uint64(5), restored.currentLSN)

	table.AddOrUpdateSinker(
		context.Background(),
		"job",
		spec,
		status,
		4,
		types.BuildTS(10, 0),
		ISCPJobState_Completed,
		0,
	)

	job := table.jobs[JobKey{JobName: "job", JobID: 4}]
	require.Equal(t, uint64(5), job.currentLSN)
}

func TestTableEntryDoesNotShareInitIterations(t *testing.T) {
	table := NewTableEntry(nil, 1, 2, 3, "db", "table")
	spec := &JobSpec{
		ConsumerInfo: ConsumerInfo{InitSQL: "select 1"},
		TriggerSpec:  TriggerSpec{JobType: TriggerType_Default},
	}
	watermark := types.BuildTS(10, 0)
	update := func(name string, id uint64, stage int8) {
		table.AddOrUpdateSinker(t.Context(), name, spec, &JobStatus{LSN: 5, Stage: stage}, id, watermark, ISCPJobState_Completed, 0)
	}
	assertIsolated := func() {
		t.Helper()
		iters, _ := table.getCandidate()
		require.Len(t, iters, 2)
		var names []string
		for _, iter := range iters {
			require.Len(t, iter.jobNames, 1)
			require.Equal(t, []uint64{6}, iter.lsn)
			names = append(names, iter.jobNames[0])
		}
		require.ElementsMatch(t, []string{"index_ft", "index_hv"}, names)
	}

	update("index_ft", 1, JobStage_Init)
	update("index_hv", 2, JobStage_Init)
	assertIsolated()

	update("index_ft", 1, JobStage_Running)
	assertIsolated()

	update("index_hv", 2, JobStage_Running)
	update("index_ft", 1, JobStage_Init) // Stale status at the same LSN must not undo initialization.
	iters, _ := table.getCandidate()
	require.Len(t, iters, 1)
	require.ElementsMatch(t, []string{"index_ft", "index_hv"}, iters[0].jobNames)
	require.Equal(t, []uint64{6, 6}, iters[0].lsn)
}

func TestPublishRebuiltStateReplacesAbandonedGeneration(t *testing.T) {
	exec := &ISCPTaskExecutor{tables: newISCPTableTree()}
	oldTable := NewTableEntry(exec, 1, 2, 3, "db", "table")
	oldTable.AddOrUpdateSinker(
		context.Background(),
		"job",
		&JobSpec{},
		&JobStatus{LSN: 6},
		4,
		types.BuildTS(20, 0),
		ISCPJobState_Pending,
		0,
	)
	exec.tables.Set(oldTable)
	exec.tables.Set(NewTableEntry(exec, 1, 5, 6, "stale-db", "stale-table"))

	snapshot := &ISCPTaskExecutor{tables: newISCPTableTree()}
	persistedTable := NewTableEntry(snapshot, 1, 2, 3, "db", "table")
	persistedWatermark := types.BuildTS(10, 0)
	persistedTable.AddOrUpdateSinker(
		context.Background(),
		"job",
		&JobSpec{},
		&JobStatus{LSN: 5},
		4,
		persistedWatermark,
		ISCPJobState_Completed,
		0,
	)
	snapshot.tables.Set(persistedTable)

	replayWatermark := types.BuildTS(30, 0)
	exec.publishRebuiltState(snapshot, 42, replayWatermark)

	table, ok := exec.getTable(1, 3)
	require.True(t, ok)
	require.NotSame(t, oldTable, table)
	require.Same(t, exec, table.exec)
	job := table.jobs[JobKey{JobName: "job", JobID: 4}]
	require.Equal(t, uint64(5), job.currentLSN)
	require.Equal(t, ISCPJobState_Completed, job.state)
	require.True(t, job.watermark.EQ(&persistedWatermark))
	require.Equal(t, uint64(42), exec.prevISCPTableID)
	require.True(t, exec.iscpLogWm.EQ(&replayWatermark))
	_, ok = exec.getTable(1, 6)
	require.False(t, ok)
}

func TestMarkIterationPendingIsAtomic(t *testing.T) {
	exec := &ISCPTaskExecutor{}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	for i, name := range []string{"job-1", "job-2"} {
		table.AddOrUpdateSinker(
			context.Background(),
			name,
			&JobSpec{},
			&JobStatus{LSN: uint64(i + 5)},
			uint64(i+1),
			types.BuildTS(10, 0),
			ISCPJobState_Completed,
			0,
		)
	}

	invalid := &IterationContext{
		jobNames: []string{"job-1", "job-2"},
		jobIDs:   []uint64{1, 2},
		lsn:      []uint64{6, 99},
	}
	require.Error(t, table.markIterationPending(invalid))
	require.Equal(t, uint64(5), table.jobs[JobKey{JobName: "job-1", JobID: 1}].currentLSN)
	require.Equal(t, ISCPJobState_Completed, table.jobs[JobKey{JobName: "job-1", JobID: 1}].state)
	require.Equal(t, uint64(6), table.jobs[JobKey{JobName: "job-2", JobID: 2}].currentLSN)
	require.Equal(t, ISCPJobState_Completed, table.jobs[JobKey{JobName: "job-2", JobID: 2}].state)

	valid := &IterationContext{
		jobNames: []string{"job-1", "job-2"},
		jobIDs:   []uint64{1, 2},
		lsn:      []uint64{6, 7},
	}
	require.NoError(t, table.markIterationPending(valid))
	require.Equal(t, uint64(6), table.jobs[JobKey{JobName: "job-1", JobID: 1}].currentLSN)
	require.Equal(t, ISCPJobState_Pending, table.jobs[JobKey{JobName: "job-1", JobID: 1}].state)
	require.Equal(t, uint64(7), table.jobs[JobKey{JobName: "job-2", JobID: 2}].currentLSN)
	require.Equal(t, ISCPJobState_Pending, table.jobs[JobKey{JobName: "job-2", JobID: 2}].state)
}

func TestIdleWatermarkFlushPreservesStageAndWaitsForCommit(t *testing.T) {
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	initial := types.BuildTS(10, 0)
	advanced := types.BuildTS(20, 0)
	commitErr := errors.New("commit failed")
	for _, tc := range []struct {
		name      string
		rows      uint64
		commitErr error
		retire    bool
	}{
		{name: "commit succeeds", rows: 1},
		{name: "commit fails", rows: 1, commitErr: commitErr},
		{name: "stale LSN defers flush"},
		{name: "job retired during commit", rows: 1, retire: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := newRuntimeTestExecutor()
			exec.txnEngine = catalogWriteTestEngine{}
			table := NewTableEntry(exec, 1, 2, 3, "db", "table")
			exec.setTable(table)
			status := &JobStatus{LSN: 5, Stage: JobStage_Running}
			job := NewJobEntryWithStatus(table, "idx", &JobSpec{}, status, 1, initial, ISCPJobState_Completed, 0)
			table.jobs[JobKey{JobName: "idx", JobID: 1}] = job
			job.watermark = advanced
			retired := NewJobEntryWithStatus(table, "idx", &JobSpec{}, status, 2, initial, ISCPJobState_Completed, 1)
			table.jobs[JobKey{JobName: "idx", JobID: 2}] = retired
			retired.watermark = advanced

			assertUnpublished := func() {
				t.Helper()
				require.Equal(t, ISCPJobState_Completed, job.state)
				require.Equal(t, uint64(5), job.currentLSN)
				require.Equal(t, initial, job.persistedWatermark)
				require.Equal(t, advanced, job.watermark)
			}
			commits, writes := 0, 0
			write := &catalogWriteTestTxn{commit: func() error {
				commits++
				assertUnpublished()
				if tc.retire {
					table.AddOrUpdateSinker(t.Context(), "idx", &JobSpec{}, status, 1, initial, ISCPJobState_Completed, 1)
				}
				return tc.commitErr
			}}
			exec.cnTxnClient = catalogWriteTestClient{newTxn: func() client.TxnOperator { return write }}
			ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator) (executor.Result, error) {
				writes++
				require.Same(t, write, txn)
				require.Equal(t, fmt.Sprintf("UPDATE mo_catalog.mo_iscp_log SET watermark = '%s', job_status = JSON_SET(job_status, '$.LSN', 6) "+
					"WHERE account_id = 1 AND table_id = 3 AND job_name = 'idx' AND job_id = 1 AND job_state = 3 AND drop_at IS NULL AND JSON_EXTRACT(job_status, '$.LSN') = '5'", advanced.ToString()), sql)
				assertUnpublished()
				return executor.Result{AffectedRows: tc.rows}, nil
			}

			err := exec.FlushWatermarkForAllTables(time.Nanosecond)
			require.Equal(t, 1, writes)
			require.Equal(t, JobStage_Running, job.stage)
			if tc.rows == 0 {
				require.NoError(t, err)
				require.Equal(t, 1, commits)
				require.Zero(t, write.rollbackCount)
				require.True(t, job.idleWatermarkStale)
				assertUnpublished()
				return
			}
			require.ErrorIs(t, err, tc.commitErr)
			require.Equal(t, 1, commits)
			require.Zero(t, write.rollbackCount)
			if tc.commitErr != nil || tc.retire {
				assertUnpublished()
				return
			}
			require.Equal(t, ISCPJobState_Pending, job.state)
			require.Equal(t, uint64(6), job.currentLSN)
			require.Equal(t, advanced, job.persistedWatermark)
			table.AddOrUpdateSinker(t.Context(), "idx", &JobSpec{}, &JobStatus{LSN: 6, Stage: JobStage_Running}, 1, advanced, ISCPJobState_Completed, 0)
			require.Equal(t, ISCPJobState_Completed, job.state)
		})
	}
}

func TestIdleWatermarkFlushIsolatesJobFailures(t *testing.T) {
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	conflict := moerr.NewTxnWriteConflictNoCtx("competing job update")
	for _, tc := range []struct {
		name      string
		writeErr  error
		commitErr error
		retire    bool
		sameTable bool
		badWrites int
	}{
		{name: "zero rows defer until catalog refresh", badWrites: 2},
		{name: "retirement returns zero rows", retire: true, badWrites: 1},
		{name: "statement conflicts", writeErr: conflict, badWrites: 3},
		{name: "commit conflicts on the same table", commitErr: conflict, sameTable: true, badWrites: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := newRuntimeTestExecutor()
			exec.txnEngine = catalogWriteTestEngine{}
			// Visit the failing table before the healthy table on every flush.
			badTable := NewTableEntry(exec, 1, 2, 3, "db", "bad_table")
			goodTable := NewTableEntry(exec, 1, 2, 4, "db", "good_table")
			if tc.sameTable {
				goodTable = badTable
			}
			exec.setTable(badTable)
			exec.setTable(goodTable)
			spec := &JobSpec{}
			initial := types.BuildTS(10, 0)
			badStatus := &JobStatus{LSN: 5, Stage: JobStage_Running}
			badTable.AddOrUpdateSinker(t.Context(), "bad", spec, badStatus, 1, initial, ISCPJobState_Completed, 0)
			bad := badTable.jobs[JobKey{JobName: "bad", JobID: 1}]
			bad.watermark = types.BuildTS(20, 0)

			// Feed the real decoder a legacy catalog row without LSN.
			doc, err := bytejson.ParseFromString(`{"Stage":1,"ErrorCode":42,"ErrorMsg":"saved diagnostic","Other":"retained"}`)
			require.NoError(t, err)
			decodeStatus := func(doc bytejson.ByteJson) *JobStatus {
				t.Helper()
				stored, err := doc.Marshal()
				require.NoError(t, err)
				status, err := UnmarshalJobStatus(stored)
				require.NoError(t, err)
				return status
			}
			goodStatus := decodeStatus(doc)
			require.Zero(t, goodStatus.LSN)
			goodTable.AddOrUpdateSinker(t.Context(), "good", spec, goodStatus, 1, initial, ISCPJobState_Completed, 0)
			good := goodTable.jobs[JobKey{JobName: "good", JobID: 1}]

			exec.cnTxnClient = catalogWriteTestClient{newTxn: func() client.TxnOperator { return &catalogWriteTestTxn{} }}
			var healthyTxn *catalogWriteTestTxn
			var committedWatermark types.TS
			var failedTxns []*catalogWriteTestTxn
			goodCommits := 0
			ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator) (executor.Result, error) {
				writer := txn.(*catalogWriteTestTxn)
				require.Nil(t, writer.commit, "each idle watermark needs its own transaction")
				if strings.Contains(sql, "job_name = 'bad'") {
					failedTxns = append(failedTxns, writer)
					writer.commit = func() error { return tc.commitErr }
					if tc.retire {
						badTable.AddOrUpdateSinker(t.Context(), "bad", spec, badStatus, 1, initial, ISCPJobState_Completed, 1)
					}
					if tc.writeErr != nil {
						return executor.Result{}, tc.writeErr
					}
					if tc.commitErr != nil {
						return executor.Result{AffectedRows: 1}, nil
					}
					return executor.Result{}, nil
				}
				require.Contains(t, sql, fmt.Sprintf("table_id = %d AND job_name = 'good'", goodTable.tableID))
				require.Contains(t, sql, "job_state = 3 AND drop_at IS NULL")
				if good.currentLSN == 0 {
					require.Contains(t, sql, "(JSON_EXTRACT(job_status, '$.LSN') = '0' OR JSON_EXTRACT(job_status, '$.LSN') IS NULL)")
				} else {
					require.True(t, strings.HasSuffix(sql, fmt.Sprintf("JSON_EXTRACT(job_status, '$.LSN') = '%d'", good.currentLSN)), sql)
				}
				_, args, found := strings.Cut(sql, "job_status = JSON_SET(job_status, '")
				require.True(t, found, sql)
				pathText, args, found := strings.Cut(args, "', ")
				require.True(t, found, sql)
				valueText, _, found := strings.Cut(args, ") WHERE ")
				require.True(t, found, sql)
				path, err := bytejson.ParseJsonPath(pathText)
				require.NoError(t, err)
				value, err := bytejson.ParseFromString(valueText)
				require.NoError(t, err)
				nextDoc, err := doc.Modify([]*bytejson.Path{&path}, []bytejson.ByteJson{value}, bytejson.JsonModifySet)
				require.NoError(t, err)
				require.Contains(t, sql, fmt.Sprintf("watermark = '%s'", good.watermark.ToString()))
				watermark := good.watermark
				healthyTxn = writer
				writer.commit = func() error {
					goodCommits++
					committedWatermark = watermark
					doc = nextDoc
					return nil
				}
				return executor.Result{AffectedRows: 1}, nil
			}

			for round := 1; round <= 3; round++ {
				if round == 3 && !tc.retire && tc.writeErr == nil && tc.commitErr == nil {
					badTable.AddOrUpdateSinker(t.Context(), "bad", spec, badStatus, 1, initial, ISCPJobState_Completed, 0)
				}
				watermark := types.BuildTS(10+int64(round), 0)
				good.watermark = watermark
				err := exec.FlushWatermarkForAllTables(time.Nanosecond)
				if tc.writeErr != nil || tc.commitErr != nil {
					require.ErrorIs(t, err, conflict)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, round, goodCommits)
				require.Zero(t, healthyTxn.rollbackCount)
				require.Equal(t, watermark, committedWatermark)
				require.Equal(t, watermark, good.persistedWatermark)
				require.Equal(t, uint64(round), good.currentLSN)
				require.Equal(t, ISCPJobState_Pending, good.state)
				require.Equal(t, initial, bad.persistedWatermark)
				require.Equal(t, uint64(5), bad.currentLSN)
				require.JSONEq(t, fmt.Sprintf(`{"Stage":1,"ErrorCode":42,"ErrorMsg":"saved diagnostic","Other":"retained","LSN":%d}`, round), doc.String())
				goodStatus = decodeStatus(doc)
				goodTable.AddOrUpdateSinker(t.Context(), "good", spec, goodStatus, 1, watermark, ISCPJobState_Completed, 0)
			}
			require.Len(t, failedTxns, tc.badWrites)
			for _, writer := range failedTxns {
				if tc.writeErr != nil {
					require.Equal(t, 1, writer.rollbackCount)
				} else {
					require.Zero(t, writer.rollbackCount)
				}
			}
		})
	}
}

func TestIdleWatermarkFlushSkipsFencedJob(t *testing.T) {
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	exec := newRuntimeTestExecutor()
	exec.txnEngine = catalogWriteTestEngine{}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	exec.setTable(table)
	initial := types.BuildTS(10, 0)
	advanced := types.BuildTS(20, 0)
	fenced := NewJobEntryWithStatus(table, "fenced_job", &JobSpec{}, &JobStatus{LSN: 1, Stage: JobStage_Running}, 1, initial, ISCPJobState_Completed, 0)
	fenced.watermark = advanced
	table.jobs[JobKey{JobName: "fenced_job", JobID: 1}] = fenced

	healthy := NewJobEntryWithStatus(table, "healthy_job", &JobSpec{}, &JobStatus{LSN: 1, Stage: JobStage_Running}, 2, initial, ISCPJobState_Completed, 0)
	healthy.watermark = advanced
	table.jobs[JobKey{JobName: "healthy_job", JobID: 2}] = healthy

	fencedKey := NewJobRuntimeKey(1, 3, "fenced_job", 1)
	exec.InstallJobFence(fencedKey, time.Minute)
	defer exec.RemoveJobFence(fencedKey)
	exec.cnTxnClient = catalogWriteTestClient{newTxn: func() client.TxnOperator {
		return &catalogWriteTestTxn{commit: func() error { return nil }}
	}}
	var seen []string
	ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator) (executor.Result, error) {
		seen = append(seen, sql)
		return executor.Result{AffectedRows: 1}, nil
	}
	require.NoError(t, exec.FlushWatermarkForAllTables(time.Nanosecond))
	require.Len(t, seen, 1)
	require.Contains(t, seen[0], "job_name = 'healthy_job'")
	require.Equal(t, uint64(1), fenced.currentLSN)
	require.Equal(t, uint64(2), healthy.currentLSN)
}

func TestIdleWatermarkFlushRechecksAdmissionBetweenJobs(t *testing.T) {
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	for _, mode := range []string{"fenced", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			exec := newRuntimeTestExecutor()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			exec.ctx = ctx
			exec.txnEngine = statusTestEngine{}
			table := NewTableEntry(exec, 1, 2, 3, "db", "table")
			exec.setTable(table)
			for _, name := range []string{"a", "b"} {
				table.AddOrUpdateSinker(ctx, name, &JobSpec{}, &JobStatus{LSN: 1}, 1, types.BuildTS(10, 0), ISCPJobState_Completed, 0)
				table.jobs[JobKey{JobName: name, JobID: 1}].watermark = types.BuildTS(20, 0)
			}
			// Both jobs were eligible at collection. Block the remaining job
			// regardless of which map entry is visited first.
			first := &statusTestTxn{afterCommit: func() {
				if mode == "canceled" {
					cancel()
					return
				}
				for key := range table.jobs {
					exec.InstallJobFence(NewJobRuntimeKey(1, 3, key.JobName, key.JobID), time.Minute)
				}
			}}
			txns := &statusTestClient{ops: []*statusTestTxn{first, {}}}
			exec.cnTxnClient = txns
			ExecWithResult = func(context.Context, string, string, client.TxnOperator) (executor.Result, error) {
				return executor.Result{AffectedRows: 1}, nil
			}
			err := exec.FlushWatermarkForAllTables(time.Nanosecond)
			if mode == "canceled" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 1, txns.next)
			require.Equal(t, 1, first.commits)
		})
	}
}

func TestISCPRecoveryNormalizesPreRepairSnapshot(t *testing.T) {
	exec := &ISCPTaskExecutor{
		ctx:    context.Background(),
		tables: newISCPTableTree(),
	}
	spec, err := MarshalJobSpec(&JobSpec{
		ConsumerInfo: ConsumerInfo{
			SrcTable: TableInfo{DBID: 2, TableID: 3, DBName: "db", TableName: "table"},
		},
	})
	require.NoError(t, err)
	status, err := MarshalJobStatus(&JobStatus{LSN: 5})
	require.NoError(t, err)
	encodeJSON := func(value string) []byte {
		byteJSON, encodeErr := types.ParseStringToByteJson(value)
		require.NoError(t, encodeErr)
		encoded, encodeErr := types.EncodeJson(byteJSON)
		require.NoError(t, encodeErr)
		return encoded
	}

	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "pending", 4, ISCPJobState_Pending, "10-0",
		encodeJSON(spec), encodeJSON(status), 0, true,
	))
	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "error", 5, ISCPJobState_Error, "10-0",
		encodeJSON(spec), encodeJSON(status), 0, true,
	))

	table, ok := exec.getTable(1, 3)
	require.True(t, ok)
	require.Equal(t, ISCPJobState_Completed, table.jobs[JobKey{JobName: "pending", JobID: 4}].state)
	require.Equal(t, ISCPJobState_Error, table.jobs[JobKey{JobName: "error", JobID: 5}].state)
}
