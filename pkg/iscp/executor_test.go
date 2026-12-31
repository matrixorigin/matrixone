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

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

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

func TestRetryBackoffHonorsRemainingBudget(t *testing.T) {
	for _, tc := range []struct {
		name     string
		interval time.Duration
		work     time.Duration
		calls    int
	}{
		{"exponential backoff", time.Second, 0, 12},
		{"initial delay exceeds budget", 2 * time.Hour, 0, 1},
		{"attempt exhausts budget", time.Second, time.Hour, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wantErr := errors.New("transient failure")
				calls := 0
				start := time.Now()
				err := retry(context.Background(), func() error {
					calls++
					// Virtual work duration, not scheduler synchronization.
					time.Sleep(tc.work)
					return wantErr
				}, SubmitRetryTimes, tc.interval, time.Hour)
				require.ErrorIs(t, err, wantErr)
				require.Equal(t, tc.calls, calls)
				require.Equal(t, time.Hour, time.Since(start))
			})
		})
	}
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

func TestNewJobWithInFlightPersistedStateCanBeScheduled(t *testing.T) {
	exec := &ISCPTaskExecutor{}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	table.AddOrUpdateSinker(
		context.Background(),
		"job",
		&JobSpec{},
		&JobStatus{LSN: 1},
		1,
		types.TS{},
		ISCPJobState_Running,
		0,
	)

	job := table.jobs[JobKey{JobName: "job", JobID: 1}]
	require.Equal(t, ISCPJobState_Completed, job.state)
	table.AddOrUpdateSinker(
		context.Background(),
		"job",
		&JobSpec{},
		&JobStatus{LSN: 1},
		1,
		types.TS{},
		ISCPJobState_Running,
		0,
	)
	require.Equal(t, ISCPJobState_Completed, job.state)
	iters, _ := table.getCandidate()
	require.Len(t, iters, 1)
	require.True(t, iters[0].fromTS.IsEmpty())
}

func TestTableEntryDoesNotShareInitIterations(t *testing.T) {
	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	spec := &JobSpec{
		ConsumerInfo: ConsumerInfo{ConsumerType: int8(ConsumerType_IndexSync), InitSQL: "select 1"},
		TriggerSpec:  TriggerSpec{JobType: TriggerType_Default},
	}
	watermark := types.BuildTS(10, 0)
	for i, name := range []string{"index_ft", "index_hv"} {
		table.AddOrUpdateSinker(
			context.Background(),
			name,
			spec,
			&JobStatus{LSN: 5, Stage: JobStage_Init},
			uint64(i+1),
			watermark,
			ISCPJobState_Completed,
			0,
		)
	}

	iters, _ := table.getCandidate()
	require.Len(t, iters, 2)
	for _, iter := range iters {
		require.Len(t, iter.jobNames, 1)
	}

	// Once one job has initialized, it must still not share an iteration with
	// the other job while that job remains in the Init stage.
	table.AddOrUpdateSinker(
		context.Background(),
		"index_ft",
		spec,
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		1,
		watermark,
		ISCPJobState_Completed,
		0,
	)
	require.Equal(t, int8(JobStage_Running), table.jobs[JobKey{JobName: "index_ft", JobID: 1}].stage)
	require.Equal(t, uint64(5), table.jobs[JobKey{JobName: "index_ft", JobID: 1}].currentLSN)
	iters, _ = table.getCandidate()
	require.Len(t, iters, 2)
	for _, iter := range iters {
		require.Len(t, iter.jobNames, 1)
	}

	// In-step Running index jobs share one change read.
	table.AddOrUpdateSinker(
		context.Background(),
		"index_hv",
		spec,
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		2,
		watermark,
		ISCPJobState_Completed,
		0,
	)
	require.Equal(t, int8(JobStage_Running), table.jobs[JobKey{JobName: "index_hv", JobID: 2}].stage)
	iters, _ = table.getCandidate()
	require.Len(t, iters, 1)
	require.ElementsMatch(t, []string{"index_ft", "index_hv"}, iters[0].jobNames)
	require.Equal(t, []int8{JobStage_Running, JobStage_Running}, iters[0].stages)
}

func TestTableEntrySharesOnlyCompatibleBatchLayouts(t *testing.T) {
	table := NewTableEntry(nil, 1, 2, 3, "db", "source")
	kinds := []ConsumerType{ConsumerType_IndexSync, ConsumerType_MaterializedView,
		ConsumerType_IndexSync, ConsumerType_MaterializedView}
	for i, kind := range kinds {
		name := fmt.Sprintf("job_%d", i)
		spec := &JobSpec{
			ConsumerInfo: ConsumerInfo{ConsumerType: int8(kind)},
			TriggerSpec:  TriggerSpec{JobType: TriggerType_Default},
		}
		table.jobs[JobKey{JobName: name, JobID: uint64(i + 1)}] = NewJobEntry(
			table, name, spec, uint64(i+1), types.BuildTS(10, 0), ISCPJobState_Completed, 0)
	}
	iterations, _ := table.getCandidate()
	require.Len(t, iterations, 2)
	for _, iter := range iterations {
		require.Len(t, iter.jobNames, 2, "same-layout jobs should still share")
		if iter.jobNames[0] == "job_0" || iter.jobNames[0] == "job_2" {
			require.ElementsMatch(t, []string{"job_0", "job_2"}, iter.jobNames)
		} else {
			require.ElementsMatch(t, []string{"job_1", "job_3"}, iter.jobNames)
		}
	}
}

func TestTableEntryDoesNotShareIterationBeyondSourceLimit(t *testing.T) {
	table := NewTableEntry(nil, 1, 2, 3, "db", "table")
	firstSources := make([]TableInfo, MaxSourceTables)
	for i := range firstSources {
		firstSources[i] = TableInfo{DBID: 1, TableID: uint64(i + 1)}
	}
	secondSources := []TableInfo{
		firstSources[MaxSourceTables-1],
		{DBID: 1, TableID: MaxSourceTables + 1},
	}
	watermark := types.BuildTS(10, 0)
	specs := []*JobSpec{
		{
			ConsumerInfo: ConsumerInfo{SrcTables: firstSources},
			TriggerSpec:  TriggerSpec{JobType: TriggerType_Default},
		},
		{
			ConsumerInfo: ConsumerInfo{SrcTables: secondSources},
			TriggerSpec:  TriggerSpec{JobType: TriggerType_Default},
		},
	}
	for i, spec := range specs {
		name := fmt.Sprintf("mv_%d", i)
		table.jobs[JobKey{JobName: name, JobID: uint64(i + 1)}] = NewJobEntry(
			table, name, spec, uint64(i+1), watermark, ISCPJobState_Completed, 0,
		)
	}

	iters, _ := table.getCandidate()
	require.Len(t, iters, 2)
	for _, iter := range iters {
		require.Len(t, iter.jobNames, 1)
		require.LessOrEqual(t, len(iter.sourceTables), MaxSourceTables)
	}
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
	assertUnchanged := func() {
		require.Equal(t, uint64(5), table.jobs[JobKey{JobName: "job-1", JobID: 1}].currentLSN)
		require.Equal(t, ISCPJobState_Completed, table.jobs[JobKey{JobName: "job-1", JobID: 1}].state)
		require.Equal(t, uint64(6), table.jobs[JobKey{JobName: "job-2", JobID: 2}].currentLSN)
		require.Equal(t, ISCPJobState_Completed, table.jobs[JobKey{JobName: "job-2", JobID: 2}].state)
	}

	missingStage := &IterationContext{
		jobNames: []string{"job-1", "job-2"},
		jobIDs:   []uint64{1, 2},
		lsn:      []uint64{6, 7},
		stages:   []int8{JobStage_Running},
	}
	require.Error(t, table.markIterationPending(missingStage))
	assertUnchanged()

	invalid := &IterationContext{
		jobNames: []string{"job-1", "job-2"},
		jobIDs:   []uint64{1, 2},
		lsn:      []uint64{6, 99},
		stages:   []int8{JobStage_Running, JobStage_Running},
	}
	require.Error(t, table.markIterationPending(invalid))
	assertUnchanged()

	valid := &IterationContext{
		jobNames: []string{"job-1", "job-2"},
		jobIDs:   []uint64{1, 2},
		lsn:      []uint64{6, 7},
		stages:   []int8{JobStage_Running, JobStage_Running},
	}
	require.NoError(t, table.markIterationPending(valid))
	require.Equal(t, uint64(6), table.jobs[JobKey{JobName: "job-1", JobID: 1}].currentLSN)
	require.Equal(t, ISCPJobState_Pending, table.jobs[JobKey{JobName: "job-1", JobID: 1}].state)
	require.Equal(t, uint64(7), table.jobs[JobKey{JobName: "job-2", JobID: 2}].currentLSN)
	require.Equal(t, ISCPJobState_Pending, table.jobs[JobKey{JobName: "job-2", JobID: 2}].state)
}

func TestPrepareIterationRangeRejectsRegressedUpperBound(t *testing.T) {
	from := types.BuildTS(20, 1)
	iter := &IterationContext{fromTS: from, toTS: types.MaxTs()}
	regressed := from.Prev()

	require.False(t, prepareIterationRange(iter, regressed))
	require.True(t, iter.toTS.EQ(&regressed))
}

func TestPrepareIterationRangeAcceptsCaughtUpUpperBound(t *testing.T) {
	from := types.BuildTS(20, 1)
	iter := &IterationContext{fromTS: from, toTS: types.MaxTs()}

	require.True(t, prepareIterationRange(iter, from))
	require.True(t, iter.toTS.EQ(&from))
}

type synchronousSubmit func(*IterationContext) error

func (submit synchronousSubmit) Submit(iter *IterationContext) error { return submit(iter) }
func (synchronousSubmit) Stop()                                      {}

func TestIterationReservationOwnership(t *testing.T) {
	ctx := t.Context()
	exec := newIdleFlushExecutor(t, &iscpTxnForTest{})
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	exec.setTable(table)
	spec := &JobSpec{
		ConsumerInfo: ConsumerInfo{ConsumerType: int8(ConsumerType_CNConsumer)},
		TriggerSpec:  TriggerSpec{JobType: TriggerType_Default},
	}
	wm := types.BuildTS(10, 0)
	replay := func(lsn uint64, state int8) {
		t.Helper()
		_, err := table.AddOrUpdateSinker(ctx, "job", spec, &JobStatus{LSN: lsn, Stage: JobStage_Running},
			1, wm, state, 0)
		require.NoError(t, err)
	}
	replay(5, ISCPJobState_Completed)
	candidate := func() *IterationContext {
		t.Helper()
		iters, _ := table.getCandidate()
		require.Len(t, iters, 1)
		require.Equal(t, []uint64{6}, iters[0].lsn)
		require.Equal(t, wm.Next(), iters[0].fromTS)
		return iters[0]
	}
	check := func(lsn uint64, state int8) {
		t.Helper()
		gotLSN, gotState, ok := table.getJobState("job")
		require.True(t, ok)
		require.Equal(t, lsn, gotLSN)
		require.Equal(t, state, gotState)
	}

	// A canceled worker cannot take the submission. The very same range
	// must still be available without waiting for a logtail update.
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, table.submitIteration(&worker{ctx: stopped}, candidate()))
	check(5, ISCPJobState_Completed)

	// A worker may lose the claim before the scheduler returns from Submit.
	first := candidate()
	require.NoError(t, table.submitIteration(synchronousSubmit(func(iter *IterationContext) error {
		check(6, ISCPJobState_Pending)
		iter.rollbackPending()
		return nil
	}), first))
	check(5, ISCPJobState_Completed)

	// A delayed cleanup cannot undo another reservation at the same LSN.
	second := candidate()
	require.NoError(t, table.markIterationPending(second))
	first.rollbackPending()
	check(6, ISCPJobState_Pending)

	// Replay supersedes the reservation before maintenance advances the LSN.
	replay(6, ISCPJobState_Running)
	second.rollbackPending()
	check(6, ISCPJobState_Running)
	replay(6, ISCPJobState_Completed)
	job := table.jobs[JobKey{JobName: "job", JobID: 1}]
	require.NoError(t, job.UpdateWatermark(wm.Next(), types.BuildTS(20, 0), 0))
	require.Nil(t, job.reservation)
	ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
		return executor.Result{AffectedRows: 1}, nil
	}
	require.NoError(t, exec.FlushWatermarkForAllTables(0))
	second.rollbackPending()
	check(7, ISCPJobState_Pending)
	wm = types.BuildTS(20, 0)
	replay(7, ISCPJobState_Completed)
	second.rollbackPending()
	check(7, ISCPJobState_Completed)
}

func TestIdleWatermarkFlushUsesIndexThreshold(t *testing.T) {
	exec := newRuntimeTestExecutor()
	job := newWatermarkFlushTestJob(exec, 3, "index_idx")
	table := job.tableInfo
	job.watermark = types.BuildTS(1+exec.option.IndexFlushWatermarkInterval.Nanoseconds(), 0)
	require.Len(t, table.idleWatermarkFlushes(time.Hour), 1)
	// The consumer type selects the flush threshold; keep both views of the
	// consumer class consistent when turning this into a non-index job.
	job.consumerType = ConsumerType_CNConsumer
	job.isIndexJob = false
	require.Empty(t, table.idleWatermarkFlushes(time.Hour))
	job.dropAt = 1
	require.Empty(t, table.idleWatermarkFlushes(0))
}

func TestUpdateWatermarkDiscontinuityFencesWithoutAdvancing(t *testing.T) {
	oldFlush := FlushJobStatusOnIterationState
	t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })

	exec := &ISCPTaskExecutor{ctx: context.Background()}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	job := NewJobEntryWithStatus(
		table,
		"index_idx",
		&JobSpec{},
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		1,
		types.BuildTS(10, 0),
		ISCPJobState_Completed,
		0,
	)
	before := job.watermark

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
		statuses []*JobStatus,
		_ *types.TS,
		state int8,
		_ []uint64,
	) error {
		require.Equal(t, ISCPJobState_Error, state)
		require.Len(t, statuses, 1)
		require.Equal(t, int8(JobStage_Running), statuses[0].Stage)
		require.Equal(t, PermanentErrorThreshold, statuses[0].ErrorCode)
		require.Contains(t, statuses[0].ErrorMsg, "update watermark failed")
		return nil
	}

	err := job.UpdateWatermark(types.BuildTS(20, 0), types.BuildTS(30, 0), time.Second)

	require.NoError(t, err)
	require.Equal(t, ISCPJobState_Error, job.state)
	require.True(t, job.watermark.EQ(&before))
}

func TestUpdateWatermarkDiscontinuityKeepsLocalStateWhenFenceFails(t *testing.T) {
	oldFlush := FlushJobStatusOnIterationState
	t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })

	exec := &ISCPTaskExecutor{ctx: context.Background()}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	job := NewJobEntryWithStatus(
		table,
		"index_idx",
		&JobSpec{},
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		1,
		types.BuildTS(10, 0),
		ISCPJobState_Completed,
		0,
	)
	before := job.watermark
	wantErr := errors.New("terminal status write failed")
	FlushJobStatusOnIterationState = func(
		context.Context, string, engine.Engine, client.TxnClient,
		uint32, uint64, []string, []uint64, []uint64, []*JobStatus,
		*types.TS, int8, []uint64,
	) error {
		return wantErr
	}

	err := job.UpdateWatermark(types.BuildTS(20, 0), types.BuildTS(30, 0), time.Second)

	require.ErrorIs(t, err, wantErr)
	require.Equal(t, ISCPJobState_Completed, job.state)
	require.True(t, job.watermark.EQ(&before))
}

func TestJobEntryUpdateFencesDurableWatermarkRegression(t *testing.T) {
	oldFlush := FlushJobStatusOnIterationState
	t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })

	exec := &ISCPTaskExecutor{ctx: context.Background()}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	job := NewJobEntryWithStatus(
		table,
		"index_idx",
		&JobSpec{},
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		1,
		types.BuildTS(20, 0),
		ISCPJobState_Completed,
		0,
	)
	beforeWatermark := job.watermark
	beforePersisted := job.persistedWatermark
	incomingStatus := &JobStatus{LSN: 6, Stage: JobStage_Running}

	FlushJobStatusOnIterationState = func(
		_ context.Context,
		_ string,
		_ engine.Engine,
		_ client.TxnClient,
		_ uint32,
		_ uint64,
		_ []string,
		_ []uint64,
		lsns []uint64,
		statuses []*JobStatus,
		_ *types.TS,
		state int8,
		prevLSN []uint64,
	) error {
		require.Equal(t, []uint64{6}, lsns)
		require.Equal(t, []uint64{6}, prevLSN)
		require.Equal(t, ISCPJobState_Error, state)
		require.Equal(t, PermanentErrorThreshold, statuses[0].ErrorCode)
		return nil
	}

	err := job.update(
		context.Background(),
		&JobSpec{},
		incomingStatus,
		types.BuildTS(10, 0),
		ISCPJobState_Completed,
		0,
	)

	require.NoError(t, err)
	require.Equal(t, uint64(6), job.currentLSN)
	require.Equal(t, ISCPJobState_Error, job.state)
	require.True(t, job.watermark.EQ(&beforeWatermark))
	require.True(t, job.persistedWatermark.EQ(&beforePersisted))
}

func TestJobEntryUpdateKeepsLocalStateWhenRegressionFenceFails(t *testing.T) {
	oldFlush := FlushJobStatusOnIterationState
	t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })

	exec := &ISCPTaskExecutor{ctx: context.Background()}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	originalSpec := &JobSpec{TriggerSpec: TriggerSpec{JobType: TriggerType_Default}}
	job := NewJobEntryWithStatus(
		table,
		"index_idx",
		originalSpec,
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		1,
		types.BuildTS(20, 0),
		ISCPJobState_Completed,
		0,
	)
	table.jobs[JobKey{JobName: job.jobName, JobID: job.jobID}] = job
	beforeSpec := job.jobSpec
	beforeWatermark := job.watermark
	beforePersisted := job.persistedWatermark
	wantErr := errors.New("terminal fence failed")
	FlushJobStatusOnIterationState = func(
		context.Context, string, engine.Engine, client.TxnClient,
		uint32, uint64, []string, []uint64, []uint64, []*JobStatus,
		*types.TS, int8, []uint64,
	) error {
		return wantErr
	}

	_, err := table.AddOrUpdateSinker(
		context.Background(),
		job.jobName,
		&JobSpec{TriggerSpec: TriggerSpec{JobType: TriggerType_Timed}},
		&JobStatus{LSN: 6, Stage: JobStage_Running},
		job.jobID,
		types.BuildTS(10, 0),
		ISCPJobState_Completed,
		types.Timestamp(123),
	)

	require.ErrorIs(t, err, wantErr)
	require.Equal(t, uint64(5), job.currentLSN)
	require.Equal(t, ISCPJobState_Completed, job.state)
	require.True(t, job.watermark.EQ(&beforeWatermark))
	require.True(t, job.persistedWatermark.EQ(&beforePersisted))
	require.Same(t, beforeSpec, job.jobSpec)
	require.Zero(t, job.dropAt)
}

func TestJobEntryUpdateAcceptsDurableErrorWithoutRefencing(t *testing.T) {
	oldFlush := FlushJobStatusOnIterationState
	t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })

	exec := &ISCPTaskExecutor{ctx: context.Background()}
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	job := NewJobEntryWithStatus(
		table,
		"index_idx",
		&JobSpec{},
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		1,
		types.BuildTS(20, 0),
		ISCPJobState_Completed,
		0,
	)
	beforeWatermark := job.watermark
	beforePersisted := job.persistedWatermark
	FlushJobStatusOnIterationState = func(
		context.Context, string, engine.Engine, client.TxnClient,
		uint32, uint64, []string, []uint64, []uint64, []*JobStatus,
		*types.TS, int8, []uint64,
	) error {
		t.Fatal("an already durable Error must not be fenced again")
		return nil
	}

	err := job.update(
		context.Background(),
		&JobSpec{},
		&JobStatus{LSN: 6, Stage: JobStage_Running, ErrorCode: PermanentErrorThreshold},
		types.BuildTS(10, 0),
		ISCPJobState_Error,
		0,
	)

	require.NoError(t, err)
	require.Equal(t, uint64(6), job.currentLSN)
	require.Equal(t, ISCPJobState_Error, job.state)
	require.True(t, job.watermark.EQ(&beforeWatermark))
	require.True(t, job.persistedWatermark.EQ(&beforePersisted))
}

func TestShouldReplayISCPLogOnStatusCASLoss(t *testing.T) {
	require.False(t, shouldReplayISCPLog(nil))
	require.False(t, shouldReplayISCPLog(errors.New("temporary SQL failure")))
	require.True(t, shouldReplayISCPLog(
		newISCPStatusCASLostError("test", "job", 1, 0)))
}

func TestNestedStatusRetriesStopOnCASLoss(t *testing.T) {
	cas := newISCPStatusCASLostError("status", "job", 1, 0)
	cleanup := errors.New("status rollback failed")
	for _, state := range []int8{ISCPJobState_Completed, ISCPJobState_Error} {
		for _, failure := range []error{cas, errors.Join(cas, cleanup)} {
			t.Run(fmt.Sprintf("state=%d/%s", state, failure), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					oldFlush := FlushJobStatusOnIterationState
					t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })
					writes := 0
					FlushJobStatusOnIterationState = func(
						_ context.Context, _ string, _ engine.Engine, _ client.TxnClient,
						_ uint32, _ uint64, _ []string, _ []uint64, _ []uint64,
						_ []*JobStatus, _ *types.TS, gotState int8, _ []uint64,
					) error {
						writes++
						require.Equal(t, state, gotState)
						return failure
					}
					iter := &IterationContext{jobNames: []string{"job"}, jobIDs: []uint64{1}, lsn: []uint64{2}}
					start := time.Now()
					attempts := 0
					err := retryISCPTaskIteration(context.Background(), func() error {
						attempts++
						return flushFinalJobStatusOnIterationState(context.Background(), "", nil, nil,
							iter, 0, &JobStatus{Stage: JobStage_Running}, nil, state)
					})
					require.Equal(t, 1, writes)
					require.Equal(t, 1, attempts)
					require.Zero(t, time.Since(start))
					if errors.Is(failure, cleanup) {
						require.ErrorIs(t, err, cleanup)
					} else {
						require.NoError(t, err)
					}
				})
			})
		}
	}
}

func TestFlushPermanentErrorMessagePopulatesDefaultStatus(t *testing.T) {
	oldFlush := FlushJobStatusOnIterationState
	t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })

	statuses := []*JobStatus{nil}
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
		got []*JobStatus,
		_ *types.TS,
		state int8,
		_ []uint64,
	) error {
		require.Equal(t, ISCPJobState_Error, state)
		require.Len(t, got, 1)
		require.Equal(t, uint64(7), got[0].LSN)
		require.Equal(t, int8(JobStage_Init), got[0].Stage)
		require.Equal(t, PermanentErrorThreshold, got[0].ErrorCode)
		require.Equal(t, "invalid catalog status", got[0].ErrorMsg)
		return nil
	}

	err := FlushPermanentErrorMessage(
		context.Background(), "cn", nil, nil,
		1, 2, []string{"job"}, []uint64{3}, []uint64{7}, statuses,
		"invalid catalog status", []uint64{6},
	)

	require.NoError(t, err)
	require.NotNil(t, statuses[0])
}

func newWatermarkFlushTestJob(
	exec *ISCPTaskExecutor,
	tableID uint64,
	jobName string,
) *JobEntry {
	table := NewTableEntry(exec, 1, 2, tableID, "db", "table")
	job := NewJobEntryWithStatus(
		table,
		jobName,
		&JobSpec{},
		&JobStatus{LSN: 5, Stage: JobStage_Running},
		1,
		types.BuildTS(1, 0),
		ISCPJobState_Completed,
		0,
	)
	job.watermark = types.BuildTS(2, 0)
	table.jobs[JobKey{JobName: jobName, JobID: 1}] = job
	exec.setTable(table)
	return job
}

func newIdleFlushExecutor(t *testing.T, txns ...client.TxnOperator) *ISCPTaskExecutor {
	t.Helper()
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{}).Times(len(txns))
	for _, txn := range txns {
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txn, nil)
		eng.EXPECT().New(gomock.Any(), txn).Return(nil)
	}
	return &ISCPTaskExecutor{ctx: t.Context(), tables: newISCPTableTree(), txnEngine: eng, cnTxnClient: txnClient}
}

func TestIdleWatermarkFlushIsolatesFailures(t *testing.T) {
	conflict := moerr.NewLockConflictNoCtx()
	cleanupErr := errors.New("rollback failed")
	commitErr := errors.New("commit failed")
	for _, tc := range []struct {
		name                                 string
		statementErr, rollbackErr, commitErr error
	}{
		{"statement failure", errors.New("second update failed"), nil, nil},
		{"lock contention", conflict, nil, nil},
		{"cleanup failure", conflict, cleanupErr, nil},
		{"commit failure", nil, nil, commitErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, last, retry := &iscpTxnForTest{}, &iscpTxnForTest{}, &iscpTxnForTest{}
			bad := &iscpTxnForTest{rollbackErr: tc.rollbackErr, commitErr: tc.commitErr}
			exec := newIdleFlushExecutor(t, first, bad, last, retry)
			jobs := []*JobEntry{
				newWatermarkFlushTestJob(exec, 3, "first"),
				newWatermarkFlushTestJob(exec, 4, "second"),
				newWatermarkFlushTestJob(exec, 5, "third"),
			}
			ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator, opts ...executor.StatementOption) (executor.Result, error) {
				require.Len(t, opts, 1)
				require.Equal(t, lock.WaitPolicy_FastFail, opts[0].WaitPolicy())
				if txn == bad || txn == retry {
					require.Contains(t, sql, "job_name = 'second'")
					require.True(t, first.committed)
					require.Equal(t, jobs[0].watermark, jobs[0].persistedWatermark)
				}
				if txn == bad && tc.statementErr != nil {
					return executor.Result{}, tc.statementErr
				}
				return executor.Result{AffectedRows: 1}, nil
			}
			err := exec.FlushWatermarkForAllTables(0)
			for _, cause := range []error{tc.statementErr, tc.rollbackErr, tc.commitErr} {
				if cause != nil {
					require.ErrorIs(t, err, cause)
				}
			}
			require.Equal(t, tc.statementErr != nil, bad.rolledBack)
			require.Equal(t, tc.commitErr != nil, bad.committed)
			require.True(t, last.committed)
			require.Equal(t, ISCPJobState_Completed, jobs[1].state)
			require.Equal(t, types.BuildTS(1, 0), jobs[1].persistedWatermark)
			require.Equal(t, uint64(5), jobs[1].currentLSN)
			require.NoError(t, exec.FlushWatermarkForAllTables(0))
			require.True(t, retry.committed)
			for _, job := range jobs {
				require.Equal(t, ISCPJobState_Pending, job.state)
				require.Equal(t, job.watermark, job.persistedWatermark)
				require.Equal(t, uint64(6), job.currentLSN)
			}
		})
	}
}

func TestIdleWatermarkFlushDefersStaleJobUntilRefresh(t *testing.T) {
	stale, healthy, retry := &iscpTxnForTest{}, &iscpTxnForTest{}, &iscpTxnForTest{}
	exec := newIdleFlushExecutor(t, stale, healthy, retry)
	job := newWatermarkFlushTestJob(exec, 3, "stale")
	job.jobSpec.JobType = TriggerType_Default
	other := newWatermarkFlushTestJob(exec, 4, "healthy")
	ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		switch txn {
		case stale:
			return executor.Result{}, nil
		case retry:
			require.Contains(t, sql, "job_name = 'stale'")
			require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LSN') = '6'")
		}
		return executor.Result{AffectedRows: 1}, nil
	}
	require.NoError(t, exec.FlushWatermarkForAllTables(0))
	require.True(t, stale.committed)
	require.Equal(t, other.watermark, other.persistedWatermark)
	require.Equal(t, ISCPJobState_Completed, job.state)
	require.Equal(t, types.BuildTS(1, 0), job.persistedWatermark)
	require.Equal(t, uint64(5), job.currentLSN)
	refresh := func(lsn uint64) {
		t.Helper()
		_, err := job.tableInfo.AddOrUpdateSinker(t.Context(), job.jobName, &JobSpec{}, &JobStatus{LSN: lsn}, 1,
			types.BuildTS(1, 0), ISCPJobState_Completed, 0)
		require.NoError(t, err)
	}
	// A failed admission restores the same catalog version. It must not
	// make that version eligible for a second idle write.
	iters, _ := job.tableInfo.getCandidate()
	require.Len(t, iters, 1)
	require.NoError(t, job.tableInfo.markIterationPending(iters[0]))
	iters[0].rollbackPending()
	require.Equal(t, uint64(5), job.currentLSN)
	require.Empty(t, job.tableInfo.idleWatermarkFlushes(0))
	refresh(4)
	require.NoError(t, exec.FlushWatermarkForAllTables(0))
	require.False(t, retry.committed)
	refresh(6)
	require.NoError(t, exec.FlushWatermarkForAllTables(0))
	require.True(t, retry.committed)
	require.Equal(t, uint64(7), job.currentLSN)
	require.Equal(t, job.watermark, job.persistedWatermark)
}

func TestIdleWatermarkPublishesOnlyToCurrentJobAfterCommit(t *testing.T) {
	for _, mode := range []string{"success", "replaced", "rebuilt", "retired", "replayed", "running", "fenced"} {
		t.Run(mode, func(t *testing.T) {
			txn := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
			exec := newIdleFlushExecutor(t, txn)
			job := newWatermarkFlushTestJob(exec, 3, "index_idx")
			table := job.tableInfo
			key := JobKey{JobName: job.jobName, JobID: job.jobID}
			ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
				require.True(t, table.mu.TryLock(), "SQL must run outside the table lock")
				table.mu.Unlock()
				require.Contains(t, sql, "job_status = JSON_SET(job_status, '$.LSN', 6)")
				return executor.Result{AffectedRows: 1}, nil
			}
			txn.EXPECT().Commit(gomock.Any()).DoAndReturn(func(context.Context) error {
				require.True(t, table.mu.TryLock(), "commit must run outside the table lock")
				defer table.mu.Unlock()
				require.Equal(t, ISCPJobState_Completed, job.state)
				require.Equal(t, uint64(5), job.currentLSN)
				require.Equal(t, types.BuildTS(1, 0), job.persistedWatermark)
				switch mode {
				case "success":
					job.watermark = types.BuildTS(3, 0)
				case "replaced":
					replacement := *job
					table.jobs[key] = &replacement
				case "rebuilt":
					newWatermarkFlushTestJob(exec, 3, "index_idx")
				case "retired":
					job.dropAt = 1
				case "replayed":
					job.currentLSN = 7
					job.persistedWatermark = types.BuildTS(3, 0)
				case "running":
					job.state = ISCPJobState_Running
				case "fenced":
					exec.InstallJobFence(NewJobRuntimeKey(1, 3, job.jobName, 1), time.Minute)
				}
				return nil
			})
			require.NoError(t, exec.FlushWatermarkForAllTables(0))
			switch mode {
			case "success":
				require.Equal(t, types.BuildTS(2, 0), job.persistedWatermark)
				require.Equal(t, types.BuildTS(3, 0), job.watermark)
				require.Equal(t, ISCPJobState_Pending, job.state)
				require.Equal(t, uint64(6), job.currentLSN)
				_, err := table.AddOrUpdateSinker(t.Context(), job.jobName, &JobSpec{}, &JobStatus{LSN: 6}, 1, types.BuildTS(2, 0), ISCPJobState_Completed, 0)
				require.NoError(t, err)
				require.Equal(t, ISCPJobState_Completed, job.state)
			case "replayed":
				require.Equal(t, uint64(7), job.currentLSN)
				require.Equal(t, types.BuildTS(3, 0), job.persistedWatermark)
			default:
				for _, entry := range []*JobEntry{job, table.jobs[key]} {
					require.Equal(t, uint64(5), entry.currentLSN)
					require.Equal(t, types.BuildTS(1, 0), entry.persistedWatermark)
					require.NotEqual(t, ISCPJobState_Pending, entry.state)
				}
			}
		})
	}
}

func TestIdleWatermarkRechecksAdmissionOnSameTable(t *testing.T) {
	for _, mode := range []string{"fenced", "retired", "canceled", "unexpected rows"} {
		t.Run(mode, func(t *testing.T) {
			first, second := &iscpTxnForTest{}, &iscpTxnForTest{}
			txns := []client.TxnOperator{first}
			if mode == "unexpected rows" {
				txns = append(txns, second)
			}
			exec := newIdleFlushExecutor(t, txns...)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			exec.ctx = ctx
			a := newWatermarkFlushTestJob(exec, 3, "a")
			table := a.tableInfo
			b := *a
			b.jobName = "b"
			table.jobs[JobKey{JobName: "b", JobID: 1}] = &b
			ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
				other := a
				if strings.Contains(sql, "job_name = 'a'") {
					other = &b
				}
				switch mode {
				case "fenced":
					exec.InstallJobFence(NewJobRuntimeKey(1, 3, other.jobName, 1), time.Minute)
				case "retired":
					other.dropAt = 1
				case "canceled":
					cancel()
				case "unexpected rows":
					if txn == first {
						return executor.Result{AffectedRows: 2}, nil
					}
				}
				return executor.Result{AffectedRows: 1}, nil
			}
			err := exec.FlushWatermarkForAllTables(0)
			switch mode {
			case "canceled":
				require.ErrorIs(t, err, context.Canceled)
				require.True(t, first.rolledBack)
				require.NoError(t, first.rollbackErrAtCall)
				require.Equal(t, uint64(5), a.currentLSN)
				require.Equal(t, uint64(5), b.currentLSN)
				return
			case "unexpected rows":
				require.ErrorIs(t, err, errISCPStatusCASLost)
				require.True(t, first.rolledBack)
				require.True(t, second.committed)
			default:
				require.NoError(t, err)
				require.True(t, first.committed)
			}
			require.ElementsMatch(t, []uint64{5, 6}, []uint64{a.currentLSN, b.currentLSN})
		})
	}
}

func TestUnprovenInitQuarantineSQLIsConservative(t *testing.T) {
	sql := unprovenInitQuarantineSQL()

	require.Contains(t, sql, fmt.Sprintf("SET job_state = %d", ISCPJobState_Error))
	require.Contains(t, sql, fmt.Sprintf("'$.ErrorCode', %d", PermanentErrorThreshold))
	require.Contains(t, sql, fmt.Sprintf("WHERE job_state = %d", ISCPJobState_Completed))
	require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.Stage')")
	require.Contains(t, sql, "JSON_EXTRACT(job_status, '$.LifecycleVersion')")
	require.Contains(t, sql, fmt.Sprintf("AS SIGNED) < %d", atomicInitLifecycleVersion))
	require.Contains(t, sql, "JSON_EXTRACT(job_spec, '$.InitSQL')")
	// Legacy LSN and error fields do not identify which half of the old
	// split-transaction initialization committed, so they must not exempt a row.
	require.NotContains(t, sql, "JSON_EXTRACT(job_status, '$.LSN')")
	require.NotContains(t, sql, "JSON_EXTRACT(job_status, '$.ErrorCode')")
	require.NotContains(t, sql, "JSON_EXTRACT(job_status, '$.ErrorMsg')")
}

func TestUnprovenInitClassification(t *testing.T) {
	spec := &JobSpec{ConsumerInfo: ConsumerInfo{InitSQL: "init"}}
	ambiguous := []struct {
		name   string
		status *JobStatus
	}{
		{"crash after init commit before first status", &JobStatus{Stage: JobStage_Init}},
		{"legacy watermark advanced", &JobStatus{LSN: 1, Stage: JobStage_Init}},
		{"status flush failed after init commit", &JobStatus{LSN: 1, Stage: JobStage_Init, ErrorMsg: "retry"}},
		{"legacy error code", &JobStatus{LSN: 1, Stage: JobStage_Init, ErrorCode: 1}},
	}
	for _, test := range ambiguous {
		t.Run(test.name, func(t *testing.T) {
			require.True(t, isUnprovenInit(ISCPJobState_Completed, spec, test.status))
		})
	}
	status := ambiguous[1].status

	controls := []struct {
		name   string
		state  int8
		spec   *JobSpec
		status *JobStatus
	}{
		{"atomic retry", ISCPJobState_Completed, spec, &JobStatus{LSN: 1, Stage: JobStage_Init, LifecycleVersion: atomicInitLifecycleVersion, ErrorMsg: "retry"}},
		{"initialized", ISCPJobState_Completed, spec, &JobStatus{LSN: 1, Stage: JobStage_Running}},
		{"no init sql", ISCPJobState_Completed, &JobSpec{}, status},
		{"terminal", ISCPJobState_Error, spec, status},
		{"nil spec", ISCPJobState_Completed, nil, status},
		{"nil status", ISCPJobState_Completed, spec, nil},
	}
	for _, control := range controls {
		t.Run(control.name, func(t *testing.T) {
			require.False(t, isUnprovenInit(control.state, control.spec, control.status))
		})
	}
}

func TestISCPRecoveryQuarantinesAmbiguousInitStage(t *testing.T) {
	exec := &ISCPTaskExecutor{
		ctx:    context.Background(),
		tables: newISCPTableTree(),
	}
	spec, err := MarshalJobSpec(&JobSpec{
		ConsumerInfo: ConsumerInfo{
			InitSQL:  "create table init_marker(a int)",
			SrcTable: TableInfo{DBID: 2, TableID: 3, DBName: "db", TableName: "table"},
		},
		TriggerSpec: TriggerSpec{JobType: TriggerType_Default},
	})
	require.NoError(t, err)
	legacyStatus, err := MarshalJobStatus(&JobStatus{LSN: 5})
	require.NoError(t, err)
	legacyZeroStatus, err := MarshalJobStatus(&JobStatus{})
	require.NoError(t, err)
	legacyRetryStatus, err := MarshalJobStatus(&JobStatus{LSN: 5, ErrorMsg: "retry initialization"})
	require.NoError(t, err)
	atomicRetryStatus, err := MarshalJobStatus(&JobStatus{
		LSN: 5, LifecycleVersion: atomicInitLifecycleVersion, ErrorMsg: "retry initialization",
	})
	require.NoError(t, err)
	atomicFreshStatus, err := MarshalJobStatus(&JobStatus{LifecycleVersion: atomicInitLifecycleVersion})
	require.NoError(t, err)
	encodeJSON := func(value string) []byte {
		byteJSON, encodeErr := types.ParseStringToByteJson(value)
		require.NoError(t, encodeErr)
		encoded, encodeErr := types.EncodeJson(byteJSON)
		require.NoError(t, encodeErr)
		return encoded
	}

	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "legacy", 4, ISCPJobState_Completed, "10-0",
		encodeJSON(spec), encodeJSON(legacyStatus), 0, true,
	))
	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "legacy-lsn-zero", 5, ISCPJobState_Completed, "10-0",
		encodeJSON(spec), encodeJSON(legacyZeroStatus), 0, true,
	))
	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "pending", 6, ISCPJobState_Pending, "10-0",
		encodeJSON(spec), encodeJSON(legacyStatus), 0, true,
	))
	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "error", 7, ISCPJobState_Error, "10-0",
		encodeJSON(spec), encodeJSON(legacyStatus), 0, true,
	))
	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "legacy-retryable", 8, ISCPJobState_Completed, "10-0",
		encodeJSON(spec), encodeJSON(legacyRetryStatus), 0, true,
	))
	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "atomic-retryable", 9, ISCPJobState_Completed, "10-0",
		encodeJSON(spec), encodeJSON(atomicRetryStatus), 0, true,
	))
	require.NoError(t, exec.addOrUpdateRecoveredJob(
		1, 3, "atomic-fresh", 10, ISCPJobState_Completed, "10-0",
		encodeJSON(spec), encodeJSON(atomicFreshStatus), 0, true,
	))

	table, ok := exec.getTable(1, 3)
	require.True(t, ok)
	recovered := table.jobs[JobKey{JobName: "legacy", JobID: 4}]
	require.Equal(t, ISCPJobState_Error, recovered.state)
	// No unversioned Init row can prove whether the old InitSQL transaction
	// committed. Recovery must neither guess success nor execute a possibly
	// non-idempotent InitSQL again.
	require.Equal(t, int8(JobStage_Init), recovered.stage)
	require.Equal(t, ISCPJobState_Error, table.jobs[JobKey{JobName: "legacy-lsn-zero", JobID: 5}].state)
	require.Equal(t, ISCPJobState_Error, table.jobs[JobKey{JobName: "pending", JobID: 6}].state)
	require.Equal(t, int8(JobStage_Init), table.jobs[JobKey{JobName: "pending", JobID: 6}].stage)
	require.Equal(t, ISCPJobState_Error, table.jobs[JobKey{JobName: "error", JobID: 7}].state)
	require.Equal(t, ISCPJobState_Error, table.jobs[JobKey{JobName: "legacy-retryable", JobID: 8}].state)

	// Both a fresh registration and a retry after an atomic rollback carry
	// durable protocol evidence, so first-start recovery can schedule them.
	iters, _ := table.getCandidate()
	require.Len(t, iters, 2)
	var initJobs []string
	for _, iter := range iters {
		initJobs = append(initJobs, iter.jobNames...)
		require.Equal(t, []int8{JobStage_Init}, iter.stages)
	}
	require.ElementsMatch(t, []string{"atomic-fresh", "atomic-retryable"}, initJobs)
}

func TestInitIterationCannotUseCleanTableWatermarkPath(t *testing.T) {
	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	spec := &JobSpec{
		ConsumerInfo: ConsumerInfo{InitSQL: "rebuild index"},
		TriggerSpec:  TriggerSpec{JobType: TriggerType_Default},
	}
	watermark := types.BuildTS(10, 0)
	_, err := table.AddOrUpdateSinker(
		context.Background(), "index_idx", spec, &JobStatus{}, 1,
		watermark, ISCPJobState_Completed, 0,
	)
	require.NoError(t, err)

	iters, _ := table.getCandidate()
	require.Len(t, iters, 1)
	iter := iters[0]
	require.False(t, iter.fromTS.IsEmpty())
	require.Equal(t, []int8{JobStage_Init}, iter.stages)

	// A clean table at the same retention boundary would skip a normal tail
	// iteration. Init still enters the worker because it has lifecycle work.
	require.True(t, shouldProcessIteration(iter, false, iter.fromTS, nil))
	running := *iter
	running.stages = []int8{JobStage_Running}
	require.False(t, shouldProcessIteration(&running, false, running.fromTS, nil))

	before := table.jobs[JobKey{JobName: "index_idx", JobID: 1}].watermark
	iter.toTS = types.BuildTS(20, 0)
	err = table.UpdateWatermark(iter)
	require.Error(t, err)
	require.Contains(t, err.Error(), "before initialization")
	require.True(t, table.jobs[JobKey{JobName: "index_idx", JobID: 1}].watermark.EQ(&before))
}

func TestUpdateWatermarkValidatesSharedIterationBeforeAdvancing(t *testing.T) {
	oldFlush := FlushJobStatusOnIterationState
	t.Cleanup(func() { FlushJobStatusOnIterationState = oldFlush })

	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 1, 2, 3, "db", "table")
	for i, name := range []string{"first", "stale"} {
		watermark := types.BuildTS(10-int64(i), 0)
		_, err := table.AddOrUpdateSinker(
			context.Background(), name,
			&JobSpec{TriggerSpec: TriggerSpec{JobType: TriggerType_Default}},
			&JobStatus{LSN: 5, Stage: JobStage_Running}, uint64(i+1),
			watermark, ISCPJobState_Completed, 0,
		)
		require.NoError(t, err)
	}
	FlushJobStatusOnIterationState = func(
		context.Context, string, engine.Engine, client.TxnClient,
		uint32, uint64, []string, []uint64, []uint64, []*JobStatus,
		*types.TS, int8, []uint64,
	) error {
		return nil
	}

	first := table.jobs[JobKey{JobName: "first", JobID: 1}]
	firstBefore := first.watermark
	iter := &IterationContext{
		jobNames: []string{"first", "stale"},
		jobIDs:   []uint64{1, 2},
		fromTS:   first.watermark.Next(),
		toTS:     types.BuildTS(20, 0),
	}

	require.NoError(t, table.UpdateWatermark(iter))
	require.True(t, first.watermark.EQ(&firstBefore))
	require.Equal(t, ISCPJobState_Error, table.jobs[JobKey{JobName: "stale", JobID: 2}].state)
}

func TestReconcileIterationStagesPreventsStaleCatalogInit(t *testing.T) {
	tests := []struct {
		name        string
		stages      []int8
		persisted   int8
		wantStage   int8
		wantInitSQL bool
	}{
		{
			name:        "repaired scheduler stage wins over stale catalog snapshot",
			stages:      []int8{JobStage_Running},
			persisted:   JobStage_Init,
			wantStage:   JobStage_Running,
			wantInitSQL: false,
		},
		{
			name:        "catalog stage never regresses to scheduler init",
			stages:      []int8{JobStage_Init},
			persisted:   JobStage_Running,
			wantStage:   JobStage_Running,
			wantInitSQL: false,
		},
		{
			name:        "genuine init remains eligible",
			stages:      []int8{JobStage_Init},
			persisted:   JobStage_Init,
			wantStage:   JobStage_Init,
			wantInitSQL: true,
		},
		{
			name:        "legacy direct caller without stages keeps catalog decision",
			stages:      nil,
			persisted:   JobStage_Init,
			wantStage:   JobStage_Init,
			wantInitSQL: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			iter := &IterationContext{
				jobNames: []string{"index_idx"},
				stages:   test.stages,
			}
			statuses := []*JobStatus{{Stage: test.persisted}}
			jobSpec := &JobSpec{ConsumerInfo: ConsumerInfo{InitSQL: "init sql"}}

			reconcileIterationStages(iter, statuses)

			require.Equal(t, test.wantStage, statuses[0].Stage)
			require.Equal(t, test.wantInitSQL, jobNeedsInitSQL(jobSpec, statuses[0]))
		})
	}
}
