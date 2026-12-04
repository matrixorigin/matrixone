// Copyright 2022 Matrix Origin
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

package taskservice

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/stretchr/testify/require"
)

func TestSQLTaskExecutorExecuteContext(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "select 1; select 2"
		task.CreatorUserID = 11
		task.CreatorRoleID = 22
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{true},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.NoError(t, err)

	require.Len(t, fakeIE.querySQLs, 1)
	require.Equal(t, "select (1) as gate_result", fakeIE.querySQLs[0])
	require.Len(t, fakeIE.execSQLs, 2)
	require.Equal(t, "select 1", fakeIE.execSQLs[0])
	require.Equal(t, "select 2", fakeIE.execSQLs[1])
	require.NotNil(t, fakeIE.queryOpts[0].AccountId)
	require.Equal(t, sqlTask.AccountID, *fakeIE.queryOpts[0].AccountId)
	require.NotNil(t, fakeIE.queryOpts[0].UserId)
	require.Equal(t, sqlTask.CreatorUserID, *fakeIE.queryOpts[0].UserId)
	require.NotNil(t, fakeIE.queryOpts[0].DefaultRoleId)
	require.Equal(t, sqlTask.CreatorRoleID, *fakeIE.queryOpts[0].DefaultRoleId)
	require.Nil(t, fakeIE.queryOpts[0].IsInternal)
	for _, opts := range fakeIE.execOpts {
		require.Nil(t, opts.IsInternal)
	}

	runs := mustGetTestSQLTaskRun(t, store, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusSuccess, runs[0].Status)
	require.True(t, runs[0].GateResult)
}

func TestSQLTaskExecutorRecordsRowsAffected(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "insert into t values (1), (2); update t set v = v + 1 where v = 1; select 1"
	})

	fakeIE := &fakeInternalExecutor{
		queryValues:      []any{true},
		execAffectedRows: []uint64{2, 1, 0},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.NoError(t, err)

	runs := mustGetTestSQLTaskRun(t, store, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusSuccess, runs[0].Status)
	require.Equal(t, int64(3), runs[0].RowsAffected)
}

func TestSQLTaskExecutorRecordsPartialRowsAffectedOnFailure(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "insert into t values (1), (2); insert into missing values (1); insert into t values (3)"
		task.RetryLimit = 0
	})

	fakeIE := &fakeInternalExecutor{
		queryValues:      []any{true},
		execAffectedRows: []uint64{2},
		execErrs:         []error{nil, moerr.NewInternalErrorNoCtx("missing table")},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.Error(t, err)

	require.Equal(t, []string{
		"insert into t values (1), (2)",
		"insert into missing values (1)",
	}, fakeIE.execSQLs)
	runs := mustGetTestSQLTaskRun(t, store, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusFailed, runs[0].Status)
	require.Equal(t, int64(2), runs[0].RowsAffected)
	require.Contains(t, runs[0].ErrorMessage, "missing table")
}

func TestSQLTaskExecutorPreservesQuotedStrings(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "insert into gate_sink select 'gate-ok'; insert into gate_sink values ('O''Brien'); select case when 1 = 1 then 'PASS' else 'FAIL' end"
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{true},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.NoError(t, err)

	require.Equal(t, []string{
		"insert into gate_sink select 'gate-ok'",
		"insert into gate_sink values ('O''Brien')",
		"select case when 1 = 1 then 'PASS' else 'FAIL' end",
	}, fakeIE.execSQLs)
}

func TestSQLTaskExecutorPreservesTimestampDiffUnits(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "select timestampdiff(hour, current_timestamp(), current_timestamp())"
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{true},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.NoError(t, err)

	require.Equal(t, []string{
		"select timestampdiff(hour, current_timestamp(), current_timestamp())",
	}, fakeIE.execSQLs)
}

func TestSQLTaskExecutorPreservesComplexTimestampDiffUnits(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = `
insert into silver_fiix_offline_tracker
select
    work_order_id,
    hp_pump_code,
    min(offline_start) as offline_start,
    max(offline_end) as offline_end,
    timestampdiff(hour, min(offline_start), max(offline_end)) as downtime_hours
from t
group by work_order_id, hp_pump_code;

insert into gold_off_session_wo_match
with proximity_match as (
    select
        row_number() over (
            partition by s.pump, s.session_id
            order by abs(timestampdiff(minute, s.session_start, wo.dtm_date_created))
        ) as rn
    from t
    where abs(timestampdiff(hour, s.session_start, wo.dtm_date_created)) <= 4
)
select * from proximity_match`
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{true},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.NoError(t, err)

	executed := strings.Join(fakeIE.execSQLs, "\n")
	require.NotContains(t, executed, "timestampdiff('hour'")
	require.NotContains(t, executed, "timestampdiff('minute'")
	require.Contains(t, executed, "timestampdiff(hour, min(offline_start), max(offline_end))")
	require.Contains(t, executed, "timestampdiff(minute, s.session_start, wo.dtm_date_created)")
	require.Contains(t, executed, "timestampdiff(hour, s.session_start, wo.dtm_date_created)")
}

func TestSQLTaskExecutorSkipsWhenGateFalse(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "0"
		task.SQLBody = "select 1"
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{false},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerScheduled), true)
	require.NoError(t, err)
	require.Empty(t, fakeIE.execSQLs)

	runs := mustGetTestSQLTaskRun(t, store, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusSkipped, runs[0].Status)
	require.False(t, runs[0].GateResult)
}

func TestSQLTaskExecutorReturnsFinishRunErrorOnGateFailure(t *testing.T) {
	baseStore := NewMemTaskStorage().(*memTaskStorage)
	store := &finishRunFailingTaskStorage{
		TaskStorage: baseStore,
	}
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, baseStore, func(task *SQLTask) {
		task.GateCondition = "select 1"
		task.SQLBody = "select 1"
		task.RetryLimit = 1
	})

	fakeIE := &fakeInternalExecutor{
		queryErrs: []error{moerr.NewInternalErrorNoCtx("gate failed")},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerScheduled), true)
	require.EqualError(t, err, "internal error: finish failed")
	require.Equal(t, 1, store.completeCalls)

	runs := mustGetTestSQLTaskRun(t, baseStore, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusRunning, runs[0].Status)
}

func TestSQLTaskExecutorRetryOnFailure(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "select 1"
		task.RetryLimit = 1
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{true, true},
		execErrs:    []error{moerr.NewInternalErrorNoCtx("boom"), nil},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerScheduled), true)
	require.NoError(t, err)

	runs := mustGetTestSQLTaskRun(t, store, 2, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusSuccess, runs[0].Status)
	require.Equal(t, 2, runs[0].AttemptNumber)
	require.Equal(t, SQLTaskStatusFailed, runs[1].Status)
	require.Equal(t, 1, runs[1].AttemptNumber)
}

func TestSQLTaskExecutorTimeout(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "select 1"
		task.TimeoutSeconds = 1
		task.RetryLimit = 0
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{true},
		execHook: func(ctx context.Context, _ string, _ ie.SessionOverrideOptions) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerScheduled), true)
	require.Error(t, err)

	runs := mustGetTestSQLTaskRun(t, store, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusTimeout, runs[0].Status)
}

func TestSQLTaskExecutorOverlap(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "select 1"
	})
	run := newTestSQLTaskRun(sqlTask.TaskID, sqlTask.TaskName, SQLTaskStatusRunning)
	run.StartedAt = time.Now()
	mustAddTestSQLTaskRun(t, store, 1, run)

	fakeIE := &fakeInternalExecutor{}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.ErrorIs(t, err, ErrSQLTaskOverlap)
}

func TestSQLTaskExecutorAttachesAccountContext(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = "1"
		task.SQLBody = "select 1"
		task.AccountID = 7
		task.CreatorUserID = 11
		task.CreatorRoleID = 22
	})

	fakeIE := &fakeInternalExecutor{
		queryValues: []any{true},
		queryHook: func(ctx context.Context, _ string, _ ie.SessionOverrideOptions) {
			accountID, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, sqlTask.AccountID, accountID)
			require.Equal(t, sqlTask.CreatorUserID, defines.GetUserId(ctx))
			require.Equal(t, sqlTask.CreatorRoleID, defines.GetRoleId(ctx))
		},
		execHook: func(ctx context.Context, _ string, _ ie.SessionOverrideOptions) error {
			accountID, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, sqlTask.AccountID, accountID)
			require.Equal(t, sqlTask.CreatorUserID, defines.GetUserId(ctx))
			require.Equal(t, sqlTask.CreatorRoleID, defines.GetRoleId(ctx))
			return nil
		},
	}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fakeIE }, ts, "cn-test")
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerScheduled), true)
	require.NoError(t, err)
}

func TestSQLTaskExecutorTaskExecutorPayloads(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return &fakeInternalExecutor{} }, ts, "cn-test")
	require.Error(t, executor.TaskExecutor()(context.Background(), &task.CronTask{}))

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = ""
		task.SQLBody = ""
	})
	mustAddTestSQLTaskRun(t, store, 1, newTestSQLTaskRun(sqlTask.TaskID, sqlTask.TaskName, SQLTaskStatusRunning))
	asyncTask := newTaskFromMetadata(BuildSQLTaskMetadata(newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual)))
	require.NoError(t, executor.TaskExecutor()(context.Background(), &asyncTask))
}

func TestSQLTaskExecutorExecuteContextEdges(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return &fakeInternalExecutor{} }, ts, "cn-test")
	require.Error(t, executor.ExecuteContext(context.Background(), nil, true))

	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.GateCondition = ""
		task.SQLBody = "select"
		task.RetryLimit = 0
	})
	err := executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.Error(t, err)
	runs := mustGetTestSQLTaskRun(t, store, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
	require.Equal(t, SQLTaskStatusFailed, runs[0].Status)

	sqlTask = mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) {
		task.TaskName = "task-empty-body"
		task.GateCondition = ""
		task.SQLBody = ""
	})
	require.NoError(t, executor.ExecuteContext(context.Background(), newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true))
}

func TestSQLTaskExecutorGateAndBoolEdges(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := newTestSQLTask("task-gate", 1)
	sqlTask.GateCondition = ""
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return &fakeInternalExecutor{} }, ts, "cn-test")
	allowed, err := executor.evaluateGate(context.Background(), sqlTask)
	require.NoError(t, err)
	require.True(t, allowed)

	sqlTask.GateCondition = "select 1"
	executor = NewSQLTaskExecutor(func() ie.InternalExecutor {
		return &fakeInternalExecutor{queryErrs: []error{moerr.NewInternalErrorNoCtx("gate failed")}}
	}, ts, "cn-test")
	allowed, err = executor.evaluateGate(context.Background(), sqlTask)
	require.Error(t, err)
	require.False(t, allowed)

	executor = NewSQLTaskExecutor(func() ie.InternalExecutor { return &fakeInternalExecutor{} }, ts, "cn-test")
	allowed, err = executor.evaluateGate(context.Background(), sqlTask)
	require.NoError(t, err)
	require.False(t, allowed)

	for _, value := range []any{true, int8(1), int16(1), int32(1), int64(1), int(1), uint8(1), uint16(1), uint32(1), uint64(1), uint(1), float32(1), float64(1), "yes", "t", "true", "1"} {
		got, err := toBool(value)
		require.NoError(t, err)
		require.True(t, got, "value %v", value)
	}
	for _, value := range []any{nil, false, int8(0), int16(0), int32(0), int64(0), int(0), uint8(0), uint16(0), uint32(0), uint64(0), uint(0), float32(0), float64(0), "", "0", "false", "f", "no", "n"} {
		got, err := toBool(value)
		require.NoError(t, err)
		require.False(t, got, "value %v", value)
	}
	_, err = toBool(struct{}{})
	require.Error(t, err)
}

func mustAddSQLTaskForExecutorTest(t *testing.T, store *memTaskStorage, adjust func(*SQLTask)) SQLTask {
	t.Helper()
	sqlTask := newTestSQLTask("task-exec", 1)
	sqlTask.GateCondition = "1"
	sqlTask.SQLBody = "select 1"
	sqlTask.DatabaseName = "db_exec"
	sqlTask.Creator = "executor_user"
	if adjust != nil {
		adjust(&sqlTask)
	}
	mustAddTestSQLTask(t, store, 1, sqlTask)
	return mustGetTestSQLTask(t, store, 1, WithTaskName(EQ, sqlTask.TaskName))[0]
}

func newSQLTaskContextForTest(sqlTask SQLTask, triggerType string) *task.SQLTaskContext {
	return &task.SQLTaskContext{
		TaskId:         sqlTask.TaskID,
		TaskName:       sqlTask.TaskName,
		AccountId:      sqlTask.AccountID,
		DatabaseName:   sqlTask.DatabaseName,
		SQLBody:        sqlTask.SQLBody,
		GateCondition:  sqlTask.GateCondition,
		RetryLimit:     uint32(sqlTask.RetryLimit),
		TimeoutSeconds: uint32(sqlTask.TimeoutSeconds),
		Creator:        sqlTask.Creator,
		CreatorUserId:  sqlTask.CreatorUserID,
		CreatorRoleId:  sqlTask.CreatorRoleID,
		TriggerType:    triggerType,
		ScheduledAt:    time.Now().UnixMilli(),
		TriggerCount:   sqlTask.TriggerCount + 1,
	}
}

type fakeInternalExecutor struct {
	querySQLs   []string
	queryOpts   []ie.SessionOverrideOptions
	queryValues []any
	queryErrs   []error
	queryHook   func(context.Context, string, ie.SessionOverrideOptions)

	execSQLs         []string
	execOpts         []ie.SessionOverrideOptions
	execErrs         []error
	execAffectedRows []uint64
	execHook         func(context.Context, string, ie.SessionOverrideOptions) error
}

type finishRunFailingTaskStorage struct {
	TaskStorage
	completeCalls int
}

type cancellationCheckingTaskStorage struct {
	TaskStorage
	finalized bool
}

func (s *cancellationCheckingTaskStorage) CompleteSQLTaskRun(ctx context.Context, run SQLTaskRun) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if _, ok := ctx.Deadline(); !ok {
		return 0, moerr.NewInternalErrorNoCtx("missing finalization deadline")
	}
	s.finalized = true
	return s.TaskStorage.CompleteSQLTaskRun(ctx, run)
}

func TestSQLTaskCancellationFinalizesRun(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	storage := &cancellationCheckingTaskStorage{TaskStorage: store}
	ts := NewTaskService(runtime.DefaultRuntime(), storage)
	defer func() { require.NoError(t, ts.Close()) }()
	sqlTask := mustAddSQLTaskForExecutorTest(t, store, func(task *SQLTask) { task.GateCondition = "" })
	ctx, cancel := context.WithCancel(context.Background())
	fake := &fakeInternalExecutor{execHook: func(context.Context, string, ie.SessionOverrideOptions) error {
		cancel()
		return context.Canceled
	}}
	executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return fake }, ts, "cn-test")
	err := executor.ExecuteContext(ctx, newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, storage.finalized)
	runs, err := store.QuerySQLTaskRun(context.Background(), WithTaskIDCond(EQ, sqlTask.TaskID))
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, SQLTaskStatusFailed, runs[0].Status)
}

func (s *finishRunFailingTaskStorage) CompleteSQLTaskRun(context.Context, SQLTaskRun) (int, error) {
	s.completeCalls++
	return 0, moerr.NewInternalErrorNoCtx("finish failed")
}

func (f *fakeInternalExecutor) Exec(ctx context.Context, sql string, opts ie.SessionOverrideOptions) error {
	_, err := f.ExecWithStatus(ctx, sql, opts)
	return err
}

func (f *fakeInternalExecutor) ExecWithStatus(ctx context.Context, sql string, opts ie.SessionOverrideOptions) (ie.InternalExecStatus, error) {
	f.execSQLs = append(f.execSQLs, sql)
	f.execOpts = append(f.execOpts, opts)
	if f.execHook != nil {
		return ie.InternalExecStatus{}, f.execHook(ctx, sql, opts)
	}
	status := ie.InternalExecStatus{}
	if len(f.execAffectedRows) > 0 {
		status.AffectedRows = f.execAffectedRows[0]
		f.execAffectedRows = f.execAffectedRows[1:]
	}
	if len(f.execErrs) == 0 {
		return status, nil
	}
	err := f.execErrs[0]
	f.execErrs = f.execErrs[1:]
	return status, err
}

func (f *fakeInternalExecutor) Query(ctx context.Context, sql string, opts ie.SessionOverrideOptions) ie.InternalExecResult {
	f.querySQLs = append(f.querySQLs, sql)
	f.queryOpts = append(f.queryOpts, opts)
	if f.queryHook != nil {
		f.queryHook(ctx, sql, opts)
	}
	result := &fakeInternalExecResult{}
	if len(f.queryErrs) > 0 {
		result.err = f.queryErrs[0]
		f.queryErrs = f.queryErrs[1:]
		return result
	}
	if len(f.queryValues) == 0 {
		return result
	}
	result.value = f.queryValues[0]
	f.queryValues = f.queryValues[1:]
	return result
}

func (f *fakeInternalExecutor) ApplySessionOverride(ie.SessionOverrideOptions) {}

type fakeInternalExecResult struct {
	err   error
	value any
}

func (r *fakeInternalExecResult) Error() error { return r.err }

func (r *fakeInternalExecResult) ColumnCount() uint64 {
	if r.err != nil || r.value == nil {
		return 0
	}
	return 1
}

func (r *fakeInternalExecResult) Column(context.Context, uint64) (string, uint8, bool, error) {
	return "gate_result", 0, false, nil
}

func (r *fakeInternalExecResult) RowCount() uint64 {
	if r.err != nil || r.value == nil {
		return 0
	}
	return 1
}

func (r *fakeInternalExecResult) Row(context.Context, uint64) ([]interface{}, error) {
	if r.err != nil {
		return nil, r.err
	}
	return []interface{}{r.value}, nil
}

func (r *fakeInternalExecResult) Value(context.Context, uint64, uint64) (interface{}, error) {
	if r.err != nil {
		return nil, r.err
	}
	return r.value, nil
}

func (r *fakeInternalExecResult) GetUint64(context.Context, uint64, uint64) (uint64, error) {
	return 0, nil
}

func (r *fakeInternalExecResult) GetFloat64(context.Context, uint64, uint64) (float64, error) {
	return 0, nil
}

func (r *fakeInternalExecResult) GetString(context.Context, uint64, uint64) (string, error) {
	return "", nil
}

type taskCompletionStorage struct {
	TaskStorage
	complete func(context.Context, SQLTaskRun) (int, error)
}

func (s taskCompletionStorage) CompleteSQLTaskRun(ctx context.Context, run SQLTaskRun) (int, error) {
	return s.complete(ctx, run)
}

func TestSQLTaskCompletionContext(t *testing.T) {
	writeErr := errors.New("storage write failed")
	for _, name := range []string{"caller budget", "cancellation during write", "storage failure"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			deadline, _ := ctx.Deadline()
			queue := NewMemTaskStorage().(*memTaskStorage)
			calls, writes := 0, 0
			storage := taskCompletionStorage{TaskStorage: queue, complete: func(writeCtx context.Context, run SQLTaskRun) (int, error) {
				calls++
				received, ok := writeCtx.Deadline()
				require.True(t, ok)
				if calls == 1 {
					// Simulate a legal write that needs more than five seconds,
					// without sleeping for its storage budget.
					if received.Before(deadline.Add(-20 * time.Second)) {
						return 0, context.DeadlineExceeded
					}
					require.Equal(t, deadline, received)
					if name == "storage failure" {
						return 0, writeErr
					}
					if name == "cancellation during write" {
						cancel()
						return 0, writeCtx.Err()
					}
				} else {
					require.Equal(t, "cancellation during write", name)
					require.ErrorIs(t, ctx.Err(), context.Canceled)
					require.NoError(t, writeCtx.Err())
					require.LessOrEqual(t, time.Until(received), 5*time.Second)
				}
				writes++
				return queue.CompleteSQLTaskRun(writeCtx, run)
			}}
			service := NewTaskService(runtime.DefaultRuntime(), storage)
			t.Cleanup(func() { require.NoError(t, service.Close()) })
			sqlTask := mustAddSQLTaskForExecutorTest(t, queue, func(task *SQLTask) {
				task.GateCondition = ""
				task.RetryLimit = 1
			})
			executorStub := &fakeInternalExecutor{}
			executor := NewSQLTaskExecutor(func() ie.InternalExecutor { return executorStub }, service, "cn-test")
			err := executor.ExecuteContext(ctx, newSQLTaskContextForTest(sqlTask, SQLTaskTriggerManual), true)
			require.Len(t, executorStub.execSQLs, 1, "finalization must not replay task SQL")
			runs := mustGetTestSQLTaskRun(t, queue, 1, WithTaskIDCond(EQ, sqlTask.TaskID))
			if name == "storage failure" {
				require.ErrorIs(t, err, writeErr)
				require.Contains(t, err.Error(), "after SQL task statements completed")
				require.Equal(t, 1, calls)
				require.Zero(t, writes)
				require.Equal(t, SQLTaskStatusRunning, runs[0].Status)
				return
			}
			require.NoError(t, err)
			expectedCalls := 1
			if name == "cancellation during write" {
				expectedCalls = 2
			}
			require.Equal(t, expectedCalls, calls)
			require.Equal(t, 1, writes)
			require.Equal(t, SQLTaskStatusSuccess, runs[0].Status)
		})
	}
}
