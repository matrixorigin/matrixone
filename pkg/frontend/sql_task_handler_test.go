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

package frontend

import (
	"context"
	"fmt"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	querypb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/stretchr/testify/require"
)

type sqlTaskContextKey struct{}

func TestHandleSQLTaskCreateAlterDrop(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses, ts, store := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()

	createStmt := &tree.CreateSQLTask{
		Name:          tree.Identifier("task_a"),
		CronExpr:      "0 0 0 1 1 *",
		Timezone:      "Asia/Shanghai",
		GateCondition: "1",
		RetryLimit:    2,
		Timeout:       "45s",
		SQLBody:       "select 1;",
	}
	require.NoError(t, handleCreateSQLTask(context.Background(), ses, createStmt))

	sqlTask, err := getSQLTaskByName(context.Background(), store, "task_a", ses.GetAccountId())
	require.NoError(t, err)
	require.Equal(t, ses.GetDatabaseName(), sqlTask.DatabaseName)
	require.Equal(t, ses.GetTenantInfo().GetUserID(), sqlTask.CreatorUserID)
	require.Equal(t, ses.GetTenantInfo().GetDefaultRoleID(), sqlTask.CreatorRoleID)
	require.Greater(t, sqlTask.NextFireTime, int64(0))
	require.Equal(t, 45, sqlTask.TimeoutSeconds)

	require.NoError(t, handleAlterSQLTask(context.Background(), ses, &tree.AlterSQLTask{
		Name:   tree.Identifier("task_a"),
		Action: tree.AlterTaskSuspend,
	}))
	sqlTask, err = getSQLTaskByName(context.Background(), store, "task_a", ses.GetAccountId())
	require.NoError(t, err)
	require.False(t, sqlTask.Enabled)

	sqlTask.NextFireTime = 1
	sqlTask.TriggerCount = 5
	_, err = store.UpdateSQLTask(context.Background(), []taskservice.SQLTask{sqlTask}, taskservice.WithTaskIDCond(taskservice.EQ, sqlTask.TaskID))
	require.NoError(t, err)

	require.NoError(t, handleAlterSQLTask(context.Background(), ses, &tree.AlterSQLTask{
		Name:   tree.Identifier("task_a"),
		Action: tree.AlterTaskResume,
	}))
	sqlTask, err = getSQLTaskByName(context.Background(), store, "task_a", ses.GetAccountId())
	require.NoError(t, err)
	require.True(t, sqlTask.Enabled)
	require.Greater(t, sqlTask.NextFireTime, int64(1))
	stale := sqlTask

	require.NoError(t, handleAlterSQLTask(context.Background(), ses, &tree.AlterSQLTask{
		Name:     tree.Identifier("task_a"),
		Action:   tree.AlterTaskSetSchedule,
		CronExpr: "0 */5 * * * *",
		Timezone: "UTC",
	}))
	sqlTask, err = getSQLTaskByName(context.Background(), store, "task_a", ses.GetAccountId())
	require.NoError(t, err)
	require.Equal(t, "0 */5 * * * *", sqlTask.CronExpr)
	require.Equal(t, "UTC", sqlTask.Timezone)
	require.Equal(t, uint64(6), sqlTask.TriggerCount)

	// A trigger that read the previous schedule must lose the reverse race too.
	stale.TriggerCount++
	n, err := store.TriggerSQLTask(t.Context(), stale, task.AsyncTask{Metadata: task.TaskMetadata{ID: "stale"}})
	require.NoError(t, err)
	require.Zero(t, n)

	sqlTask.TriggerCount = math.MaxInt64 - 1
	n, err = store.UpdateSQLTask(t.Context(), []taskservice.SQLTask{sqlTask}, taskservice.WithTaskIDCond(taskservice.EQ, sqlTask.TaskID))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.ErrorContains(t, handleAlterSQLTask(t.Context(), ses, &tree.AlterSQLTask{
		Name: "task_a", Action: tree.AlterTaskSetSchedule, CronExpr: "0 0 * * * *", Timezone: "UTC",
	}), "trigger sequence exhausted")

	require.NoError(t, handleDropSQLTask(context.Background(), ses, &tree.DropSQLTask{
		Name: tree.Identifier("task_a"),
	}))
	_, err = getSQLTaskByName(context.Background(), store, "task_a", ses.GetAccountId())
	require.Error(t, err)

	require.NoError(t, ts.Close())
}

func TestHandleSQLTaskDefaultsTimezoneToUTC(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses, ts, store := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()
	defer func() {
		require.NoError(t, ts.Close())
	}()

	require.NoError(t, handleCreateSQLTask(context.Background(), ses, &tree.CreateSQLTask{
		Name:     tree.Identifier("task_default_tz"),
		CronExpr: "0 0 0 1 1 *",
		SQLBody:  "select 1;",
	}))

	sqlTask, err := getSQLTaskByName(context.Background(), store, "task_default_tz", ses.GetAccountId())
	require.NoError(t, err)
	require.Equal(t, "UTC", sqlTask.Timezone)

	require.NoError(t, handleAlterSQLTask(context.Background(), ses, &tree.AlterSQLTask{
		Name:     tree.Identifier("task_default_tz"),
		Action:   tree.AlterTaskSetSchedule,
		CronExpr: "0 */5 * * * *",
	}))

	sqlTask, err = getSQLTaskByName(context.Background(), store, "task_default_tz", ses.GetAccountId())
	require.NoError(t, err)
	require.Equal(t, "UTC", sqlTask.Timezone)
	require.Equal(t, "0 */5 * * * *", sqlTask.CronExpr)
}

func TestHandleShowSQLTasksAndRuns(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses, ts, store := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()
	defer func() {
		require.NoError(t, ts.Close())
	}()

	now := time.Now()
	sqlTask := taskservice.SQLTask{
		TaskName:       "task_show",
		AccountID:      ses.GetAccountId(),
		DatabaseName:   ses.GetDatabaseName(),
		CronExpr:       "0 0 0 1 1 *",
		Timezone:       "UTC",
		SQLBody:        "select 1",
		GateCondition:  "1",
		RetryLimit:     1,
		TimeoutSeconds: 30,
		Enabled:        true,
		NextFireTime:   now.Add(time.Hour).UnixMilli(),
		Creator:        ses.GetUserName(),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	_, err := store.AddSQLTask(context.Background(), sqlTask)
	require.NoError(t, err)
	sqlTask, err = getSQLTaskByName(context.Background(), store, "task_show", ses.GetAccountId())
	require.NoError(t, err)

	run := taskservice.SQLTaskRun{
		TaskID:          sqlTask.TaskID,
		TaskName:        sqlTask.TaskName,
		AccountID:       sqlTask.AccountID,
		StartedAt:       now,
		FinishedAt:      now.Add(2 * time.Second),
		DurationSeconds: 2,
		Status:          taskservice.SQLTaskStatusSuccess,
		TriggerType:     taskservice.SQLTaskTriggerScheduled,
		AttemptNumber:   1,
		GateResult:      true,
		RunnerCN:        "cn1",
	}
	laterRun := run
	laterRun.StartedAt = now.Add(3 * time.Second)
	laterRun.FinishedAt = now.Add(4 * time.Second)
	laterRun.Status = taskservice.SQLTaskStatusSkipped
	laterRun.TriggerType = taskservice.SQLTaskTriggerManual
	_, err = store.AddSQLTaskRun(context.Background(), run, laterRun)
	require.NoError(t, err)

	ses.mrs = &MysqlResultSet{}
	require.NoError(t, handleShowSQLTasks(context.Background(), ses, nil, &tree.ShowSQLTasks{}))
	require.Equal(t, uint64(9), ses.mrs.GetColumnCount())
	require.Equal(t, uint64(1), ses.mrs.GetRowCount())
	row, err := ses.mrs.GetRow(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, "task_show", row[0])
	require.Equal(t, "CRON_TZ=UTC 0 0 0 1 1 *", row[1])
	require.Equal(t, int32(1), row[2])
	require.Equal(t, int32(1), row[4])
	require.Equal(t, taskservice.SQLTaskStatusSkipped, row[7])

	ses.mrs = &MysqlResultSet{}
	require.NoError(t, handleShowSQLTaskRuns(context.Background(), ses, nil, &tree.ShowSQLTaskRuns{
		TaskName: tree.Identifier("task_show"),
		HasTask:  true,
		Limit:    1,
		HasLimit: true,
	}))
	require.Equal(t, uint64(10), ses.mrs.GetColumnCount())
	require.Equal(t, uint64(1), ses.mrs.GetRowCount())
	row, err = ses.mrs.GetRow(context.Background(), 0)
	require.NoError(t, err)
	_, ok := row[0].(int64)
	require.True(t, ok)
	require.Equal(t, "task_show", row[1])
	require.Equal(t, taskservice.SQLTaskTriggerManual, row[2])
	require.Equal(t, taskservice.SQLTaskStatusSkipped, row[3])
	require.Equal(t, int32(1), row[7])
}

func TestHandleShowSQLTasksAndRunsWithSavedQueryResult(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses, ts, store := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()
	defer func() {
		require.NoError(t, ts.Close())
	}()

	require.NoError(t, ses.SetSessionSysVar(context.Background(), "save_query_result", int8(1)))

	now := time.Now()
	sqlTask := taskservice.SQLTask{
		TaskName:       "task_saved_result",
		AccountID:      ses.GetAccountId(),
		DatabaseName:   ses.GetDatabaseName(),
		CronExpr:       "0 0 0 1 1 *",
		Timezone:       "UTC",
		SQLBody:        "select 1",
		GateCondition:  "1",
		RetryLimit:     1,
		TimeoutSeconds: 30,
		Enabled:        true,
		NextFireTime:   now.Add(time.Hour).UnixMilli(),
		Creator:        ses.GetUserName(),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	_, err := store.AddSQLTask(context.Background(), sqlTask)
	require.NoError(t, err)
	sqlTask, err = getSQLTaskByName(context.Background(), store, "task_saved_result", ses.GetAccountId())
	require.NoError(t, err)

	_, err = store.AddSQLTaskRun(context.Background(), taskservice.SQLTaskRun{
		TaskID:          sqlTask.TaskID,
		TaskName:        sqlTask.TaskName,
		AccountID:       sqlTask.AccountID,
		StartedAt:       now,
		FinishedAt:      now.Add(time.Second),
		DurationSeconds: 1,
		Status:          taskservice.SQLTaskStatusSuccess,
		TriggerType:     taskservice.SQLTaskTriggerScheduled,
		AttemptNumber:   1,
		GateResult:      true,
		RunnerCN:        "cn1",
	})
	require.NoError(t, err)

	showTasks, err := parsers.Parse(context.Background(), dialect.MYSQL, "show tasks", 1)
	require.NoError(t, err)
	ses.ast = showTasks[0]
	ses.SetStmtId(uuid.New())
	ses.SetSqlSourceType(constant.CloudUserSql)

	ses.mrs = &MysqlResultSet{}
	require.NoError(t, handleShowSQLTasks(context.Background(), ses, nil, &tree.ShowSQLTasks{}))
	require.NotNil(t, ses.rs)

	showTaskRuns, err := parsers.Parse(context.Background(), dialect.MYSQL, "show task runs for task_saved_result limit 1", 1)
	require.NoError(t, err)
	ses.ast = showTaskRuns[0]
	ses.SetStmtId(uuid.New())
	ses.SetSqlSourceType(constant.CloudUserSql)

	ses.mrs = &MysqlResultSet{}
	require.NoError(t, handleShowSQLTaskRuns(context.Background(), ses, nil, &tree.ShowSQLTaskRuns{
		TaskName: tree.Identifier("task_saved_result"),
		HasTask:  true,
		Limit:    1,
		HasLimit: true,
	}))
	require.NotNil(t, ses.rs)
}

func TestHandleSQLTaskEdges(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses, ts, store := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()
	defer func() {
		require.NoError(t, ts.Close())
	}()

	ctx := context.Background()
	createStmt := &tree.CreateSQLTask{
		Name:    tree.Identifier("task_edge"),
		SQLBody: "select 1",
	}
	require.NoError(t, handleCreateSQLTask(ctx, ses, createStmt))
	require.NoError(t, handleCreateSQLTask(ctx, ses, &tree.CreateSQLTask{
		IfNotExists: true,
		Name:        tree.Identifier("task_edge"),
	}))
	require.Len(t, mustGetTestSQLTasksForFrontend(t, store, taskservice.WithTaskName(taskservice.EQ, "task_edge")), 1)
	require.Error(t, handleCreateSQLTask(ctx, ses, createStmt))
	require.Error(t, handleCreateSQLTask(ctx, ses, &tree.CreateSQLTask{
		Name:    tree.Identifier("task_bad_timeout"),
		Timeout: "-1s",
	}))

	require.NoError(t, handleAlterSQLTask(ctx, ses, &tree.AlterSQLTask{
		Name:          tree.Identifier("task_edge"),
		Action:        tree.AlterTaskSetWhen,
		GateCondition: "select 1",
	}))
	sqlTask, err := getSQLTaskByName(ctx, store, "task_edge", ses.GetAccountId())
	require.NoError(t, err)
	require.Equal(t, "select 1", sqlTask.GateCondition)

	require.NoError(t, handleAlterSQLTask(ctx, ses, &tree.AlterSQLTask{
		Name:       tree.Identifier("task_edge"),
		Action:     tree.AlterTaskSetRetry,
		RetryLimit: 3,
	}))
	sqlTask, err = getSQLTaskByName(ctx, store, "task_edge", ses.GetAccountId())
	require.NoError(t, err)
	require.Equal(t, 3, sqlTask.RetryLimit)

	require.NoError(t, handleAlterSQLTask(ctx, ses, &tree.AlterSQLTask{
		Name:    tree.Identifier("task_edge"),
		Action:  tree.AlterTaskSetTimeout,
		Timeout: "2m",
	}))
	sqlTask, err = getSQLTaskByName(ctx, store, "task_edge", ses.GetAccountId())
	require.NoError(t, err)
	require.Equal(t, 120, sqlTask.TimeoutSeconds)

	require.Error(t, handleAlterSQLTask(ctx, ses, &tree.AlterSQLTask{
		Name:    tree.Identifier("task_edge"),
		Action:  tree.AlterTaskSetTimeout,
		Timeout: "bad",
	}))
	require.Error(t, handleAlterSQLTask(ctx, ses, &tree.AlterSQLTask{
		Name:     tree.Identifier("task_edge"),
		Action:   tree.AlterTaskSetSchedule,
		CronExpr: "bad cron",
	}))
	require.Error(t, handleAlterSQLTask(ctx, ses, &tree.AlterSQLTask{
		Name:   tree.Identifier("missing"),
		Action: tree.AlterTaskSuspend,
	}))

	require.NoError(t, handleDropSQLTask(ctx, ses, &tree.DropSQLTask{
		IfExists: true,
		Name:     tree.Identifier("missing"),
	}))
	require.Error(t, handleDropSQLTask(ctx, ses, &tree.DropSQLTask{
		Name: tree.Identifier("missing"),
	}))
}

func TestHandleSQLTaskMutationsSyncCommitTimestamp(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses, ts, _ := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()
	defer func() {
		require.NoError(t, ts.Close())
	}()

	mockQC := newMockQueryClient()
	mockTC := &mockTxnClient{}
	ses.proc.Base.QueryClient = mockQC
	ses.proc.Base.TxnClient = mockTC

	mockMC := &mockMOCluster{
		cnServices: []metadata.CNService{
			{QueryAddress: "cn1:6001"},
			{QueryAddress: "cn2:6001"},
			{QueryAddress: "cn3:6001"},
		},
	}
	runtime.SetupServiceBasedRuntime("test-service", runtime.DefaultRuntime())
	runtime.ServiceRuntime("test-service").SetGlobalVariables(runtime.ClusterService, mockMC)

	ts1 := newTestTimestamp(100, 1)
	ts2 := newTestTimestamp(100, 2)
	ts3 := newTestTimestamp(99, 100)
	mockQC.cnResponses["cn1:6001"] = &querypb.Response{GetCommit: &querypb.GetCommitResponse{CurrentCommitTS: ts1}}
	mockQC.cnResponses["cn2:6001"] = &querypb.Response{GetCommit: &querypb.GetCommitResponse{CurrentCommitTS: ts2}}
	mockQC.cnResponses["cn3:6001"] = &querypb.Response{GetCommit: &querypb.GetCommitResponse{CurrentCommitTS: ts3}}

	ctx := context.Background()
	require.NoError(t, handleCreateSQLTask(ctx, ses, &tree.CreateSQLTask{
		Name:    tree.Identifier("task_sync_commit"),
		SQLBody: "",
	}))
	require.True(t, mockTC.syncCalled)
	require.Equal(t, ts2, mockTC.syncCalledWith)
	require.Equal(t, 3, mockQC.sendCalls)
	require.Equal(t, 3, mockQC.releaseCalls)

	mockTC.syncCalled = false
	mockTC.syncCalledWith = newTestTimestamp(0, 0)
	mockQC.sendCalls = 0
	mockQC.releaseCalls = 0
	mockQC.newReqCalls = 0

	require.NoError(t, handleExecuteSQLTask(ctx, ses, &tree.ExecuteSQLTask{Name: tree.Identifier("task_sync_commit")}))
	require.True(t, mockTC.syncCalled)
	require.Equal(t, ts2, mockTC.syncCalledWith)
	require.Equal(t, 3, mockQC.sendCalls)
	require.Equal(t, 3, mockQC.releaseCalls)
}

func TestExecInFrontendSQLTaskStatements(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses, ts, _ := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()
	defer func() {
		require.NoError(t, ts.Close())
	}()

	ctx := context.Background()
	run := func(stmt tree.Statement) error {
		execCtx := &ExecCtx{
			reqCtx: ctx,
			stmt:   stmt,
			ses:    ses,
		}
		defer execCtx.Close()
		_, err := execInFrontend(ses, execCtx)
		return err
	}

	require.NoError(t, run(&tree.CreateSQLTask{
		Name:    tree.Identifier("task_frontend"),
		SQLBody: "",
	}))
	require.NoError(t, run(&tree.AlterSQLTask{
		Name:   tree.Identifier("task_frontend"),
		Action: tree.AlterTaskSuspend,
	}))
	require.NoError(t, run(&tree.ExecuteSQLTask{Name: tree.Identifier("task_frontend")}))

	ses.mrs = &MysqlResultSet{}
	require.NoError(t, run(&tree.ShowSQLTasks{}))
	require.Equal(t, uint64(1), ses.mrs.GetRowCount())

	ses.mrs = &MysqlResultSet{}
	require.NoError(t, run(&tree.ShowSQLTaskRuns{TaskName: tree.Identifier("task_frontend"), HasTask: true}))
	require.Equal(t, uint64(1), ses.mrs.GetRowCount())

	require.NoError(t, run(&tree.DropSQLTask{Name: tree.Identifier("task_frontend")}))
}

func TestSQLTaskStatementsRequireAdminPrivilege(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()
	mockAuthorizationUser(t, ses)
	ctx := context.Background()
	stmts := []tree.Statement{
		&tree.CreateSQLTask{Name: tree.Identifier("task_auth"), SQLBody: "select 1"},
		&tree.AlterSQLTask{Name: tree.Identifier("task_auth"), Action: tree.AlterTaskSuspend},
		&tree.DropSQLTask{Name: tree.Identifier("task_auth")},
		&tree.ExecuteSQLTask{Name: tree.Identifier("task_auth")},
	}

	for _, stmt := range stmts {
		priv := determinePrivilegeSetOfStatement(stmt)
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		require.NoError(t, err)
		require.True(t, ok)
	}

	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "tenant1",
		User:          "u1",
		DefaultRole:   "developer",
		TenantID:      2,
		UserID:        20,
		DefaultRoleID: 30,
	})
	for _, stmt := range stmts {
		priv := determinePrivilegeSetOfStatement(stmt)
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		require.NoError(t, err)
		require.False(t, ok)
	}
}

func TestManualSQLTaskContext(t *testing.T) {
	parent, cancel := context.WithTimeout(context.WithValue(context.Background(), sqlTaskContextKey{}, "value"), time.Millisecond)
	defer cancel()

	rmCtx, stopLifecycle := context.WithCancel(context.Background())
	childCtx, cancelTasks := context.WithCancel(rmCtx)
	rm := &RoutineManager{ctx: rmCtx, sqlTaskCtx: childCtx, cancelSQLTasks: cancelTasks}
	child, finish, err := rm.startSQLTask(parent)
	require.NoError(t, err)
	cancel()

	_, ok := child.Deadline()
	require.False(t, ok)
	require.NoError(t, child.Err())
	require.Equal(t, "value", child.Value(sqlTaskContextKey{}))
	stopLifecycle()
	select {
	case <-child.Done():
		require.ErrorIs(t, child.Err(), context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("manual SQL task did not stop with the frontend lifecycle")
	}
	finish()
	rm.drainSQLTasks()
	_, _, err = rm.startSQLTask(context.Background())
	require.Error(t, err)
}

type blockingTaskVisibilityClient struct {
	mockTxnClient
	started chan struct{}
}

func (m *blockingTaskVisibilityClient) SyncLatestCommitTS(ctx context.Context, _ timestamp.Timestamp) error {
	close(m.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestManualSQLTaskDrainDoesNotWaitForPostCommitVisibility(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses, _, _ := newSQLTaskHandlerTestSession(t, ctrl)
	defer ses.Close()
	require.NoError(t, handleCreateSQLTask(context.Background(), ses, &tree.CreateSQLTask{
		Name: tree.Identifier("task_shutdown_visibility"),
	}))
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	defer cancelRequest()
	ownerCtx, cancelOwner := context.WithCancel(context.Background())
	defer cancelOwner()
	taskCtx, cancelTasks := context.WithCancel(ownerCtx)
	rm := &RoutineManager{ctx: ownerCtx, sqlTaskCtx: taskCtx, cancelSQLTasks: cancelTasks}
	ses.setRoutineManager(rm)
	defer ses.setRoutineManager(nil)

	qc := newMockQueryClient()
	qc.cnResponses["cn1:6001"] = &querypb.Response{GetCommit: &querypb.GetCommitResponse{CurrentCommitTS: newTestTimestamp(100, 1)}}
	ses.proc.Base.QueryClient = qc
	visibility := &blockingTaskVisibilityClient{started: make(chan struct{})}
	ses.proc.Base.TxnClient = visibility
	runtime.SetupServiceBasedRuntime("test-service", runtime.DefaultRuntime())
	runtime.ServiceRuntime("test-service").SetGlobalVariables(runtime.ClusterService, &mockMOCluster{
		cnServices: []metadata.CNService{{QueryAddress: "cn1:6001"}},
	})

	result := make(chan error, 1)
	go func() {
		result <- handleExecuteSQLTask(requestCtx, ses, &tree.ExecuteSQLTask{Name: tree.Identifier("task_shutdown_visibility")})
	}()
	select {
	case <-visibility.started:
	case <-time.After(3 * time.Second):
		t.Fatal("task did not reach its post-commit visibility wait")
	}
	drained := make(chan struct{})
	go func() { rm.drainSQLTasks(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(3 * time.Second):
		t.Fatal("task drain waited for the independent visibility barrier")
	}
	cancelRequest()
	select {
	case err := <-result:
		require.Error(t, err)
		require.Contains(t, err.Error(), "SQL task operation completed")
	case <-time.After(3 * time.Second):
		t.Fatal("visibility wait ignored request cancellation")
	}
}

func newSQLTaskHandlerTestSession(t *testing.T, ctrl *gomock.Controller) (*Session, taskservice.TaskService, taskservice.TaskStorage) {
	t.Helper()
	ses := newTestSession(t, ctrl)
	require.NoError(t, ses.SetSessionSysVar(context.Background(), "save_query_result", int8(0)))
	ses.SetDatabaseName("testdb")

	store := taskservice.NewMemTaskStorage()
	ts := taskservice.NewTaskService(runtime.DefaultRuntime(), store)
	t.Cleanup(func() {
		require.NoError(t, ts.Close())
	})
	getPu(ses.GetService()).TaskService = ts
	return ses, ts, store
}

func mustGetTestSQLTasksForFrontend(t *testing.T, store taskservice.TaskStorage, conds ...taskservice.Condition) []taskservice.SQLTask {
	t.Helper()
	tasks, err := store.QuerySQLTask(context.Background(), conds...)
	require.NoError(t, err)
	return tasks
}

type delayedAlterStorage struct {
	taskservice.TaskStorage
	calls int
}

func (s *delayedAlterStorage) UpdateSQLTask(ctx context.Context, rows []taskservice.SQLTask, conds ...taskservice.Condition) (int, error) {
	s.calls++
	if s.calls == 1 {
		time.Sleep(2 * time.Second)
	}
	return s.TaskStorage.UpdateSQLTask(ctx, rows, conds...)
}

func newDelayedAlterSession(t *testing.T) (*Session, taskservice.TaskService, *delayedAlterStorage) {
	t.Helper()
	ses := newTestSession(t, gomock.NewController(t))
	conn := ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl).GetTcpConnection()
	allocator, ok := conn.allocator.allocator.(*LeakCheckAllocator)
	t.Cleanup(func() {
		require.True(t, ok, "expected a leak-check allocator")
		require.True(t, allocator.CheckBalance())
	})
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	t.Cleanup(ses.Close)
	require.NoError(t, ses.SetSessionSysVar(t.Context(), "save_query_result", int8(0)))
	ses.SetDatabaseName("testdb")

	store := &delayedAlterStorage{TaskStorage: taskservice.NewMemTaskStorage()}
	service := taskservice.NewTaskService(runtime.DefaultRuntime(), store)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	pu := getPu(ses.GetService())
	previous := pu.GetTaskService()
	t.Cleanup(func() { pu.SetTaskService(previous) })
	pu.SetTaskService(service)
	return ses, service, store
}

func TestSQLTaskScheduleWithRetainedID(t *testing.T) {
	ses, service, store := newDelayedAlterSession(t)
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		const name = "retained"
		require.NoError(t, handleCreateSQLTask(ctx, ses, &tree.CreateSQLTask{
			Name: name, CronExpr: "0 0 * * * *", Timezone: "UTC", SQLBody: "select 1;",
		}))
		row, err := getSQLTaskByName(ctx, store, name, ses.GetAccountId())
		require.NoError(t, err)
		require.Zero(t, row.TriggerCount)
		parent := fmt.Sprintf("sql-task:%d", row.TaskID)
		n, err := store.AddAsyncTask(ctx, task.AsyncTask{
			Metadata:     task.TaskMetadata{ID: parent + ":2", Executor: task.TaskCode_SQLTask},
			ParentTaskID: parent, Status: task.TaskStatus_Completed,
		})
		require.NoError(t, err)
		require.Equal(t, 1, n)
		alter := &tree.AlterSQLTask{Name: name, Action: tree.AlterTaskSetSchedule, CronExpr: "0 0 */1 * * *", Timezone: "UTC"}
		require.NoError(t, handleAlterSQLTask(ctx, ses, alter))
		service.StartScheduleSQLTask()
		defer service.StopScheduleSQLTask()
		time.Sleep(time.Hour)
		synctest.Wait()
		runs, err := store.QueryAsyncTask(ctx, taskservice.WithTaskParentTaskIDCond(taskservice.EQ, parent))
		require.NoError(t, err)
		require.Len(t, runs, 2)
		require.Equal(t, parent+":2", runs[0].Metadata.ID)
		require.NotEqual(t, runs[0].Metadata.ID, runs[1].Metadata.ID)
		require.LessOrEqual(t, len(runs[1].Metadata.ID), 50)
		got, err := getSQLTaskByName(ctx, store, name, ses.GetAccountId())
		require.NoError(t, err)
		require.Equal(t, uint64(2), got.TriggerCount)
		require.Equal(t, row.NextFireTime+time.Hour.Milliseconds(), got.NextFireTime)
	})
}

func TestSQLTaskFiresDuringAlter(t *testing.T) {
	for _, tc := range []struct {
		name string
		stmt tree.AlterSQLTask
	}{
		{"resume", tree.AlterSQLTask{Action: tree.AlterTaskResume}},
		{"schedule", tree.AlterSQLTask{Action: tree.AlterTaskSetSchedule, CronExpr: "0 0 */1 * * *", Timezone: "UTC"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, service, store := newDelayedAlterSession(t)
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				const name = "firing"
				require.NoError(t, handleCreateSQLTask(ctx, ses, &tree.CreateSQLTask{
					Name: name, CronExpr: "0 0 * * * *", Timezone: "UTC", SQLBody: "select 1;",
				}))
				row, err := getSQLTaskByName(ctx, store, name, ses.GetAccountId())
				require.NoError(t, err)
				due := time.UnixMilli(row.NextFireTime)
				service.StartScheduleSQLTask()
				defer service.StopScheduleSQLTask()

				time.Sleep(time.Until(due.Add(-time.Second)))
				tc.stmt.Name = name
				require.NoError(t, handleAlterSQLTask(ctx, ses, &tc.stmt))
				time.Sleep(time.Until(due.Add(20 * time.Second)))
				synctest.Wait()
				runs, err := store.QueryAsyncTask(ctx)
				require.NoError(t, err)
				require.Len(t, runs, 1)
				row, err = getSQLTaskByName(ctx, store, name, ses.GetAccountId())
				require.NoError(t, err)
				require.Equal(t, due.Add(time.Hour).UnixMilli(), row.NextFireTime)
				require.Equal(t, 2, store.calls)
				if tc.stmt.Action == tree.AlterTaskSetSchedule {
					require.Equal(t, tc.stmt.CronExpr, row.CronExpr)
				}

				time.Sleep(time.Hour)
				synctest.Wait()
				runs, err = store.QueryAsyncTask(ctx)
				require.NoError(t, err)
				require.Len(t, runs, 2)
			})
		})
	}
}
