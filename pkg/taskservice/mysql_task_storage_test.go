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
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"go.uber.org/zap"
)

func TestRequestDaemonTaskStatusSQL(t *testing.T) {
	for _, tc := range []struct {
		name    string
		runner  string
		lastRun time.Time
		matched int64
	}{
		{name: "current claim", runner: "owner'quoted", lastRun: time.Date(2026, 8, 1, 12, 0, 0, 123456000, time.UTC), matched: 1},
		{name: "unassigned null claim", matched: 1},
		{name: "superseded", runner: "owner", matched: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage, mock := newMockStorage(t)
			observed := newDaemonTaskForTest(42, task.TaskStatus_Running, tc.runner)
			observed.AccountID = 17
			observed.LastRun = tc.lastRun
			mock.ExpectExec(requestDaemonTaskStatus).
				WithArgs(task.TaskStatus_PauseRequested, observed.ID, observed.AccountID, observed.TaskStatus, tc.runner, tc.runner, nullTime(tc.lastRun)).
				WillReturnResult(sqlmock.NewResult(0, tc.matched))
			n, err := storage.RequestDaemonTaskStatus(context.Background(), observed, task.TaskStatus_PauseRequested)
			require.NoError(t, err)
			require.Equal(t, int(tc.matched), n)
			mock.ExpectClose()
			require.NoError(t, storage.Close())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDaemonTaskErrorSQLPreservesLease(t *testing.T) {
	for _, release := range []bool{false, true} {
		for _, outcome := range []string{"matched", "superseded", "exec-error", "result-error", "null-claim"} {
			name := "record/" + outcome
			if release {
				name = "release/" + outcome
			}
			t.Run(name, func(t *testing.T) {
				db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
				require.NoError(t, err)
				defer db.Close()
				claim := newDaemonTaskForTest(1, task.TaskStatus_Running, "r1")
				claim.LastRun = time.Now().UTC().Truncate(time.Microsecond)
				var token any = claim.LastRun
				if outcome == "null-claim" {
					claim.LastRun = time.Time{}
					token = nil
				}
				details, err := claim.Details.Marshal()
				require.NoError(t, err)
				query := "update sys_daemon_task set details=?, update_at=?"
				if release {
					query += fmt.Sprintf(", task_status=%d, task_runner='', last_heartbeat=NULL", task.TaskStatus_RestartRequested)
				}
				query += " where task_id=? and task_status=? and task_runner=? and last_run <=> ?"
				expect := mock.ExpectExec(query).WithArgs(details, claim.UpdateAt, claim.ID, task.TaskStatus_Running, "r1", token)
				want := 1
				switch outcome {
				case "superseded":
					want = 0
					expect.WillReturnResult(sqlmock.NewResult(0, 0))
				case "exec-error":
					expect.WillReturnError(errors.New("storage unavailable"))
				case "result-error":
					expect.WillReturnResult(sqlmock.NewErrorResult(errors.New("unknown result")))
				default:
					expect.WillReturnResult(sqlmock.NewResult(0, 1))
				}
				storage := &mysqlTaskStorage{db: db}
				n, err := storage.UpdateDaemonTaskError(context.Background(), claim, release)
				if outcome == "exec-error" || outcome == "result-error" {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					require.Equal(t, want, n)
				}
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	}
}

func TestLastRunConditionPrecision(t *testing.T) {
	value := time.Date(2026, 9, 5, 8, 0, 0, 123456000, time.FixedZone("UTC+8", 8*3600))
	c := &lastRunCond{value: value}
	require.Equal(t, "last_run <=> ?", c.sql())
	require.True(t, c.eval(value.UTC()))
	require.False(t, c.eval(value.Add(time.Microsecond)))
	require.False(t, c.eval("invalid"))
	require.Equal(t, "last_run <=> ?", (&lastRunCond{}).sql())
	clause, bound := buildDaemonTaskWhereClauseWithArgs(newConditions(WithLastRun(value)))
	require.Equal(t, " AND "+c.sql(), clause)
	require.Equal(t, []any{value}, bound)
	_, bound = buildDaemonTaskWhereClauseWithArgs(newConditions(WithLastRun(time.Time{})))
	require.Equal(t, []any{nil}, bound)
}

func TestDaemonAccountConditionBindings(t *testing.T) {
	lastRun := time.Date(2026, 9, 5, 8, 0, 0, 123456000, time.UTC)
	for _, account := range []string{"sys", "", "tenant'quoted", `tenant\path`} {
		for _, op := range []Op{EQ, GT, GE, LT, LE} {
			for range 10 {
				clause, args := buildDaemonTaskWhereClauseWithArgs(newConditions(WithAccount(op, account), WithLastRun(lastRun)))
				accountClause := "account" + OpName[op] + "?"
				require.Contains(t, clause, accountClause)
				require.Contains(t, clause, "last_run <=> ?")
				if strings.Index(clause, accountClause) < strings.Index(clause, "last_run <=> ?") {
					require.Equal(t, []any{account, lastRun}, args)
				} else {
					require.Equal(t, []any{lastRun, account}, args)
				}
			}
		}
	}
	clause, args := buildDaemonTaskWhereClauseWithArgs(newConditions(WithAccount(EQ, "sys"), WithLastRun(time.Time{})))
	require.Contains(t, clause, "last_run <=> ?")
	require.Contains(t, args, nil)
	require.Contains(t, args, "sys")
}

func TestDaemonAccountConditionStorageCalls(t *testing.T) {
	storage, mock := newMockStorage(t)
	ctx := context.Background()
	condition := WithAccount(EQ, "tenant")
	where := " AND account=?"
	mock.ExpectQuery(selectDaemonTask + where + " order by task_id").WithArgs("tenant").WillReturnRows(sqlmock.NewRows(daemonHeads))
	rows, err := storage.RunQueryDaemonTask(ctx, storage.db, condition)
	require.NoError(t, err)
	require.Empty(t, rows)
	d := newDaemonTaskForTest(1, task.TaskStatus_Running, "runner")
	mock.ExpectExec(updateDaemonTask+where).WithArgs(
		sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(),
		sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(),
		sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), "tenant",
	).WillReturnResult(sqlmock.NewResult(0, 1))
	n, err := storage.RunUpdateDaemonTask(ctx, []task.DaemonTask{d}, storage.db, condition)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	mock.ExpectExec(updateDaemonTaskStatus+where).WithArgs(task.TaskStatus_Paused, d.UpdateAt, nil, d.ID, "tenant").WillReturnResult(sqlmock.NewResult(0, 1))
	n, err = storage.RunUpdateDaemonTaskStatus(ctx, d.ID, task.TaskStatus_Paused, d.UpdateAt, time.Time{}, storage.db, condition)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	mock.ExpectExec(deleteDaemonTask + where).WithArgs("tenant").WillReturnResult(sqlmock.NewResult(0, 1))
	n, err = storage.RunDeleteDaemonTask(ctx, storage.db, condition)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	mock.ExpectClose()
	require.NoError(t, storage.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBuildWhereClause(t *testing.T) {
	cases := []struct {
		condition conditions

		expected string
	}{
		{
			condition: conditions(map[condCode]condition{CondTaskID: &taskIDCond{op: EQ, taskID: 1}}),
			expected:  " AND task_id=1",
		},
		{
			condition: conditions(
				map[condCode]condition{
					CondTaskID:           &taskIDCond{op: EQ, taskID: 1},
					CondTaskRunner:       &taskRunnerCond{op: EQ, taskRunner: "abc"},
					CondTaskStatus:       &taskStatusCond{op: IN, taskStatus: []task.TaskStatus{task.TaskStatus_Created}},
					CondTaskEpoch:        &taskEpochCond{op: LE, taskEpoch: 100},
					CondTaskParentTaskID: &taskParentTaskIDCond{op: GE, taskParentTaskID: "ab"},
					CondTaskExecutor:     &taskExecutorCond{op: GE, taskExecutor: 1},
				},
			),
			expected: " AND task_id=1 AND task_runner='abc' AND task_status IN (0) AND task_epoch<=100 AND task_parent_id>='ab' AND task_metadata_executor>=1",
		},
		{
			condition: conditions(map[condCode]condition{
				CondTaskRunner:       &taskRunnerCond{op: EQ, taskRunner: "abc"},
				CondTaskStatus:       &taskStatusCond{op: IN, taskStatus: []task.TaskStatus{task.TaskStatus_Created}},
				CondTaskParentTaskID: &taskParentTaskIDCond{op: GE, taskParentTaskID: "ab"},
				CondTaskExecutor:     &taskExecutorCond{op: LE, taskExecutor: 1},
			},
			),
			expected: " AND task_runner='abc' AND task_status IN (0) AND task_parent_id>='ab' AND task_metadata_executor<=1",
		},
	}

	for _, c := range cases {
		result := buildWhereClause(&c.condition)
		actual := strings.Split(result, " AND ")
		expected := strings.Split(c.expected, " AND ")
		slices.Sort(actual)
		slices.Sort(expected)
		assert.Equal(t, expected, actual)
	}
}

var (
	asyncRows = []string{
		"task_id",
		"task_metadata_id",
		"task_metadata_executor",
		"task_metadata_context",
		"task_metadata_option",
		"task_parent_id",
		"task_status",
		"task_runner",
		"task_epoch",
		"last_heartbeat",
		"result_code",
		"error_msg",
		"create_at",
		"end_at"}

	cronRows = []string{
		"task_id",
		"task_metadata_id",
		"task_metadata_executor",
		"task_metadata_context",
		"task_metadata_option",
		"cron_expr",
		"next_time",
		"trigger_times",
		"create_at",
		"update_at",
	}

	daemonHeads = []string{
		"task_id",
		"task_metadata_id",
		"task_metadata_executor",
		"task_metadata_context",
		"task_metadata_option",
		"account_id",
		"account",
		"task_type",
		"task_runner",
		"task_status",
		"last_heartbeat",
		"create_at",
		"update_at",
		"end_at",
		"last_run",
		"details",
	}

	daemonRows = []string{
		"task_id",
		"task_metadata_id",
		"task_metadata_executor",
		"task_metadata_context",
		"task_metadata_option",
		"account_id",
		"account",
		"task_type",
		"task_runner",
		"task_status",
		"last_heartbeat",
		"create_at",
		"update_at",
		"end_at",
		"last_run",
		"details",
	}

	sqlTaskRows = []string{
		"task_id",
		"task_name",
		"account_id",
		"database_name",
		"cron_expr",
		"timezone",
		"sql_body",
		"gate_condition",
		"retry_limit",
		"timeout_seconds",
		"enabled",
		"next_fire_time",
		"trigger_count",
		"schedule_generation",
		"creator",
		"creator_user_id",
		"creator_role_id",
		"created_at",
		"updated_at",
	}

	sqlTaskRunRows = []string{
		"run_id",
		"task_id",
		"task_name",
		"account_id",
		"scheduled_at",
		"started_at",
		"finished_at",
		"duration_seconds",
		"status",
		"trigger_type",
		"attempt_number",
		"rows_affected",
		"error_code",
		"error_message",
		"gate_result",
		"runner_cn",
	}
)

func TestPingContext(t *testing.T) {
	storage, mock := newMockStorage(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	DebugCtlTaskFramework(true)
	assert.NoError(t, storage.PingContext(ctx))
	DebugCtlTaskFramework(false)
	assert.NoError(t, storage.PingContext(ctx))
	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestMySQLTaskStorageCloseIsTerminalAfterDriverError(t *testing.T) {
	for _, closeErr := range []error{
		errors.New("bad connection"),
		errors.New("write: broken pipe"),
	} {
		t.Run(closeErr.Error(), func(t *testing.T) {
			storage, mock := newMockStorage(t)
			mock.ExpectClose().WillReturnError(closeErr)

			require.NoError(t, storage.Close())
			require.NoError(t, mock.ExpectationsWereMet())
			require.ErrorContains(t, storage.PingContext(context.Background()), "database is closed")
			require.NoError(t, storage.Close())
		})
	}
}

func TestAsyncTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	mock.ExpectExec(insertAsyncTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WithArgs("a", 0, []byte(nil), "{}", "", 0, "", 0, 0, sqlmock.AnyArg(), 0).
		WillReturnResult(sqlmock.NewResult(1, 1))

	affected, err := storage.AddAsyncTask(context.Background(), newTaskFromMetadata(task.TaskMetadata{ID: "a"}))
	assert.NoError(t, err)
	assert.Equal(t, 1, affected)

	mock.ExpectQuery(selectAsyncTask + " AND task_id=1 order by task_id").
		WillReturnRows(sqlmock.NewRows(asyncRows).
			AddRow(1, "a", 0, []byte(nil), "{}", "", 0, "", 0, 0, 0, "", 0, 0))
	asyncTask, err := storage.QueryAsyncTask(context.Background(), WithTaskIDCond(EQ, 1))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(asyncTask))
	assert.Equal(t, "a", asyncTask[0].Metadata.ID)

	mock.ExpectBegin()
	mock.ExpectExec(updateAsyncTask+" AND task_epoch=0").
		WithArgs(0, []byte(nil), "{}", "", 0, "c1", 0, 0, 0, "", 0, 0, 1).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	asyncTask[0].TaskRunner = "c1"
	affected, err = storage.UpdateAsyncTask(context.Background(), []task.AsyncTask{asyncTask[0]}, WithTaskEpochCond(EQ, 0))
	assert.NoError(t, err)
	assert.Equal(t, 1, affected)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestCronTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	mock.ExpectExec(insertCronTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?)"+" on duplicate key update cron_expr=cron_expr").
		WithArgs("a", 0, []byte(nil), "{}", "mock_cron_expr", sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))

	affected, err := storage.AddCronTask(context.Background(), newTestCronTask("a", "mock_cron_expr"))
	assert.NoError(t, err)
	assert.Equal(t, 1, affected)

	mock.ExpectQuery(selectCronTask + " AND cron_task_id=1").
		WillReturnRows(sqlmock.NewRows(cronRows).
			AddRow(1, "a", 0, []byte(nil), "{}", "mock_cron_expr", 0, 0, 0, 0))
	cronTask, err := storage.QueryCronTask(context.Background(), WithCronTaskId(EQ, 1))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(cronTask))
	assert.Equal(t, "a", cronTask[0].Metadata.ID)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestSQLTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	now := time.Now()
	sqlTask := newTestSQLTask("task_a", 1)
	sqlTask.CreatedAt = now
	sqlTask.UpdatedAt = now

	mock.ExpectBegin()
	mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
		WithArgs(sqlTask.AccountID).
		WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(sqlTask.AccountID))
	mock.ExpectExec(insertSQLTask).
		WithArgs(
			sqlTask.TaskName,
			sqlTask.AccountID,
			sqlTask.DatabaseName,
			sqlTask.CronExpr,
			sqlTask.Timezone,
			sqlTask.SQLBody,
			sqlTask.GateCondition,
			sqlTask.RetryLimit,
			sqlTask.TimeoutSeconds,
			uint8(1),
			sqlTask.NextFireTime,
			sqlTask.TriggerCount,
			sqlTask.Creator,
			sqlTask.CreatorUserID,
			sqlTask.CreatorRoleID,
			sqlTask.CreatedAt,
			sqlTask.UpdatedAt,
		).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
	affected, err := storage.AddSQLTask(context.Background(), sqlTask)
	require.NoError(t, err)
	require.Equal(t, 1, affected)

	mock.ExpectQuery(selectSQLTask + " AND task_name = 'task_a' order by task_id").
		WillReturnRows(sqlmock.NewRows(sqlTaskRows).
			AddRow(1, "task_a", 1, "db1", "0 * * * *", "UTC", "select 1", "select 1", 1, 30, 1, 10, 0, 1, "root", 0, 0, now, now))
	tasks, err := storage.QuerySQLTask(context.Background(), WithTaskName(EQ, "task_a"))
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.True(t, tasks[0].Enabled)

	updated := tasks[0]
	updated.Timezone = "Asia/Shanghai"
	mock.ExpectExec("update sql_task set enabled=1, next_fire_time=?, updated_at=? where task_id=? and account_id=? and schedule_generation=? and trigger_count=?").
		WithArgs(updated.NextFireTime, updated.UpdatedAt, updated.TaskID, updated.AccountID, updated.ScheduleGeneration, tasks[0].TriggerCount).
		WillReturnResult(sqlmock.NewResult(0, 0))
	affected, err = storage.AlterSQLTask(t.Context(), tasks[0], updated, SQLTaskResume)
	require.NoError(t, err)
	require.Zero(t, affected)

	mock.ExpectExec("update sql_task set schedule_generation=greatest(trigger_count, schedule_generation)+1, trigger_count=schedule_generation, cron_expr=?, `timezone`=?, next_fire_time=?, updated_at=? where task_id=? and account_id=? and schedule_generation=? and trigger_count < 9223372036854775807 and schedule_generation < 9223372036854775807 and trigger_count=?").
		WithArgs(updated.CronExpr, updated.Timezone, updated.NextFireTime, updated.UpdatedAt, updated.TaskID, updated.AccountID, updated.ScheduleGeneration, tasks[0].TriggerCount).
		WillReturnResult(sqlmock.NewResult(0, 1))
	affected, err = storage.AlterSQLTask(context.Background(), tasks[0], updated, SQLTaskSetSchedule)
	require.NoError(t, err)
	require.Equal(t, 1, affected)

	mock.ExpectBegin()
	mock.ExpectQuery(selectSQLTaskIDForUpdate + " AND task_id=1 order by task_id for update").
		WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow(uint64(1)))
	mock.ExpectExec("delete from sys_async_task where task_parent_id in (?)").
		WithArgs("sql-task:1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("delete from sql_task where task_id in (?)").
		WithArgs(uint64(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	affected, err = storage.DeleteSQLTask(context.Background(), WithTaskIDCond(EQ, 1))
	require.NoError(t, err)
	require.Equal(t, 1, affected)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestSQLTaskRunInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	now := time.Now()
	mock.ExpectQuery(selectSQLTaskRun + " AND status = 'RUNNING' order by run_id desc").
		WillReturnRows(sqlmock.NewRows(sqlTaskRunRows).
			AddRow(1, 1, "task_a", 1, now, now, nil, 0, SQLTaskStatusRunning, SQLTaskTriggerScheduled, 1, 0, 0, nil, 1, "cn1"))
	runs, err := storage.QuerySQLTaskRun(context.Background(), WithSQLTaskRunStatus(EQ, SQLTaskStatusRunning))
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.True(t, runs[0].GateResult)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func newMockStorage(t *testing.T) (*mysqlTaskStorage, sqlmock.Sqlmock) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	return &mysqlTaskStorage{db: db}, mock
}

func newCdcInfo(t *testing.T) task.DaemonTask {
	details := &task.Details{
		AccountID: catalog.System_Account,
		Account:   "sys",
		Username:  "root",
		Details: &task.Details_CreateCdc{
			CreateCdc: &task.CreateCdcDetails{
				TaskName: "task1",
				TaskId:   "taskID-1",
				Accounts: []*task.Account{
					{
						Id:   uint64(catalog.System_Account),
						Name: "sys",
					},
				},
			},
		},
	}

	mdata := task.TaskMetadata{
		ID:       "taskID-1",
		Executor: task.TaskCode_InitCdc,
		Options: task.TaskOptions{
			MaxRetryTimes: 3,
			RetryInterval: 10,
			DelayDuration: 0,
			Concurrency:   0,
		},
	}

	dt := task.DaemonTask{
		Metadata:   mdata,
		TaskType:   details.Type(),
		TaskStatus: task.TaskStatus_Created,
		Details:    details,
		CreateAt:   time.Now(),
		UpdateAt:   time.Now(),
	}
	return dt
}

func newDaemonTaskRows(t *testing.T, dt task.DaemonTask) *sqlmock.Rows {
	dbytes, err := dt.Details.Marshal()
	assert.NoError(t, err)

	return sqlmock.NewRows(daemonHeads).AddRow(
		0,
		dt.Metadata.ID,
		dt.Metadata.Executor,
		dt.Metadata.Context,
		json.MustMarshal(dt.Metadata.Options),
		catalog.System_Account,
		"sys",
		dt.TaskType,
		dt.TaskRunner,
		dt.TaskStatus,
		dt.LastHeartbeat,
		dt.CreateAt,
		dt.UpdateAt,
		dt.EndAt,
		dt.LastRun,
		dbytes,
	)
}

func newInsertDaemonTaskExpect(t *testing.T, mock sqlmock.Sqlmock) {
	mock.ExpectExec(insertDaemonTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WithArgs(
			sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))
}

func TestUpdateCdcTask(t *testing.T) {
	storage, mock := newMockStorage(t)

	dt := newCdcInfo(t)

	var affected int
	var err error

	mock.ExpectBegin()

	mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(
		newDaemonTaskRows(t, dt),
	)

	mock.ExpectExec(updateCDCDaemonStatus).WithArgs(
		task.TaskStatus_Canceled, uint64(0),
	).WillReturnResult(sqlmock.NewResult(0, 1))

	callback2 := func(ctx context.Context, ts task.TaskStatus, keyMap map[CDCTaskKey]struct{}, se SqlExecutor) (int, error) {
		keyMap[CDCTaskKey{
			AccountId: uint64(catalog.System_Account),
			TaskId:    dt.Metadata.ID,
		}] = struct{}{}
		return 1, nil
	}

	mock.ExpectCommit()
	affected, err = storage.UpdateCDCTask(
		context.Background(),
		task.TaskStatus_Canceled,
		callback2,
	)
	assert.NoError(t, err)
	assert.Greater(t, affected, 0)

	mock.ExpectBegin()

	dt.TaskStatus = task.TaskStatus_Paused
	mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(
		newDaemonTaskRows(t, dt),
	)

	_, err = storage.UpdateCDCTask(
		context.Background(),
		task.TaskStatus_PauseRequested,
		callback2,
	)
	assert.Error(t, err)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func Test_AddDaemonTask(t *testing.T) {
	storage, mock := newMockStorage(t)

	details := &task.Details{
		AccountID: catalog.System_Account,
		Account:   "sys",
		Username:  "root",
		Details: &task.Details_CreateCdc{
			CreateCdc: &task.CreateCdcDetails{
				TaskName: "task1",
				TaskId:   "taskID-1",
				Accounts: []*task.Account{
					{
						Id:   uint64(catalog.System_Account),
						Name: "sys",
					},
				},
			},
		},
	}

	mdata := task.TaskMetadata{
		ID:       "taskID-1",
		Executor: task.TaskCode_InitCdc,
		Options: task.TaskOptions{
			MaxRetryTimes: 3,
			RetryInterval: 10,
			DelayDuration: 0,
			Concurrency:   0,
		},
	}

	dt := task.DaemonTask{
		Metadata:   mdata,
		TaskType:   details.Type(),
		TaskStatus: task.TaskStatus_Created,
		Details:    details,
		CreateAt:   time.Now(),
		UpdateAt:   time.Now(),
	}

	newInsertDaemonTaskExpect(t, mock)

	cnt, err := storage.AddDaemonTask(context.Background(), dt)
	assert.NoError(t, err)
	assert.Greater(t, cnt, 0)

	mock.ExpectBegin()
	mock.ExpectExec(updateDaemonTask).WithArgs(
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
		sqlmock.AnyArg(),
	).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	cnt, err = storage.UpdateDaemonTask(context.Background(), []task.DaemonTask{dt})
	assert.NoError(t, err)
	assert.Greater(t, cnt, 0)

	mock.ExpectExec(deleteDaemonTask).WillReturnResult(sqlmock.NewResult(0, 1))

	cnt, err = storage.DeleteDaemonTask(context.Background())
	assert.NoError(t, err)
	assert.Greater(t, cnt, 0)

	mock.ExpectClose()
	_ = storage.Close()
}

func Test_labels(t *testing.T) {
	storage, mock := newMockStorage(t)

	dt := newCdcInfo(t)

	mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, dt))

	labels := NewCnLabels("xxx")
	labels.Add("xxx", []string{"sys"})
	fmt.Println(labels.String())
	cond := WithLabels(IN, labels)

	tks, err := storage.QueryDaemonTask(context.Background(), cond)
	assert.NoError(t, err)
	assert.Greater(t, len(tks), 0)

	mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, dt))

	labels2 := NewCnLabels("xxx")
	labels2.Add("yyy", []string{"sys"})
	fmt.Println(labels2.String())
	cond2 := WithLabels(IN, labels2)

	tks, err = storage.QueryDaemonTask(context.Background(), cond2)
	assert.NoError(t, err)
	assert.Equal(t, len(tks), 0)

	_ = mock.ExpectClose()
	_ = storage.Close()
}

func TestUpdateAsyncTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	mock.ExpectExec(insertAsyncTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WithArgs("a", 0, []byte(nil), "{}", "", 0, "", 0, 0, sqlmock.AnyArg(), 0).
		WillReturnResult(sqlmock.NewResult(1, 1))

	affected, err := storage.AddAsyncTask(context.Background(), newTaskFromMetadata(task.TaskMetadata{ID: "a"}))
	assert.NoError(t, err)
	assert.Equal(t, 1, affected)

	mock.ExpectQuery(selectAsyncTask + " AND task_id=1 order by task_id").
		WillReturnRows(sqlmock.NewRows(asyncRows).
			AddRow(1, "a", 0, []byte(nil), "{}", "", 0, "", 0, 0, 0, "", 0, 0))
	asyncTask, err := storage.QueryAsyncTask(context.Background(), WithTaskIDCond(EQ, 1))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(asyncTask))
	assert.Equal(t, "a", asyncTask[0].Metadata.ID)

	mock.ExpectBegin()
	updateSql := "update sys_async_task set error_msg=NULL where task_id=1"
	mock.ExpectExec(updateSql).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	asyncTask[0].TaskRunner = "c1"
	tx, err := storage.db.Begin()
	assert.NoError(t, err)
	_, err = tx.ExecContext(context.Background(), updateSql)
	assert.NoError(t, err)
	assert.NoError(t, tx.Commit())

	mock.ExpectQuery(selectAsyncTask + " AND task_id=1 order by task_id").
		WillReturnRows(sqlmock.NewRows(asyncRows).
			AddRow(1, "a", 0, []byte(nil), "{}", "", 0, "", 0, 0, 0, nil, 0, 0))
	_, err = storage.QueryAsyncTask(context.Background(), WithTaskIDCond(EQ, 1))
	assert.NoError(t, err)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestDaemonTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	mock.ExpectExec(insertDaemonTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WithArgs("-", 0, []byte(nil), "{}", 0, sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))

	affected, err := storage.AddDaemonTask(context.Background(), newDaemonTaskForTest(1, task.TaskStatus_Created, ""))
	assert.NoError(t, err)
	assert.Equal(t, 1, affected)

	mock.ExpectQuery(selectDaemonTask + " AND task_id=1 order by task_id").
		WillReturnRows(sqlmock.NewRows(daemonRows).
			AddRow(1, "a", 0, []byte(nil), "{}", 0, 0, "", 0, 0, time.Time{}, time.Time{}, time.Time{}, time.Time{}, time.Time{}, 0))

	daemonTask, err := storage.QueryDaemonTask(context.Background(), WithTaskIDCond(EQ, 1))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(daemonTask))
	assert.Equal(t, "a", daemonTask[0].Metadata.ID)

	mock.ExpectBegin()
	mock.ExpectExec(updateDaemonTask).
		WithArgs(0, []byte(nil), "{}", "Unknown", 0, sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
	update, err := storage.UpdateDaemonTask(context.Background(), []task.DaemonTask{{
		ID: 0, Metadata: task.TaskMetadata{ID: "test"}, Details: &task.Details{},
	}})
	assert.NoError(t, err)
	assert.Equal(t, 1, update)

	mock.ExpectBegin()
	mock.ExpectExec(heartbeatDaemonTask).
		WithArgs(time.Time{}, 0, "", time.Time{}).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	heartbeat, err := storage.HeartbeatDaemonTask(context.Background(), []task.DaemonTask{{
		ID: 0, Metadata: task.TaskMetadata{ID: "test"},
	}})
	assert.NoError(t, err)
	assert.Equal(t, 1, heartbeat)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestNewMysqlTaskStorage(t *testing.T) {
	invalid, err := newMysqlTaskStorage(nil, "root@tcp(localhost)/mo_task?parseTime=invalid")
	require.Error(t, err)
	require.Nil(t, invalid)
	store, err := newMysqlTaskStorage(nil, "root:111@tcp(127.0.0.1:3306)/mo_task")
	require.NoError(t, err)
	require.NotNil(t, store)
	require.NoError(t, store.Close())
}

func TestDeleteAsyncTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	expectedSQL := deleteAsyncTask + buildWhereClause(newConditions(WithTaskStatusCond(task.TaskStatus_Completed)))
	mock.ExpectExec(expectedSQL).WillReturnResult(sqlmock.NewResult(0, 2))

	affected, err := storage.DeleteAsyncTask(context.Background(), WithTaskStatusCond(task.TaskStatus_Completed))
	require.NoError(t, err)
	require.Equal(t, 2, affected)

	mock.ExpectExec(expectedSQL).WillReturnError(errors.New("delete failed"))
	_, err = storage.DeleteAsyncTask(context.Background(), WithTaskStatusCond(task.TaskStatus_Completed))
	require.Error(t, err)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestTaskExistsAndGetTriggerTimes(t *testing.T) {
	storage, mock := newMockStorage(t)

	mock.ExpectQuery(countTaskId).WithArgs("task-a").
		WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(1))
	ok, err := storage.taskExists(context.Background(), "task-a")
	require.NoError(t, err)
	require.True(t, ok)

	mock.ExpectQuery(getTriggerTimes).WithArgs("cron-a").
		WillReturnRows(sqlmock.NewRows([]string{"trigger_times"}).AddRow(uint64(9)))
	trigger, err := storage.getTriggerTimes(context.Background(), "cron-a")
	require.NoError(t, err)
	require.Equal(t, uint64(9), trigger)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestUpdateCronTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)

	cronTask := newTestCronTask("cron-task-1", "*/5 * * * * *")
	cronTask.ID = 11
	cronTask.TriggerTimes = 2
	cronTask.Metadata.Executor = task.TaskCode_TestOnly
	cronTask.Metadata.Context = []byte("cron-context")
	cronTask.CreateAt = 100
	cronTask.UpdateAt = 200
	cronTask.NextTime = 300

	asyncTask := newTestAsyncTask("cron-task-1")
	asyncTask.Metadata.Executor = task.TaskCode_TestOnly
	asyncTask.Metadata.Context = []byte("async-context")
	asyncTask.Status = task.TaskStatus_Running
	asyncTask.TaskRunner = "runner-1"
	asyncTask.Epoch = 1
	asyncTask.LastHeartbeat = 10
	asyncTask.CreateAt = 11
	asyncTask.CompletedAt = 12

	mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
		WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(0))
	mock.ExpectQuery(getTriggerTimes).WithArgs(cronTask.Metadata.ID).
		WillReturnRows(sqlmock.NewRows([]string{"trigger_times"}).AddRow(uint64(1)))
	mock.ExpectBegin()
	mock.ExpectExec(insertAsyncTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WithArgs(
			asyncTask.Metadata.ID,
			asyncTask.Metadata.Executor,
			asyncTask.Metadata.Context,
			sqlmock.AnyArg(),
			asyncTask.ParentTaskID,
			asyncTask.Status,
			asyncTask.TaskRunner,
			asyncTask.Epoch,
			asyncTask.LastHeartbeat,
			asyncTask.CreateAt,
			asyncTask.CompletedAt).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(updateCronTask).
		WithArgs(
			cronTask.Metadata.Executor,
			cronTask.Metadata.Context,
			sqlmock.AnyArg(),
			cronTask.CronExpr,
			cronTask.NextTime,
			cronTask.TriggerTimes,
			cronTask.CreateAt,
			cronTask.UpdateAt,
			cronTask.ID).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	affected, err := storage.UpdateCronTask(context.Background(), cronTask, asyncTask)
	require.NoError(t, err)
	require.Equal(t, 2, affected)

	// task exists branch
	mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
		WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(1))
	affected, err = storage.UpdateCronTask(context.Background(), cronTask, asyncTask)
	require.NoError(t, err)
	require.Equal(t, 0, affected)

	// trigger times mismatch branch
	mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
		WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(0))
	mock.ExpectQuery(getTriggerTimes).WithArgs(cronTask.Metadata.ID).
		WillReturnRows(sqlmock.NewRows([]string{"trigger_times"}).AddRow(uint64(99)))
	_, err = storage.UpdateCronTask(context.Background(), cronTask, asyncTask)
	require.Error(t, err)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestRemoveDuplicateTasks(t *testing.T) {
	asyncTasks := []task.AsyncTask{
		{Metadata: task.TaskMetadata{ID: "a"}},
		{Metadata: task.TaskMetadata{ID: "b"}},
	}
	daemonTasks := []task.DaemonTask{
		{Metadata: task.TaskMetadata{ID: "a"}},
		{Metadata: task.TaskMetadata{ID: "b"}},
	}

	dupErr := &mysqlDriver.MySQLError{
		Number:  moerr.ER_DUP_ENTRY,
		Message: "Duplicate entry 'a' for key",
	}
	otherErr := errors.New("not mysql err")

	remainingAsync, err := removeDuplicateTasks(dupErr, asyncTasks, func(t task.AsyncTask) string { return t.Metadata.ID })
	require.NoError(t, err)
	require.Len(t, remainingAsync, 1)
	require.Equal(t, "b", remainingAsync[0].Metadata.ID)

	remainingDaemon, err := removeDuplicateTasks(dupErr, daemonTasks, func(t task.DaemonTask) string { return t.Metadata.ID })
	require.NoError(t, err)
	require.Len(t, remainingDaemon, 1)
	require.Equal(t, "b", remainingDaemon[0].Metadata.ID)

	_, err = removeDuplicateTasks(otherErr, asyncTasks, func(t task.AsyncTask) string { return t.Metadata.ID })
	require.Error(t, err)
	_, err = removeDuplicateTasks(otherErr, daemonTasks, func(t task.DaemonTask) string { return t.Metadata.ID })
	require.Error(t, err)
}

func TestRemoveDuplicateTasksPreservesErrorAndSliceSemantics(t *testing.T) {
	id := func(t task.AsyncTask) string { return t.Metadata.ID }
	input := []task.AsyncTask{
		{Metadata: task.TaskMetadata{ID: "first"}},
		{Metadata: task.TaskMetadata{ID: "duplicate"}},
		{Metadata: task.TaskMetadata{ID: "last"}},
	}
	duplicate := &mysqlDriver.MySQLError{Number: moerr.ER_DUP_ENTRY, Message: "duplicate"}
	result, err := removeDuplicateTasks(fmt.Errorf("wrapped: %w", duplicate), input, id)
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.Equal(t, []string{"first", "last"}, []string{result[0].Metadata.ID, result[1].Metadata.ID})
	require.Same(t, &input[0], &result[0])

	other := &mysqlDriver.MySQLError{Number: 1, Message: "duplicate"}
	result, err = removeDuplicateTasks(other, input, id)
	require.Same(t, other, err)
	require.Nil(t, result)

	// An unmatched duplicate leaves the retry input unchanged and in place.
	unmatchedInput := []task.AsyncTask{{Metadata: task.TaskMetadata{ID: "alpha"}}, {Metadata: task.TaskMetadata{ID: "beta"}}}
	unmatchedWant := append([]task.AsyncTask(nil), unmatchedInput...)
	result, err = removeDuplicateTasks(duplicate, unmatchedInput, id)
	require.NoError(t, err)
	require.Equal(t, unmatchedWant, result)
	require.Len(t, result, 2)
	require.Same(t, &unmatchedInput[0], &result[0])

	daemonInput := []task.DaemonTask{{Metadata: task.TaskMetadata{ID: "alpha"}}, {Metadata: task.TaskMetadata{ID: "beta"}}}
	daemonWant := append([]task.DaemonTask(nil), daemonInput...)
	daemons, err := removeDuplicateTasks(duplicate, daemonInput, func(t task.DaemonTask) string { return t.Metadata.ID })
	require.NoError(t, err)
	require.Equal(t, daemonWant, daemons)
	require.Len(t, daemons, 2)
	require.Same(t, &daemonInput[0], &daemons[0])

	var empty []task.AsyncTask
	result, err = removeDuplicateTasks(duplicate, empty, id)
	require.NoError(t, err)
	require.Nil(t, result)
}

func TestAddAsyncTaskWithDuplicateEntry(t *testing.T) {
	storage, mock := newMockStorage(t)

	tasks := []task.AsyncTask{
		newTestAsyncTask("dup-a"),
		newTestAsyncTask("dup-b"),
	}
	dupErr := &mysqlDriver.MySQLError{
		Number:  moerr.ER_DUP_ENTRY,
		Message: "Duplicate entry 'dup-a' for key",
	}
	mock.ExpectExec(insertAsyncTask + "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?),(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WillReturnError(dupErr)
	mock.ExpectExec(insertAsyncTask + "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WillReturnResult(sqlmock.NewResult(1, 1))

	affected, err := storage.AddAsyncTask(context.Background(), tasks...)
	require.NoError(t, err)
	require.Equal(t, 1, affected)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestAddCronTaskAtomicallyIgnoresDuplicateMetadata(t *testing.T) {
	for _, taskMetadataID := range []string{"data_branch_lineage_gc", "mo_table_stats"} {
		t.Run(taskMetadataID, func(t *testing.T) {
			storage, mock := newMockStorage(t)
			cronTask := newTestCronTask(taskMetadataID, "0 */5 * * * *")
			// A zero affected-row count models a concurrent CN winning the unique-key
			// insert first. The storage must issue one atomic no-op upsert, not receive
			// a duplicate-key error and retry a second statement.
			mock.ExpectExec(insertCronTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?)"+" on duplicate key update cron_expr=cron_expr").
				WithArgs(
					cronTask.Metadata.ID,
					cronTask.Metadata.Executor,
					cronTask.Metadata.Context,
					"{}",
					cronTask.CronExpr,
					sqlmock.AnyArg(),
					sqlmock.AnyArg(),
					sqlmock.AnyArg(),
					sqlmock.AnyArg(),
				).
				WillReturnResult(sqlmock.NewResult(0, 0))

			affected, err := storage.AddCronTask(context.Background(), cronTask)
			require.NoError(t, err)
			require.Zero(t, affected)

			mock.ExpectClose()
			require.NoError(t, storage.Close())
		})
	}
}

func TestAddCronTaskPropagatesSQLFailure(t *testing.T) {
	storage, mock := newMockStorage(t)
	cronTask := newTestCronTask("data_branch_lineage_gc", "0 */5 * * * *")
	mock.ExpectExec(insertCronTask + "(?, ?, ?, ?, ?, ?, ?, ?, ?)" + " on duplicate key update cron_expr=cron_expr").
		WillReturnError(assert.AnError)

	_, err := storage.AddCronTask(context.Background(), cronTask)
	require.ErrorIs(t, err, assert.AnError)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestTriggerSQLTaskInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	sqlTask := newTestSQLTask("task_a", 1)
	sqlTask.TaskID = 10
	sqlTask.TriggerCount = 1
	sqlTask.NextFireTime = 200
	sqlTask.UpdatedAt = time.Now()
	asyncTask := newTestAsyncTask("sql_task:10:1")

	mock.ExpectBegin()
	mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
		WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(0))
	mock.ExpectQuery(countSQLTaskTrigger).WithArgs(sqlTask.TaskID).
		WillReturnRows(sqlmock.NewRows([]string{"trigger_count"}).AddRow(uint64(0)))
	mock.ExpectExec("update sql_task set trigger_count=?, next_fire_time=?, updated_at=? where task_id=? and enabled=1 and schedule_generation=? and trigger_count=?").
		WithArgs(sqlTask.TriggerCount, sqlTask.NextFireTime, sqlTask.UpdatedAt, sqlTask.TaskID, sqlTask.ScheduleGeneration, uint64(0)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(insertAsyncTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
		WithArgs(
			asyncTask.Metadata.ID,
			asyncTask.Metadata.Executor,
			asyncTask.Metadata.Context,
			sqlmock.AnyArg(),
			asyncTask.ParentTaskID,
			asyncTask.Status,
			asyncTask.TaskRunner,
			asyncTask.Epoch,
			asyncTask.LastHeartbeat,
			asyncTask.CreateAt,
			asyncTask.CompletedAt,
		).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	affected, err := storage.TriggerSQLTask(context.Background(), sqlTask, asyncTask)
	require.NoError(t, err)
	require.Equal(t, 2, affected)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestAcquireSQLTaskRunInSqlMock(t *testing.T) {
	storage, mock := newMockStorage(t)
	run := newTestSQLTaskRun(10, "task_a", SQLTaskStatusRunning)
	run.StartedAt = time.Now()
	sqlTask := SQLTask{TaskID: run.TaskID, AccountID: run.AccountID, TaskName: run.TaskName}

	mock.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(lockOwnedSQLTaskAdmission).
		WithArgs(run.TaskID, run.AccountID, run.TaskName).
		WillReturnRows(sqlmock.NewRows([]string{"task_id", "account_id", "task_name", "enabled", "generation", "trigger_count"}).AddRow(run.TaskID, run.AccountID, run.TaskName, 1, 1, 0))
	mock.ExpectQuery(selectRunningSQLTaskByName).
		WithArgs(run.AccountID, run.TaskName, SQLTaskStatusRunning).
		WillReturnRows(sqlmock.NewRows([]string{"run_id"}))
	mock.ExpectExec(insertSQLTaskRun).
		WithArgs(
			run.TaskID,
			run.TaskName,
			run.AccountID,
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			nil,
			run.DurationSeconds,
			run.Status,
			run.TriggerType,
			run.AttemptNumber,
			run.RowsAffected,
			run.ErrorCode,
			nil,
			1,
			run.RunnerCN,
		).
		WillReturnResult(sqlmock.NewResult(7, 1))
	mock.ExpectExec("COMMIT").WillReturnResult(sqlmock.NewResult(0, 0))

	runID, err := storage.AcquireSQLTaskRun(context.Background(), sqlTask, run, testSQLTaskAdmission(nil, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(7), runID)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

func TestSQLTaskMySQLStorageErrorBranches(t *testing.T) {
	t.Run("add sql task", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		affected, err := storage.AddSQLTask(context.Background())
		require.NoError(t, err)
		require.Equal(t, 0, affected)

		sqlTask := newTestSQLTask("task_dup", 1)
		mock.ExpectBegin().WillReturnError(assert.AnError)
		affected, err = storage.AddSQLTask(context.Background(), sqlTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnError(assert.AnError)
		mock.ExpectRollback()
		affected, err = storage.AddSQLTask(context.Background(), sqlTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(sqlTask.AccountID))
		mock.ExpectExec(insertSQLTask).
			WillReturnError(&mysqlDriver.MySQLError{Number: moerr.ER_DUP_ENTRY, Message: "Duplicate entry"})
		mock.ExpectCommit()
		affected, err = storage.AddSQLTask(context.Background(), sqlTask)
		require.NoError(t, err)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(sqlTask.AccountID))
		mock.ExpectExec(insertSQLTask).WillReturnError(assert.AnError)
		mock.ExpectRollback()
		affected, err = storage.AddSQLTask(context.Background(), sqlTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(sqlTask.AccountID))
		mock.ExpectExec(insertSQLTask).WillReturnResult(mockRowsAffectedResult{err: assert.AnError})
		mock.ExpectRollback()
		affected, err = storage.AddSQLTask(context.Background(), sqlTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		// A later statement error rolls the whole batch back. Do not report the
		// first insert as affected because none of the rows committed.
		secondSQLTask := newTestSQLTask("task_second", sqlTask.AccountID)
		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(sqlTask.AccountID))
		mock.ExpectExec(insertSQLTask).WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectExec(insertSQLTask).WillReturnError(assert.AnError)
		mock.ExpectRollback()
		affected, err = storage.AddSQLTask(context.Background(), sqlTask, secondSQLTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		// RowsAffected can also fail after a previous statement succeeded; the
		// observable result is still a fully rolled-back batch.
		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(sqlTask.AccountID))
		mock.ExpectExec(insertSQLTask).WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectExec(insertSQLTask).WillReturnResult(mockRowsAffectedResult{err: assert.AnError})
		mock.ExpectRollback()
		affected, err = storage.AddSQLTask(context.Background(), sqlTask, secondSQLTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}))
		mock.ExpectRollback()
		affected, err = storage.AddSQLTask(context.Background(), sqlTask)
		require.ErrorIs(t, err, ErrSQLTaskAccountMissing)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(sqlTask.AccountID).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(sqlTask.AccountID))
		mock.ExpectExec(insertSQLTask).WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectCommit().WillReturnError(assert.AnError)
		affected, err = storage.AddSQLTask(context.Background(), sqlTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		// Account locks are taken in a stable order even when the input tasks are
		// reversed, preventing batch creators from forming a lock-order cycle.
		taskAccount2 := newTestSQLTask("task_account_2", 2)
		taskAccount1 := newTestSQLTask("task_account_1", 1)
		mock.ExpectBegin()
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(uint32(1)).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(uint32(1)))
		mock.ExpectQuery("select account_id from mo_catalog.mo_account where account_id=? for update").
			WithArgs(uint32(2)).
			WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(uint32(2)))
		mock.ExpectExec(insertSQLTask).WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectExec(insertSQLTask).WillReturnResult(sqlmock.NewResult(2, 1))
		mock.ExpectCommit()
		affected, err = storage.AddSQLTask(context.Background(), taskAccount2, taskAccount1)
		require.NoError(t, err)
		require.Equal(t, 2, affected)

		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("delete rows affected", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectQuery(selectSQLTaskIDForUpdate + " order by task_id for update").
			WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow(uint64(10)))
		mock.ExpectExec("delete from sys_async_task where task_parent_id in (?)").
			WithArgs("sql-task:10").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("delete from sql_task where task_id in (?)").
			WithArgs(uint64(10)).
			WillReturnResult(mockRowsAffectedResult{err: assert.AnError})
		mock.ExpectRollback()
		affected, err := storage.DeleteSQLTask(context.Background())
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("delete sql task transaction failures", func(t *testing.T) {
		storage, mock := newMockStorage(t)

		mock.ExpectBegin()
		mock.ExpectQuery(selectSQLTaskIDForUpdate + " AND task_id=1 order by task_id for update").
			WillReturnRows(sqlmock.NewRows([]string{"task_id"}))
		mock.ExpectCommit()
		affected, err := storage.DeleteSQLTask(context.Background(), WithTaskIDCond(EQ, 1))
		require.NoError(t, err)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery(selectSQLTaskIDForUpdate + " AND task_id=1 order by task_id for update").
			WillReturnError(assert.AnError)
		mock.ExpectRollback()
		affected, err = storage.DeleteSQLTask(context.Background(), WithTaskIDCond(EQ, 1))
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery(selectSQLTaskIDForUpdate + " AND task_id=1 order by task_id for update").
			WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow(uint64(1)))
		mock.ExpectExec("delete from sys_async_task where task_parent_id in (?)").
			WithArgs("sql-task:1").
			WillReturnError(assert.AnError)
		mock.ExpectRollback()
		affected, err = storage.DeleteSQLTask(context.Background(), WithTaskIDCond(EQ, 1))
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery(selectSQLTaskIDForUpdate + " AND task_id=1 order by task_id for update").
			WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow(uint64(1)))
		mock.ExpectExec("delete from sys_async_task where task_parent_id in (?)").
			WithArgs("sql-task:1").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("delete from sql_task where task_id in (?)").
			WithArgs(uint64(1)).
			WillReturnError(assert.AnError)
		mock.ExpectRollback()
		affected, err = storage.DeleteSQLTask(context.Background(), WithTaskIDCond(EQ, 1))
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectBegin()
		mock.ExpectQuery(selectSQLTaskIDForUpdate + " AND account_id=1 order by task_id for update").
			WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow(uint64(3)).AddRow(uint64(7)))
		mock.ExpectExec("delete from sys_async_task where task_parent_id in (?,?)").
			WithArgs("sql-task:3", "sql-task:7").
			WillReturnResult(sqlmock.NewResult(0, 2))
		mock.ExpectExec("delete from sql_task where task_id in (?,?)").
			WithArgs(uint64(3), uint64(7)).
			WillReturnResult(sqlmock.NewResult(0, 2))
		mock.ExpectCommit().WillReturnError(assert.AnError)
		affected, err = storage.DeleteSQLTask(context.Background(), WithAccountID(EQ, 1))
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)

		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("acquire run", func(t *testing.T) {
		run := newTestSQLTaskRun(10, "task_a", SQLTaskStatusRunning)
		sqlTask := SQLTask{TaskID: run.TaskID, AccountID: run.AccountID, TaskName: run.TaskName}

		storage, mock := newMockStorage(t)
		mock.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery(lockOwnedSQLTaskAdmission).
			WithArgs(run.TaskID, run.AccountID, run.TaskName).
			WillReturnError(sql.ErrNoRows)
		mock.ExpectExec("ROLLBACK").WillReturnResult(sqlmock.NewResult(0, 0))
		_, err := storage.AcquireSQLTaskRun(context.Background(), sqlTask, run, testSQLTaskAdmission(nil, 0))
		require.ErrorIs(t, err, ErrSQLTaskNotFound)
		mock.ExpectClose()
		require.NoError(t, storage.Close())

		storage, mock = newMockStorage(t)
		mock.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery(lockOwnedSQLTaskAdmission).
			WithArgs(run.TaskID, run.AccountID, run.TaskName).
			WillReturnRows(sqlmock.NewRows([]string{"task_id", "account_id", "task_name", "enabled", "generation", "trigger_count"}).AddRow(run.TaskID, run.AccountID, run.TaskName, 1, 1, 0))
		mock.ExpectQuery(selectRunningSQLTaskByName).
			WithArgs(run.AccountID, run.TaskName, SQLTaskStatusRunning).
			WillReturnRows(sqlmock.NewRows([]string{"run_id"}).AddRow(uint64(1)))
		mock.ExpectExec("ROLLBACK").WillReturnResult(sqlmock.NewResult(0, 0))
		_, err = storage.AcquireSQLTaskRun(context.Background(), sqlTask, run, testSQLTaskAdmission(nil, 0))
		require.ErrorIs(t, err, ErrSQLTaskOverlap)
		mock.ExpectClose()
		require.NoError(t, storage.Close())

		storage, mock = newMockStorage(t)
		mock.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery(lockOwnedSQLTaskAdmission).
			WithArgs(run.TaskID, run.AccountID, run.TaskName).
			WillReturnRows(sqlmock.NewRows([]string{"task_id", "account_id", "task_name", "enabled", "generation", "trigger_count"}).AddRow(run.TaskID, run.AccountID, run.TaskName, 1, 1, 0))
		mock.ExpectQuery(selectRunningSQLTaskByName).
			WithArgs(run.AccountID, run.TaskName, SQLTaskStatusRunning).
			WillReturnRows(sqlmock.NewRows([]string{"run_id"}))
		mock.ExpectExec(insertSQLTaskRun).WillReturnResult(sqlmock.NewErrorResult(assert.AnError))
		mock.ExpectExec("ROLLBACK").WillReturnResult(sqlmock.NewResult(0, 0))
		_, err = storage.AcquireSQLTaskRun(context.Background(), sqlTask, run, testSQLTaskAdmission(nil, 0))
		require.ErrorIs(t, err, assert.AnError)
		mock.ExpectClose()
		require.NoError(t, storage.Close())

		storage, mock = newMockStorage(t)
		mock.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery(lockOwnedSQLTaskAdmission).
			WithArgs(run.TaskID, run.AccountID, run.TaskName).
			WillReturnRows(sqlmock.NewRows([]string{"task_id", "account_id", "task_name", "enabled", "generation", "trigger_count"}).AddRow(run.TaskID, run.AccountID, run.TaskName, 1, 1, 0))
		mock.ExpectQuery(selectRunningSQLTaskByName).
			WithArgs(run.AccountID, run.TaskName, SQLTaskStatusRunning).
			WillReturnRows(sqlmock.NewRows([]string{"run_id"}))
		mock.ExpectExec(insertSQLTaskRun).WillReturnResult(sqlmock.NewResult(8, 1))
		mock.ExpectExec("COMMIT").WillReturnError(assert.AnError)
		mock.ExpectClose()
		runID, err := storage.AcquireSQLTaskRun(context.Background(), sqlTask, run, testSQLTaskAdmission(nil, 0))
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, uint64(8), runID, "retain the identity of a possibly committed admission")
		require.NoError(t, storage.Close())
	})

	t.Run("trigger sql task", func(t *testing.T) {
		sqlTask := newTestSQLTask("task_a", 1)
		sqlTask.TaskID = 10
		sqlTask.TriggerCount = 1
		asyncTask := newTestAsyncTask("sql-task:10:1")

		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
			WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(1))
		mock.ExpectRollback()
		affected, err := storage.TriggerSQLTask(context.Background(), sqlTask, asyncTask)
		require.NoError(t, err)
		require.Equal(t, 0, affected)
		mock.ExpectClose()
		require.NoError(t, storage.Close())

		storage, mock = newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
			WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(0))
		mock.ExpectQuery(countSQLTaskTrigger).WithArgs(sqlTask.TaskID).WillReturnError(sql.ErrNoRows)
		mock.ExpectRollback()
		affected, err = storage.TriggerSQLTask(context.Background(), sqlTask, asyncTask)
		require.NoError(t, err)
		require.Equal(t, 0, affected)
		mock.ExpectClose()
		require.NoError(t, storage.Close())

		storage, mock = newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
			WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(0))
		mock.ExpectQuery(countSQLTaskTrigger).WithArgs(sqlTask.TaskID).
			WillReturnRows(sqlmock.NewRows([]string{"trigger_count"}).AddRow(uint64(99)))
		mock.ExpectRollback()
		affected, err = storage.TriggerSQLTask(context.Background(), sqlTask, asyncTask)
		require.NoError(t, err)
		require.Equal(t, 0, affected)
		mock.ExpectClose()
		require.NoError(t, storage.Close())

		storage, mock = newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
			WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(0))
		mock.ExpectQuery(countSQLTaskTrigger).WithArgs(sqlTask.TaskID).
			WillReturnRows(sqlmock.NewRows([]string{"trigger_count"}).AddRow(uint64(0)))
		mock.ExpectExec("update sql_task set trigger_count=?, next_fire_time=?, updated_at=? where task_id=? and enabled=1 and schedule_generation=? and trigger_count=?").
			WithArgs(sqlTask.TriggerCount, sqlTask.NextFireTime, nil, sqlTask.TaskID, sqlTask.ScheduleGeneration, uint64(0)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectRollback()
		affected, err = storage.TriggerSQLTask(context.Background(), sqlTask, asyncTask)
		require.NoError(t, err)
		require.Equal(t, 0, affected)
		mock.ExpectClose()
		require.NoError(t, storage.Close())

		storage, mock = newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectQuery(countTaskId).WithArgs(asyncTask.Metadata.ID).
			WillReturnRows(sqlmock.NewRows([]string{"count(task_metadata_id)"}).AddRow(0))
		mock.ExpectQuery(countSQLTaskTrigger).WithArgs(sqlTask.TaskID).
			WillReturnRows(sqlmock.NewRows([]string{"trigger_count"}).AddRow(uint64(0)))
		mock.ExpectExec("update sql_task set trigger_count=?, next_fire_time=?, updated_at=? where task_id=? and enabled=1 and schedule_generation=? and trigger_count=?").
			WithArgs(sqlTask.TriggerCount, sqlTask.NextFireTime, nil, sqlTask.TaskID, sqlTask.ScheduleGeneration, uint64(0)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec(insertAsyncTask + "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
			WillReturnError(assert.AnError)
		mock.ExpectRollback()
		affected, err = storage.TriggerSQLTask(context.Background(), sqlTask, asyncTask)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, affected)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})
}

func TestMysqlTaskStorageDisabledBranch(t *testing.T) {
	storage, mock := newMockStorage(t)
	DebugCtlTaskFramework(true)
	defer DebugCtlTaskFramework(false)

	affected, err := storage.AddAsyncTask(context.Background(), newTestAsyncTask("x"))
	require.NoError(t, err)
	require.Equal(t, 0, affected)

	affected, err = storage.DeleteAsyncTask(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, affected)

	affected, err = storage.AddCronTask(context.Background(), newTestCronTask("c", "* * * * * *"))
	require.NoError(t, err)
	require.Equal(t, 0, affected)

	affected, err = storage.AddDaemonTask(context.Background(), newDaemonTaskForTest(1, task.TaskStatus_Created, ""))
	require.NoError(t, err)
	require.Equal(t, 0, affected)

	affected, err = storage.AddSQLTask(context.Background(), newTestSQLTask("task-disabled", 1))
	require.NoError(t, err)
	require.Equal(t, 0, affected)

	_, err = storage.QueryAsyncTask(context.Background())
	require.NoError(t, err)
	_, err = storage.QueryCronTask(context.Background())
	require.NoError(t, err)
	_, err = storage.QueryDaemonTask(context.Background())
	require.NoError(t, err)
	_, err = storage.QuerySQLTask(context.Background())
	require.NoError(t, err)
	_, err = storage.QuerySQLTaskRun(context.Background())
	require.NoError(t, err)
	_, err = storage.QueryLatestSQLTaskRun(context.Background(), 1, []uint64{1})
	require.NoError(t, err)

	mock.ExpectClose()
	require.NoError(t, storage.Close())
}

type mockRowsAffectedResult struct {
	rows int64
	err  error
}

func (r mockRowsAffectedResult) LastInsertId() (int64, error) { return 0, nil }

func (r mockRowsAffectedResult) RowsAffected() (int64, error) {
	if r.err != nil {
		return 0, r.err
	}
	return r.rows, nil
}

type mockSqlExecutor struct {
	execFn func(context.Context, string, ...interface{}) (sql.Result, error)
}

func (m *mockSqlExecutor) PrepareContext(context.Context, string) (*sql.Stmt, error) {
	return nil, errors.New("not implemented")
}

func (m *mockSqlExecutor) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	if m.execFn != nil {
		return m.execFn(ctx, query, args...)
	}
	return nil, errors.New("not implemented")
}

func (m *mockSqlExecutor) QueryContext(context.Context, string, ...interface{}) (*sql.Rows, error) {
	return nil, errors.New("not implemented")
}

func TestBuildLimitAndOrderByClause(t *testing.T) {
	c := newConditions(WithLimitCond(5), WithTaskIDDesc())
	require.Equal(t, " limit 5", buildLimitClause(c))
	require.Equal(t, " order by task_id desc", buildOrderByClause(c))

	c = newConditions(WithTaskStatusCond(task.TaskStatus_Created))
	require.Equal(t, "", buildLimitClause(c))
	require.Equal(t, " order by task_id", buildOrderByClause(c))

	clause, args := buildDaemonTaskWhereClauseWithArgs(newConditions(
		WithTaskExecutorCond(EQ, task.TaskCode_InitCdc),
	))
	require.Contains(t, clause, "task_metadata_executor=7")
	require.Empty(t, args)
}

func TestRunAddDaemonTaskBranches(t *testing.T) {
	m := &mysqlTaskStorage{}
	ctx := context.Background()

	t.Run("empty tasks", func(t *testing.T) {
		n, err := m.RunAddDaemonTask(ctx, &mockSqlExecutor{})
		require.NoError(t, err)
		require.Equal(t, 0, n)
	})

	t.Run("duplicate then retry", func(t *testing.T) {
		d1 := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
		d1.Metadata.ID = "dup-daemon"
		d2 := newDaemonTaskForTest(2, task.TaskStatus_Created, "")
		d2.Metadata.ID = "keep-daemon"

		calls := 0
		exec := &mockSqlExecutor{
			execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
				calls++
				if calls == 1 {
					return nil, &mysqlDriver.MySQLError{
						Number:  moerr.ER_DUP_ENTRY,
						Message: "Duplicate entry 'dup-daemon' for key",
					}
				}
				return mockRowsAffectedResult{rows: 1}, nil
			},
		}

		n, err := m.RunAddDaemonTask(ctx, exec, d1, d2)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, 2, calls)
	})

	t.Run("non-duplicate error", func(t *testing.T) {
		d := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
		d.Metadata.ID = "err-daemon"
		_, err := m.RunAddDaemonTask(ctx, &mockSqlExecutor{
			execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
				return nil, errors.New("exec failed")
			},
		}, d)
		require.Error(t, err)
	})

	t.Run("rows affected error", func(t *testing.T) {
		d := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
		d.Metadata.ID = "rows-daemon"
		_, err := m.RunAddDaemonTask(ctx, &mockSqlExecutor{
			execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
				return mockRowsAffectedResult{err: errors.New("rows failed")}, nil
			},
		}, d)
		require.Error(t, err)
	})
}

func TestUpdateDaemonTaskBranchesInSqlMock(t *testing.T) {
	ctx := context.Background()
	d := newDaemonTaskForTest(1, task.TaskStatus_Running, "r1")
	d.Metadata.ID = "update-daemon"

	t.Run("empty tasks", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		n, err := storage.UpdateDaemonTask(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, 0, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("begin tx error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin().WillReturnError(errors.New("begin failed"))
		_, err := storage.UpdateDaemonTask(ctx, []task.DaemonTask{d})
		require.Error(t, err)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("rollback join error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectExec(updateDaemonTask).WillReturnError(errors.New("exec failed"))
		mock.ExpectRollback().WillReturnError(errors.New("rollback failed"))
		_, err := storage.UpdateDaemonTask(ctx, []task.DaemonTask{d})
		require.Error(t, err)
		require.Contains(t, err.Error(), "exec failed")
		require.Contains(t, err.Error(), "rollback failed")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("commit error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectExec(updateDaemonTask).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit().WillReturnError(errors.New("commit failed"))
		_, err := storage.UpdateDaemonTask(ctx, []task.DaemonTask{d})
		require.Error(t, err)
		require.Contains(t, err.Error(), "commit failed")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

}

func TestRunUpdateDaemonTaskBranches(t *testing.T) {
	m := &mysqlTaskStorage{}
	ctx := context.Background()

	d := newDaemonTaskForTest(1, task.TaskStatus_Running, "r1")
	d.Metadata.ID = "run-update-daemon"
	now := time.Now()
	d.LastHeartbeat = now
	d.UpdateAt = now
	d.EndAt = now
	d.LastRun = now

	t.Run("success", func(t *testing.T) {
		n, err := m.RunUpdateDaemonTask(ctx, []task.DaemonTask{d}, &mockSqlExecutor{
			execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
				return mockRowsAffectedResult{rows: 1}, nil
			},
		})
		require.NoError(t, err)
		require.Equal(t, 1, n)
	})

	t.Run("unassigned runner matches null", func(t *testing.T) {
		n, err := m.RunUpdateDaemonTask(
			ctx,
			[]task.DaemonTask{d},
			&mockSqlExecutor{
				execFn: func(_ context.Context, query string, _ ...interface{}) (sql.Result, error) {
					require.Contains(t, query, "(task_runner='' or task_runner is NULL)")
					require.Contains(t, query, "task_status IN (8)")
					return mockRowsAffectedResult{rows: 1}, nil
				},
			},
			WithTaskRunnerCond(EQ, ""),
			WithTaskStatusCond(task.TaskStatus_CancelRequested),
		)
		require.NoError(t, err)
		require.Equal(t, 1, n)
	})

	t.Run("nil historical details", func(t *testing.T) {
		nilDetails := d
		nilDetails.Details = nil
		n, err := m.RunUpdateDaemonTask(ctx, []task.DaemonTask{nilDetails}, &mockSqlExecutor{
			execFn: func(_ context.Context, _ string, args ...interface{}) (sql.Result, error) {
				require.Len(t, args, 12)
				require.Nil(t, args[10])
				return mockRowsAffectedResult{rows: 1}, nil
			},
		})
		require.NoError(t, err)
		require.Equal(t, 1, n)
	})

	t.Run("exec error", func(t *testing.T) {
		_, err := m.RunUpdateDaemonTask(ctx, []task.DaemonTask{d}, &mockSqlExecutor{
			execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
				return nil, errors.New("exec failed")
			},
		})
		require.Error(t, err)
	})

	t.Run("rows affected error", func(t *testing.T) {
		_, err := m.RunUpdateDaemonTask(ctx, []task.DaemonTask{d}, &mockSqlExecutor{
			execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
				return mockRowsAffectedResult{err: errors.New("rows failed")}, nil
			},
		})
		require.Error(t, err)
	})
}

func TestRunUpdateDaemonTaskStatusPreservesLease(t *testing.T) {
	m := &mysqlTaskStorage{}
	ctx := context.Background()
	updateAt := time.Now()
	cutoff := updateAt.Add(-time.Minute)

	n, err := m.RunUpdateDaemonTaskStatus(
		ctx,
		1,
		task.TaskStatus_Canceled,
		updateAt,
		updateAt,
		&mockSqlExecutor{
			execFn: func(_ context.Context, query string, args ...interface{}) (sql.Result, error) {
				require.Contains(t, query, updateDaemonTaskStatus)
				require.NotContains(t, query, "last_heartbeat=?")
				require.Contains(t, query, "task_status IN (8)")
				require.Contains(t, query, "task_runner='old-cn'")
				require.Contains(t, query, "last_heartbeat<=")
				require.Len(t, args, 4)
				require.Equal(t, task.TaskStatus_Canceled, args[0])
				require.Equal(t, updateAt, args[1])
				require.Equal(t, updateAt, args[2])
				require.Equal(t, uint64(1), args[3])
				return mockRowsAffectedResult{rows: 1}, nil
			},
		},
		WithTaskStatusCond(task.TaskStatus_CancelRequested),
		WithTaskRunnerCond(EQ, "old-cn"),
		WithLastHeartbeat(LE, cutoff.UnixNano()),
	)
	require.NoError(t, err)
	require.Equal(t, 1, n)
}

func TestRunDeleteDaemonTaskBranches(t *testing.T) {
	m := &mysqlTaskStorage{}
	ctx := context.Background()

	t.Run("exec error", func(t *testing.T) {
		_, err := m.RunDeleteDaemonTask(ctx, &mockSqlExecutor{
			execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
				return nil, errors.New("exec failed")
			},
		})
		require.Error(t, err)
	})

	t.Run("rows affected panic", func(t *testing.T) {
		require.Panics(t, func() {
			_, _ = m.RunDeleteDaemonTask(ctx, &mockSqlExecutor{
				execFn: func(context.Context, string, ...interface{}) (sql.Result, error) {
					return mockRowsAffectedResult{err: errors.New("rows failed")}, nil
				},
			})
		})
	})
}

func TestHeartbeatDaemonTaskBranchesInSqlMock(t *testing.T) {
	ctx := context.Background()
	d := newDaemonTaskForTest(1, task.TaskStatus_Running, "r1")
	d.Metadata.ID = "hb-daemon"

	t.Run("empty tasks", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		n, err := storage.HeartbeatDaemonTask(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, 0, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("begin tx error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin().WillReturnError(errors.New("begin failed"))
		_, err := storage.HeartbeatDaemonTask(ctx, []task.DaemonTask{d})
		require.Error(t, err)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("rollback join error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectExec(heartbeatDaemonTask).WillReturnError(errors.New("exec failed"))
		mock.ExpectRollback().WillReturnError(errors.New("rollback failed"))
		_, err := storage.HeartbeatDaemonTask(ctx, []task.DaemonTask{d})
		require.Error(t, err)
		require.Contains(t, err.Error(), "exec failed")
		require.Contains(t, err.Error(), "rollback failed")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("rows affected error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectExec(heartbeatDaemonTask).WillReturnResult(sqlmock.NewErrorResult(errors.New("rows failed")))
		mock.ExpectRollback()
		_, err := storage.HeartbeatDaemonTask(ctx, []task.DaemonTask{d})
		require.Error(t, err)
		require.Contains(t, err.Error(), "rows failed")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("commit error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectExec(heartbeatDaemonTask).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit().WillReturnError(errors.New("commit failed"))
		_, err := storage.HeartbeatDaemonTask(ctx, []task.DaemonTask{d})
		require.Error(t, err)
		require.Contains(t, err.Error(), "commit failed")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})
}

func TestValidateDaemonTaskIsReadOnlyAndExact(t *testing.T) {
	ctx := context.Background()
	claim := newDaemonTaskForTest(1, task.TaskStatus_Running, "runner-1")
	claim.LastRun = time.Now().UTC().Truncate(time.Microsecond)

	t.Run("matched", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectQuery(validateDaemonTask).
			WithArgs(claim.ID, claim.TaskRunner, claim.TaskStatus, task.TaskStatus_Running, claim.LastRun).
			WillReturnRows(sqlmock.NewRows([]string{"found"}).AddRow(1))
		valid, err := storage.ValidateDaemonTask(ctx, claim)
		require.NoError(t, err)
		require.True(t, valid)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("superseded", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectQuery(validateDaemonTask).
			WithArgs(claim.ID, claim.TaskRunner, claim.TaskStatus, task.TaskStatus_Running, claim.LastRun).
			WillReturnRows(sqlmock.NewRows([]string{"found"}))
		valid, err := storage.ValidateDaemonTask(ctx, claim)
		require.NoError(t, err)
		require.False(t, valid)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("backend error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		backendErr := errors.New("query failed")
		mock.ExpectQuery(validateDaemonTask).
			WithArgs(claim.ID, claim.TaskRunner, claim.TaskStatus, task.TaskStatus_Running, claim.LastRun).
			WillReturnError(backendErr)
		valid, err := storage.ValidateDaemonTask(ctx, claim)
		require.ErrorIs(t, err, backendErr)
		require.False(t, valid)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("null generation", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		withoutGeneration := claim
		withoutGeneration.LastRun = time.Time{}
		mock.ExpectQuery(validateDaemonTask).
			WithArgs(claim.ID, claim.TaskRunner, claim.TaskStatus, task.TaskStatus_Running, nil).
			WillReturnRows(sqlmock.NewRows([]string{"found"}).AddRow(1))
		valid, err := storage.ValidateDaemonTask(ctx, withoutGeneration)
		require.NoError(t, err)
		require.True(t, valid)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("restart startup authority", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		startupClaim := claim
		startupClaim.TaskStatus = task.TaskStatus_RestartRequested
		mock.ExpectQuery(validateDaemonTask).
			WithArgs(startupClaim.ID, startupClaim.TaskRunner, task.TaskStatus_RestartRequested, task.TaskStatus_Running, startupClaim.LastRun).
			WillReturnRows(sqlmock.NewRows([]string{"found"}).AddRow(1))
		valid, err := storage.ValidateDaemonTask(ctx, startupClaim)
		require.NoError(t, err)
		require.True(t, valid)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ineligible captured status does not query", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		pausedClaim := claim
		pausedClaim.TaskStatus = task.TaskStatus_Paused
		valid, err := storage.ValidateDaemonTask(ctx, pausedClaim)
		require.NoError(t, err)
		require.False(t, valid)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

type cdcRegistrationTestExecutor struct {
	executor.SQLExecutor
	execTxn func(context.Context, func(executor.TxnExecutor) error, executor.Options) error
}

func (e cdcRegistrationTestExecutor) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	return e.execTxn(ctx, fn, opts)
}

func cdcRegistrationRuntime(exec executor.SQLExecutor) runtime.Runtime {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "cdc-registration-test", zap.NewNop())
	rt.SetGlobalVariables(runtime.InternalSQLExecutor, exec)
	return rt
}

func cdcAdmissionLockResult() executor.Result {
	result := executor.NewMemResult(nil, mpool.MustNewZero())
	result.NewBatchWithRowCount(1)
	return result.GetResult()
}

type cdcRegistrationTestTxn struct {
	client.TxnOperator
	rollbacks int
}

func (tx *cdcRegistrationTestTxn) Rollback(context.Context) error {
	tx.rollbacks++
	return nil
}

func TestAddCDCTaskTransaction(t *testing.T) {
	ctx := context.Background()
	dt := newCdcInfo(t)
	const writeCoverage = "write coverage"
	failure := errors.New("injected failure")
	for _, tc := range []struct {
		name          string
		expectedCalls int
		wantErr       string
	}{
		{name: "success", expectedCalls: 3},
		{name: "lock query error", expectedCalls: 1, wantErr: "injected failure"},
		{name: "missing admission row", expectedCalls: 1, wantErr: "schema evolution admission row is missing"},
		{name: "coverage error", expectedCalls: 2, wantErr: "injected failure"},
		{name: "daemon insert error", expectedCalls: 3, wantErr: "injected failure"},
		{name: "rows affected mismatch", expectedCalls: 3, wantErr: "add cdc task status failed"},
		{name: "commit error", expectedCalls: 3, wantErr: "injected failure"},
		{name: "callback panic", expectedCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			txnOp := &cdcRegistrationTestTxn{}
			tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
				calls++
				switch calls {
				case 1:
					require.Equal(t, catalog.SchemaEvolutionAdmissionSQL+" for share", sql)
					switch tc.name {
					case "lock query error":
						return executor.Result{}, failure
					case "missing admission row":
						return executor.Result{}, nil
					}
					return cdcAdmissionLockResult(), nil
				case 2:
					require.Equal(t, writeCoverage, sql)
					if tc.name == "coverage error" {
						return executor.Result{}, failure
					}
					return executor.Result{AffectedRows: 1}, nil
				case 3:
					require.True(t, strings.HasPrefix(sql, insertDaemonTask))
					if tc.name == "daemon insert error" {
						return executor.Result{}, failure
					}
					if tc.name == "rows affected mismatch" {
						return executor.Result{}, nil
					}
					return executor.Result{AffectedRows: 1}, nil
				default:
					t.Fatal("unexpected SQL in task registration")
					return executor.Result{}, nil
				}
			}, txnOp)
			storage := &mysqlTaskStorage{rt: cdcRegistrationRuntime(cdcRegistrationTestExecutor{
				execTxn: func(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					require.Positive(t, time.Until(deadline))
					require.LessOrEqual(t, time.Until(deadline), cdcRegistrationTimeout)
					require.True(t, opts.HasLockWaitTimeout())
					require.Equal(t, cdcRegistrationTimeout, opts.LockWaitTimeout())
					require.True(t, opts.HasAccountID())
					require.Equal(t, uint32(catalog.System_Account), opts.AccountID())
					require.Equal(t, catalog.MOTaskDB, opts.Database())
					require.True(t, opts.HasTxnMode())
					require.Equal(t, txn.TxnMode_Pessimistic, opts.TxnMode())
					require.True(t, opts.HasTxnIsolation())
					require.Equal(t, txn.TxnIsolation_RC, opts.TxnIsolation())
					if err := fn(tx); err != nil {
						return err
					}
					if tc.name == "commit error" {
						return failure
					}
					return nil
				},
			})}
			write := func(_ context.Context, writer executor.TxnExecutor) (int, error) {
				require.Same(t, tx, writer)
				if tc.name == "callback panic" {
					panic("callback panic")
				}
				result, err := writer.Exec(writeCoverage, executor.StatementOption{})
				defer result.Close()
				return int(result.AffectedRows), err
			}
			if tc.name == "callback panic" {
				require.PanicsWithValue(t, "callback panic", func() {
					_, _ = storage.AddCDCTask(ctx, dt, write)
				})
				require.Equal(t, 1, txnOp.rollbacks)
				require.Equal(t, tc.expectedCalls, calls)
				return
			}
			n, err := storage.AddCDCTask(ctx, dt, write)
			require.Zero(t, txnOp.rollbacks)
			require.Equal(t, tc.expectedCalls, calls)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Zero(t, n)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, n)
			}
		})
	}
}

func TestUpdateCDCTaskBranchesInSqlMock(t *testing.T) {
	ctx := context.Background()
	base := newCdcInfo(t)

	t.Run("nil collector", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, nil)
		require.NoError(t, err)
		require.Equal(t, 0, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("begin tx error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin().WillReturnError(errors.New("begin failed"))
		_, err := storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error) {
			return 0, nil
		})
		require.Error(t, err)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("collector rollback join error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		collectorErr := errors.New("collector failed")
		rollbackErr := errors.New("rollback failed")
		mock.ExpectBegin()
		mock.ExpectRollback().WillReturnError(rollbackErr)
		_, err := storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error) {
			return 0, collectorErr
		})
		require.ErrorIs(t, err, collectorErr)
		require.ErrorIs(t, err, rollbackErr)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("empty task key map", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectCommit()
		n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error) {
			return 1, nil
		})
		require.NoError(t, err)
		require.Equal(t, 0, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("commit failure is returned", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectCommit().WillReturnError(errors.New("commit failed"))
		n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error) {
			return 0, nil
		})
		require.ErrorContains(t, err, "commit failed")
		require.Zero(t, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("collector panic rolls back", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectRollback()
		require.PanicsWithValue(t, "collector panic", func() {
			_, _ = storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error) {
				panic("collector panic")
			})
		})
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("query daemon task error", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectBegin()
		mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnError(errors.New("query failed"))
		mock.ExpectRollback()
		_, err := storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, func(_ context.Context, _ task.TaskStatus, keyMap map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
			keyMap[CDCTaskKey{
				AccountId: uint64(catalog.System_Account),
				TaskId:    base.Metadata.ID,
			}] = struct{}{}
			return 1, nil
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "query failed")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("non create-cdc details", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		notCdc := newDaemonTaskForTest(1, task.TaskStatus_Running, "r1")
		notCdc.Metadata.ID = "not-cdc"

		mock.ExpectBegin()
		mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, notCdc))
		mock.ExpectRollback()
		_, err := storage.UpdateCDCTask(ctx, task.TaskStatus_Canceled, func(_ context.Context, _ task.TaskStatus, keyMap map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
			keyMap[CDCTaskKey{
				AccountId: uint64(catalog.System_Account),
				TaskId:    base.Metadata.ID,
			}] = struct{}{}
			return 1, nil
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "Details not a CreateCdc task type")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("status mismatch", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		d := base
		d.ID = 1
		d.TaskStatus = task.TaskStatus_Paused

		mock.ExpectBegin()
		mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, d))
		mock.ExpectRollback()
		_, err := storage.UpdateCDCTask(ctx, task.TaskStatus_PauseRequested, func(_ context.Context, _ task.TaskStatus, keyMap map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
			keyMap[CDCTaskKey{
				AccountId: uint64(catalog.System_Account),
				TaskId:    d.Metadata.ID,
			}] = struct{}{}
			return 1, nil
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "status can not be change")
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("success transition", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		d := base
		d.ID = 1
		d.TaskStatus = task.TaskStatus_Running

		mock.ExpectBegin()
		mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, d))
		mock.ExpectExec(updateCDCDaemonStatus).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_PauseRequested, func(_ context.Context, _ task.TaskStatus, keyMap map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
			keyMap[CDCTaskKey{
				AccountId: uint64(catalog.System_Account),
				TaskId:    d.Metadata.ID,
			}] = struct{}{}
			return 1, nil
		})
		require.NoError(t, err)
		require.Equal(t, 2, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("transition commit failure returns zero", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		d := base
		d.ID = 1
		d.TaskStatus = task.TaskStatus_Running
		mock.ExpectBegin()
		mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, d))
		mock.ExpectExec(updateCDCDaemonStatus).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit().WillReturnError(errors.New("commit failed"))
		n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_PauseRequested, func(_ context.Context, _ task.TaskStatus, keys map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
			keys[CDCTaskKey{AccountId: uint64(catalog.System_Account), TaskId: d.Metadata.ID}] = struct{}{}
			return 1, nil
		})
		require.ErrorContains(t, err, "commit failed")
		require.Zero(t, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	for _, failAt := range []string{"exec", "rows affected"} {
		t.Run("later status "+failAt+" failure rolls back", func(t *testing.T) {
			storage, mock := newMockStorage(t)
			first := newCdcInfo(t)
			first.TaskStatus = task.TaskStatus_Running
			second := newCdcInfo(t)
			second.ID = 2
			second.Metadata.ID = "taskID-2"
			second.TaskStatus = task.TaskStatus_Running
			second.Details.Details.(*task.Details_CreateCdc).CreateCdc.TaskId = "taskID-2"
			details, err := second.Details.Marshal()
			require.NoError(t, err)
			rows := newDaemonTaskRows(t, first)
			rows.AddRow(second.ID, second.Metadata.ID, second.Metadata.Executor, second.Metadata.Context,
				json.MustMarshal(second.Metadata.Options), catalog.System_Account, "sys", second.TaskType,
				second.TaskRunner, second.TaskStatus, second.LastHeartbeat, second.CreateAt, second.UpdateAt,
				second.EndAt, second.LastRun, details)
			writeErr := errors.New("status update failed")
			mock.ExpectBegin()
			mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(rows)
			mock.ExpectExec(updateCDCDaemonStatus).WillReturnResult(sqlmock.NewResult(0, 1))
			last := mock.ExpectExec(updateCDCDaemonStatus)
			if failAt == "exec" {
				last.WillReturnError(writeErr)
			} else {
				last.WillReturnResult(sqlmock.NewErrorResult(writeErr))
			}
			mock.ExpectRollback()
			n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_PauseRequested, func(_ context.Context, _ task.TaskStatus, keys map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
				keys[CDCTaskKey{AccountId: uint64(catalog.System_Account), TaskId: first.Metadata.ID}] = struct{}{}
				keys[CDCTaskKey{AccountId: uint64(catalog.System_Account), TaskId: second.Metadata.ID}] = struct{}{}
				return 2, nil
			})
			require.ErrorIs(t, err, writeErr)
			require.Zero(t, n)
			mock.ExpectClose()
			require.NoError(t, storage.Close())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}

	t.Run("pause while resume is being admitted", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		d := base
		d.ID = 1
		d.TaskStatus = task.TaskStatus_ResumeRequested

		mock.ExpectBegin()
		mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, d))
		mock.ExpectExec(updateCDCDaemonStatus).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_PauseRequested, func(_ context.Context, _ task.TaskStatus, keyMap map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
			keyMap[CDCTaskKey{
				AccountId: uint64(catalog.System_Account),
				TaskId:    d.Metadata.ID,
			}] = struct{}{}
			return 1, nil
		})
		require.NoError(t, err)
		require.Equal(t, 2, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})

	t.Run("resume running task for table error recovery", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		d := base
		d.ID = 1
		d.TaskStatus = task.TaskStatus_Running

		mock.ExpectBegin()
		mock.ExpectQuery(selectDaemonTask + " order by task_id").WillReturnRows(newDaemonTaskRows(t, d))
		mock.ExpectExec(updateCDCDaemonStatus).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		n, err := storage.UpdateCDCTask(ctx, task.TaskStatus_ResumeRequested, func(_ context.Context, _ task.TaskStatus, keyMap map[CDCTaskKey]struct{}, _ SqlExecutor) (int, error) {
			keyMap[CDCTaskKey{
				AccountId: uint64(catalog.System_Account),
				TaskId:    d.Metadata.ID,
			}] = struct{}{}
			return 1, nil
		})
		require.NoError(t, err)
		require.Equal(t, 2, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
	})
}

type failingAffectedRows struct{ err error }

func (f failingAffectedRows) LastInsertId() (int64, error) { return 0, nil }
func (f failingAffectedRows) RowsAffected() (int64, error) { return 9, f.err }

func TestExecRowsAffected(t *testing.T) {
	failure := errors.New("planned failure")
	for _, tc := range []struct {
		name    string
		result  sql.Result
		execErr error
		want    int64
		wantErr error
	}{
		{"success", mockRowsAffectedResult{rows: 4}, nil, 4, nil},
		{"execute error", nil, failure, 0, failure},
		{"rows error", failingAffectedRows{failure}, nil, 0, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &mockSqlExecutor{execFn: func(_ context.Context, query string, args ...interface{}) (sql.Result, error) {
				require.Equal(t, "update tasks set state = ?", query)
				require.Equal(t, []interface{}{"ready"}, args)
				return tc.result, tc.execErr
			}}
			rows, err := ExecRowsAffected(context.Background(), tx, "update tasks set state = ?", "ready")
			require.Equal(t, tc.want, rows)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestBuildTaskInsertSQL(t *testing.T) {
	for _, tc := range []struct {
		name, prefix, row, suffix string
		count                     int
		want                      string
	}{
		{"empty", "insert ", "(?)", " suffix", 0, "insert  suffix"},
		{"single", "insert ", "(?)", "", 1, "insert (?)"},
		{"multiple", "insert ", "(?, ?)", " suffix", 3, "insert (?, ?),(?, ?),(?, ?) suffix"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, buildTaskInsertSQL(tc.prefix, tc.row, tc.suffix, tc.count))
		})
	}
}

func TestBatchTaskInsertSQLAndArguments(t *testing.T) {
	t.Run("async", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectExec(insertAsyncTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?),(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").
			WithArgs("a", 0, []byte(nil), "{}", "", 0, "", 0, 0, sqlmock.AnyArg(), 0,
				"b", 0, []byte(nil), "{}", "", 0, "", 0, 0, sqlmock.AnyArg(), 0).
			WillReturnResult(sqlmock.NewResult(0, 2))
		n, err := storage.AddAsyncTask(context.Background(), newTaskFromMetadata(task.TaskMetadata{ID: "a"}), newTaskFromMetadata(task.TaskMetadata{ID: "b"}))
		require.NoError(t, err)
		require.Equal(t, 2, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})
	t.Run("cron", func(t *testing.T) {
		storage, mock := newMockStorage(t)
		mock.ExpectExec(insertCronTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?),(?, ?, ?, ?, ?, ?, ?, ?, ?)"+cronTaskOnDuplicate).
			WithArgs("a", 0, []byte(nil), "{}", "cron-a", sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(),
				"b", 0, []byte(nil), "{}", "cron-b", sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
			WillReturnResult(sqlmock.NewResult(0, 2))
		n, err := storage.AddCronTask(context.Background(), newTestCronTask("a", "cron-a"), newTestCronTask("b", "cron-b"))
		require.NoError(t, err)
		require.Equal(t, 2, n)
		mock.ExpectClose()
		require.NoError(t, storage.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})
	t.Run("daemon", func(t *testing.T) {
		a := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
		b := newDaemonTaskForTest(2, task.TaskStatus_Created, "")
		a.Metadata.ID, b.Metadata.ID = "a", "b"
		calls := 0
		executor := &mockSqlExecutor{execFn: func(_ context.Context, query string, args ...interface{}) (sql.Result, error) {
			calls++
			require.Equal(t, insertDaemonTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?),(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", query)
			require.Len(t, args, 22)
			require.Equal(t, "a", args[0])
			require.Equal(t, "b", args[11])
			return mockRowsAffectedResult{rows: 2}, nil
		}}
		n, err := (&mysqlTaskStorage{}).RunAddDaemonTask(context.Background(), executor, a, b)
		require.NoError(t, err)
		require.Equal(t, 2, n)
		require.Equal(t, 1, calls)
	})
}

func TestAlterSQLTaskConflictDiagnosis(t *testing.T) {
	const update = "update sql_task set schedule_generation=greatest(trigger_count, schedule_generation)+1, trigger_count=schedule_generation, enabled=0, updated_at=? where task_id=? and account_id=? and schedule_generation=? and trigger_count < 9223372036854775807 and schedule_generation < 9223372036854775807"
	const lookup = "select trigger_count, schedule_generation from sql_task where task_id=? and account_id=? and schedule_generation=?"
	for _, tc := range []struct {
		name               string
		rows               *sqlmock.Rows
		lookupErr, wantErr error
		updateErr          error
		resultErr          error
	}{
		{name: "missing", rows: sqlmock.NewRows([]string{"trigger_count", "schedule_generation"})},
		{name: "exhausted", rows: sqlmock.NewRows([]string{"trigger_count", "schedule_generation"}).AddRow(int64(9223372036854775807), 1), wantErr: ErrSQLTaskSequenceExhausted},
		{name: "read failure", lookupErr: errors.New("read failed")},
		{name: "update failure", updateErr: errors.New("update outcome unknown")},
		{name: "rows affected failure", resultErr: errors.New("rows affected unknown")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, mock := newMockStorage(t)
			t.Cleanup(func() { require.NoError(t, store.Close()); require.NoError(t, mock.ExpectationsWereMet()) })
			observed := SQLTask{TaskID: 1, AccountID: 2, ScheduleGeneration: 1}
			exec := mock.ExpectExec(update).WithArgs(nil, observed.TaskID, observed.AccountID, observed.ScheduleGeneration)
			if tc.updateErr != nil {
				exec.WillReturnError(tc.updateErr)
			} else if tc.resultErr != nil {
				exec.WillReturnResult(sqlmock.NewErrorResult(tc.resultErr))
			} else {
				exec.WillReturnResult(sqlmock.NewResult(0, 0))
				query := mock.ExpectQuery(lookup).WithArgs(observed.TaskID, observed.AccountID, observed.ScheduleGeneration)
				if tc.lookupErr != nil {
					query.WillReturnError(tc.lookupErr)
				} else {
					query.WillReturnRows(tc.rows)
				}
			}
			mock.ExpectClose()
			n, err := store.AlterSQLTask(t.Context(), observed, observed, SQLTaskSuspend)
			require.Zero(t, n)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else if tc.lookupErr != nil {
				require.ErrorIs(t, err, tc.lookupErr)
			} else if tc.updateErr != nil {
				require.ErrorIs(t, err, tc.updateErr)
			} else if tc.resultErr != nil {
				require.ErrorIs(t, err, tc.resultErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

type barrierRecordingTxnExecutor struct {
	executor.TxnExecutor
	onBarrier func(context.Context) error
}

func (b *barrierRecordingTxnExecutor) AdvanceSnapshotToLogtailBarrier(ctx context.Context) error {
	return b.onBarrier(ctx)
}

func TestWriteCDCTaskRegistrationAdvancesLogtailBarrierAfterLock(t *testing.T) {
	makeLockResult := func() executor.Result {
		res := executor.NewMemResult([]types.Type{types.T_uint64.ToType()}, mpool.MustNewZero())
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint64{1}))
		return res.GetResult()
	}

	t.Run("runs barrier between admission lock and validation callback", func(t *testing.T) {
		var events []string
		baseTx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			switch {
			case sql == catalog.SchemaEvolutionAdmissionSQL+" for share":
				events = append(events, "lock")
				return makeLockResult(), nil
			case strings.Contains(sql, "INSERT INTO sys_daemon_task"):
				events = append(events, "insert")
				return executor.Result{AffectedRows: 1}, nil
			default:
				return executor.Result{}, fmt.Errorf("unexpected sql: %s", sql)
			}
		}, nil)
		tx := &barrierRecordingTxnExecutor{
			TxnExecutor: baseTx,
			onBarrier: func(context.Context) error {
				events = append(events, "barrier")
				return nil
			},
		}

		registered, err := writeCDCTaskRegistration(t.Context(), tx, "INSERT INTO sys_daemon_task VALUES (1)", func(context.Context, executor.TxnExecutor) (int, error) {
			events = append(events, "write")
			return 1, nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, registered)
		require.Equal(t, []string{"lock", "barrier", "write", "insert"}, events)
	})

	t.Run("aborts before write when logtail barrier fails", func(t *testing.T) {
		wantErr := errors.New("logtail barrier unavailable")
		writeCalled := false
		insertCalled := false
		baseTx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if sql == catalog.SchemaEvolutionAdmissionSQL+" for share" {
				return makeLockResult(), nil
			}
			insertCalled = true
			return executor.Result{AffectedRows: 1}, nil
		}, nil)
		tx := &barrierRecordingTxnExecutor{
			TxnExecutor: baseTx,
			onBarrier: func(context.Context) error {
				return wantErr
			},
		}

		registered, err := writeCDCTaskRegistration(t.Context(), tx, "INSERT INTO sys_daemon_task VALUES (1)", func(context.Context, executor.TxnExecutor) (int, error) {
			writeCalled = true
			return 1, nil
		})
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, registered)
		require.False(t, writeCalled)
		require.False(t, insertCalled)
	})
}
