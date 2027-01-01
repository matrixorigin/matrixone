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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

// CDCLeaseGuardBeforeCommitFault is a context-aware test barrier after a
// conditional daemon-task write and before committing its catalog mutation.
const CDCLeaseGuardBeforeCommitFault = "fj/taskservice/cdc/lease-guard-before-commit"

func waitForCDCLeaseGuardBeforeCommit(ctx context.Context) error {
	fault.TriggerFaultWithContext(ctx, CDCLeaseGuardBeforeCommitFault)
	return ctx.Err()
}

var (
	insertAsyncTask = "insert into sys_async_task(" +
		"task_metadata_id," +
		"task_metadata_executor," +
		"task_metadata_context," +
		"task_metadata_option," +
		"task_parent_id," +
		"task_status," +
		"task_runner," +
		"task_epoch," +
		"last_heartbeat," +
		"create_at," +
		"end_at) values "

	updateAsyncTask = "update sys_async_task set " +
		"task_metadata_executor=?," +
		"task_metadata_context=?," +
		"task_metadata_option=?," +
		"task_parent_id=?," +
		"task_status=?," +
		"task_runner=?," +
		"task_epoch=?," +
		"last_heartbeat=?," +
		"result_code=?," +
		"error_msg=?," +
		"create_at=?," +
		"end_at=? " +
		"where task_id=?"

	selectAsyncTask = "select " +
		"task_id," +
		"task_metadata_id," +
		"task_metadata_executor," +
		"task_metadata_context," +
		"task_metadata_option," +
		"task_parent_id," +
		"task_status," +
		"task_runner," +
		"task_epoch," +
		"last_heartbeat," +
		"result_code," +
		"error_msg," +
		"create_at," +
		"end_at from sys_async_task where 1=1"

	insertCronTask = "insert into sys_cron_task(" +
		"task_metadata_id," +
		"task_metadata_executor," +
		"task_metadata_context," +
		"task_metadata_option," +
		"cron_expr," +
		"next_time," +
		"trigger_times," +
		"create_at," +
		"update_at) values "

	selectCronTask = "select " +
		"cron_task_id," +
		"task_metadata_id," +
		"task_metadata_executor," +
		"task_metadata_context," +
		"task_metadata_option," +
		"cron_expr," +
		"next_time," +
		"trigger_times," +
		"create_at," +
		"update_at from sys_cron_task where 1=1"

	updateCronTask = "update sys_cron_task set " +
		"task_metadata_executor=?," +
		"task_metadata_context=?," +
		"task_metadata_option=?," +
		"cron_expr=?," +
		"next_time=?," +
		"trigger_times=?," +
		"create_at=?," +
		"update_at=? where cron_task_id=?"

	countTaskId = "select count(task_metadata_id) from sys_async_task where task_metadata_id=?"

	getTriggerTimes = "select trigger_times from sys_cron_task where task_metadata_id=?"

	deleteAsyncTask = "delete from sys_async_task where 1=1"

	insertDaemonTask = "insert into sys_daemon_task (" +
		"task_metadata_id," +
		"task_metadata_executor," +
		"task_metadata_context," +
		"task_metadata_option," +
		"account_id," +
		"account," +
		"task_type," +
		"task_status," +
		"create_at," +
		"update_at," +
		"details) values "

	updateDaemonTask = "update sys_daemon_task set " +
		"task_metadata_executor=?, " +
		"task_metadata_context=?, " +
		"task_metadata_option=?, " +
		"task_type=?, " +
		"task_status=?, " +
		"task_runner=?, " +
		"last_heartbeat=?, " +
		"update_at=?, " +
		"end_at=?, " +
		"last_run=?, " +
		"details=? where task_id=?"

	updateDaemonTaskStatus = "update sys_daemon_task set " +
		"task_status=?, " +
		"update_at=?, " +
		"end_at=? where task_id=?"

	updateDaemonTaskState = "update sys_daemon_task set task_status=? where task_id=?"

	heartbeatDaemonTask = "update sys_daemon_task set last_heartbeat=? where task_id=? and task_runner=?"

	deleteDaemonTask = "delete from sys_daemon_task where 1=1"

	selectDaemonTask = "select " +
		"task_id, " +
		"task_metadata_id, " +
		"task_metadata_executor, " +
		"task_metadata_context, " +
		"task_metadata_option, " +
		"account_id, " +
		"account, " +
		"task_type, " +
		"task_runner, " +
		"task_status, " +
		"last_heartbeat, " +
		"create_at, " +
		"update_at, " +
		"end_at, " +
		"last_run, " +
		"details from sys_daemon_task where 1=1"

	insertSQLTask = "insert into sql_task(" +
		"task_name," +
		"account_id," +
		"database_name," +
		"cron_expr," +
		"`timezone`," +
		"sql_body," +
		"gate_condition," +
		"retry_limit," +
		"timeout_seconds," +
		"enabled," +
		"next_fire_time," +
		"trigger_count," +
		"creator," +
		"creator_user_id," +
		"creator_role_id," +
		"created_at," +
		"updated_at) values " +
		"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"

	updateSQLTask = "update sql_task set " +
		"task_name=?," +
		"account_id=?," +
		"database_name=?," +
		"cron_expr=?," +
		"`timezone`=?," +
		"sql_body=?," +
		"gate_condition=?," +
		"retry_limit=?," +
		"timeout_seconds=?," +
		"enabled=?," +
		"next_fire_time=?," +
		"trigger_count=?," +
		"creator=?," +
		"creator_user_id=?," +
		"creator_role_id=?," +
		"created_at=?," +
		"updated_at=? where task_id=?"

	deleteSQLTask = "delete from sql_task where 1=1"

	sqlTaskRunSelectColumns = "" +
		"run_id," +
		"task_id," +
		"task_name," +
		"account_id," +
		"scheduled_at," +
		"started_at," +
		"finished_at," +
		"duration_seconds," +
		"status," +
		"trigger_type," +
		"attempt_number," +
		"rows_affected," +
		"error_code," +
		"error_message," +
		"gate_result," +
		"runner_cn"

	selectSQLTask = "select " +
		"task_id," +
		"task_name," +
		"account_id," +
		"database_name," +
		"cron_expr," +
		"`timezone`," +
		"sql_body," +
		"gate_condition," +
		"retry_limit," +
		"timeout_seconds," +
		"enabled," +
		"next_fire_time," +
		"trigger_count," +
		"creator," +
		"creator_user_id," +
		"creator_role_id," +
		"created_at," +
		"updated_at from sql_task where 1=1"

	insertSQLTaskRun = "insert into sql_task_run(" +
		"task_id," +
		"task_name," +
		"account_id," +
		"scheduled_at," +
		"started_at," +
		"finished_at," +
		"duration_seconds," +
		"status," +
		"trigger_type," +
		"attempt_number," +
		"rows_affected," +
		"error_code," +
		"error_message," +
		"gate_result," +
		"runner_cn) values " +
		"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"

	updateSQLTaskRun = "update sql_task_run set " +
		"task_id=?," +
		"task_name=?," +
		"account_id=?," +
		"scheduled_at=?," +
		"started_at=?," +
		"finished_at=?," +
		"duration_seconds=?," +
		"status=?," +
		"trigger_type=?," +
		"attempt_number=?," +
		"rows_affected=?," +
		"error_code=?," +
		"error_message=?," +
		"gate_result=?," +
		"runner_cn=? where run_id=?"
	completeSQLTaskRun = updateSQLTaskRun +
		" and status=? and runner_cn=? and attempt_number=?"

	selectSQLTaskRun = "select " + sqlTaskRunSelectColumns + " from sql_task_run where 1=1"

	countSQLTaskTrigger = "select trigger_count from sql_task where task_id=?"
)

type mysqlTaskStorage struct {
	db       *sql.DB
	fencedDB *sql.DB
}

func taskLeaseFencedDSN(dsn string) (string, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}
	if config.Params == nil {
		config.Params = make(map[string]string)
	}
	// Each physical connection proves support by setting the new capability at
	// connect time. An older CN rejects the unknown variable; never fall back to
	// an unfenced connection for catalog/lease transactions.
	config.Params[defines.TaskLeaseSnapshotSysVar] = "1"
	return config.FormatDSN(), nil
}

func newMysqlTaskStorage(dsn string) (TaskStorage, error) {
	fencedDSN, err := taskLeaseFencedDSN(dsn)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	fencedDB, err := sql.Open("mysql", fencedDSN)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}

	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(3)
	fencedDB.SetMaxOpenConns(5)
	fencedDB.SetMaxIdleConns(1)

	return &mysqlTaskStorage{
		db:       db,
		fencedDB: fencedDB,
	}, nil
}

func (m *mysqlTaskStorage) Close() error {
	var err error
	if m.db != nil {
		err = m.db.Close()
	}
	if m.fencedDB != nil && m.fencedDB != m.db {
		err = errors.Join(err, m.fencedDB.Close())
	}
	return err
}

func (m *mysqlTaskStorage) beginFencedTxn(ctx context.Context) (*sql.Tx, error) {
	if m.fencedDB == nil {
		return nil, moerr.NewInternalError(ctx, "task lease snapshot connection is unavailable")
	}
	return m.fencedDB.BeginTx(ctx, nil)
}

func (m *mysqlTaskStorage) PingContext(ctx context.Context) error {
	if taskFrameworkDisabled() {
		return nil
	}
	return m.db.PingContext(ctx)
}

func (m *mysqlTaskStorage) AddAsyncTask(ctx context.Context, tasks ...task.AsyncTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	if len(tasks) == 0 {
		return 0, nil
	}

	sqlStr := insertAsyncTask
	vals := make([]any, 0, len(tasks)*13)

	for _, t := range tasks {
		j, err := json.Marshal(t.Metadata.Options)
		if err != nil {
			return 0, err
		}

		sqlStr += "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?),"
		vals = append(vals, t.Metadata.ID,
			t.Metadata.Executor,
			t.Metadata.Context,
			string(j),
			t.ParentTaskID,
			t.Status,
			t.TaskRunner,
			t.Epoch,
			t.LastHeartbeat,
			t.CreateAt,
			t.CompletedAt,
		)
	}

	if sqlStr == insertAsyncTask {
		return 0, nil
	}
	exec, err := m.db.ExecContext(ctx, sqlStr[:len(sqlStr)-1], vals...)
	if err != nil {
		dup, err := removeDuplicateAsyncTasks(err, tasks)
		if err != nil {
			return 0, err
		}
		add, err := m.AddAsyncTask(ctx, dup...)
		if err != nil {
			return add, err
		}
		return add, nil
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}

	return int(affected), nil
}

func (m *mysqlTaskStorage) UpdateAsyncTask(ctx context.Context, tasks []task.AsyncTask, condition ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	if len(tasks) == 0 {
		return 0, nil
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func(tx *sql.Tx) {
		_ = tx.Rollback()
	}(tx)

	updateSql := updateAsyncTask + buildWhereClause(newConditions(condition...))
	n := 0
	for _, t := range tasks {
		err := func() error {
			execResult := &task.ExecuteResult{
				Code: task.ResultCode_Success,
			}
			if t.ExecuteResult != nil {
				execResult.Code = t.ExecuteResult.Code
				execResult.Error = t.ExecuteResult.Error
				if len(execResult.Error) > 1000 {
					execResult.Error = execResult.Error[:1000]
				}
			}

			j, err := json.Marshal(t.Metadata.Options)
			if err != nil {
				return err
			}

			exec, err := tx.ExecContext(ctx, updateSql,
				t.Metadata.Executor,
				t.Metadata.Context,
				string(j),
				t.ParentTaskID,
				t.Status,
				t.TaskRunner,
				t.Epoch,
				t.LastHeartbeat,
				execResult.Code,
				execResult.Error,
				t.CreateAt,
				t.CompletedAt,
				t.ID,
			)
			if err != nil {
				return err
			}
			affected, err := exec.RowsAffected()
			if err != nil {
				return err
			}
			n += int(affected)
			return nil
		}()
		if err != nil {
			if e := tx.Rollback(); e != nil {
				return 0, errors.Join(e, err)
			}
			return 0, err
		}
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

func (m *mysqlTaskStorage) DeleteAsyncTask(ctx context.Context, condition ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	exec, err := m.db.ExecContext(ctx, deleteAsyncTask+buildWhereClause(newConditions(condition...)))
	if err != nil {
		return 0, err
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

func (m *mysqlTaskStorage) QueryAsyncTask(ctx context.Context, condition ...Condition) ([]task.AsyncTask, error) {
	if taskFrameworkDisabled() {
		return nil, nil
	}

	c := newConditions(condition...)
	query := selectAsyncTask +
		buildWhereClause(c) +
		buildOrderByClause(c) +
		buildLimitClause(c)

	rows, err := m.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	tasks := make([]task.AsyncTask, 0)
	for rows.Next() {
		var t task.AsyncTask
		var codeOption sql.NullInt32
		var msgOption sql.NullString
		var options string
		if err := rows.Scan(
			&t.ID,
			&t.Metadata.ID,
			&t.Metadata.Executor,
			&t.Metadata.Context,
			&options,
			&t.ParentTaskID,
			&t.Status,
			&t.TaskRunner,
			&t.Epoch,
			&t.LastHeartbeat,
			&codeOption,
			&msgOption,
			&t.CreateAt,
			&t.CompletedAt,
		); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(options), &t.Metadata.Options); err != nil {
			return nil, err
		}

		if codeOption.Valid {
			t.ExecuteResult = &task.ExecuteResult{}
			t.ExecuteResult.Code = task.ResultCode(codeOption.Int32)
			t.ExecuteResult.Error = msgOption.String
		}

		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

func (m *mysqlTaskStorage) AddCronTask(ctx context.Context, cronTask ...task.CronTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	if len(cronTask) == 0 {
		return 0, nil
	}

	sqlStr := insertCronTask
	vals := make([]any, 0)
	for _, t := range cronTask {
		sqlStr += "(?, ?, ?, ?, ?, ?, ?, ?, ?),"

		j, err := json.Marshal(t.Metadata.Options)
		if err != nil {
			return 0, err
		}

		vals = append(vals,
			t.Metadata.ID,
			t.Metadata.Executor,
			t.Metadata.Context,
			string(j),
			t.CronExpr,
			t.NextTime,
			t.TriggerTimes,
			t.CreateAt,
			t.UpdateAt,
		)
	}
	exec, err := m.db.ExecContext(ctx, sqlStr[:len(sqlStr)-1], vals...)
	if err != nil {
		dup, err := removeDuplicateCronTasks(err, cronTask)
		if err != nil {
			return 0, err
		}
		add, err := m.AddCronTask(ctx, dup...)
		if err != nil {
			return add, err
		}
		return add, nil
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

func (m *mysqlTaskStorage) QueryCronTask(ctx context.Context, condition ...Condition) (tasks []task.CronTask, err error) {
	if taskFrameworkDisabled() {
		return nil, nil
	}
	var rows *sql.Rows
	rows, err = m.db.QueryContext(ctx, selectCronTask+buildWhereClause(newConditions(condition...)))
	if err != nil {
		return nil, err
	}
	defer func() {
		if rows == nil {
			return
		}
		err = errors.Join(err, rows.Close(), rows.Err())
	}()

	tasks = make([]task.CronTask, 0)

	for rows.Next() {
		var t task.CronTask
		var options string
		err := rows.Scan(
			&t.ID,
			&t.Metadata.ID,
			&t.Metadata.Executor,
			&t.Metadata.Context,
			&options,
			&t.CronExpr,
			&t.NextTime,
			&t.TriggerTimes,
			&t.CreateAt,
			&t.UpdateAt,
		)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(options), &t.Metadata.Options); err != nil {
			return nil, err
		}

		tasks = append(tasks, t)
	}

	return tasks, nil
}

func (m *mysqlTaskStorage) UpdateCronTask(ctx context.Context, cronTask task.CronTask, asyncTask task.AsyncTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	// task exists in async task table
	ok, err := m.taskExists(ctx, asyncTask.Metadata.ID)
	if err != nil || ok {
		return 0, err
	}

	triggerTimes, err := m.getTriggerTimes(ctx, cronTask.Metadata.ID)
	if errors.Is(err, sql.ErrNoRows) || triggerTimes != cronTask.TriggerTimes-1 {
		return 0, moerr.NewInternalError(ctx, "cron task trigger times not match")
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func(tx *sql.Tx) {
		_ = tx.Rollback()
	}(tx)

	j, err := json.Marshal(asyncTask.Metadata.Options)
	if err != nil {
		return 0, err
	}
	inserted, err := tx.ExecContext(
		ctx,
		insertAsyncTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		asyncTask.Metadata.ID,
		asyncTask.Metadata.Executor,
		asyncTask.Metadata.Context,
		util.UnsafeBytesToString(j),
		asyncTask.ParentTaskID,
		asyncTask.Status,
		asyncTask.TaskRunner,
		asyncTask.Epoch,
		asyncTask.LastHeartbeat,
		asyncTask.CreateAt,
		asyncTask.CompletedAt)
	if err != nil {
		return 0, err
	}

	updated, err := tx.ExecContext(
		ctx,
		updateCronTask,
		cronTask.Metadata.Executor,
		cronTask.Metadata.Context,
		util.UnsafeBytesToString(j),
		cronTask.CronExpr,
		cronTask.NextTime,
		cronTask.TriggerTimes,
		cronTask.CreateAt,
		cronTask.UpdateAt,
		cronTask.ID)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	affected1, err := updated.RowsAffected()
	if err != nil {
		return 0, err
	}
	affected2, err := inserted.RowsAffected()
	if err != nil {
		return 0, err
	}

	return int(affected2) + int(affected1), nil
}

func (m *mysqlTaskStorage) taskExists(ctx context.Context, taskMetadataID string) (bool, error) {
	var count int32
	if err := m.db.QueryRowContext(ctx, countTaskId, taskMetadataID).Scan(&count); err != nil {
		return false, err
	}
	return count != 0, nil
}

func (m *mysqlTaskStorage) getTriggerTimes(ctx context.Context, taskMetadataID string) (uint64, error) {
	var triggerTimes uint64
	err := m.db.QueryRowContext(ctx, getTriggerTimes, taskMetadataID).Scan(&triggerTimes)
	if err != nil {
		return 0, err
	}
	return triggerTimes, nil
}

func (m *mysqlTaskStorage) AddSQLTask(ctx context.Context, tasks ...SQLTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	n := 0
	for _, t := range tasks {
		exec, err := m.db.ExecContext(ctx, insertSQLTask,
			t.TaskName,
			t.AccountID,
			t.DatabaseName,
			t.CronExpr,
			t.Timezone,
			t.SQLBody,
			t.GateCondition,
			t.RetryLimit,
			t.TimeoutSeconds,
			sqlTaskEnabledValue(t.Enabled),
			t.NextFireTime,
			t.TriggerCount,
			t.Creator,
			t.CreatorUserID,
			t.CreatorRoleID,
			nullTime(t.CreatedAt),
			nullTime(t.UpdatedAt),
		)
		if err != nil {
			var me *mysql.MySQLError
			if errors.As(err, &me) && me.Number == moerr.ER_DUP_ENTRY {
				continue
			}
			return n, err
		}
		affected, err := exec.RowsAffected()
		if err != nil {
			return n, err
		}
		n += int(affected)
	}
	return n, nil
}

func (m *mysqlTaskStorage) UpdateSQLTask(ctx context.Context, tasks []SQLTask, conds ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	n := 0
	updateSQL := updateSQLTask + buildSQLTaskWhereClause(newConditions(conds...))
	for _, t := range tasks {
		exec, err := m.db.ExecContext(ctx, updateSQL,
			t.TaskName,
			t.AccountID,
			t.DatabaseName,
			t.CronExpr,
			t.Timezone,
			t.SQLBody,
			t.GateCondition,
			t.RetryLimit,
			t.TimeoutSeconds,
			sqlTaskEnabledValue(t.Enabled),
			t.NextFireTime,
			t.TriggerCount,
			t.Creator,
			t.CreatorUserID,
			t.CreatorRoleID,
			nullTime(t.CreatedAt),
			nullTime(t.UpdatedAt),
			t.TaskID,
		)
		if err != nil {
			return n, err
		}
		affected, err := exec.RowsAffected()
		if err != nil {
			return n, err
		}
		n += int(affected)
	}
	return n, nil
}

func (m *mysqlTaskStorage) DeleteSQLTask(ctx context.Context, conds ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	exec, err := m.db.ExecContext(ctx, deleteSQLTask+buildSQLTaskWhereClause(newConditions(conds...)))
	if err != nil {
		return 0, err
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

func (m *mysqlTaskStorage) QuerySQLTask(ctx context.Context, conds ...Condition) ([]SQLTask, error) {
	if taskFrameworkDisabled() {
		return nil, nil
	}
	query := selectSQLTask +
		buildSQLTaskWhereClause(newConditions(conds...)) +
		buildSQLTaskOrderByClause() +
		buildLimitClause(newConditions(conds...))

	rows, err := m.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	tasks := make([]SQLTask, 0)
	for rows.Next() {
		var t SQLTask
		var enabled uint8
		if err := rows.Scan(
			&t.TaskID,
			&t.TaskName,
			&t.AccountID,
			&t.DatabaseName,
			&t.CronExpr,
			&t.Timezone,
			&t.SQLBody,
			&t.GateCondition,
			&t.RetryLimit,
			&t.TimeoutSeconds,
			&enabled,
			&t.NextFireTime,
			&t.TriggerCount,
			&t.Creator,
			&t.CreatorUserID,
			&t.CreatorRoleID,
			&t.CreatedAt,
			&t.UpdatedAt,
		); err != nil {
			return nil, err
		}
		t.Enabled = enabled != 0
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

func (m *mysqlTaskStorage) AddSQLTaskRun(ctx context.Context, runs ...SQLTaskRun) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	n := 0
	for _, run := range runs {
		exec, err := m.db.ExecContext(ctx, insertSQLTaskRun,
			run.TaskID,
			run.TaskName,
			run.AccountID,
			nullTime(run.ScheduledAt),
			nullTime(run.StartedAt),
			nullTime(run.FinishedAt),
			run.DurationSeconds,
			run.Status,
			run.TriggerType,
			run.AttemptNumber,
			run.RowsAffected,
			run.ErrorCode,
			nullString(run.ErrorMessage),
			sqlTaskEnabledValue(run.GateResult),
			run.RunnerCN,
		)
		if err != nil {
			return n, err
		}
		affected, err := exec.RowsAffected()
		if err != nil {
			return n, err
		}
		n += int(affected)
	}
	return n, nil
}

func (m *mysqlTaskStorage) UpdateSQLTaskRun(ctx context.Context, runs []SQLTaskRun, conds ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	n := 0
	updateSQL := updateSQLTaskRun + buildSQLTaskRunWhereClause(newConditions(conds...))
	for _, run := range runs {
		exec, err := m.db.ExecContext(ctx, updateSQL,
			run.TaskID,
			run.TaskName,
			run.AccountID,
			nullTime(run.ScheduledAt),
			nullTime(run.StartedAt),
			nullTime(run.FinishedAt),
			run.DurationSeconds,
			run.Status,
			run.TriggerType,
			run.AttemptNumber,
			run.RowsAffected,
			run.ErrorCode,
			nullString(run.ErrorMessage),
			sqlTaskEnabledValue(run.GateResult),
			run.RunnerCN,
			run.RunID,
		)
		if err != nil {
			return n, err
		}
		affected, err := exec.RowsAffected()
		if err != nil {
			return n, err
		}
		n += int(affected)
	}
	return n, nil
}

func (m *mysqlTaskStorage) QuerySQLTaskRun(ctx context.Context, conds ...Condition) ([]SQLTaskRun, error) {
	if taskFrameworkDisabled() {
		return nil, nil
	}
	query := selectSQLTaskRun +
		buildSQLTaskRunWhereClause(newConditions(conds...)) +
		buildSQLTaskRunOrderByClause() +
		buildLimitClause(newConditions(conds...))

	return m.querySQLTaskRuns(ctx, query)
}

func (m *mysqlTaskStorage) QueryLatestSQLTaskRun(ctx context.Context, accountID uint32, taskIDs []uint64) ([]SQLTaskRun, error) {
	if taskFrameworkDisabled() || len(taskIDs) == 0 {
		return nil, nil
	}

	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(taskIDs)), ",")
	query := fmt.Sprintf(
		"select "+
			"r.run_id,"+
			"r.task_id,"+
			"r.task_name,"+
			"r.account_id,"+
			"r.scheduled_at,"+
			"r.started_at,"+
			"r.finished_at,"+
			"r.duration_seconds,"+
			"r.status,"+
			"r.trigger_type,"+
			"r.attempt_number,"+
			"r.rows_affected,"+
			"r.error_code,"+
			"r.error_message,"+
			"r.gate_result,"+
			"r.runner_cn "+
			"from sql_task_run r "+
			"join ("+
			"select task_id, max(run_id) as max_run_id "+
			"from sql_task_run "+
			"where account_id=? and task_id in (%s) "+
			"group by task_id"+
			") latest on r.task_id=latest.task_id and r.run_id=latest.max_run_id "+
			"where r.account_id=? order by r.task_id",
		placeholders,
	)
	args := make([]any, 0, len(taskIDs)+2)
	args = append(args, accountID)
	for _, taskID := range taskIDs {
		args = append(args, taskID)
	}
	args = append(args, accountID)
	return m.querySQLTaskRuns(ctx, query, args...)
}

func (m *mysqlTaskStorage) querySQLTaskRuns(ctx context.Context, query string, args ...any) ([]SQLTaskRun, error) {
	rows, err := m.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	return scanSQLTaskRuns(rows)
}

func scanSQLTaskRuns(rows *sql.Rows) ([]SQLTaskRun, error) {
	runs := make([]SQLTaskRun, 0)
	for rows.Next() {
		var run SQLTaskRun
		var scheduledAt, startedAt, finishedAt sql.NullTime
		var errorMessage sql.NullString
		var gateResult uint8
		if err := rows.Scan(
			&run.RunID,
			&run.TaskID,
			&run.TaskName,
			&run.AccountID,
			&scheduledAt,
			&startedAt,
			&finishedAt,
			&run.DurationSeconds,
			&run.Status,
			&run.TriggerType,
			&run.AttemptNumber,
			&run.RowsAffected,
			&run.ErrorCode,
			&errorMessage,
			&gateResult,
			&run.RunnerCN,
		); err != nil {
			return nil, err
		}
		run.ScheduledAt = scheduledAt.Time
		run.StartedAt = startedAt.Time
		run.FinishedAt = finishedAt.Time
		run.ErrorMessage = errorMessage.String
		run.GateResult = gateResult != 0
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

func (m *mysqlTaskStorage) AcquireSQLTaskRun(ctx context.Context, sqlTask SQLTask, run SQLTaskRun) (uint64, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var taskID uint64
	if err := tx.QueryRowContext(
		ctx,
		"select task_id from sql_task where task_id=? for update",
		sqlTask.TaskID,
	).Scan(&taskID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, ErrSQLTaskNotFound
		}
		return 0, err
	}

	var running int
	if err := tx.QueryRowContext(
		ctx,
		"select count(*) from sql_task_run where task_id=? and status=?",
		sqlTask.TaskID,
		SQLTaskStatusRunning,
	).Scan(&running); err != nil {
		return 0, err
	}
	if running > 0 {
		blocked, err := m.reapStaleSQLTaskRunsTx(ctx, tx, sqlTask, time.Now())
		if err != nil {
			return 0, err
		}
		if blocked {
			return 0, ErrSQLTaskOverlap
		}
	}

	inserted, err := tx.ExecContext(
		ctx,
		insertSQLTaskRun,
		run.TaskID,
		run.TaskName,
		run.AccountID,
		nullTime(run.ScheduledAt),
		nullTime(run.StartedAt),
		nullTime(run.FinishedAt),
		run.DurationSeconds,
		run.Status,
		run.TriggerType,
		run.AttemptNumber,
		run.RowsAffected,
		run.ErrorCode,
		nullString(run.ErrorMessage),
		sqlTaskEnabledValue(run.GateResult),
		run.RunnerCN,
	)
	if err != nil {
		return 0, err
	}

	runID, err := inserted.LastInsertId()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return uint64(runID), nil
}

func (m *mysqlTaskStorage) reapStaleSQLTaskRunsTx(ctx context.Context, tx *sql.Tx, sqlTask SQLTask, now time.Time) (bool, error) {
	rows, err := tx.QueryContext(
		ctx,
		"select "+sqlTaskRunSelectColumns+" from sql_task_run where task_id=? and status=? for update",
		sqlTask.TaskID,
		SQLTaskStatusRunning,
	)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = rows.Close()
	}()
	runs, err := scanSQLTaskRuns(rows)
	if err != nil {
		return false, err
	}

	for _, run := range runs {
		if !isStaleSQLTaskRun(sqlTask, run, now) {
			return true, nil
		}
		markStaleSQLTaskRun(sqlTask, &run, now)
		if _, err := execUpdateSQLTaskRun(ctx, tx, run); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (m *mysqlTaskStorage) CompleteSQLTaskRun(ctx context.Context, run SQLTaskRun) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	exec, err := execCompleteSQLTaskRun(ctx, m.db, run)
	if err != nil {
		return 0, err
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

func execCompleteSQLTaskRun(ctx context.Context, exec sqlTaskRunExecer, run SQLTaskRun) (sql.Result, error) {
	return exec.ExecContext(
		ctx,
		completeSQLTaskRun,
		run.TaskID,
		run.TaskName,
		run.AccountID,
		nullTime(run.ScheduledAt),
		nullTime(run.StartedAt),
		nullTime(run.FinishedAt),
		run.DurationSeconds,
		run.Status,
		run.TriggerType,
		run.AttemptNumber,
		run.RowsAffected,
		run.ErrorCode,
		nullString(run.ErrorMessage),
		sqlTaskEnabledValue(run.GateResult),
		run.RunnerCN,
		run.RunID,
		SQLTaskStatusRunning,
		run.RunnerCN,
		run.AttemptNumber,
	)
}

type sqlTaskRunExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func execUpdateSQLTaskRun(ctx context.Context, exec sqlTaskRunExecer, run SQLTaskRun) (sql.Result, error) {
	return exec.ExecContext(
		ctx,
		updateSQLTaskRun,
		run.TaskID,
		run.TaskName,
		run.AccountID,
		nullTime(run.ScheduledAt),
		nullTime(run.StartedAt),
		nullTime(run.FinishedAt),
		run.DurationSeconds,
		run.Status,
		run.TriggerType,
		run.AttemptNumber,
		run.RowsAffected,
		run.ErrorCode,
		nullString(run.ErrorMessage),
		sqlTaskEnabledValue(run.GateResult),
		run.RunnerCN,
		run.RunID,
	)
}

func (m *mysqlTaskStorage) TriggerSQLTask(ctx context.Context, sqlTask SQLTask, asyncTask task.AsyncTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	ok, err := m.taskExistsTx(ctx, tx, asyncTask.Metadata.ID)
	if err != nil || ok {
		return 0, err
	}

	currentTriggerCount, err := m.getSQLTaskTriggerCountTx(ctx, tx, sqlTask.TaskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	if currentTriggerCount != sqlTask.TriggerCount-1 {
		return 0, nil
	}

	updated, err := tx.ExecContext(
		ctx,
		"update sql_task set trigger_count=?, next_fire_time=?, updated_at=? where task_id=? and trigger_count=?",
		sqlTask.TriggerCount,
		sqlTask.NextFireTime,
		nullTime(sqlTask.UpdatedAt),
		sqlTask.TaskID,
		sqlTask.TriggerCount-1,
	)
	if err != nil {
		return 0, err
	}

	updatedRows, err := updated.RowsAffected()
	if err != nil {
		return 0, err
	}
	if updatedRows == 0 {
		return 0, nil
	}

	j, err := json.Marshal(asyncTask.Metadata.Options)
	if err != nil {
		return 0, err
	}
	inserted, err := tx.ExecContext(
		ctx,
		insertAsyncTask+"(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		asyncTask.Metadata.ID,
		asyncTask.Metadata.Executor,
		asyncTask.Metadata.Context,
		util.UnsafeBytesToString(j),
		asyncTask.ParentTaskID,
		asyncTask.Status,
		asyncTask.TaskRunner,
		asyncTask.Epoch,
		asyncTask.LastHeartbeat,
		asyncTask.CreateAt,
		asyncTask.CompletedAt,
	)
	if err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	insertedRows, err := inserted.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(updatedRows + insertedRows), nil
}

func (m *mysqlTaskStorage) taskExistsTx(ctx context.Context, tx *sql.Tx, taskMetadataID string) (bool, error) {
	var count int
	err := tx.QueryRowContext(ctx, countTaskId, taskMetadataID).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func (m *mysqlTaskStorage) getSQLTaskTriggerCountTx(ctx context.Context, tx *sql.Tx, taskID uint64) (uint64, error) {
	var triggerCount uint64
	err := tx.QueryRowContext(ctx, countSQLTaskTrigger, taskID).Scan(&triggerCount)
	if err != nil {
		return 0, err
	}
	return triggerCount, nil
}

func buildWhereClause(c *conditions) string {
	var clauseBuilder strings.Builder

	for code := range whereConditionCodes {
		if cond, ok := (*c)[code]; ok {
			clauseBuilder.WriteString(" AND ")
			clauseBuilder.WriteString(cond.sql())
		}
	}

	return clauseBuilder.String()
}

func buildSQLTaskWhereClause(c *conditions) string {
	return buildConditionClause(c, []condCode{
		CondTaskID,
		CondCdcTaskName,
		CondAccountID,
		CondSQLTaskEnabled,
		CondSQLTaskTriggerCount,
	})
}

func buildSQLTaskRunWhereClause(c *conditions) string {
	return buildConditionClause(c, []condCode{
		CondSQLTaskRunID,
		CondTaskID,
		CondCdcTaskName,
		CondAccountID,
		CondSQLTaskRunStatus,
		CondSQLTaskTriggerType,
		CondSQLTaskRunner,
	})
}

func buildConditionClause(c *conditions, codes []condCode) string {
	var clauseBuilder strings.Builder
	for _, code := range codes {
		if cond, ok := (*c)[code]; ok {
			clauseBuilder.WriteString(" AND ")
			clauseBuilder.WriteString(cond.sql())
		}
	}
	return clauseBuilder.String()
}

func buildLimitClause(c *conditions) string {
	if cond, ok := (*c)[CondLimit]; ok {
		return cond.sql()
	}
	return ""
}

func buildOrderByClause(c *conditions) string {
	if cond, ok := (*c)[CondOrderByDesc]; ok {
		return cond.sql()
	}
	return " order by task_id"
}

func buildSQLTaskOrderByClause() string {
	return " order by task_id"
}

func buildSQLTaskRunOrderByClause() string {
	return " order by run_id desc"
}

func buildLabels(c *conditions) *CnLabels {
	if cond, ok := (*c)[CondCnLabels]; ok {
		if labelCond, ok2 := cond.(*cnLabelsCond); ok2 {
			return labelCond.labels
		}
	}
	return nil
}

func nullTime(v time.Time) any {
	if v.IsZero() {
		return nil
	}
	return v
}

func nullString(v string) any {
	if v == "" {
		return nil
	}
	return v
}

func sqlTaskEnabledValue(v bool) uint8 {
	if v {
		return 1
	}
	return 0
}

func removeDuplicateAsyncTasks(err error, tasks []task.AsyncTask) ([]task.AsyncTask, error) {
	var me *mysql.MySQLError
	if ok := errors.As(err, &me); !ok {
		return nil, err
	}
	if me.Number != moerr.ER_DUP_ENTRY {
		return nil, err
	}
	b := tasks[:0]
	for _, t := range tasks {
		if !strings.Contains(me.Message, t.Metadata.ID) {
			b = append(b, t)
		}
	}
	return b, nil
}

func removeDuplicateCronTasks(err error, tasks []task.CronTask) ([]task.CronTask, error) {
	var me *mysql.MySQLError
	if ok := errors.As(err, &me); !ok {
		return nil, err
	}
	if me.Number != moerr.ER_DUP_ENTRY {
		return nil, err
	}
	b := tasks[:0]
	for _, t := range tasks {
		if !strings.Contains(me.Message, t.Metadata.ID) {
			b = append(b, t)
		}
	}
	return b, nil
}

func removeDuplicateDaemonTasks(err error, tasks []task.DaemonTask) ([]task.DaemonTask, error) {
	var me *mysql.MySQLError
	if ok := errors.As(err, &me); !ok {
		return nil, err
	}
	if me.Number != moerr.ER_DUP_ENTRY {
		return nil, err
	}
	b := tasks[:0]
	for _, t := range tasks {
		if !strings.Contains(me.Message, t.Metadata.ID) {
			b = append(b, t)
		}
	}
	return b, nil
}

type SqlExecutor interface {
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
}

func (m *mysqlTaskStorage) AddDaemonTask(ctx context.Context, tasks ...task.DaemonTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	if len(tasks) == 0 {
		return 0, nil
	}

	return m.RunAddDaemonTask(ctx, m.db, tasks...)
}

func (m *mysqlTaskStorage) RunAddDaemonTask(ctx context.Context, db SqlExecutor, tasks ...task.DaemonTask) (int, error) {

	sqlStr := insertDaemonTask
	values := make([]any, 0)
	for _, t := range tasks {
		sqlStr += "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?),"

		j, err := json.Marshal(t.Metadata.Options)
		if err != nil {
			return 0, err
		}
		details, err := t.Details.Marshal()
		if err != nil {
			return 0, err
		}

		values = append(values,
			t.Metadata.ID,
			t.Metadata.Executor,
			t.Metadata.Context,
			string(j),
			t.Details.AccountID,
			t.Details.Account,
			t.TaskType.String(),
			t.TaskStatus,
			t.CreateAt,
			t.UpdateAt,
			details,
		)
	}
	if sqlStr == insertDaemonTask {
		return 0, nil
	}
	exec, err := db.ExecContext(ctx, sqlStr[:len(sqlStr)-1], values...)
	if err != nil {
		dup, err := removeDuplicateDaemonTasks(err, tasks)
		if err != nil {
			return 0, err
		}
		add, err := m.RunAddDaemonTask(ctx, db, dup...)
		if err != nil {
			return add, err
		}
		return add, nil
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

func (m *mysqlTaskStorage) UpdateDaemonTask(ctx context.Context, tasks []task.DaemonTask, condition ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	if len(tasks) == 0 {
		return 0, nil
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func(tx *sql.Tx) {
		_ = tx.Rollback()
	}(tx)

	n, err := m.RunUpdateDaemonTask(ctx, tasks, tx, condition...)
	if err != nil {
		if e := tx.Rollback(); e != nil {
			return 0, errors.Join(e, err)
		}
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

func (m *mysqlTaskStorage) RunUpdateDaemonTask(ctx context.Context, tasks []task.DaemonTask, db SqlExecutor, condition ...Condition) (int, error) {
	updateSql := updateDaemonTask + buildDaemonTaskWhereClause(newConditions(condition...))
	n := 0
	for _, t := range tasks {
		err := func() error {
			j, err := json.Marshal(t.Metadata.Options)
			if err != nil {
				return err
			}
			var details any
			if t.Details != nil {
				details, err = t.Details.Marshal()
				if err != nil {
					return err
				}
			}

			var lastHeartbeat, updateAt, endAt, lastRun any
			if !t.LastHeartbeat.IsZero() {
				lastHeartbeat = t.LastHeartbeat
			}
			if !t.UpdateAt.IsZero() {
				updateAt = t.UpdateAt
			}
			if !t.EndAt.IsZero() {
				endAt = t.EndAt
			}
			if !t.LastRun.IsZero() {
				lastRun = t.LastRun
			}

			exec, err := db.ExecContext(ctx, updateSql,
				t.Metadata.Executor,
				t.Metadata.Context,
				string(j),
				t.TaskType.String(),
				t.TaskStatus,
				t.TaskRunner,
				lastHeartbeat,
				updateAt,
				endAt,
				lastRun,
				details,
				t.ID,
			)
			if err != nil {
				return err
			}
			affected, err := exec.RowsAffected()
			if err != nil {
				return err
			}
			n += int(affected)
			return nil
		}()
		if err != nil {
			return 0, err
		}
	}
	return n, nil
}

func (m *mysqlTaskStorage) UpdateDaemonTaskStatus(
	ctx context.Context,
	taskID uint64,
	status task.TaskStatus,
	updateAt time.Time,
	endAt time.Time,
	conditions ...Condition,
) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	return m.RunUpdateDaemonTaskStatus(
		ctx,
		taskID,
		status,
		updateAt,
		endAt,
		m.db,
		conditions...,
	)
}

func (m *mysqlTaskStorage) RunUpdateDaemonTaskStatus(
	ctx context.Context,
	taskID uint64,
	status task.TaskStatus,
	updateAt time.Time,
	endAt time.Time,
	db SqlExecutor,
	conditions ...Condition,
) (int, error) {
	updateSQL := updateDaemonTaskStatus + buildDaemonTaskWhereClause(newConditions(conditions...))
	exec, err := db.ExecContext(ctx, updateSQL, status, updateAt, nullTime(endAt), taskID)
	if err != nil {
		return 0, err
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

func (m *mysqlTaskStorage) DeleteDaemonTask(ctx context.Context, condition ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	return m.RunDeleteDaemonTask(ctx, m.db, condition...)
}

func (m *mysqlTaskStorage) RunDeleteDaemonTask(ctx context.Context, db SqlExecutor, condition ...Condition) (int, error) {
	c := newConditions(condition...)
	deleteSql := deleteDaemonTask + buildDaemonTaskWhereClause(c)
	exec, err := db.ExecContext(ctx, deleteSql)
	if err != nil {
		return 0, err
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		panic(err)
	}
	return int(affected), nil
}

func (m *mysqlTaskStorage) QueryDaemonTask(ctx context.Context, condition ...Condition) ([]task.DaemonTask, error) {
	if taskFrameworkDisabled() {
		return nil, nil
	}

	return m.RunQueryDaemonTask(ctx, m.db, condition...)
}

func (m *mysqlTaskStorage) RunQueryDaemonTask(ctx context.Context, db SqlExecutor, condition ...Condition) ([]task.DaemonTask, error) {

	c := newConditions(condition...)
	query := selectDaemonTask +
		buildDaemonTaskWhereClause(c) +
		buildOrderByClause(c) +
		buildLimitClause(c)

	labels := buildLabels(c)

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	tasks := make([]task.DaemonTask, 0)
	for rows.Next() {
		var t task.DaemonTask
		var options, taskType string
		var runner sql.NullString
		var lastHeartbeat, createAt, updateAt, endAt, lastRun sql.NullTime
		if err := rows.Scan(
			&t.ID,
			&t.Metadata.ID,
			&t.Metadata.Executor,
			&t.Metadata.Context,
			&options,
			&t.AccountID,
			&t.Account,
			&taskType,
			&runner,
			&t.TaskStatus,
			&lastHeartbeat,
			&createAt,
			&updateAt,
			&endAt,
			&lastRun,
			&t.Details,
		); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(options), &t.Metadata.Options); err != nil {
			return nil, err
		}

		typ, ok := task.TaskType_value[taskType]
		if !ok {
			typ = int32(task.TaskType_TypeUnknown)
		}
		t.TaskType = task.TaskType(typ)

		t.TaskRunner = runner.String
		t.LastHeartbeat = lastHeartbeat.Time
		t.CreateAt = createAt.Time
		t.UpdateAt = updateAt.Time
		t.EndAt = endAt.Time
		t.LastRun = lastRun.Time

		//if it is cdc,the cnlabels
		if t.Metadata.GetExecutor() == task.TaskCode_InitCdc {
			details := t.GetDetails()
			createCdcDetails := details.GetDetails().(*task.Details_CreateCdc)

			canRunCdc := false
			if labels == nil {
				//no labels in the cluster
				canRunCdc = true
			} else {
				has, cnMap := labels.HasAccount(createCdcDetails.CreateCdc.Accounts[0].GetName())
				if has && cnMap != nil {
					//current cn in account labels' cn list
					if _, in := cnMap[labels.cnUUID]; in {
						canRunCdc = true
					} //else current cn can not run the cdc
				} else {
					//no labels in cluster for cdc's account
					canRunCdc = true
				}
			}
			if canRunCdc {
				tasks = append(tasks, t)
			} else {
				logutil.Infof("cn %s can not run cdc %s %s %s",
					labels.cnUUID,
					createCdcDetails.CreateCdc.TaskName,
					createCdcDetails.CreateCdc.Accounts[0].GetName(),
					createCdcDetails.CreateCdc.TaskId)
			}
		} else {
			tasks = append(tasks, t)
		}

	}
	if err := rows.Err(); err != nil {
		return tasks, err
	}
	return tasks, nil
}

func (m *mysqlTaskStorage) HeartbeatDaemonTask(ctx context.Context, tasks []task.DaemonTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	if len(tasks) == 0 {
		return 0, nil
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func(tx *sql.Tx) {
		_ = tx.Rollback()
	}(tx)

	n := 0
	for _, t := range tasks {
		err := func() error {
			var lastHeartbeat time.Time
			if !t.LastHeartbeat.IsZero() {
				lastHeartbeat = t.LastHeartbeat
			}

			exec, err := tx.ExecContext(ctx, heartbeatDaemonTask,
				lastHeartbeat,
				t.ID,
				t.TaskRunner,
			)
			if err != nil {
				return err
			}
			affected, err := exec.RowsAffected()
			if err != nil {
				return err
			}
			n += int(affected)
			return nil
		}()
		if err != nil {
			if e := tx.Rollback(); e != nil {
				return 0, errors.Join(e, err)
			}
			return 0, err
		}
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

func (m *mysqlTaskStorage) AddCDCTask(ctx context.Context, dt task.DaemonTask, callback func(context.Context, SqlExecutor) (int, error)) (n int, err error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		if err != nil {
			if e := tx.Rollback(); e != nil {
				err = errors.Join(e, err)
			}
		} else {
			if e := tx.Commit(); e != nil {
				err = errors.Join(e, err)
			}
		}
	}()

	//run callback in same transaction
	var cdcTaskRowsAffected int
	if callback != nil {
		cdcTaskRowsAffected, err = callback(ctx, tx)
		if err != nil {
			return 0, err
		}
	}

	daemonTaskRowsAffected, err := m.RunAddDaemonTask(ctx, tx, dt)
	if err != nil {
		return 0, err
	}

	if daemonTaskRowsAffected != int(cdcTaskRowsAffected) {
		err = moerr.NewInternalError(ctx, "add cdc task status failed.")
		return 0, err
	}
	n = daemonTaskRowsAffected
	return
}

func (m *mysqlTaskStorage) ClaimCDCRestart(ctx context.Context, claimed task.DaemonTask, previousRunner string, staleBefore time.Time) (ok bool, err error) {
	details := claimed.Details.GetCreateCdc()
	if taskFrameworkDisabled() || claimed.ID == 0 || claimed.TaskRunner == "" ||
		claimed.TaskStatus != task.TaskStatus_Running || claimed.Metadata.Executor != task.TaskCode_InitCdc ||
		claimed.TaskType != task.TaskType_CreateCdc || claimed.Metadata.ID == "" || staleBefore.IsZero() ||
		details == nil || details.TaskId != claimed.Metadata.ID || len(details.Accounts) == 0 ||
		details.Accounts[0] == nil || details.Accounts[0].Id != uint64(claimed.AccountID) {
		return false, moerr.NewInternalError(ctx, "invalid CDC restart claim")
	}
	encodedDetails, err := claimed.Details.Marshal()
	if err != nil {
		return false, err
	}
	tx, err := m.beginFencedTxn(ctx)
	if err != nil {
		return false, cdcTaskStorageError(err, false)
	}
	finished := false
	defer func() {
		if !finished {
			if rollbackErr := tx.Rollback(); rollbackErr != nil {
				err = errors.Join(err, cdcTaskStorageError(rollbackErr, false))
			}
		}
	}()
	// The catalog admission and daemon lease are one transition. In
	// particular, a failed restart cannot become an ordinary failed/Running
	// task if the new owner disappears before its executor starts.
	result, err := tx.ExecContext(ctx,
		"update mo_catalog.mo_cdc_task set state=? where account_id=? and task_id=? and state in (?,?,?)",
		"restarting", claimed.AccountID, claimed.Metadata.ID, "failed", "restarting", "running")
	if err != nil {
		return false, cdcTaskStorageError(err, false)
	}
	matched, err := result.RowsAffected()
	if err != nil {
		return false, cdcTaskStorageError(err, false)
	}
	if matched != 1 {
		return false, nil
	}
	result, err = tx.ExecContext(ctx,
		"update sys_daemon_task set task_status=?,task_runner=?,last_heartbeat=?,update_at=?,last_run=?,details=? where task_id=? and coalesce(task_runner,'')=? and task_status=? and task_metadata_id=? and task_metadata_executor=? and account_id=? and task_type=? and (last_heartbeat<=? or last_heartbeat is null)",
		claimed.TaskStatus, claimed.TaskRunner, claimed.LastHeartbeat, claimed.UpdateAt, claimed.LastRun, encodedDetails,
		claimed.ID, previousRunner, task.TaskStatus_RestartRequested, claimed.Metadata.ID, task.TaskCode_InitCdc,
		claimed.AccountID, task.TaskType_CreateCdc.String(), staleBefore.Format("2006-01-02 15:04:05"))
	if err != nil {
		return false, cdcTaskStorageError(err, false)
	}
	matched, err = result.RowsAffected()
	if err != nil {
		return false, cdcTaskStorageError(err, false)
	}
	if matched != 1 {
		return false, nil
	}
	if err = waitForCDCLeaseGuardBeforeCommit(ctx); err != nil {
		return false, err
	}
	err = tx.Commit()
	finished = true
	return err == nil, cdcTaskStorageError(err, true)
}

func (m *mysqlTaskStorage) UpdateOwnedCDCTask(
	ctx context.Context,
	owner CDCTaskOwner,
	target CDCTaskTransition,
	mutate func(context.Context, SqlExecutor) error,
) (err error) {
	if taskFrameworkDisabled() || owner.DaemonID == 0 || owner.Runner == "" || owner.Key.TaskId == "" || mutate == nil || (target.ReleaseLease && !target.StartedAt.IsZero()) {
		return moerr.NewInternalError(ctx, "invalid or unavailable CDC task owner")
	}
	tx, err := m.beginFencedTxn(ctx)
	if err != nil {
		return cdcTaskStorageError(err, false)
	}
	finished := false
	defer func() {
		if !finished {
			if rollbackErr := tx.Rollback(); err != nil && rollbackErr != nil {
				err = errors.Join(err, cdcTaskStorageError(rollbackErr, false))
			}
		}
	}()
	// CDC controls already lock the catalog before the daemon row. Preserve
	// that order and fence the mutation with the owner in the same transaction.
	if err = mutate(ctx, tx); err != nil {
		return err
	}
	query := "update sys_daemon_task set task_status=?"
	args := []any{target.Status}
	if target.ReleaseLease {
		query += ", task_runner='', last_heartbeat=null"
	} else if !target.StartedAt.IsZero() {
		query += ", last_run=?, last_heartbeat=?"
		args = append(args, target.StartedAt, target.StartedAt)
	}
	query += " where task_id=? and task_runner=? and task_status=? and task_metadata_id=? and task_metadata_executor=? and account_id=? and task_type=?"
	args = append(args, owner.DaemonID, owner.Runner, owner.Status, owner.Key.TaskId, task.TaskCode_InitCdc, owner.Key.AccountId, task.TaskType_CreateCdc.String())
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return cdcTaskStorageError(err, false)
	}
	matched, err := result.RowsAffected()
	if err != nil {
		return cdcTaskStorageError(err, false)
	}
	if matched != 1 {
		return &CDCTaskOwnerMismatch{err: moerr.NewInternalErrorf(ctx, "CDC daemon task %d no longer has the expected owner", owner.DaemonID)}
	}
	if err = waitForCDCLeaseGuardBeforeCommit(ctx); err != nil {
		return err
	}
	err = tx.Commit()
	finished = true
	return cdcTaskStorageError(err, true)
}

func (m *mysqlTaskStorage) UpdateCDCTask(
	ctx context.Context,
	targetStatus task.TaskStatus,
	taskCollector func(
		context.Context,
		task.TaskStatus,
		map[CDCTaskKey]struct{},
		SqlExecutor,
	) (int, error),
	condition ...Condition,
) (n int, err error) {
	if taskFrameworkDisabled() || taskCollector == nil {
		return 0, nil
	}
	var affectedCdcRow int
	tx, err := m.beginFencedTxn(ctx)
	if err != nil {
		return 0, err
	}
	completed := false
	defer func() {
		if !completed {
			if e := tx.Rollback(); e != nil {
				if err != nil {
					err = errors.Join(e, err)
				} else {
					logutil.Error("cdc task update rollback after abnormal exit failed", zap.Error(e))
				}
			}
			return
		}
		// A direct TN write conflict is a confirmed abort, even at COMMIT.
		// Preserve its type for the caller. A failed rollback above must
		// remain joined with the statement error.
		err = tx.Commit()
	}()

	taskKeyMap := make(map[CDCTaskKey]struct{}, 0)
	if affectedCdcRow, err = taskCollector(
		ctx,
		targetStatus,
		taskKeyMap,
		tx,
	); err != nil {
		return 0, err
	}

	if len(taskKeyMap) == 0 {
		completed = true
		return 0, nil
	}

	//step3: collect daemon task that we want to update
	daemonTasks, err := m.RunQueryDaemonTask(ctx, tx, condition...)
	if err != nil {
		return 0, err
	}

	updateTasks := make([]task.DaemonTask, 0)
	for _, dTask := range daemonTasks {
		details, ok := dTask.Details.Details.(*task.Details_CreateCdc)
		if !ok {
			err = moerr.NewInternalError(ctx,
				"Details not a CreateCdc task type")
			return 0, err
		}
		//skip task we do not need
		tInfo := CDCTaskKey{
			AccountId: uint64(dTask.Details.AccountID), //from account  that creates cdc
			TaskId:    details.CreateCdc.TaskId,
		}
		if _, has := taskKeyMap[tInfo]; !has {
			continue
		}
		if dTask.TaskStatus != task.TaskStatus_Canceled {
			// PauseRequested owns the remaining watermark flush. Replacing it
			// would stop pause retries while the executor is still Pausing.
			// Returning here rolls back the catalog change in this transaction.
			if targetStatus == task.TaskStatus_RestartRequested && dTask.TaskStatus == task.TaskStatus_PauseRequested {
				return 0, moerr.NewInternalErrorf(ctx, "cannot restart CDC task %s while pause is pending; retry after pause completes", details.CreateCdc.TaskName)
			}
			if targetStatus == task.TaskStatus_ResumeRequested && dTask.TaskStatus != task.TaskStatus_Paused ||
				targetStatus == task.TaskStatus_PauseRequested && dTask.TaskStatus != task.TaskStatus_Running {
				createCdc := details.CreateCdc
				logutil.Warn("cdc.task.state.mismatch",
					zap.String("task-name", createCdc.TaskName),
					zap.Uint64("task-id", dTask.ID),
					zap.Uint64("account-id", uint64(dTask.AccountID)),
					zap.String("current-status", dTask.TaskStatus.String()),
					zap.String("target-status", targetStatus.String()),
				)
				err = moerr.NewInternalErrorf(ctx,
					"Task %s status can not be change, now it is %s",
					createCdc.TaskName,
					dTask.TaskStatus.String())
				return 0, err
			}
			if dTask.TaskStatus != targetStatus {
				if targetStatus == task.TaskStatus_RestartRequested {
					eventCDCRestartRequestStateUpdated.InfoLazy(func() []zap.Field {
						return cdcRestartEventFields(dTask,
							zap.String("from-status", dTask.TaskStatus.String()),
							zap.String("to-status", targetStatus.String()),
						)
					})
				} else {
					logutil.Info("cdc.task.state.transition",
						zap.String("task-name", details.CreateCdc.TaskName),
						zap.Uint64("task-id", dTask.ID),
						zap.Uint64("account-id", uint64(dTask.AccountID)),
						zap.String("from-status", dTask.TaskStatus.String()),
						zap.String("to-status", targetStatus.String()),
					)
				}
			}
			updateTasks = append(updateTasks, dTask)
		}
	}

	//step5: update daemon task status
	for _, dTask := range updateTasks {
		// A control request owns only the status transition. Rewriting the
		// previously read row can restore a runner or heartbeat superseded by
		// a concurrent lease handoff.
		var result sql.Result
		result, err = tx.ExecContext(ctx,
			updateDaemonTaskState+buildDaemonTaskWhereClause(newConditions(WithTaskStatusCond(dTask.TaskStatus))),
			targetStatus, dTask.ID)
		if err != nil {
			return 0, err
		}
		var affectedTaskRow int64
		affectedTaskRow, err = result.RowsAffected()
		if err != nil {
			return 0, err
		}
		if affectedTaskRow != 1 {
			err = moerr.NewInternalErrorf(ctx, "CDC task %d status changed concurrently; retry the request", dTask.ID)
			return 0, err
		}
		affectedCdcRow += int(affectedTaskRow)
	}
	if err = waitForCDCLeaseGuardBeforeCommit(ctx); err != nil {
		return 0, err
	}

	completed = true
	return affectedCdcRow, nil
}

func buildDaemonTaskWhereClause(c *conditions) string {
	var clauseBuilder strings.Builder

	for cond := range daemonWhereConditionCodes {
		if cond, ok := (*c)[cond]; ok {
			clauseBuilder.WriteString(" AND ")
			clauseBuilder.WriteString(cond.sql())
		}
	}

	return clauseBuilder.String()
}
