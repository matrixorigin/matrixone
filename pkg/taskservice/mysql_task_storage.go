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
	"time"

	"github.com/go-sql-driver/mysql"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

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

	// cronTaskOnDuplicate is intentionally a no-op. Built-in cron tasks are
	// registered independently by every CN, while task_metadata_id is unique.
	// Preserving the winner's schedule state makes that registration atomic and
	// idempotent without hiding non-duplicate SQL errors.
	cronTaskOnDuplicate = " on duplicate key update cron_expr=cron_expr"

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
	requestDaemonTaskStatus = "update sys_daemon_task set task_status=? where task_id=? and account_id=? and task_status=? and (task_runner=? or (task_runner is null and ?='')) and last_run <=> ?"
	updateCDCDaemonStatus   = "update sys_daemon_task set task_status=? where task_id=?"

	heartbeatDaemonTask = "update sys_daemon_task set last_heartbeat=? where task_id=? and task_runner=? and last_run=?"
	validateDaemonTask  = "select 1 from sys_daemon_task where task_id=? and task_runner=? and task_status in (?,?) and last_run <=> ? limit 1"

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

	selectSQLTaskIDForUpdate   = "select task_id from sql_task where 1=1"
	lockOwnedSQLTaskAdmission  = "select task_id, account_id, task_name, enabled, schedule_generation, trigger_count from sql_task where task_id=? and account_id=? and task_name=? for update"
	lockSQLTaskAsyncClaim      = "select task_id, task_status, task_runner, task_epoch, task_parent_id, task_metadata_id, task_metadata_executor, sql_task_run_id from sys_async_task where task_id=? for update"
	setSQLTaskAsyncClaim       = "update sys_async_task set sql_task_run_id=? where task_id=? and sql_task_run_id=0"
	selectRunningSQLTaskByName = "select run_id from sql_task_run where account_id=? and task_name=? and status=? limit 1"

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
		"schedule_generation," +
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

	selectSQLTaskRun = "select " + sqlTaskRunSelectColumns + " from sql_task_run where 1=1"

	countSQLTaskTrigger = "select trigger_count from sql_task where task_id=?"
)

type mysqlTaskStorage struct {
	rt runtime.Runtime
	db *sql.DB
}

func newMysqlTaskStorage(rt runtime.Runtime, dsn string) (TaskStorage, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	// Task updates are compare-and-swap operations: success means the owner
	// predicate matched, not that a stored value changed. In particular, two
	// heartbeats in one timestamp tick must not report a lost daemon claim.
	config.ClientFoundRows = true
	db, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(3)

	return &mysqlTaskStorage{rt: rt, db: db}, nil
}

func (m *mysqlTaskStorage) Close() error {
	// database/sql closes the DB before collecting errors from the driver
	// connections. The MySQL driver also cleans up each connection even when
	// writing COM_QUIT fails, so there is no remaining cleanup to retry here.
	_ = m.db.Close()
	return nil
}

func (m *mysqlTaskStorage) PingContext(ctx context.Context) error {
	if taskFrameworkDisabled() {
		return nil
	}
	return m.db.PingContext(ctx)
}

// buildTaskInsertSQL builds one placeholder group per task without repeatedly
// copying the accumulated SQL for each row.
func buildTaskInsertSQL(prefix, row, suffix string, count int) string {
	if count == 1 {
		return prefix + row + suffix
	}
	var sql strings.Builder
	sql.WriteString(prefix)
	for i := 0; i < count; i++ {
		if i != 0 {
			sql.WriteByte(',')
		}
		sql.WriteString(row)
	}
	sql.WriteString(suffix)
	return sql.String()
}

func (m *mysqlTaskStorage) AddAsyncTask(ctx context.Context, tasks ...task.AsyncTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	if len(tasks) == 0 {
		return 0, nil
	}

	vals := make([]any, 0, len(tasks)*13)

	for _, t := range tasks {
		j, err := json.Marshal(t.Metadata.Options)
		if err != nil {
			return 0, err
		}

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

	exec, err := m.db.ExecContext(ctx, buildTaskInsertSQL(insertAsyncTask, "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", "", len(tasks)), vals...)
	if err != nil {
		dup, err := removeDuplicateTasks(err, tasks, func(t task.AsyncTask) string { return t.Metadata.ID })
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

	vals := make([]any, 0)
	for _, t := range cronTask {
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
	exec, err := m.db.ExecContext(ctx, buildTaskInsertSQL(insertCronTask, "(?, ?, ?, ?, ?, ?, ?, ?, ?)", cronTaskOnDuplicate, len(cronTask)), vals...)
	if err != nil {
		return 0, err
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
	if len(tasks) == 0 {
		return 0, nil
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	accountSet := make(map[uint32]struct{})
	for _, sqlTask := range tasks {
		accountSet[sqlTask.AccountID] = struct{}{}
	}
	accountIDs := make([]uint32, 0, len(accountSet))
	for accountID := range accountSet {
		accountIDs = append(accountIDs, accountID)
	}
	slices.Sort(accountIDs)
	for _, accountID := range accountIDs {
		var persistedAccountID uint32
		if err := tx.QueryRowContext(ctx,
			"select account_id from mo_catalog.mo_account where account_id=? for update",
			accountID,
		).Scan(&persistedAccountID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return 0, ErrSQLTaskAccountMissing
			}
			return 0, err
		}
	}

	n := 0
	for _, t := range tasks {
		exec, err := tx.ExecContext(ctx, insertSQLTask,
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
			return 0, err
		}
		affected, err := exec.RowsAffected()
		if err != nil {
			return 0, err
		}
		n += int(affected)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

func (m *mysqlTaskStorage) AlterSQLTask(ctx context.Context, observed, updated SQLTask, action SQLTaskAlterAction) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	if observed.TaskID != updated.TaskID || observed.AccountID != updated.AccountID {
		return 0, moerr.NewInvalidInputNoCtx("sql task identity changed during alter")
	}
	var query string
	var args []any
	switch action {
	case SQLTaskSuspend, SQLTaskSetSchedule:
		// Single-table UPDATE evaluates assignments left to right. Advance from
		// the locked row, then copy the new generation to the trigger counter.
		query = "update sql_task set schedule_generation=greatest(trigger_count, schedule_generation)+1, trigger_count=schedule_generation, "
		if action == SQLTaskSuspend {
			query += "enabled=0, updated_at=?"
			args = []any{nullTime(updated.UpdatedAt)}
		} else {
			query += "cron_expr=?, `timezone`=?, next_fire_time=?, updated_at=?"
			args = []any{updated.CronExpr, updated.Timezone, updated.NextFireTime, nullTime(updated.UpdatedAt)}
		}
		query += " where task_id=? and account_id=? and schedule_generation=? and trigger_count < 9223372036854775807 and schedule_generation < 9223372036854775807"
		args = append(args, observed.TaskID, observed.AccountID, observed.ScheduleGeneration)
	case SQLTaskResume:
		query = "update sql_task set enabled=1, next_fire_time=?, updated_at=? where task_id=? and account_id=? and schedule_generation=?"
		args = []any{updated.NextFireTime, nullTime(updated.UpdatedAt), observed.TaskID, observed.AccountID, observed.ScheduleGeneration}
	case SQLTaskSetGate:
		query = "update sql_task set gate_condition=?, updated_at=? where task_id=? and account_id=?"
		args = []any{updated.GateCondition, nullTime(updated.UpdatedAt), observed.TaskID, observed.AccountID}
	case SQLTaskSetRetry:
		query = "update sql_task set retry_limit=?, updated_at=? where task_id=? and account_id=?"
		args = []any{updated.RetryLimit, nullTime(updated.UpdatedAt), observed.TaskID, observed.AccountID}
	case SQLTaskSetTimeout:
		query = "update sql_task set timeout_seconds=?, updated_at=? where task_id=? and account_id=?"
		args = []any{updated.TimeoutSeconds, nullTime(updated.UpdatedAt), observed.TaskID, observed.AccountID}
	default:
		return 0, moerr.NewInvalidInputNoCtx("unknown sql task alter action")
	}
	if action == SQLTaskResume || action == SQLTaskSetSchedule {
		query += " and trigger_count=?"
		args = append(args, observed.TriggerCount)
	}
	result, err := m.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if affected == 0 && (action == SQLTaskSuspend || action == SQLTaskSetSchedule) {
		var count, generation uint64
		err = m.db.QueryRowContext(ctx, "select trigger_count, schedule_generation from sql_task where task_id=? and account_id=? and schedule_generation=?", observed.TaskID, observed.AccountID, observed.ScheduleGeneration).Scan(&count, &generation)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if _, err = nextSQLTaskInvalidationSequence(SQLTask{TriggerCount: count, ScheduleGeneration: generation}); err != nil {
			return 0, err
		}
	}
	return int(affected), err
}

func (m *mysqlTaskStorage) DeleteSQLTask(ctx context.Context, conds ...Condition) (int, error) {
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

	where := buildSQLTaskWhereClause(newConditions(conds...))
	rows, err := tx.QueryContext(ctx, selectSQLTaskIDForUpdate+where+" order by task_id for update")
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = rows.Close()
	}()
	taskIDs := make([]uint64, 0)
	for rows.Next() {
		var taskID uint64
		if err := rows.Scan(&taskID); err != nil {
			return 0, err
		}
		taskIDs = append(taskIDs, taskID)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	if len(taskIDs) > 0 {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(taskIDs)), ",")
		parentArgs := make([]any, len(taskIDs))
		taskArgs := make([]any, len(taskIDs))
		for i, taskID := range taskIDs {
			parentArgs[i] = fmt.Sprintf("sql-task:%d", taskID)
			taskArgs[i] = taskID
		}
		if _, err := tx.ExecContext(ctx,
			"delete from sys_async_task where task_parent_id in ("+placeholders+")",
			parentArgs...,
		); err != nil {
			return 0, err
		}
		exec, err := tx.ExecContext(ctx,
			"delete from sql_task where task_id in ("+placeholders+")",
			taskArgs...,
		)
		if err != nil {
			return 0, err
		}
		deleted, err := exec.RowsAffected()
		if err != nil {
			return 0, err
		}
		if err := tx.Commit(); err != nil {
			return 0, err
		}
		return int(deleted), nil
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return 0, nil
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
			&t.ScheduleGeneration,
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

func (m *mysqlTaskStorage) AcquireSQLTaskRun(ctx context.Context, sqlTask SQLTask, run SQLTaskRun, admission *SQLTaskRunAdmission) (uint64, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	if err := validateSQLTaskAdmission(sqlTask, run, admission); err != nil {
		return 0, err
	}
	// Bind a scheduled firing to its exact execution in the same transaction
	// that creates the durable RUNNING barrier.
	var runID uint64
	committed, err := runSQLTaskMetadataTransaction(ctx, m.db, func(ctx context.Context, conn *sql.Conn) error {
		var current SQLTask
		var enabled uint8
		err := conn.QueryRowContext(ctx, lockOwnedSQLTaskAdmission,
			sqlTask.TaskID, sqlTask.AccountID, sqlTask.TaskName,
		).Scan(&current.TaskID, &current.AccountID, &current.TaskName, &enabled, &current.ScheduleGeneration, &current.TriggerCount)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSQLTaskNotFound
		}
		if err != nil {
			return err
		}
		if current.TaskID != sqlTask.TaskID || current.AccountID != sqlTask.AccountID || current.TaskName != sqlTask.TaskName {
			return ErrSQLTaskNotFound
		}
		current.Enabled = enabled != 0
		if admission.AsyncTaskID != 0 {
			var async task.AsyncTask
			var pointer uint64
			err = conn.QueryRowContext(ctx, lockSQLTaskAsyncClaim,
				admission.AsyncTaskID,
			).Scan(&async.ID, &async.Status, &async.TaskRunner, &async.Epoch, &async.ParentTaskID, &async.Metadata.ID, &async.Metadata.Executor, &pointer)
			if errors.Is(err, sql.ErrNoRows) {
				return ErrSQLTaskStaleFiring
			}
			if err != nil {
				return err
			}
			if err = validateSQLTaskClaim(current, run, async, pointer, admission); err != nil {
				return err
			}
		}
		if !admission.Reserve(current.AccountID, current.TaskName) {
			return ErrSQLTaskRecoveryCapacity
		}
		var blockingID uint64
		err = conn.QueryRowContext(ctx, selectRunningSQLTaskByName,
			current.AccountID, current.TaskName, SQLTaskStatusRunning).Scan(&blockingID)
		if err == nil {
			return ErrSQLTaskOverlap
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		run.TaskID, run.AccountID, run.TaskName = current.TaskID, current.AccountID, current.TaskName
		inserted, err := conn.ExecContext(ctx, insertSQLTaskRun,
			run.TaskID, run.TaskName, run.AccountID, nullTime(run.ScheduledAt), nullTime(run.StartedAt),
			nullTime(run.FinishedAt), run.DurationSeconds, run.Status, run.TriggerType, run.AttemptNumber,
			run.RowsAffected, run.ErrorCode, nullString(run.ErrorMessage), sqlTaskEnabledValue(run.GateResult), run.RunnerCN)
		if err != nil {
			return err
		}
		insertedID, err := inserted.LastInsertId()
		if err != nil {
			return err
		}
		if insertedID <= 0 {
			return moerr.NewInternalErrorNoCtx("SQL task admission did not return a run ID")
		}
		runID = uint64(insertedID)
		if admission.AsyncTaskID != 0 {
			updated, err := conn.ExecContext(ctx, setSQLTaskAsyncClaim, runID, admission.AsyncTaskID)
			if err != nil {
				return err
			}
			count, err := updated.RowsAffected()
			if err != nil {
				return err
			}
			if count != 1 {
				return ErrSQLTaskClaimed
			}
		}
		return nil
	})
	if err != nil && !committed {
		return 0, err
	}
	return runID, err
}

func (m *mysqlTaskStorage) TriggerSQLTask(ctx context.Context, sqlTask SQLTask, asyncTask task.AsyncTask) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	if err := validateSQLTaskTriggerSequence(sqlTask.TriggerCount); err != nil {
		return 0, err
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
		"update sql_task set trigger_count=?, next_fire_time=?, updated_at=? where task_id=? and enabled=1 and schedule_generation=? and trigger_count=?",
		sqlTask.TriggerCount,
		sqlTask.NextFireTime,
		nullTime(sqlTask.UpdatedAt),
		sqlTask.TaskID,
		sqlTask.ScheduleGeneration,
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

func removeDuplicateTasks[T any](err error, tasks []T, taskID func(T) string) ([]T, error) {
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != moerr.ER_DUP_ENTRY {
		return nil, err
	}
	b := tasks[:0]
	for _, t := range tasks {
		if !strings.Contains(me.Message, taskID(t)) {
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

// ExecRowsAffected executes a statement and returns its affected-row count.
func ExecRowsAffected(ctx context.Context, tx SqlExecutor, query string, args ...interface{}) (int64, error) {
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	return rows, nil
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
	if len(tasks) == 0 {
		return 0, nil
	}
	values := make([]any, 0)
	for _, t := range tasks {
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
	exec, err := db.ExecContext(ctx, buildTaskInsertSQL(insertDaemonTask, "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", "", len(tasks)), values...)
	if err != nil {
		dup, err := removeDuplicateTasks(err, tasks, func(t task.DaemonTask) string { return t.Metadata.ID })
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
	c := newConditions(condition...)
	where, bound := buildDaemonTaskWhereClauseWithArgs(c)
	updateSql := updateDaemonTask + where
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

			args := []any{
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
			}
			exec, err := db.ExecContext(ctx, updateSql, append(args, bound...)...)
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

func (m *mysqlTaskStorage) UpdateDaemonTaskError(ctx context.Context, claim task.DaemonTask, release bool) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	return m.runUpdateDaemonTaskError(ctx, m.db, claim, release)
}

func (m *mysqlTaskStorage) runUpdateDaemonTaskError(ctx context.Context, db SqlExecutor, claim task.DaemonTask, release bool) (int, error) {
	var details any
	if claim.Details != nil {
		encoded, err := claim.Details.Marshal()
		if err != nil {
			return 0, err
		}
		details = encoded
	}
	query := "update sys_daemon_task set details=?, update_at=?"
	if release {
		query += fmt.Sprintf(", task_status=%d, task_runner='', last_heartbeat=NULL", task.TaskStatus_RestartRequested)
	}
	query += " where task_id=? and task_status=? and task_runner=? and last_run <=> ?"
	var lastRun any
	if !claim.LastRun.IsZero() {
		lastRun = claim.LastRun
	}
	result, err := db.ExecContext(ctx, query, details, claim.UpdateAt, claim.ID,
		task.TaskStatus_Running, claim.TaskRunner, lastRun)
	if err != nil {
		return 0, err
	}
	n, err := result.RowsAffected()
	return int(n), err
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
	where, bound := buildDaemonTaskWhereClauseWithArgs(newConditions(conditions...))
	updateSQL := updateDaemonTaskStatus + where
	args := append([]any{status, updateAt, nullTime(endAt), taskID}, bound...)
	exec, err := db.ExecContext(ctx, updateSQL, args...)
	if err != nil {
		return 0, err
	}
	affected, err := exec.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(affected), nil
}

func (m *mysqlTaskStorage) RequestDaemonTaskStatus(
	ctx context.Context, observed task.DaemonTask, status task.TaskStatus,
) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	return m.runRequestDaemonTaskStatus(ctx, m.db, observed, status)
}

func (m *mysqlTaskStorage) runRequestDaemonTaskStatus(
	ctx context.Context, db SqlExecutor, observed task.DaemonTask, status task.TaskStatus,
) (int, error) {
	result, err := db.ExecContext(ctx, requestDaemonTaskStatus,
		status, observed.ID, observed.AccountID, observed.TaskStatus, observed.TaskRunner, observed.TaskRunner, nullTime(observed.LastRun))
	if err != nil {
		return 0, err
	}
	affected, err := result.RowsAffected()
	return int(affected), err
}

func (m *mysqlTaskStorage) DeleteDaemonTask(ctx context.Context, condition ...Condition) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}

	return m.RunDeleteDaemonTask(ctx, m.db, condition...)
}

func (m *mysqlTaskStorage) RunDeleteDaemonTask(ctx context.Context, db SqlExecutor, condition ...Condition) (int, error) {
	c := newConditions(condition...)
	where, bound := buildDaemonTaskWhereClauseWithArgs(c)
	deleteSql := deleteDaemonTask + where
	exec, err := db.ExecContext(ctx, deleteSql, bound...)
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
	where, bound := buildDaemonTaskWhereClauseWithArgs(c)
	query := selectDaemonTask +
		where +
		buildOrderByClause(c) +
		buildLimitClause(c)

	labels := buildLabels(c)

	rows, err := db.QueryContext(ctx, query, bound...)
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
		if isCDCTaskCode(t.Metadata.GetExecutor()) {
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
				t.LastRun,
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

func (m *mysqlTaskStorage) ValidateDaemonTask(
	ctx context.Context,
	t task.DaemonTask,
) (bool, error) {
	if taskFrameworkDisabled() {
		return false, nil
	}
	if !daemonTaskStatusAuthorizesEffect(t.TaskStatus, t.TaskStatus) {
		return false, nil
	}
	var found int
	err := m.db.QueryRowContext(
		ctx,
		validateDaemonTask,
		t.ID,
		t.TaskRunner,
		t.TaskStatus,
		task.TaskStatus_Running,
		nullTime(t.LastRun),
	).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return found == 1, nil
}

// CDCTaskWriter writes the coverage row in the task registration transaction.
type CDCTaskWriter func(context.Context, executor.TxnExecutor) (int, error)

// Keep the registration budget aligned with the task storage driver read timeout.
const cdcRegistrationTimeout = 15 * time.Second

func (m *mysqlTaskStorage) AddCDCTask(ctx context.Context, dt task.DaemonTask, write CDCTaskWriter) (int, error) {
	if taskFrameworkDisabled() {
		return 0, nil
	}
	if write == nil {
		return 0, moerr.NewInternalError(ctx, "CDC task registration requires a coverage writer")
	}
	if m.rt == nil {
		return 0, moerr.NewInternalError(ctx, "internal SQL executor is unavailable for CDC task registration")
	}
	internal, _ := m.rt.GetGlobalVariables(runtime.InternalSQLExecutor)
	sqlExec, ok := internal.(executor.SQLExecutor)
	if !ok || sqlExec == nil {
		return 0, moerr.NewInternalError(ctx, "internal SQL executor is unavailable for CDC task registration")
	}

	ctx, cancel := context.WithTimeout(ctx, cdcRegistrationTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	insert, err := cdcDaemonTaskInsertSQL(dt)
	if err != nil {
		return 0, err
	}
	var registered int
	// The lock, coverage row and daemon row belong to one transaction. An
	// optimistic transaction would skip the locking read; RC lets a waiter
	// see writes committed by the previous owner.
	err = sqlExec.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
		// ExecTxn handles returned errors. Roll back the CDC-owned transaction
		// if the callback unwinds before returning to ExecTxn.
		returned := false
		defer func() {
			if !returned {
				if err := tx.Txn().Rollback(ctx); err != nil {
					logutil.Error("rollback CDC registration during panic", zap.Error(err))
				}
			}
		}()
		count, err := writeCDCTaskRegistration(ctx, tx, insert, write)
		registered = count
		returned = true
		return err
	}, executor.Options{}.WithAccountID(catalog.System_Account).WithDatabase(catalog.MOTaskDB).
		WithTimeZone(time.UTC).WithTxnMode(txn.TxnMode_Pessimistic).WithTxnIsolation(txn.TxnIsolation_RC).
		WithLockWaitTimeout(cdcRegistrationTimeout).WithBoundedTxnUnlock(cdcRegistrationTimeout))
	if err != nil {
		return 0, err
	}
	return registered, nil
}

type logtailBarrierTxnExecutor interface {
	AdvanceSnapshotToLogtailBarrier(ctx context.Context) error
}

func writeCDCTaskRegistration(ctx context.Context, tx executor.TxnExecutor, insert string, write CDCTaskWriter) (int, error) {
	if err := lockCDCSchemaEvolution(ctx, tx); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if barrierTx, ok := tx.(logtailBarrierTxnExecutor); ok {
		if err := barrierTx.AdvanceSnapshotToLogtailBarrier(ctx); err != nil {
			return 0, err
		}
	}
	covered, err := write(ctx, tx)
	if err != nil {
		return 0, err
	}
	result, err := tx.Exec(insert, executor.StatementOption{})
	if err != nil {
		return 0, err
	}
	defer result.Close()
	registered := int(result.AffectedRows)
	if covered != registered {
		return 0, moerr.NewInternalError(ctx, "add cdc task status failed.")
	}
	return registered, ctx.Err()
}

func lockCDCSchemaEvolution(ctx context.Context, tx executor.TxnExecutor) error {
	result, err := tx.Exec(catalog.SchemaEvolutionAdmissionSQL+" for share", executor.StatementOption{})
	if err != nil {
		return err
	}
	defer result.Close()
	for _, rows := range result.Batches {
		if rows.RowCount() != 0 {
			return nil
		}
	}
	return moerr.NewInternalError(ctx, "schema evolution admission row is missing")
}

// The internal executor accepts SQL text. Hex literals preserve the original
// bytes without relying on the session's string escaping rules.
func cdcDaemonTaskInsertSQL(t task.DaemonTask) (string, error) {
	options, err := json.Marshal(t.Metadata.Options)
	if err != nil {
		return "", err
	}
	details, err := t.Details.Marshal()
	if err != nil {
		return "", err
	}
	const timestampFormat = "2006-01-02 15:04:05.999999"
	metadataContext := "NULL"
	if t.Metadata.Context != nil {
		metadataContext = fmt.Sprintf("X'%x'", t.Metadata.Context)
	}
	return fmt.Sprintf(insertDaemonTask+"(X'%x', %d, %s, X'%x', %d, X'%x', X'%x', %d, '%s', '%s', X'%x')",
		t.Metadata.ID, t.Metadata.Executor, metadataContext, options, t.Details.AccountID,
		t.Details.Account, t.TaskType.String(), t.TaskStatus, t.CreateAt.UTC().Format(timestampFormat),
		t.UpdateAt.UTC().Format(timestampFormat), details), nil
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
	var affectedCdcRow, affectedTaskRow int
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) && err != nil {
			err = errors.Join(err, e)
		}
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
		if err = tx.Commit(); err != nil {
			return 0, err
		}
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
			pauseAllowed := dTask.TaskStatus == task.TaskStatus_Running ||
				// Resume is admitted before the asynchronous executor replacement
				// completes. Accepting PAUSE here queues it behind that resume and
				// keeps the daemon lifecycle consistent with the public CDC state,
				// which is already running at this point.
				(targetStatus == task.TaskStatus_PauseRequested && dTask.TaskStatus == task.TaskStatus_ResumeRequested)
			if targetStatus == task.TaskStatus_ResumeRequested &&
				(dTask.TaskStatus != task.TaskStatus_Paused && !pauseAllowed) ||
				targetStatus == task.TaskStatus_PauseRequested && !pauseAllowed {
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
	for _, observed := range updateTasks {
		// CDC account post-processing occurs after the account transaction has
		// committed, so an ownership change must not introduce a new conflict.
		// Preserve the existing status-write semantics without restoring a stale
		// runner, heartbeat, or other fields from the earlier snapshot.
		result, err := tx.ExecContext(ctx, updateCDCDaemonStatus, targetStatus, observed.ID)
		if err != nil {
			return 0, err
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		affectedTaskRow = int(rows)
		affectedCdcRow += affectedTaskRow
	}

	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return affectedCdcRow, nil
}

func buildDaemonTaskWhereClauseWithArgs(c *conditions) (string, []any) {
	var clauseBuilder strings.Builder
	var args []any

	for cond := range daemonWhereConditionCodes {
		if cond, ok := (*c)[cond]; ok {
			clauseBuilder.WriteString(" AND ")
			clauseBuilder.WriteString(cond.sql())
			switch value := cond.(type) {
			case *lastRunCond:
				args = append(args, nullTime(value.value))
			case *accountCond:
				args = append(args, value.account)
			}
		}
	}

	return clauseBuilder.String(), args
}
