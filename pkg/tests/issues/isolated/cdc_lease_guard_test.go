// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func TestOwnedCDCTaskLeaseGuardsCatalog(t *testing.T) {
	path, err := os.MkdirTemp("", "owned-cdc-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(path)) })
	cluster, err := embed.NewCluster(embed.WithTesting(), embed.WithDataPath(path), embed.WithCNCount(2),
		embed.WithPreStart(func(s embed.ServiceOperator) {
			if s.ServiceType() == metadata.ServiceType_CN {
				s.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.TaskRunner.FetchInterval.Duration = time.Hour
					cfg.CN.TaskRunner.HeartbeatInterval.Duration = time.Hour
				})
			}
		}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	require.NoError(t, cluster.Start())
	first, err := cluster.GetCNService(0)
	require.NoError(t, err)
	second, err := cluster.GetCNService(1)
	require.NoError(t, err)
	// Exercise competing operations through the same refreshable storage.
	// The catalog transaction and daemon write still use independent SQL transactions.
	var ts taskservice.TaskService
	require.Eventually(t, func() bool {
		var ok bool
		ts, ok = first.RawService().(cnservice.Service).GetTaskService()
		return ok
	}, 90*time.Second, 100*time.Millisecond)
	// Keep the scenario timeout independent of waiting for cluster admission.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?readTimeout=45s&writeTimeout=45s", first.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	secondDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?readTimeout=45s&writeTimeout=45s", second.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, secondDB.Close()) })
	const taskID = "00000000-0000-0000-0000-000000000777"
	result, err := first.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx, "insert into mo_catalog.mo_cdc_task(account_id,task_id,task_name,source_uri,sink_uri,tables,state,err_msg) values(0,'"+taskID+"','owned_cdc_probe','','','{}','restarting','')", executor.Options{}.WithAccountID(0))
	require.NoError(t, err)
	result.Close()
	details := &task.Details{AccountID: 0, Account: "sys", Username: "dump", Details: &task.Details_CreateCdc{CreateCdc: &task.CreateCdcDetails{TaskId: taskID, TaskName: "owned_cdc_probe", Accounts: []*task.Account{{Id: 0}}}}}
	require.NoError(t, ts.CreateDaemonTask(ctx, task.TaskMetadata{ID: taskID, Executor: task.TaskCode_InitCdc}, details))
	rows, err := ts.QueryDaemonTask(ctx, taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	rows[0].TaskStatus = task.TaskStatus_Running
	rows[0].TaskRunner = first.ServiceID()
	rows[0].LastHeartbeat = time.Now()
	n, err := ts.UpdateDaemonTask(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	owner := taskservice.CDCTaskOwner{DaemonID: rows[0].ID, Runner: first.ServiceID(), Status: task.TaskStatus_Running, Key: taskservice.CDCTaskKey{AccountId: 0, TaskId: taskID}}
	setState := func(state string) func(context.Context, taskservice.SqlExecutor) error {
		return func(c context.Context, tx taskservice.SqlExecutor) error {
			res, err := tx.ExecContext(c, "update mo_catalog.mo_cdc_task set state=? where account_id=0 and task_id=?", state, taskID)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n != 1 {
				return fmt.Errorf("catalog transition to %q affected %d rows, expected 1", state, n)
			}
			return nil
		}
	}
	const stateQuery = "select state from mo_catalog.mo_cdc_task where account_id=0 and task_id=?"
	readState := func() string {
		var state string
		require.NoError(t, db.QueryRowContext(ctx, stateQuery, taskID).Scan(&state))
		return state
	}
	// The storage pool can use either CN. A successful transition must be
	// visible on both before the next independent control is exercised.
	waitCatalogValue := func(query, expected string) {
		t.Helper()
		var readErr error
		require.Eventually(t, func() bool {
			for _, reader := range []*sql.DB{db, secondDB} {
				var value string
				readErr = reader.QueryRowContext(ctx, query, taskID).Scan(&value)
				if readErr == sql.ErrNoRows {
					return false
				}
				if readErr != nil || value != expected {
					return readErr != nil
				}
			}
			return true
		}, 30*time.Second, 100*time.Millisecond, "both CNs must observe %q for %s", expected, query)
		require.NoError(t, readErr)
	}
	waitCatalog := func(expected string) {
		t.Helper()
		waitCatalogValue(stateQuery, expected)
	}
	withOptimisticTakeover := func(update func()) {
		t.Helper()
		type runtimeSettings struct {
			runtime               moruntime.Runtime
			mode, isolation       any
			hadMode, hadIsolation bool
		}
		settings := make([]runtimeSettings, 0, 2)
		for _, id := range []string{first.ServiceID(), second.ServiceID()} {
			rt := moruntime.ServiceRuntime(id)
			mode, hadMode := rt.GetGlobalVariables(moruntime.TxnMode)
			isolation, hadIsolation := rt.GetGlobalVariables(moruntime.TxnIsolation)
			settings = append(settings, runtimeSettings{rt, mode, isolation, hadMode, hadIsolation})
			rt.SetGlobalVariables(moruntime.TxnMode, pbtxn.TxnMode_Optimistic)
			rt.SetGlobalVariables(moruntime.TxnIsolation, pbtxn.TxnIsolation_SI)
		}
		defer func() {
			for _, setting := range settings {
				if !setting.hadMode {
					setting.mode = pbtxn.TxnMode_Pessimistic
				}
				if !setting.hadIsolation {
					setting.isolation = pbtxn.TxnIsolation_RC
				}
				setting.runtime.SetGlobalVariables(moruntime.TxnMode, setting.mode)
				setting.runtime.SetGlobalVariables(moruntime.TxnIsolation, setting.isolation)
			}
		}()
		update()
	}
	takeoverDaemon := func(row task.DaemonTask, previousRunner, nextRunner string, status task.TaskStatus) {
		t.Helper()
		row.TaskRunner = nextRunner
		row.LastHeartbeat = time.Now()
		withOptimisticTakeover(func() {
			updated, updateErr := ts.UpdateDaemonTask(ctx, []task.DaemonTask{row},
				taskservice.WithTaskRunnerCond(taskservice.EQ, previousRunner),
				taskservice.WithTaskStatusCond(status))
			require.NoError(t, updateErr)
			require.Equal(t, 1, updated)
		})
	}
	// Task storage can commit and read through different CNs. Wait for a
	// successful transition to reach the reader before asserting its fields.
	waitVisible := func(status task.TaskStatus, runner sql.NullString) {
		t.Helper()
		var readErr error
		require.Eventually(t, func() bool {
			for _, reader := range []*sql.DB{db, secondDB} {
				var actualStatus int32
				var actualRunner sql.NullString
				readErr = reader.QueryRowContext(ctx, "select task_status,task_runner from mo_task.sys_daemon_task where task_id=?", owner.DaemonID).Scan(&actualStatus, &actualRunner)
				if readErr != nil || actualStatus != int32(status) || actualRunner != runner {
					return readErr != nil
				}
			}
			return true
		}, 30*time.Second, 100*time.Millisecond, "committed task state must reach both CNs")
		require.NoError(t, readErr)
	}
	waitTask := func(status task.TaskStatus, runner string) task.DaemonTask {
		t.Helper()
		waitVisible(status, sql.NullString{String: runner, Valid: true})
		observed, readErr := ts.QueryDaemonTask(ctx, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
		require.NoError(t, readErr)
		require.Len(t, observed, 1)
		require.Equal(t, status, observed[0].TaskStatus)
		require.Equal(t, runner, observed[0].TaskRunner)
		return observed[0]
	}
	waitVisible(task.TaskStatus_Running, sql.NullString{String: owner.Runner, Valid: true})
	require.NoError(t, ts.UpdateOwnedCDCTask(ctx, owner, taskservice.CDCTaskTransition{Status: task.TaskStatus_Running}, setState("running")), "matched owner no-op task status must commit")
	waitCatalog("running")
	// A successor may use an optimistic transaction and bypass the old CN's
	// pessimistic row lock. It must still win if it commits after the guard.
	require.True(t, fault.Enable())
	t.Cleanup(func() { fault.Disable() })
	const waiters = "owned-cdc-lease-guard-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault, ":::", "wait", 0, "", false))
	require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, taskservice.CDCLeaseGuardBeforeCommitFault, false))
	t.Cleanup(func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), taskservice.CDCLeaseGuardBeforeCommitFault)
		_, _ = fault.RemoveFaultPoint(context.Background(), waiters)
	})
	postGuardDone := make(chan error, 1)
	postGuardFinished := make(chan struct{})
	go func() {
		defer close(postGuardFinished)
		postGuardDone <- ts.UpdateOwnedCDCTask(ctx, owner, taskservice.CDCTaskTransition{Status: task.TaskStatus_Running}, setState("failed"))
	}()
	t.Cleanup(func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), taskservice.CDCLeaseGuardBeforeCommitFault)
		select {
		case <-postGuardFinished:
		case <-time.After(15 * time.Second):
			t.Error("post-guard CDC publication goroutine did not exit")
		}
	})
	require.Eventually(t, func() bool { n, _, ok := fault.TriggerFault(waiters); return ok && n == 1 }, 30*time.Second, 100*time.Millisecond)
	takeoverDaemon(rows[0], owner.Runner, second.ServiceID(), task.TaskStatus_Running)
	// Only use independent SQL readers while the publication is parked.
	waitVisible(task.TaskStatus_Running, sql.NullString{String: second.ServiceID(), Valid: true})
	_, err = fault.RemoveFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault)
	require.NoError(t, err)
	select {
	case err = <-postGuardDone:
		var conflict *mysqlDriver.MySQLError
		require.ErrorAs(t, err, &conflict)
		require.EqualValues(t, moerr.ErrTxnWWConflict, conflict.Number)
	case <-ctx.Done():
		t.Fatal("post-guard CDC publication did not finish")
	}
	require.Equal(t, "running", readState(), "a stale owner must not publish its catalog update")
	rowsAfter, err := ts.QueryDaemonTask(ctx, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
	require.NoError(t, err)
	require.Len(t, rowsAfter, 1)
	require.Equal(t, second.ServiceID(), rowsAfter[0].TaskRunner)
	// Restore the original owner for the independent controls below.
	n, err = ts.UpdateDaemonTask(ctx, rows, taskservice.WithTaskRunnerCond(taskservice.EQ, second.ServiceID()))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	waitVisible(task.TaskStatus_Running, sql.NullString{String: owner.Runner, Valid: true})
	wrong := owner
	wrong.Runner = second.ServiceID()
	var mismatch *taskservice.CDCTaskOwnerMismatch
	require.ErrorAs(t, ts.UpdateOwnedCDCTask(ctx, wrong, taskservice.CDCTaskTransition{Status: task.TaskStatus_Running}, setState("failed")), &mismatch)
	require.Equal(t, "running", readState(), "lost owner must roll back the catalog")

	// Commit the competing daemon change after the catalog write but before
	// the lease guard. The fenced transaction must lose at commit. A failed
	// competing write or a cancelled callback cannot satisfy this assertion.
	checkSuperseded := func(state string, changeDaemon func(context.Context) (int, error)) {
		t.Helper()
		var affected int
		var changeErr error
		err := ts.UpdateOwnedCDCTask(ctx, owner, taskservice.CDCTaskTransition{Status: task.TaskStatus_Running},
			func(c context.Context, tx taskservice.SqlExecutor) error {
				if err := setState(state)(c, tx); err != nil {
					return err
				}
				affected, changeErr = changeDaemon(c)
				return changeErr
			})
		require.NoError(t, changeErr)
		require.Equal(t, 1, affected, "competing daemon change must commit: %v", err)
		var conflict *mysqlDriver.MySQLError
		require.ErrorAs(t, err, &conflict)
		require.EqualValues(t, moerr.ErrTxnWWConflict, conflict.Number)
		require.Equal(t, "running", readState(), "superseded catalog write must roll back")
	}
	checkSuperseded("restarting", func(c context.Context) (int, error) {
		takeover := rows[0]
		takeover.TaskRunner = second.ServiceID()
		takeover.LastHeartbeat = time.Now()
		return ts.UpdateDaemonTask(c, []task.DaemonTask{takeover})
	})
	owner.Runner = second.ServiceID()
	rows[0] = waitTask(task.TaskStatus_Running, owner.Runner)
	checkSuperseded("failed", func(c context.Context) (int, error) {
		return ts.UpdateDaemonTaskStatus(c, owner.DaemonID, task.TaskStatus_PauseRequested,
			time.Now(), time.Time{}, taskservice.WithTaskStatusCond(task.TaskStatus_Running), taskservice.WithTaskRunnerCond(taskservice.EQ, owner.Runner))
	})
	rows[0] = waitTask(task.TaskStatus_PauseRequested, owner.Runner)
	rows[0].TaskStatus = task.TaskStatus_Running
	n, err = ts.UpdateDaemonTask(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	// Release updates the catalog and clears the lease together; completion
	// later records the new run and heartbeat with the Running transition.
	require.NoError(t, ts.UpdateOwnedCDCTask(ctx, owner,
		taskservice.CDCTaskTransition{Status: task.TaskStatus_RestartRequested, ReleaseLease: true}, setState("restarting")))
	rows[0] = waitTask(task.TaskStatus_RestartRequested, "")
	require.True(t, rows[0].LastHeartbeat.IsZero())
	waitCatalog("restarting")

	rows[0].TaskRunner = second.ServiceID()
	n, err = ts.UpdateDaemonTask(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	owner.Status = task.TaskStatus_RestartRequested
	// A delayed RESTART from CN1 must not erase a diagnostic recorded after
	// CN2 took ownership, even when both see the same restart admission.
	rows[0] = waitTask(owner.Status, owner.Runner)
	const marker = "N:unconfirmed snapshot commit"
	result, err = first.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx,
		"insert into mo_catalog.mo_cdc_watermark values(0, '"+taskID+"', 'db', 't', '0-0', '"+marker+"')", executor.Options{}.WithAccountID(0))
	require.NoError(t, err)
	result.Close()
	const markerQuery = "select err_msg from mo_catalog.mo_cdc_watermark where account_id=0 and task_id=? and db_name='db' and table_name='t'"
	// Either CN can serve the fenced transaction. Both owners must actually
	// exercise the clear before the lease guard commits or rolls it back.
	waitCatalogValue(markerQuery, marker)
	clearErrors := func(c context.Context, tx taskservice.SqlExecutor) error {
		if err := setState("restarting")(c, tx); err != nil {
			return err
		}
		res, err := tx.ExecContext(c, cdc.CDCSQLBuilder.ClearTaskTableErrorsSQL(0, taskID))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("clearing CDC diagnostic affected %d rows, expected 1", n)
		}
		return nil
	}
	stale := owner
	stale.Runner = first.ServiceID()
	keepRestart := taskservice.CDCTaskTransition{Status: owner.Status}
	require.ErrorAs(t, ts.UpdateOwnedCDCTask(ctx, stale, keepRestart, clearErrors), &mismatch)
	for _, reader := range []*sql.DB{db, secondDB} {
		var got string
		require.NoError(t, reader.QueryRowContext(ctx, markerQuery, taskID).Scan(&got))
		require.Equal(t, marker, got, "stale owner must roll back the clear")
	}
	require.NoError(t, ts.UpdateOwnedCDCTask(ctx, owner, keepRestart, clearErrors))
	waitCatalogValue(markerQuery, "")
	started := time.Now().Truncate(time.Second)
	require.NoError(t, ts.UpdateOwnedCDCTask(ctx, owner,
		taskservice.CDCTaskTransition{Status: task.TaskStatus_Running, StartedAt: started}, setState("running")))
	rows[0] = waitTask(task.TaskStatus_Running, second.ServiceID())
	require.Equal(t, started.Unix(), rows[0].LastRun.Unix())
	require.Equal(t, started.Unix(), rows[0].LastHeartbeat.Unix())
	waitCatalog("running")

	owner.Status = task.TaskStatus_Running
	const failure = "permanent table error"
	require.NoError(t, ts.UpdateOwnedCDCTask(ctx, owner,
		taskservice.CDCTaskTransition{Status: task.TaskStatus_Error}, func(c context.Context, tx taskservice.SqlExecutor) error {
			_, e := tx.ExecContext(c, "update mo_catalog.mo_cdc_task set state='failed', err_msg=? where account_id=0 and task_id=? and state='running'", failure, taskID)
			return e
		}))
	rows[0] = waitTask(task.TaskStatus_Error, owner.Runner)
	waitCatalog("failed")
	require.ErrorAs(t, ts.UpdateOwnedCDCTask(ctx, owner, taskservice.CDCTaskTransition{Status: task.TaskStatus_Running}, setState("running")), &mismatch)
	require.Equal(t, "failed", readState(), "an old running owner must not erase a terminal failure")
	var diagnostic string
	require.NoError(t, db.QueryRowContext(ctx, "select err_msg from mo_catalog.mo_cdc_task where account_id=0 and task_id=?", taskID).Scan(&diagnostic))
	require.Equal(t, failure, diagnostic)

	prepareRestart := func(c context.Context, _ task.TaskStatus, keys map[taskservice.CDCTaskKey]struct{}, tx taskservice.SqlExecutor) (int, error) {
		keys[owner.Key] = struct{}{}
		result, e := tx.ExecContext(c, "update mo_catalog.mo_cdc_task set state='restarting' where account_id=0 and task_id=?", taskID)
		if e != nil {
			return 0, e
		}
		count, e := result.RowsAffected()
		return int(count), e
	}

	// A heartbeat captured by the old owner can update the daemon after a
	// control transaction has taken its snapshot. The request must fail
	// atomically, leaving a fresh request to the caller.
	staleHeartbeat := rows[0]
	staleHeartbeat.TaskStatus = task.TaskStatus_Running
	heartbeatApplied, calls := false, 0
	var catalogAffected int
	_, err = ts.UpdateCDCTask(ctx, task.TaskStatus_RestartRequested,
		func(c context.Context, status task.TaskStatus, keys map[taskservice.CDCTaskKey]struct{}, tx taskservice.SqlExecutor) (int, error) {
			calls++
			count, e := prepareRestart(c, status, keys, tx)
			if e != nil {
				return 0, e
			}
			catalogAffected = count
			if e = ts.HeartbeatDaemonTask(c, staleHeartbeat); e != nil {
				return 0, e
			}
			heartbeatApplied = true
			return count, nil
		}, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
	require.True(t, heartbeatApplied)
	require.Equal(t, 1, calls)
	require.EqualValues(t, 1, catalogAffected)
	var heartbeatConflict *mysqlDriver.MySQLError
	require.ErrorAs(t, err, &heartbeatConflict)
	require.EqualValues(t, moerr.ErrTxnWWConflict, heartbeatConflict.Number)
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		require.Len(t, joined.Unwrap(), 1, "unexpected additional transaction failure")
	}
	require.Equal(t, "failed", readState())
	rows, err = ts.QueryDaemonTask(ctx, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, task.TaskStatus_Error, rows[0].TaskStatus)
	require.Equal(t, owner.Runner, rows[0].TaskRunner)
	require.NoError(t, db.QueryRowContext(ctx, "select err_msg from mo_catalog.mo_cdc_task where account_id=0 and task_id=?", taskID).Scan(&diagnostic))
	require.Equal(t, failure, diagnostic)

	_, err = ts.UpdateCDCTask(ctx, task.TaskStatus_RestartRequested,
		prepareRestart, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
	require.NoError(t, err)
	rows[0] = waitTask(task.TaskStatus_RestartRequested, owner.Runner)
	waitCatalog("restarting")
	require.NoError(t, db.QueryRowContext(ctx, "select err_msg from mo_catalog.mo_cdc_task where account_id=0 and task_id=?", taskID).Scan(&diagnostic))
	require.Equal(t, failure, diagnostic, "restart admission must preserve the cause until startup succeeds")

	// A replacement must not claim a failed restart without atomically
	// preserving the restart marker, even if it crashes before Start.
	setCatalogState := func(state string) {
		t.Helper()
		res, e := first.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx,
			fmt.Sprintf("update mo_catalog.mo_cdc_task set state='%s' where account_id=0 and task_id='%s'", state, taskID), executor.Options{}.WithAccountID(0))
		require.NoError(t, e)
		res.Close()
		waitCatalog(state)
	}
	rows[0].TaskStatus = task.TaskStatus_RestartRequested
	rows[0].TaskRunner = first.ServiceID()
	rows[0].LastHeartbeat = time.Now().Add(-time.Minute)
	n, err = ts.UpdateDaemonTask(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	setCatalogState("failed")
	claim := rows[0]
	claim.TaskStatus = task.TaskStatus_Running
	claim.TaskRunner = second.ServiceID()
	claim.LastHeartbeat = time.Now()
	claim.LastRun = claim.LastHeartbeat
	claim.UpdateAt = claim.LastHeartbeat
	staleBefore := time.Now().Add(-10 * time.Second)
	claimed, err := ts.GetStorage().ClaimCDCRestart(ctx, claim, "another-cn", staleBefore)
	require.NoError(t, err)
	require.False(t, claimed, "a superseded claim must fail its owner guard")
	require.Equal(t, "failed", readState(), "a failed guard must roll back catalog normalization")
	rows[0].LastHeartbeat = time.Now()
	n, err = ts.UpdateDaemonTask(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	claimed, err = ts.GetStorage().ClaimCDCRestart(ctx, claim, first.ServiceID(), staleBefore)
	require.NoError(t, err)
	require.False(t, claimed, "a fresh heartbeat must prevent takeover")
	require.Equal(t, "failed", readState())
	rows[0].LastHeartbeat = time.Now().Add(-time.Minute)
	n, err = ts.UpdateDaemonTask(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	setCatalogState("paused")
	claimed, err = ts.GetStorage().ClaimCDCRestart(ctx, claim, first.ServiceID(), staleBefore)
	require.NoError(t, err)
	require.False(t, claimed, "a paused catalog must not be reopened by an old restart")
	require.Equal(t, "paused", readState())
	setCatalogState("failed")
	claimed, err = ts.GetStorage().ClaimCDCRestart(ctx, claim, first.ServiceID(), staleBefore)
	require.NoError(t, err)
	require.True(t, claimed)
	rows[0] = waitTask(task.TaskStatus_Running, second.ServiceID())
	waitCatalog("restarting")
	require.NoError(t, db.QueryRowContext(ctx, "select err_msg from mo_catalog.mo_cdc_task where account_id=0 and task_id=?", taskID).Scan(&diagnostic))
	require.Equal(t, failure, diagnostic)

	// Restart admission has the same stale-owner commit boundary: it changes
	// catalog state and the daemon lease in one fixed-snapshot transaction.
	rows[0].TaskStatus = task.TaskStatus_RestartRequested
	rows[0].TaskRunner = first.ServiceID()
	rows[0].LastHeartbeat = time.Now().Add(-time.Minute)
	n, err = ts.UpdateDaemonTask(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	setCatalogState("failed")
	claim = rows[0]
	claim.TaskStatus = task.TaskStatus_Running
	claim.TaskRunner = second.ServiceID()
	claim.LastHeartbeat = time.Now()
	claim.LastRun, claim.UpdateAt = claim.LastHeartbeat, claim.LastHeartbeat
	claimWaiters := "owned-cdc-claim-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault, ":::", "wait", 0, "", false))
	require.NoError(t, fault.AddFaultPoint(ctx, claimWaiters, ":::", "getwaiters", 0, taskservice.CDCLeaseGuardBeforeCommitFault, false))
	type claimResult struct {
		ok  bool
		err error
	}
	claimDone := make(chan claimResult, 1)
	claimFinished := make(chan struct{})
	go func() {
		defer close(claimFinished)
		ok, err := ts.GetStorage().ClaimCDCRestart(ctx, claim, first.ServiceID(), time.Now().Add(-10*time.Second))
		claimDone <- claimResult{ok, err}
	}()
	t.Cleanup(func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), taskservice.CDCLeaseGuardBeforeCommitFault)
		_, _ = fault.RemoveFaultPoint(context.Background(), claimWaiters)
		select {
		case <-claimFinished:
		case <-time.After(15 * time.Second):
			t.Error("CDC restart claim goroutine did not exit")
		}
	})
	require.Eventually(t, func() bool { waiters, _, ok := fault.TriggerFault(claimWaiters); return ok && waiters == 1 }, 30*time.Second, 100*time.Millisecond)
	rows[0].LastHeartbeat = time.Now()
	takeoverDaemon(rows[0], first.ServiceID(), "successor-claim", task.TaskStatus_RestartRequested)
	waitVisible(task.TaskStatus_RestartRequested, sql.NullString{String: "successor-claim", Valid: true})
	_, err = fault.RemoveFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault)
	require.NoError(t, err)
	var staleClaim claimResult
	select {
	case staleClaim = <-claimDone:
	case <-ctx.Done():
		t.Fatal("stale CDC restart claim did not finish")
	}
	var claimConflict *mysqlDriver.MySQLError
	require.ErrorAs(t, staleClaim.err, &claimConflict)
	require.EqualValues(t, moerr.ErrTxnWWConflict, claimConflict.Number)
	require.False(t, staleClaim.ok)
	require.Equal(t, "failed", readState(), "a stale restart claim must not publish catalog normalization")
	rows, err = ts.QueryDaemonTask(ctx, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
	require.NoError(t, err)
	require.Equal(t, task.TaskStatus_RestartRequested, rows[0].TaskStatus)
	require.Equal(t, "successor-claim", rows[0].TaskRunner)

	// User controls also update task status and CDC catalog state atomically.
	// A concurrent handoff must roll both changes back instead of restoring the
	// runner read before the handoff.
	rows[0].TaskStatus = task.TaskStatus_Running
	rows[0].TaskRunner = second.ServiceID()
	rows[0].LastHeartbeat = time.Now()
	n, err = ts.UpdateDaemonTask(ctx, rows,
		taskservice.WithTaskRunnerCond(taskservice.EQ, "successor-claim"),
		taskservice.WithTaskStatusCond(task.TaskStatus_RestartRequested))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	setCatalogState("running")
	controlWaiters := "owned-cdc-control-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault, ":::", "wait", 0, "", false))
	require.NoError(t, fault.AddFaultPoint(ctx, controlWaiters, ":::", "getwaiters", 0, taskservice.CDCLeaseGuardBeforeCommitFault, false))
	type controlResult struct {
		count int
		err   error
	}
	controlDone := make(chan controlResult, 1)
	controlFinished := make(chan struct{})
	go func() {
		defer close(controlFinished)
		count, err := ts.UpdateCDCTask(ctx, task.TaskStatus_RestartRequested,
			func(c context.Context, _ task.TaskStatus, keys map[taskservice.CDCTaskKey]struct{}, tx taskservice.SqlExecutor) (int, error) {
				keys[owner.Key] = struct{}{}
				result, err := tx.ExecContext(c, "update mo_catalog.mo_cdc_task set state='restarting' where account_id=0 and task_id=? and state='running'", taskID)
				if err != nil {
					return 0, err
				}
				affected, err := result.RowsAffected()
				return int(affected), err
			}, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
		controlDone <- controlResult{count, err}
	}()
	t.Cleanup(func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), taskservice.CDCLeaseGuardBeforeCommitFault)
		_, _ = fault.RemoveFaultPoint(context.Background(), controlWaiters)
		select {
		case <-controlFinished:
		case <-time.After(15 * time.Second):
			t.Error("CDC control update goroutine did not exit")
		}
	})
	require.Eventually(t, func() bool { waiters, _, ok := fault.TriggerFault(controlWaiters); return ok && waiters == 1 }, 30*time.Second, 100*time.Millisecond)
	takeoverDaemon(rows[0], second.ServiceID(), "successor-control", task.TaskStatus_Running)
	waitVisible(task.TaskStatus_Running, sql.NullString{String: "successor-control", Valid: true})
	_, err = fault.RemoveFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault)
	require.NoError(t, err)
	var staleControl controlResult
	select {
	case staleControl = <-controlDone:
	case <-ctx.Done():
		t.Fatal("stale CDC control update did not finish")
	}
	var controlConflict *mysqlDriver.MySQLError
	require.ErrorAs(t, staleControl.err, &controlConflict)
	require.EqualValues(t, moerr.ErrTxnWWConflict, controlConflict.Number)
	require.Equal(t, "running", readState(), "a stale task control must not publish its catalog change")
	rows, err = ts.QueryDaemonTask(ctx, taskservice.WithTaskIDCond(taskservice.EQ, owner.DaemonID))
	require.NoError(t, err)
	require.Equal(t, task.TaskStatus_Running, rows[0].TaskStatus)
	require.Equal(t, "successor-control", rows[0].TaskRunner)

	for _, nullRunner := range []bool{false, true} {
		rows[0].TaskStatus = task.TaskStatus_RestartRequested
		rows[0].TaskRunner = ""
		rows[0].LastHeartbeat = time.Time{}
		n, err = ts.UpdateDaemonTask(ctx, rows)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		if nullRunner {
			res, e := first.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx,
				fmt.Sprintf("update mo_task.sys_daemon_task set task_runner=null where task_id=%d", rows[0].ID), executor.Options{}.WithAccountID(0))
			require.NoError(t, e)
			res.Close()
		}
		// A fixed-snapshot claim can use either CN. Check the exact runner
		// representation and the later catalog write before taking its snapshot.
		waitVisible(task.TaskStatus_RestartRequested, sql.NullString{Valid: !nullRunner})
		setCatalogState("failed")
		claim = rows[0]
		claim.TaskStatus = task.TaskStatus_Running
		claim.TaskRunner = second.ServiceID()
		claim.LastHeartbeat = time.Now()
		claim.LastRun, claim.UpdateAt = claim.LastHeartbeat, claim.LastHeartbeat
		claimed, err = ts.GetStorage().ClaimCDCRestart(ctx, claim, "", staleBefore)
		require.NoError(t, err)
		require.True(t, claimed, "unassigned restart with nullRunner=%t", nullRunner)
		waitCatalog("restarting")
		rows[0] = waitTask(task.TaskStatus_Running, second.ServiceID())
	}

	// A SQL control can replay its own transaction after a confirmed abort.
	// Commit a competing heartbeat after DROP has staged both catalog writes.
	waitVisible(task.TaskStatus_Running, sql.NullString{String: second.ServiceID(), Valid: true})
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, fault.AddFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault, ":::", "wait", 0, "", false))
	defer fault.RemoveFaultPoint(context.Background(), taskservice.CDCLeaseGuardBeforeCommitFault)
	done := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(ctx, "DROP CDC owned_cdc_probe")
		done <- err
	}()
	require.Eventually(t, func() bool {
		n, _, ok := fault.TriggerFault(controlWaiters)
		return ok && n == 1
	}, 20*time.Second, 50*time.Millisecond)
	withOptimisticTakeover(func() { require.NoError(t, ts.HeartbeatDaemonTask(ctx, rows[0])) })
	_, err = fault.RemoveFaultPoint(ctx, taskservice.CDCLeaseGuardBeforeCommitFault)
	require.NoError(t, err)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("DROP did not finish after releasing the commit barrier")
	}
	var remaining int
	require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_cdc_task where account_id=0 and task_id=?", taskID).Scan(&remaining))
	require.Zero(t, remaining)
	waitVisible(task.TaskStatus_CancelRequested, sql.NullString{String: second.ServiceID(), Valid: true})
}
