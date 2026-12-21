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

package issues

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

type remoteUnlockFault struct {
	txnID   []byte
	blocked atomic.Bool
	first   sync.Once
	cancel  context.CancelFunc
	events  chan remoteUnlockEvent
}

type remoteUnlockEvent struct {
	at        time.Time
	completed bool
	err       error
}

func newRemoteUnlockFault(cancel context.CancelFunc) *remoteUnlockFault {
	// The first matching unlock and operation completion must both be able
	// to publish in order even when the test goroutine is not scheduled.
	return &remoteUnlockFault{cancel: cancel, events: make(chan remoteUnlockEvent, 2)}
}

func (f *remoteUnlockFault) intercept() {
	f.first.Do(func() {
		f.events <- remoteUnlockEvent{at: time.Now()}
		if f.cancel != nil {
			f.cancel()
		}
	})
}

func (f *remoteUnlockFault) complete(err error) {
	f.events <- remoteUnlockEvent{at: time.Now(), completed: true, err: err}
}

func (f *remoteUnlockFault) wait(t *testing.T, ctx context.Context, limit time.Duration) remoteUnlockEvent {
	t.Helper()
	var start remoteUnlockEvent
	select {
	case start = <-f.events:
		if start.completed {
			t.Fatalf("operation returned before remote unlock: %v", start.err)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for remote unlock: %v", ctx.Err())
	}

	// Use event times for the assertion. The timer only bounds a missing
	// completion and can itself fire before the observer resumes.
	deadline := start.at.Add(limit)
	var result remoteUnlockEvent
	select {
	case result = <-f.events:
	case <-time.After(time.Until(deadline)):
		select {
		case result = <-f.events:
		default:
			t.Fatalf("operation did not return within %s of remote unlock", limit)
		}
	}
	require.False(t, result.at.Before(start.at), "operation returned before remote unlock")
	require.LessOrEqual(t, result.at.Sub(start.at), limit, "operation waited for an unresponsive lock owner")
	return result
}

func startSchemaEvolutionUnlockTestCluster(t *testing.T, fault *atomic.Pointer[remoteUnlockFault]) embed.Cluster {
	t.Helper()
	require.NoError(t, embed.CloseBaseClusterTests())
	require.NoError(t, embed.CloseSingleCNBaseClusterTests())
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithTestAdmissionContext(t.Context()),
		embed.WithPreStart(func(svc embed.ServiceOperator) {
			if svc.ServiceType() != metadata.ServiceType_CN {
				return
			}
			svc.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.LockService.ServerOptions = []lockservice.ServerOption{
					lockservice.WithServerMessageFilter(func(req *lockpb.Request) bool {
						f := fault.Load()
						if f == nil || !f.blocked.Load() {
							return true
						}
						if (req.Method == lockpb.Method_Unlock && bytes.Equal(f.txnID, req.Unlock.TxnID)) ||
							(req.Method == lockpb.Method_BatchUnlock && bytes.Equal(f.txnID, req.BatchUnlock.TxnID)) {
							f.intercept()
							return false
						}
						return true
					}),
				}
			})
		}))
	require.NoError(t, err)
	t.Cleanup(func() {
		fault.Store(nil)
		require.NoError(t, cluster.Close())
	})
	return cluster
}

func TestCDCRegistrationRemoteUnlockCancellation(t *testing.T) {
	var fault atomic.Pointer[remoteUnlockFault]
	cluster := startSchemaEvolutionUnlockTestCluster(t, &fault)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	cn0, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cn1, err := cluster.GetCNService(1)
	require.NoError(t, err)
	cn0SQL := cn0.RawService().(cnservice.Service).GetSQLExecutor()
	options := executor.Options{}.WithAccountID(catalog.System_Account).
		WithTxnMode(txn.TxnMode_Pessimistic).WithTxnIsolation(txn.TxnIsolation_RC)
	probeLock := func(ctx context.Context, exec executor.SQLExecutor) error {
		return exec.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
			res, err := tx.Exec(catalog.SchemaEvolutionAdmissionSQL+" for update", executor.StatementOption{})
			if err == nil {
				defer res.Close()
				if len(res.Batches) == 0 || res.Batches[0].RowCount() == 0 {
					return errors.New("missing admission row")
				}
			}
			return err
		}, options)
	}
	require.NoError(t, probeLock(ctx, cn0SQL))
	ls0 := lockservice.GetLockServiceByServiceID(cn0.ServiceID())
	ls1 := lockservice.GetLockServiceByServiceID(cn1.ServiceID())
	bind, err := ls0.GetLockTableBind(0, catalog.MO_TABLES_ID)
	require.NoError(t, err)
	owner, origin := cn0, cn1
	if bind.ServiceID == ls1.GetServiceID() {
		owner, origin = cn1, cn0
	} else {
		require.Equal(t, ls0.GetServiceID(), bind.ServiceID)
	}
	ownerSQL := owner.RawService().(cnservice.Service).GetSQLExecutor()
	originService := origin.RawService().(cnservice.Service)
	readyCtx, stopReady := context.WithTimeout(ctx, 30*time.Second)
	defer stopReady()
	require.NoError(t, testutil.WaitTaskServiceReady(readyCtx, originService, 20*time.Millisecond))
	ts, ok := originService.GetTaskService()
	require.True(t, ok)

	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", owner.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	for _, name := range []string{"recover", "shutdown"} {
		t.Run(name, func(t *testing.T) {
			taskID := uuid.NewString()
			registerCtx, stopRegister := context.WithCancel(ctx)
			defer stopRegister()
			defer fault.Store(nil)
			f := newRemoteUnlockFault(stopRegister)
			var registrationDeadline time.Time
			go func() {
				_, err := ts.AddCDCTask(registerCtx, task.TaskMetadata{ID: taskID},
					&task.Details{Account: "sys", Details: &task.Details_CreateCdc{
						CreateCdc: &task.CreateCdcDetails{TaskId: taskID, TaskName: taskID},
					}},
					func(registration context.Context, tx executor.TxnExecutor) (int, error) {
						registrationDeadline, _ = registration.Deadline()
						result, err := tx.Exec(fmt.Sprintf("insert into mo_catalog.mo_cdc_task (account_id,task_id,task_name,source_uri,sink_uri,tables,state) values (0,'%s','%s','source','sink','db.table','paused')", taskID, taskID), executor.StatementOption{})
						if err != nil {
							return 0, err
						}
						defer result.Close()
						f.txnID = slices.Clone(tx.Txn().Txn().ID)
						f.blocked.Store(true)
						fault.Store(f)
						// A mismatched count forces rollback after the daemon insert.
						return int(result.AffectedRows) - 1, nil
					})
				f.complete(err)
			}()
			result := f.wait(t, ctx, 2*time.Second)
			// A late unlock can leave less than two seconds before the
			// registration times out on its own. Check completion at source.
			require.True(t, result.at.Before(registrationDeadline), "CDC registration reached its own deadline before returning")
			require.ErrorIs(t, registerCtx.Err(), context.Canceled)
			require.ErrorContains(t, result.err, "add cdc task status failed")
			var covered, registered int
			require.NoError(t, db.QueryRowContext(ctx, "select "+
				"(select count(*) from mo_catalog.mo_cdc_task where task_id = ?), "+
				"(select count(*) from mo_task.sys_daemon_task where task_metadata_id = ?)",
				taskID, taskID).Scan(&covered, &registered))
			require.Zero(t, covered)
			require.Zero(t, registered)
			if name == "shutdown" {
				closed := make(chan error, 1)
				go func() { closed <- origin.Close() }()
				select {
				case err := <-closed:
					require.NoError(t, err)
				case <-time.After(12 * time.Second):
					t.Fatal("CN shutdown waited for the unresponsive lock owner")
				}
				return
			}

			lockCtx, stopLock := context.WithTimeout(ctx, 15*time.Second)
			defer stopLock()
			acquired := make(chan error, 1)
			go func() { acquired <- probeLock(lockCtx, ownerSQL) }()
			require.Eventually(t, func() bool {
				return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
			}, 3*time.Second, 10*time.Millisecond)
			f.blocked.Store(false)
			select {
			case err := <-acquired:
				require.NoError(t, err)
			case <-lockCtx.Done():
				t.Fatal("exclusive admission did not recover after remote unlock resumed")
			}
		})
	}
}

func TestPublicationReturnsDuringRemoteUnlock(t *testing.T) {
	var fault atomic.Pointer[remoteUnlockFault]
	cluster := startSchemaEvolutionUnlockTestCluster(t, &fault)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	cn0, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cn1, err := cluster.GetCNService(1)
	require.NoError(t, err)
	connect := func(cn embed.ServiceOperator) *sql.DB {
		db, err := sql.Open("mysql", fmt.Sprintf("sys#root#moadmin:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	origin := cn1
	writer := connect(cn0)
	admissionSQL := catalog.SchemaEvolutionAdmissionSQL + " for update"
	var tableID uint64
	require.NoError(t, writer.QueryRowContext(ctx, admissionSQL).Scan(&tableID))
	ls0 := lockservice.GetLockServiceByServiceID(cn0.ServiceID())
	ls1 := lockservice.GetLockServiceByServiceID(cn1.ServiceID())
	bind, err := ls0.GetLockTableBind(0, catalog.MO_TABLES_ID)
	require.NoError(t, err)
	ownerLocks := ls0
	if bind.ServiceID == ls1.GetServiceID() {
		origin = cn0
		ownerLocks = ls1
		writer = connect(cn1)
	} else {
		require.Equal(t, ls0.GetServiceID(), bind.ServiceID)
	}
	publisher := connect(origin)

	execSQLRequire(t, ctx, writer, "create account pub_unlock_reader admin_name 'admin' identified by '111'")
	execSQLRequire(t, ctx, writer, "create database pub_unlock_db")
	execSQLRequire(t, ctx, writer, "create table pub_unlock_db.src (id int primary key)")
	execSQLRequire(t, ctx, writer, "create table pub_unlock_db.other (id int primary key)")
	const create = "create publication pub_unlock database pub_unlock_db account pub_unlock_reader"
	for _, step := range []struct {
		name, statement, tables string
		duplicate, shutdown     bool
	}{
		{name: "create", statement: create, tables: "*"},
		{name: "rollback", statement: create, tables: "*", duplicate: true},
		{name: "alter", statement: "alter publication pub_unlock table src", tables: "src"},
		{name: "restore", statement: "restore database pub_unlock_db {snapshot='pub_unlock_snap'}", tables: "src"},
		{name: "shutdown", statement: "alter publication pub_unlock table other", tables: "other", shutdown: true},
	} {
		if !t.Run(step.name, func(t *testing.T) {
			if step.name == "restore" {
				execSQLRequire(t, ctx, writer, "create snapshot pub_unlock_snap for database pub_unlock_db")
				execSQLRequire(t, ctx, writer, "drop publication pub_unlock")
			}

			holder, err := writer.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer holder.Rollback()
			var lockedID uint64
			require.NoError(t, holder.QueryRowContext(ctx, admissionSQL).Scan(&lockedID))
			require.Equal(t, tableID, lockedID)

			f := newRemoteUnlockFault(nil)
			go func() {
				_, err := publisher.ExecContext(ctx, step.statement)
				f.complete(err)
			}()

			defer fault.Store(nil)
			require.Eventually(t, func() bool {
				var txnID []byte
				ownerLocks.IterLocks(func(id uint64, keys [][]byte, lock lockservice.Lock) bool {
					if id == catalog.MO_TABLES_ID && slices.ContainsFunc(keys, func(key []byte) bool {
						return bytes.Contains(key, []byte(catalog.MO_PUBS))
					}) {
						lock.IterWaiters(func(waiter lockpb.WaitTxn) bool {
							txnID = slices.Clone(waiter.TxnID)
							return false
						})
					}
					return len(txnID) == 0
				})
				if len(txnID) == 0 {
					return false
				}
				f.txnID = txnID
				return true
			}, 12*time.Second, 10*time.Millisecond, "statement must request the remote admission row")
			f.blocked.Store(true)
			fault.Store(f)
			require.NoError(t, holder.Commit())
			err = f.wait(t, ctx, 4*time.Second).err
			if step.duplicate {
				require.ErrorContains(t, err, "Duplicate entry")
			} else {
				require.NoError(t, err)
			}

			var tables string
			require.NoError(t, writer.QueryRowContext(ctx, "select table_list from mo_catalog.mo_pubs where account_id=0 and pub_name='pub_unlock'").Scan(&tables))
			require.Equal(t, step.tables, tables)
			if step.shutdown {
				closed := make(chan error, 1)
				go func() { closed <- origin.Close() }()
				select {
				case err := <-closed:
					require.NoError(t, err)
				case <-time.After(12 * time.Second):
					t.Fatal("CN shutdown waited for the unresponsive lock owner")
				}
				return
			}

			lockCtx, stop := context.WithTimeout(ctx, 15*time.Second)
			defer stop()
			acquired := make(chan error, 1)
			go func() {
				var lockedID uint64
				acquired <- writer.QueryRowContext(lockCtx, admissionSQL).Scan(&lockedID)
			}()
			require.Eventually(t, func() bool {
				return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
			}, 3*time.Second, 10*time.Millisecond, "exclusive admission must wait for acknowledged cleanup")
			f.blocked.Store(false)
			select {
			case err := <-acquired:
				require.NoError(t, err)
			case <-lockCtx.Done():
				t.Fatal("exclusive admission did not recover after remote unlock resumed")
			}
		}) {
			break
		}
	}
}

func TestPublicationWaitsForSchemaEvolutionAdmission(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		connect := func(cn embed.ServiceOperator) *sql.DB {
			db, err := sql.Open("mysql", fmt.Sprintf("sys#root#moadmin:111@tcp(127.0.0.1:%d)/",
				cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			return db
		}
		writer, publisher := connect(cn0), connect(cn1)
		execSQLRequire(t, ctx, writer, "create account evo_admit_sub admin_name 'admin' identified by '111'")
		execSQLRequire(t, ctx, writer, "create database evo_admit_db")
		execSQLRequire(t, ctx, writer, "create table evo_admit_db.src (id int primary key)")
		execSQLRequire(t, ctx, writer, "create database evo_admit_writer")
		execSQLRequire(t, ctx, writer, "create table evo_admit_writer.marker (id int primary key)")
		t.Cleanup(func() {
			clean, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			execSQLMaybe(t, clean, writer, "drop publication if exists evo_admit_pub")
			execSQLMaybe(t, clean, writer, "drop snapshot if exists evo_admit_snap")
			execSQLMaybe(t, clean, writer, "drop database if exists evo_admit_db")
			execSQLMaybe(t, clean, writer, "drop database if exists evo_admit_writer")
			execSQLMaybe(t, clean, writer, "drop account if exists evo_admit_sub")
		})

		for _, step := range []struct {
			name, statement, tables string
		}{
			{"create", "create publication evo_admit_pub database evo_admit_db account evo_admit_sub", "*"},
			{"alter", "alter publication evo_admit_pub table src", "src"},
			{"restore", "restore database evo_admit_db {snapshot='evo_admit_snap'}", "src"},
		} {
			if !t.Run(step.name, func(t *testing.T) {
				if step.name == "restore" {
					execSQLRequire(t, ctx, writer, "create snapshot evo_admit_snap for database evo_admit_db")
					execSQLRequire(t, ctx, writer, "drop publication evo_admit_pub")
				}
				holder, err := writer.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer holder.Rollback()
				var relID uint64
				require.NoError(t, holder.QueryRowContext(ctx, catalog.SchemaEvolutionAdmissionSQL+" for update").Scan(&relID))

				queryCtx, stop := context.WithTimeout(ctx, 30*time.Second)
				defer stop()
				done := make(chan error, 1)
				go func() {
					_, err := publisher.ExecContext(queryCtx, step.statement)
					done <- err
				}()
				require.Eventually(t, func() bool {
					return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
				}, 15*time.Second, 10*time.Millisecond)
				// A write makes the holder publish a commit timestamp when it releases the lock.
				_, err = holder.ExecContext(ctx, "insert into evo_admit_writer.marker values (1)")
				require.NoError(t, err)
				require.NoError(t, holder.Commit())
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-queryCtx.Done():
					t.Fatal("publication did not finish after the exclusive admission lock released")
				}

				var tables string
				require.NoError(t, publisher.QueryRowContext(ctx,
					"select table_list from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'evo_admit_pub'").Scan(&tables))
				require.Equal(t, step.tables, tables)
				execSQLRequire(t, ctx, writer, "delete from evo_admit_writer.marker")
			}) {
				break
			}
		}

		t.Run("alter comment retries after publication is dropped during source lock wait", func(t *testing.T) {
			holder, err := writer.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer holder.Rollback()
			var datID uint64
			require.NoError(t, holder.QueryRowContext(ctx,
				"select dat_id from mo_catalog.mo_database where account_id = 0 and datname = 'evo_admit_db' for update").Scan(&datID))

			queryCtx, stop := context.WithTimeout(ctx, 30*time.Second)
			defer stop()
			done := make(chan error, 1)
			go func() {
				_, err := publisher.ExecContext(queryCtx, "alter publication evo_admit_pub comment 'after drop'")
				done <- err
			}()
			require.Eventually(t, func() bool {
				return catalogRowHasWaiter(cluster, catalog.MO_DATABASE_ID, "evo_admit_db")
			}, 15*time.Second, 10*time.Millisecond)

			// ALTER already read the pre-wait publication via getPubInfo and is now
			// blocked in lockPublicationDatabase. DROP PUBLICATION does not touch
			// mo_database('evo_admit_db'), so it commits and removes mo_pubs/mo_subs
			// before ALTER acquires the admission lock and rechecks the publication.
			// With scope metadata persisted, a missing row requires a transaction retry.
			execSQLRequire(t, ctx, writer, "drop publication evo_admit_pub")
			require.NoError(t, holder.Commit())

			select {
			case err := <-done:
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, moerr.ErrTxnNeedRetry, mysqlErr.Number)
			case <-queryCtx.Done():
				t.Fatal("comment-only ALTER did not finish after source database lock released")
			}

			var pubs, subs int
			require.NoError(t, publisher.QueryRowContext(ctx, "select "+
				"(select count(*) from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'evo_admit_pub'), "+
				"(select count(*) from mo_catalog.mo_subs where pub_name = 'evo_admit_pub')").Scan(&pubs, &subs))
			require.Zero(t, pubs)
			require.Zero(t, subs, "comment-only ALTER must not recreate mo_subs grant after DROP")

			_, err = publisher.ExecContext(ctx, "alter publication evo_admit_pub comment 'after drop'")
			require.ErrorContains(t, err, "publication 'evo_admit_pub' does not exist")
		})
	})
}

func TestCDCWaitsForSchemaEvolutionAdmissionOnOptimisticCN(t *testing.T) {
	require.NoError(t, embed.CloseBaseClusterTests())
	require.NoError(t, embed.CloseSingleCNBaseClusterTests())
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithTestAdmissionContext(t.Context()), embed.WithPreStart(func(svc embed.ServiceOperator) {
		if svc.ServiceType() == metadata.ServiceType_CN {
			svc.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.Txn.Mode = txn.TxnMode_Optimistic.String()
				cfg.CN.Txn.Isolation = txn.TxnIsolation_SI.String()
			})
		}
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	service := cn.RawService().(cnservice.Service)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	require.Eventually(t, func() bool {
		_, ok := service.GetTaskService()
		return ok
	}, 30*time.Second, 20*time.Millisecond)

	port := cn.GetServiceConfig().CN.Frontend.Port
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer db.Close()
	execSQLRequire(t, ctx, db, "create database cdc_admission_src")
	execSQLRequire(t, ctx, db, "create table cdc_admission_src.t (id int primary key)")
	execSQLRequire(t, ctx, db, "create database cdc_admission_dst")
	execSQLRequire(t, ctx, db, "create pitr cdc_admission_pitr for database cdc_admission_src range 3 'h' internal")
	uri := fmt.Sprintf("mysql://sys#dump:111@127.0.0.1:%d", port)
	readTasks := func(t *testing.T) (covered, registered int) {
		t.Helper()
		require.NoError(t, db.QueryRowContext(ctx, "select "+
			"(select count(*) from mo_catalog.mo_cdc_task), "+
			"(select count(*) from mo_task.sys_daemon_task where task_type = 'CreateCdc')").
			Scan(&covered, &registered))
		return
	}

	t.Run("account scope rejects database retention", func(t *testing.T) {
		sourceDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/cdc_admission_src", port))
		require.NoError(t, err)
		defer sourceDB.Close()
		statement := fmt.Sprintf("create cdc cdc_admission_account '%s' 'matrixone' '%s' '*.*' {'Level'='account','NoFull'='true'} internal", uri, uri)
		_, err = sourceDB.ExecContext(ctx, statement)
		require.ErrorContains(t, err, "PITR config of *.* insufficient (<2h)")
		covered, registered := readTasks(t)
		require.Zero(t, covered)
		require.Zero(t, registered)
	})

	holdAdmission := func(t *testing.T) func() {
		t.Helper()
		release := make(chan struct{})
		lockCtx, stopLock := context.WithCancel(ctx)
		locked := make(chan struct{})
		holderDone := make(chan struct{})
		var holderErr error
		go func() {
			defer close(holderDone)
			holderErr = service.GetSQLExecutor().ExecTxn(lockCtx, func(tx executor.TxnExecutor) error {
				result, err := tx.Exec(catalog.SchemaEvolutionAdmissionSQL+" for update", executor.StatementOption{})
				if err != nil {
					return err
				}
				defer result.Close()
				close(locked)
				select {
				case <-release:
					return nil
				case <-lockCtx.Done():
					return lockCtx.Err()
				}
			}, executor.Options{}.WithAccountID(catalog.System_Account).
				WithTxnMode(txn.TxnMode_Pessimistic).WithTxnIsolation(txn.TxnIsolation_RC))
		}()
		t.Cleanup(func() {
			stopLock()
			<-holderDone
		})
		select {
		case <-locked:
		case <-holderDone:
			t.Fatalf("exclusive admission transaction ended before acquiring the lock: %v", holderErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return func() {
			close(release)
			<-holderDone
			require.NoError(t, holderErr)
		}
	}

	for i, endpoint := range []struct{ name, suffix string }{
		{"frontend", ""}, {"engine", " internal"},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			release := holdAdmission(t)

			taskName := "cdc_admission_" + endpoint.name
			statement := fmt.Sprintf("create cdc %s '%s' 'matrixone' '%s' 'cdc_admission_src:cdc_admission_dst' {'Level'='database'}%s", taskName, uri, uri, endpoint.suffix)
			createCtx, stopCreate := context.WithTimeout(ctx, 25*time.Second)
			defer stopCreate()
			createDone := make(chan error, 1)
			go func() {
				_, err := db.ExecContext(createCtx, statement)
				createDone <- err
			}()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
		waiting:
			for {
				select {
				case err := <-createDone:
					t.Fatalf("CREATE CDC finished while the exclusive admission lock was held: %v", err)
				case <-ticker.C:
					if catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS) {
						break waiting
					}
				case <-createCtx.Done():
					t.Fatal("CREATE CDC did not wait on the admission key")
				}
			}
			covered, registered := readTasks(t)
			require.Equal(t, i, covered)
			require.Equal(t, i, registered)
			release()
			require.NoError(t, <-createDone)

			var matches int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_cdc_task c "+
				"join mo_task.sys_daemon_task d on d.task_metadata_id = c.task_id and d.account_id = c.account_id "+
				"where c.account_id = 0 and c.task_name = ?", taskName).Scan(&matches))
			require.Equal(t, 1, matches)
			covered, registered = readTasks(t)
			require.Equal(t, i+1, covered)
			require.Equal(t, i+1, registered)
		})
	}

	t.Run("contended registration does not stall task storage", func(t *testing.T) {
		ts, ok := service.GetTaskService()
		require.True(t, ok)
		execSQLRequire(t, ctx, db, "create table cdc_admission_src.wait_marker (id int primary key)")
		const heartbeatID = "admission-heartbeat"
		_, err := ts.GetStorage().AddDaemonTask(ctx, task.DaemonTask{
			Metadata: task.TaskMetadata{ID: heartbeatID, Executor: task.TaskCode_TestOnly},
			TaskType: task.TaskType_CreateCdc, TaskStatus: task.TaskStatus_Paused,
			Details: &task.Details{Account: "sys", Details: &task.Details_CreateCdc{
				CreateCdc: &task.CreateCdcDetails{TaskId: heartbeatID, TaskName: heartbeatID},
			}},
			CreateAt: time.Now(), UpdateAt: time.Now(),
		})
		require.NoError(t, err)
		claim, err := service.GetSQLExecutor().Exec(ctx,
			"update mo_task.sys_daemon_task set task_runner = 'admission-test', last_run = '2026-01-01 00:00:00' where task_metadata_id = 'admission-heartbeat'",
			executor.Options{}.WithAccountID(catalog.System_Account))
		require.NoError(t, err)
		defer claim.Close()
		require.EqualValues(t, 1, claim.AffectedRows)
		heartbeatCond := taskservice.WithTaskRunnerCond(taskservice.EQ, "admission-test")

		register := func(ctx context.Context, name string, marker int) error {
			_, err := ts.AddCDCTask(ctx, task.TaskMetadata{ID: name},
				&task.Details{Account: "sys", Details: &task.Details_CreateCdc{
					CreateCdc: &task.CreateCdcDetails{TaskId: name, TaskName: name},
				}},
				func(_ context.Context, tx executor.TxnExecutor) (int, error) {
					res, err := tx.Exec(fmt.Sprintf("insert into cdc_admission_src.wait_marker values (%d)", marker), executor.StatementOption{})
					if err != nil {
						return 0, err
					}
					defer res.Close()
					return int(res.AffectedRows), nil
				})
			return err
		}

		release := holdAdmission(t)
		const firstTask, secondTask = "admission-timeout", "admission-canceled"
		firstCtx, stopFirst := context.WithCancel(ctx)
		defer stopFirst()
		first := make(chan error, 1)
		go func() { first <- register(firstCtx, firstTask, 1) }()
		require.Eventually(t, func() bool {
			return catalogRowWaiterCount(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS) == 1
		}, 4*time.Second, 10*time.Millisecond)

		secondCtx, stopSecond := context.WithCancel(ctx)
		defer stopSecond()
		second := make(chan error, 1)
		go func() { second <- register(secondCtx, secondTask, 2) }()
		require.Eventually(t, func() bool {
			return catalogRowWaiterCount(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS) == 2
		}, 4*time.Second, 10*time.Millisecond)

		stopSecond()
		probeCtx, stopProbe := context.WithTimeout(ctx, 4*time.Second)
		defer stopProbe()
		select {
		case err := <-second:
			require.Error(t, err)
		case <-probeCtx.Done():
			t.Fatal("canceled registration remained blocked behind the other registration")
		}

		// Check the stored heartbeat while the first registration still waits.
		tasks, err := ts.QueryDaemonTask(probeCtx, heartbeatCond)
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		require.True(t, tasks[0].LastHeartbeat.IsZero())
		require.NoError(t, ts.HeartbeatDaemonTask(probeCtx, tasks[0]))
		tasks, err = ts.QueryDaemonTask(probeCtx, heartbeatCond)
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		require.False(t, tasks[0].LastHeartbeat.IsZero())
		require.Equal(t, 1, catalogRowWaiterCount(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS))

		select {
		case err := <-first:
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout) || moerr.IsMoErrCode(err, moerr.ErrRemoteLockWaitTimeout) ||
				errors.Is(err, context.DeadlineExceeded), "unexpected timeout error: %v", err)
		case <-time.After(18 * time.Second):
			t.Fatal("registration exceeded its own deadline")
		}
		require.Zero(t, catalogRowWaiterCount(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS))

		var markers, registered int
		readRows := func() {
			t.Helper()
			require.NoError(t, db.QueryRowContext(ctx, "select "+
				"(select count(*) from cdc_admission_src.wait_marker), "+
				"(select count(*) from mo_task.sys_daemon_task where task_metadata_id in (?, ?))",
				firstTask, secondTask).Scan(&markers, &registered))
		}
		readRows()
		require.Zero(t, markers)
		require.Zero(t, registered)
		release()
		require.NoError(t, register(ctx, firstTask, 1))
		readRows()
		require.Equal(t, 1, markers)
		require.Equal(t, 1, registered)
	})

	t.Run("rollback after daemon write", func(t *testing.T) {
		taskService, ok := service.GetTaskService()
		require.True(t, ok)
		execSQLRequire(t, ctx, db, "create table cdc_admission_src.rollback_marker (id int primary key)")
		const taskID = "cdc-admission-rollback"
		_, err := taskService.AddCDCTask(ctx, task.TaskMetadata{ID: taskID},
			&task.Details{AccountID: catalog.System_Account, Account: "sys", Details: &task.Details_CreateCdc{
				CreateCdc: &task.CreateCdcDetails{TaskId: taskID, TaskName: taskID},
			}},
			func(_ context.Context, tx executor.TxnExecutor) (int, error) {
				result, err := tx.Exec("insert into cdc_admission_src.rollback_marker values (1)", executor.StatementOption{})
				if err != nil {
					return 0, err
				}
				defer result.Close()
				if result.AffectedRows != 1 {
					return int(result.AffectedRows), fmt.Errorf("expected one coverage write, got %d", result.AffectedRows)
				}
				// Reject the registration after both writes by reporting a mismatch.
				return 0, nil
			})
		require.ErrorContains(t, err, "add cdc task status failed")
		var marker, daemon int
		require.NoError(t, db.QueryRowContext(ctx, "select "+
			"(select count(*) from cdc_admission_src.rollback_marker), "+
			"(select count(*) from mo_task.sys_daemon_task where task_metadata_id = ?)", taskID).Scan(&marker, &daemon))
		require.Zero(t, marker)
		require.Zero(t, daemon)
	})

	for _, tc := range []struct {
		name, taskName, sql string
	}{
		{
			name:     "pitr reduced during wait frontend",
			taskName: "cdc_admission_pitr_shrunk_frontend",
			sql: fmt.Sprintf("create cdc cdc_admission_pitr_shrunk_frontend '%s' 'matrixone' '%s' 'cdc_admission_src.t:cdc_admission_dst.t_pitr_fe' {'Level'='table','NoFull'='true'}",
				uri, uri),
		},
		{
			name:     "pitr reduced during wait internal",
			taskName: "cdc_admission_pitr_shrunk_internal",
			sql: fmt.Sprintf("create cdc cdc_admission_pitr_shrunk_internal '%s' 'matrixone' '%s' 'cdc_admission_src.t:cdc_admission_dst.t_pitr_int' {'Level'='table','NoFull'='true'} internal",
				uri, uri),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execSQLRequire(t, ctx, db, "drop pitr if exists cdc_admission_pitr")
			execSQLRequire(t, ctx, db, "create pitr cdc_admission_pitr for database cdc_admission_src range 3 'h' internal")
			beforeCovered, beforeRegistered := readTasks(t)
			release := holdAdmission(t)
			released := false
			defer func() {
				if !released {
					release()
				}
			}()

			done := make(chan error, 1)
			go func() {
				_, err := db.ExecContext(ctx, tc.sql)
				done <- err
			}()
			require.Eventually(t, func() bool {
				return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
			}, 15*time.Second, 10*time.Millisecond)

			execSQLRequire(t, ctx, db, "alter pitr cdc_admission_pitr range 1 'h'")
			released = true
			release()

			select {
			case err := <-done:
				require.ErrorContains(t, err, "PITR config")
			case <-time.After(15 * time.Second):
				t.Fatal("CREATE CDC did not finish after exclusive admission lock released")
			}

			afterCovered, afterRegistered := readTasks(t)
			require.Equal(t, beforeCovered, afterCovered)
			require.Equal(t, beforeRegistered, afterRegistered)
		})
	}

	t.Run("table recreated with stale pitr during wait", func(t *testing.T) {
		execSQLRequire(t, ctx, db, "drop pitr if exists cdc_admission_pitr")
		execSQLRequire(t, ctx, db, "drop pitr if exists cdc_admission_tbl_pitr")
		execSQLRequire(t, ctx, db, "drop table if exists cdc_admission_src.t_recreate")
		execSQLRequire(t, ctx, db, "create table cdc_admission_src.t_recreate (id int primary key)")
		execSQLRequire(t, ctx, db, "create pitr cdc_admission_tbl_pitr for table cdc_admission_src t_recreate range 3 'h' internal")
		t.Cleanup(func() {
			clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			execSQLMaybe(t, clean, db, "drop pitr if exists cdc_admission_tbl_pitr")
			execSQLMaybe(t, clean, db, "drop table if exists cdc_admission_src.t_recreate")
		})

		beforeCovered, beforeRegistered := readTasks(t)
		release := holdAdmission(t)
		released := false
		defer func() {
			if !released {
				release()
			}
		}()

		done := make(chan error, 1)
		go func() {
			_, err := db.ExecContext(ctx, fmt.Sprintf(
				"create cdc cdc_admission_stale_tbl '%s' 'matrixone' '%s' 'cdc_admission_src.t_recreate:cdc_admission_dst.t_recreate' {'Level'='table','NoFull'='true'}",
				uri, uri))
			done <- err
		}()
		require.Eventually(t, func() bool {
			return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
		}, 15*time.Second, 10*time.Millisecond)

		// Dropping and recreating the table marks the old table-level PITR row
		// inactive (pitr_status = 0) while leaving its database/table names intact.
		execSQLRequire(t, ctx, db, "drop table cdc_admission_src.t_recreate")
		execSQLRequire(t, ctx, db, "create table cdc_admission_src.t_recreate (id int primary key)")
		var staleRows int
		require.NoError(t, db.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_pitr where pitr_name = 'cdc_admission_tbl_pitr' and pitr_status = 0").Scan(&staleRows))
		require.Equal(t, 1, staleRows)

		released = true
		release()

		select {
		case err := <-done:
			require.ErrorContains(t, err, "PITR config")
		case <-time.After(15 * time.Second):
			t.Fatal("CREATE CDC did not finish after exclusive admission lock released")
		}

		afterCovered, afterRegistered := readTasks(t)
		require.Equal(t, beforeCovered, afterCovered)
		require.Equal(t, beforeRegistered, afterRegistered)
	})
}

func TestCDCAccountAdmissionWithClusterPITR(t *testing.T) {
	var fault atomic.Pointer[remoteUnlockFault]
	cluster := startSchemaEvolutionUnlockTestCluster(t, &fault)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	service := cn.RawService().(cnservice.Service)
	require.Eventually(t, func() bool {
		_, ok := service.GetTaskService()
		return ok
	}, 30*time.Second, 20*time.Millisecond)

	port := cn.GetServiceConfig().CN.Frontend.Port
	admin, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer admin.Close()
	execSQLRequire(t, ctx, admin, "create account cdc_cluster_tenant admin_name 'admin' identified by '111'")
	execSQLRequire(t, ctx, admin, "create pitr cdc_cluster_pitr for cluster range 3 'h'")

	tenant, err := sql.Open("mysql", fmt.Sprintf("cdc_cluster_tenant#admin:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer tenant.Close()
	execSQLRequire(t, ctx, tenant, "create database cdc_cluster_src")
	execSQLRequire(t, ctx, tenant, "create table cdc_cluster_src.t (id int primary key)")

	var accountID uint32
	require.NoError(t, admin.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name = 'cdc_cluster_tenant'").Scan(&accountID))
	require.NotZero(t, accountID)
	readTaskCounts := func(t *testing.T) (coverage, daemon int) {
		t.Helper()
		require.NoError(t, admin.QueryRowContext(ctx, "select "+
			"(select count(*) from mo_catalog.mo_cdc_task where account_id = ?), "+
			"(select count(*) from mo_task.sys_daemon_task where task_type = 'CreateCdc' and account_id = ?)",
			accountID, accountID).Scan(&coverage, &daemon))
		return
	}

	uri := fmt.Sprintf("mysql://cdc_cluster_tenant#admin:111@127.0.0.1:%d", port)
	for _, endpoint := range []struct{ name, suffix, insufficient string }{
		{"frontend", "", "minimum required length: 4 hours"},
		{"internal", " internal", "PITR config of *.* insufficient (<4h)"},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			statement := func(name, frequency string) string {
				return fmt.Sprintf("create cdc cdc_cluster_%s_%s '%s' 'matrixone' '%s' '*.*' {'Level'='account','NoFull'='true','Frequency'='%s'}%s",
					endpoint.name, name, uri, uri, frequency, endpoint.suffix)
			}
			beforeCoverage, beforeDaemon := readTaskCounts(t)
			execSQLRequire(t, ctx, tenant, statement("covered", "1h"))
			coverage, daemon := readTaskCounts(t)
			require.Equal(t, beforeCoverage+1, coverage)
			require.Equal(t, beforeDaemon+1, daemon)

			_, err := tenant.ExecContext(ctx, statement("insufficient", "3h"))
			require.ErrorContains(t, err, endpoint.insufficient)
			afterCoverage, afterDaemon := readTaskCounts(t)
			require.Equal(t, coverage, afterCoverage)
			require.Equal(t, daemon, afterDaemon)
		})
	}
}

func TestCDCAdmissionUsesCurrentTablePITR(t *testing.T) {
	var fault atomic.Pointer[remoteUnlockFault]
	cluster := startSchemaEvolutionUnlockTestCluster(t, &fault)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	service := cn.RawService().(cnservice.Service)
	require.Eventually(t, func() bool {
		_, ok := service.GetTaskService()
		return ok
	}, 30*time.Second, 20*time.Millisecond)

	port := cn.GetServiceConfig().CN.Frontend.Port
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	defer db.Close()
	execSQLRequire(t, ctx, db, "create database cdc_current_pitr")
	execSQLRequire(t, ctx, db, "create table cdc_current_pitr.src (id int primary key)")
	execSQLRequire(t, ctx, db, "create pitr cdc_old_table_pitr for table cdc_current_pitr src range 1 'h' internal")
	execSQLRequire(t, ctx, db, "drop table cdc_current_pitr.src")
	execSQLRequire(t, ctx, db, "create table cdc_current_pitr.src (id int primary key)")
	execSQLRequire(t, ctx, db, "create pitr cdc_current_table_pitr for table cdc_current_pitr src range 3 'h' internal")

	var oldRows, currentRows int
	require.NoError(t, db.QueryRowContext(ctx, "select "+
		"(select count(*) from mo_catalog.mo_pitr where pitr_name = 'cdc_old_table_pitr' and pitr_status = 0 and pitr_length = 1), "+
		"(select count(*) from mo_catalog.mo_pitr where pitr_name = 'cdc_current_table_pitr' and pitr_status = 1 and pitr_length = 3)").
		Scan(&oldRows, &currentRows))
	require.Equal(t, 1, oldRows)
	require.Equal(t, 1, currentRows)

	readTaskCounts := func(t *testing.T) (coverage, daemon int) {
		t.Helper()
		require.NoError(t, db.QueryRowContext(ctx, "select "+
			"(select count(*) from mo_catalog.mo_cdc_task where task_name like 'cdc_current_%'), "+
			"(select count(*) from mo_task.sys_daemon_task where task_type = 'CreateCdc')").
			Scan(&coverage, &daemon))
		return
	}
	uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
	for _, endpoint := range []struct{ name, suffix, insufficient string }{
		{"frontend", "", "minimum required length: 4 hours"},
		{"internal", " internal", "PITR config of cdc_current_pitr.src insufficient (<4h)"},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			statement := func(taskName, frequency string) string {
				return fmt.Sprintf("create cdc %s '%s' 'matrixone' '%s' 'cdc_current_pitr.src:cdc_current_pitr.dst' {'Level'='table','NoFull'='true','Frequency'='%s'}%s",
					taskName, uri, uri, frequency, endpoint.suffix)
			}
			beforeCoverage, beforeDaemon := readTaskCounts(t)
			covered := "cdc_current_covered_" + endpoint.name
			execSQLRequire(t, ctx, db, statement(covered, "1h"))
			coverage, daemon := readTaskCounts(t)
			require.Equal(t, beforeCoverage+1, coverage)
			require.Equal(t, beforeDaemon+1, daemon)

			insufficient := "cdc_current_insufficient_" + endpoint.name
			_, err := db.ExecContext(ctx, statement(insufficient, "3h"))
			require.ErrorContains(t, err, endpoint.insufficient)
			afterCoverage, afterDaemon := readTaskCounts(t)
			require.Equal(t, coverage, afterCoverage)
			require.Equal(t, daemon, afterDaemon)
		})
	}
}

func TestCDCCrossCNAdmissionObservesRemotePITRReduction(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)

		connect := func(cn embed.ServiceOperator) *sql.DB {
			db, err := sql.Open("mysql", fmt.Sprintf("sys#root#moadmin:111@tcp(127.0.0.1:%d)/",
				cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			return db
		}

		cn0DB, cn1DB := connect(cn0), connect(cn1)
		uri := fmt.Sprintf("mysql://root:111@127.0.0.1:%d", cn0.GetServiceConfig().CN.Frontend.Port)

		execSQLRequire(t, ctx, cn0DB, "create database cdc_crosscn_src")
		execSQLRequire(t, ctx, cn0DB, "create database cdc_crosscn_dst")
		execSQLRequire(t, ctx, cn0DB, "create table cdc_crosscn_src.t (id int primary key)")
		execSQLRequire(t, ctx, cn0DB, "create pitr cdc_crosscn_pitr for database cdc_crosscn_src range 3 'h' internal")
		t.Cleanup(func() {
			clean, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			execSQLMaybe(t, clean, cn0DB, "drop pitr if exists cdc_crosscn_pitr")
			execSQLMaybe(t, clean, cn0DB, "drop database if exists cdc_crosscn_src")
			execSQLMaybe(t, clean, cn0DB, "drop database if exists cdc_crosscn_dst")
		})

		readTasks := func(t *testing.T) (covered, registered int) {
			t.Helper()
			require.NoError(t, cn0DB.QueryRowContext(ctx, "select "+
				"(select count(*) from mo_catalog.mo_cdc_task where task_name = 'cdc_crosscn_reduced'), "+
				"(select count(*) from mo_task.sys_daemon_task where task_metadata_id in "+
				"(select task_id from mo_catalog.mo_cdc_task where task_name = 'cdc_crosscn_reduced'))").Scan(&covered, &registered))
			return covered, registered
		}

		// Hold the exclusive admission row read-only on CN1 so releasing it via
		// Rollback produces HasPrevCommit=false and relies on the post-lock TN
		// logtail read barrier on CN0 to observe CN1's PITR reduction.
		holder, err := cn1DB.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer holder.Rollback()
		var relID uint64
		require.NoError(t, holder.QueryRowContext(ctx, catalog.SchemaEvolutionAdmissionSQL+" for update").Scan(&relID))

		done := make(chan error, 1)
		go func() {
			_, err := cn0DB.ExecContext(ctx, fmt.Sprintf(
				"create cdc cdc_crosscn_reduced '%s' 'matrixone' '%s' 'cdc_crosscn_src.t:cdc_crosscn_dst.t' {'Level'='table','NoFull'='true'}",
				uri, uri))
			done <- err
		}()
		require.Eventually(t, func() bool {
			return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
		}, 15*time.Second, 10*time.Millisecond)

		execSQLRequire(t, ctx, cn1DB, "alter pitr cdc_crosscn_pitr range 1 'h'")
		require.NoError(t, holder.Rollback())

		select {
		case err := <-done:
			require.ErrorContains(t, err, "PITR config")
		case <-time.After(15 * time.Second):
			t.Fatal("cross-CN CREATE CDC did not finish after exclusive admission lock released")
		}

		covered, registered := readTasks(t)
		require.Zero(t, covered)
		require.Zero(t, registered)
	})
}

func encodeMoTablesLockKey(accountID uint32, dbName, tableName string) []byte {
	inner := types.NewPacker()
	defer inner.Close()
	inner.EncodeUint32(accountID)
	inner.EncodeStringType([]byte(dbName))
	inner.EncodeStringType([]byte(tableName))
	outer := types.NewPacker()
	defer outer.Close()
	outer.EncodeStringType(inner.Bytes())
	return append([]byte(nil), outer.Bytes()...)
}

func lockKeyHasWaiterInGroup(cluster embed.Cluster, group uint32, tableID uint64, targetKey []byte) bool {
	cn0, err := cluster.GetCNService(0)
	if err != nil {
		return false
	}
	ls0 := lockservice.GetLockServiceByServiceID(cn0.ServiceID())
	bind, err := ls0.GetLockTableBind(group, tableID)
	if err != nil || !bind.Valid || bind.Group != group {
		return false
	}
	var owner lockservice.LockService
	cluster.ForeachServices(func(svc embed.ServiceOperator) bool {
		if svc.ServiceType() != metadata.ServiceType_CN {
			return true
		}
		ls := lockservice.GetLockServiceByServiceID(svc.ServiceID())
		if ls != nil && ls.GetServiceID() == bind.ServiceID {
			owner = ls
			return false
		}
		return true
	})
	if owner == nil {
		return false
	}
	found := false
	owner.IterLocks(func(id uint64, keys [][]byte, l lockservice.Lock) bool {
		if id != tableID {
			return true
		}
		matched := false
		for _, k := range keys {
			if bytes.Equal(k, targetKey) {
				matched = true
				break
			}
		}
		if !matched {
			return true
		}
		l.IterWaiters(func(lockpb.WaitTxn) bool {
			found = true
			return false
		})
		return !found
	})
	return found
}

func acquireExternalTableCatalogExclusiveLock(
	t *testing.T,
	ctx context.Context,
	ls lockservice.LockService,
	group uint32,
	key []byte,
) ([]byte, func()) {
	t.Helper()
	txnID := []byte("qp-lock-holder-" + uuid.NewString())
	var registry lockservice.ExternalTxnLivenessRegistry
	if r, ok := ls.(lockservice.ExternalTxnLivenessRegistry); ok {
		require.NoError(t, r.RegisterExternalTxn(txnID))
		registry = r
	}
	_, err := ls.Lock(ctx, catalog.MO_TABLES_ID, [][]byte{key}, txnID, lockpb.LockOptions{
		Granularity: lockpb.Granularity_Row,
		Mode:        lockpb.LockMode_Exclusive,
		Policy:      lockpb.WaitPolicy_Wait,
		Group:       group,
		Sharding:    lockpb.Sharding_None,
	})
	require.NoError(t, err)

	var released atomic.Bool
	release := func() {
		if !released.CompareAndSwap(false, true) {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = ls.Unlock(cleanCtx, txnID, timestamp.Timestamp{})
		if registry != nil {
			registry.UnregisterExternalTxn(txnID)
		}
	}
	t.Cleanup(release)
	return txnID, release
}

func TestQueryPublicationLockGroupAndOrder(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()

		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)

		connectAs := func(cn embed.ServiceOperator, dsnUser string) *sql.DB {
			db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/",
				dsnUser, cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			return db
		}

		sysCN0 := connectAs(cn0, "sys#root#moadmin")
		sysCN1 := connectAs(cn1, "sys#root#moadmin")
		ls0 := lockservice.GetLockServiceByServiceID(cn0.ServiceID())

		execSQLRequire(t, ctx, sysCN0, "create account qp_lock_pub admin_name 'admin' identified by '111'")
		execSQLRequire(t, ctx, sysCN0, "create account qp_lock_sub1 admin_name 'admin' identified by '111'")
		execSQLRequire(t, ctx, sysCN0, "create account qp_lock_sub2 admin_name 'admin' identified by '111'")
		execSQLRequire(t, ctx, sysCN0, "create account qp_lock_sub3 admin_name 'admin' identified by '111'")
		t.Cleanup(func() {
			clean, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			execSQLMaybe(t, clean, sysCN0, "drop publication if exists qp_sys_pub")
			execSQLMaybe(t, clean, sysCN0, "drop publication if exists qp_sys_a_table")
			execSQLMaybe(t, clean, sysCN0, "drop publication if exists qp_sys_z_peer")
			execSQLMaybe(t, clean, sysCN0, "drop publication if exists qp_drop_race")
			execSQLMaybe(t, clean, sysCN0, "drop snapshot if exists qp_sys_snap")
			execSQLMaybe(t, clean, sysCN0, "drop database if exists qp_sys_db")
			execSQLMaybe(t, clean, sysCN0, "drop account if exists qp_lock_pub")
			execSQLMaybe(t, clean, sysCN0, "drop account if exists qp_lock_sub1")
			execSQLMaybe(t, clean, sysCN0, "drop account if exists qp_lock_sub2")
			execSQLMaybe(t, clean, sysCN0, "drop account if exists qp_lock_sub3")
		})

		var tenantID uint32
		require.NoError(t, sysCN0.QueryRowContext(ctx,
			"select account_id from mo_catalog.mo_account where account_name = 'qp_lock_pub'").Scan(&tenantID))
		require.Greater(t, tenantID, uint32(0))

		tenantCN0 := connectAs(cn0, "qp_lock_pub#admin")
		tenantCN1 := connectAs(cn1, "qp_lock_pub#admin")
		execSQLRequire(t, ctx, tenantCN0, "create database qp_db")
		execSQLRequire(t, ctx, tenantCN0, "create table qp_db.z_src (id int primary key, v int)")
		execSQLRequire(t, ctx, tenantCN0, "create table qp_db.a_src (id int primary key, v int)")
		waitForAuthCatalogReplay(t, ctx, cluster)

		tenantASrcKey := encodeMoTablesLockKey(tenantID, "qp_db", "a_src")
		admissionKey := encodeMoTablesLockKey(catalog.System_Account, catalog.MO_CATALOG, catalog.MO_PUBS)

		t.Run("ordinary tenant DDL and QUERY PUBLICATION share group = sourceAccountID", func(t *testing.T) {
			// First prove real DDL (ALTER TABLE) contends on this exact (group = tenantID, key).
			_, releaseDDL := acquireExternalTableCatalogExclusiveLock(t, ctx, ls0, tenantID, tenantASrcKey)
			alterDone := make(chan error, 1)
			go func() {
				_, alterErr := tenantCN1.ExecContext(ctx, "alter table qp_db.a_src add column pad int")
				alterDone <- alterErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, tenantID, catalog.MO_TABLES_ID, tenantASrcKey)
			}, 15*time.Second, 10*time.Millisecond, "ALTER TABLE must wait on (group=tenantID, mo_tables, a_src)")
			releaseDDL()
			require.NoError(t, <-alterDone)

			// CREATE QUERY PUBLICATION must block on the exact same (group = tenantID, key)
			// BEFORE taking A-S in group = 0.
			_, releaseCreate := acquireExternalTableCatalogExclusiveLock(t, ctx, ls0, tenantID, tenantASrcKey)
			createDone := make(chan error, 1)
			go func() {
				_, createErr := tenantCN1.ExecContext(ctx,
					"create publication qp_pub database qp_db query (select z.id, a.v from z_src z join a_src a on z.id = a.id) account qp_lock_sub1")
				createDone <- createErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, tenantID, catalog.MO_TABLES_ID, tenantASrcKey)
			}, 15*time.Second, 10*time.Millisecond, "CREATE QUERY PUBLICATION must wait on (group=tenantID, mo_tables, a_src)")

			// While CREATE waits on T-S, A-X in group = 0 must succeed immediately without blocking.
			admitTx, err := sysCN0.BeginTx(ctx, nil)
			require.NoError(t, err)
			var relID uint64
			require.NoError(t, admitTx.QueryRowContext(ctx, catalog.SchemaEvolutionAdmissionSQL+" for update").Scan(&relID))
			require.NoError(t, admitTx.Rollback())

			releaseCreate()
			require.NoError(t, <-createDone)

			// ALTER QUERY PUBLICATION ACCOUNT ADD must also lock T-S in group = tenantID before A-S.
			_, releaseAlter := acquireExternalTableCatalogExclusiveLock(t, ctx, ls0, tenantID, tenantASrcKey)
			alterPubDone := make(chan error, 1)
			go func() {
				_, alterErr := tenantCN1.ExecContext(ctx, "alter publication qp_pub account add qp_lock_sub2")
				alterPubDone <- alterErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, tenantID, catalog.MO_TABLES_ID, tenantASrcKey)
			}, 15*time.Second, 10*time.Millisecond, "ALTER QUERY PUBLICATION ACCOUNT ADD must wait on (group=tenantID, mo_tables, a_src)")

			admitTx2, err := sysCN0.BeginTx(ctx, nil)
			require.NoError(t, err)
			require.NoError(t, admitTx2.QueryRowContext(ctx, catalog.SchemaEvolutionAdmissionSQL+" for update").Scan(&relID))
			require.NoError(t, admitTx2.Rollback())

			releaseAlter()
			require.NoError(t, <-alterPubDone)

			// After DROP TABLE, ACCOUNT ADD is rejected while pure revocation (ACCOUNT DROP) still succeeds.
			execSQLRequire(t, ctx, tenantCN0, "drop table qp_db.a_src")
			waitForAuthCatalogReplay(t, ctx, cluster)
			_, err = tenantCN1.ExecContext(ctx, "alter publication qp_pub account add qp_lock_sub3")
			require.ErrorContains(t, err, "query publication result qp_pub is unavailable")
			execSQLRequire(t, ctx, tenantCN1, "alter publication qp_pub account drop qp_lock_sub2")
			// CN0 must observe CN1's revocation before taking the catalog snapshot.
			waitForAuthCatalogReplay(t, ctx, cluster)

			var accountList string
			require.NoError(t, sysCN0.QueryRowContext(ctx,
				"select account_list from mo_catalog.mo_pubs where account_id = ? and pub_name = 'qp_pub'",
				tenantID).Scan(&accountList))
			require.Equal(t, "qp_lock_sub1", accountList)
		})

		t.Run("sys zero AB-BA deadlock on CREATE, ALTER ACCOUNT ALL, concurrent DROP, and restore replay", func(t *testing.T) {
			execSQLRequire(t, ctx, sysCN0, "create database qp_sys_db")
			execSQLRequire(t, ctx, sysCN0, "create table qp_sys_db.src (id int primary key, label varchar(16))")
			execSQLRequire(t, ctx, sysCN0, "create table qp_sys_db.drop_race (id int primary key, v int)")

			sysSrcKey := encodeMoTablesLockKey(catalog.System_Account, "qp_sys_db", "src")

			// Writer holds T-X in group = 0, CREATE QUERY PUBLICATION waits on T-S,
			// then the SAME writer acquires A-X in group = 0. With T-S -> A-S order,
			// there is zero AB-BA deadlock.
			holderTxn, releaseHolder := acquireExternalTableCatalogExclusiveLock(t, ctx, ls0, catalog.System_Account, sysSrcKey)
			createDone := make(chan error, 1)
			go func() {
				_, createErr := sysCN1.ExecContext(ctx,
					"create publication qp_sys_pub database qp_sys_db query (select label from src) account qp_lock_sub1")
				createDone <- createErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, catalog.System_Account, catalog.MO_TABLES_ID, sysSrcKey)
			}, 15*time.Second, 10*time.Millisecond, "sys CREATE QUERY PUBLICATION must wait on T-S before A-S")

			_, err = ls0.Lock(ctx, catalog.MO_TABLES_ID, [][]byte{admissionKey}, holderTxn, lockpb.LockOptions{
				Granularity: lockpb.Granularity_Row,
				Mode:        lockpb.LockMode_Exclusive,
				Policy:      lockpb.WaitPolicy_Wait,
				Group:       catalog.System_Account,
				Sharding:    lockpb.Sharding_None,
			})
			require.NoError(t, err, "writer holding T-X must acquire A-X without AB-BA deadlock")
			releaseHolder()
			require.NoError(t, <-createDone)

			// Same zero-deadlock check for ALTER QUERY PUBLICATION ACCOUNT ALL.
			alterHolderTxn, releaseAlterHolder := acquireExternalTableCatalogExclusiveLock(t, ctx, ls0, catalog.System_Account, sysSrcKey)
			alterAllDone := make(chan error, 1)
			go func() {
				_, alterErr := sysCN1.ExecContext(ctx, "alter publication qp_sys_pub account all")
				alterAllDone <- alterErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, catalog.System_Account, catalog.MO_TABLES_ID, sysSrcKey)
			}, 15*time.Second, 10*time.Millisecond, "ALTER QUERY PUBLICATION ACCOUNT ALL must wait on T-S before A-S")

			_, err = ls0.Lock(ctx, catalog.MO_TABLES_ID, [][]byte{admissionKey}, alterHolderTxn, lockpb.LockOptions{
				Granularity: lockpb.Granularity_Row,
				Mode:        lockpb.LockMode_Exclusive,
				Policy:      lockpb.WaitPolicy_Wait,
				Group:       catalog.System_Account,
				Sharding:    lockpb.Sharding_None,
			})
			require.NoError(t, err, "writer holding T-X must acquire A-X while ALTER ACCOUNT ALL waits on T-S")
			releaseAlterHolder()
			require.NoError(t, <-alterAllDone)

			// While CREATE holds T-S and waits on A-S, concurrent DROP TABLE must serialize on T-X cleanly.
			dropRaceKey := encodeMoTablesLockKey(catalog.System_Account, "qp_sys_db", "drop_race")
			admitTx, err := sysCN0.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer admitTx.Rollback()
			var relID uint64
			require.NoError(t, admitTx.QueryRowContext(ctx, catalog.SchemaEvolutionAdmissionSQL+" for update").Scan(&relID))

			raceCreateDone := make(chan error, 1)
			go func() {
				_, createErr := sysCN1.ExecContext(ctx,
					"create publication qp_drop_race database qp_sys_db query (select v from drop_race) account qp_lock_sub1")
				raceCreateDone <- createErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, catalog.System_Account, catalog.MO_TABLES_ID, admissionKey)
			}, 15*time.Second, 10*time.Millisecond, "CREATE must wait on A-S after acquiring T-S")

			dropDone := make(chan error, 1)
			go func() {
				_, dropErr := sysCN0.ExecContext(ctx, "drop table qp_sys_db.drop_race")
				dropDone <- dropErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, catalog.System_Account, catalog.MO_TABLES_ID, dropRaceKey)
			}, 15*time.Second, 10*time.Millisecond, "DROP TABLE must wait on CREATE's T-S lock")

			require.NoError(t, admitTx.Commit())
			require.NoError(t, <-raceCreateDone)
			require.NoError(t, <-dropDone)
			execSQLRequire(t, ctx, sysCN0, "drop publication qp_drop_race")

			// A TABLE publication and two QUERY publications over distinct sources
			// share one snapshot restore transaction and one admission boundary.
			execSQLRequire(t, ctx, sysCN0, "create table qp_sys_db.peer (id int primary key)")
			execSQLRequire(t, ctx, sysCN0, "insert into qp_sys_db.peer values (11)")
			execSQLRequire(t, ctx, sysCN0, "create publication qp_sys_a_table database qp_sys_db table src account qp_lock_sub1")
			execSQLRequire(t, ctx, sysCN0, "create publication qp_sys_z_peer database qp_sys_db query (select id + 1 from peer) account qp_lock_sub1")
			execSQLRequire(t, ctx, sysCN0, "create snapshot qp_sys_snap for database qp_sys_db")
			execSQLRequire(t, ctx, sysCN0, "drop publication qp_sys_pub")
			execSQLRequire(t, ctx, sysCN0, "drop publication qp_sys_a_table")
			execSQLRequire(t, ctx, sysCN0, "drop publication qp_sys_z_peer")
			execSQLRequire(t, ctx, sysCN0, "update qp_sys_db.peer set id = 99")

			restoreAdmitTx, err := sysCN0.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer restoreAdmitTx.Rollback()
			require.NoError(t, restoreAdmitTx.QueryRowContext(ctx, catalog.SchemaEvolutionAdmissionSQL+" for update").Scan(&relID))

			const restoreSQL = "restore database qp_sys_db {snapshot='qp_sys_snap'}"
			restoreConn, err := sysCN1.Conn(ctx)
			require.NoError(t, err)
			defer restoreConn.Close()
			var restoreID uint32
			require.NoError(t, restoreConn.QueryRowContext(ctx, "select connection_id()").Scan(&restoreID))
			restoreCtx, stopRestore := context.WithCancel(ctx)
			defer stopRestore()
			restoreDone := make(chan error, 1)
			go func() {
				_, restoreErr := restoreConn.ExecContext(restoreCtx, restoreSQL)
				restoreDone <- restoreErr
			}()
			require.Eventually(t, func() bool {
				return lockKeyHasWaiterInGroup(cluster, catalog.System_Account, catalog.MO_TABLES_ID, admissionKey)
			}, 15*time.Second, 10*time.Millisecond, "restore replay must wait on A-S")
			execSQLRequire(t, ctx, sysCN1, fmt.Sprintf("kill query %d", restoreID))
			select {
			case restoreErr := <-restoreDone:
				require.Error(t, restoreErr)
			case <-time.After(15 * time.Second):
				t.Fatal("KILL QUERY did not cancel the restore's admission wait")
			}
			require.NoError(t, restoreAdmitTx.Commit())

			var currentID, publicationCount int
			require.NoError(t, sysCN0.QueryRowContext(ctx, "select id from qp_sys_db.peer").Scan(&currentID))
			require.Equal(t, 99, currentID)
			require.NoError(t, sysCN0.QueryRowContext(ctx,
				"select count(*) from mo_catalog.mo_pubs where account_id = 0 and database_name = 'qp_sys_db'").Scan(&publicationCount))
			require.Zero(t, publicationCount)

			_, err = restoreConn.ExecContext(ctx, restoreSQL)
			require.NoError(t, err)
			// Observe CN1's successful replay on CN0 before reading mo_pubs.
			waitForAuthCatalogReplay(t, ctx, cluster)

			rows, err := sysCN0.QueryContext(ctx,
				"select pub_name, scope_kind from mo_catalog.mo_pubs where account_id = 0 and database_name = 'qp_sys_db' order by pub_name")
			require.NoError(t, err)
			defer rows.Close()
			var publications []string
			for rows.Next() {
				var name string
				var kind int
				require.NoError(t, rows.Scan(&name, &kind))
				publications = append(publications, fmt.Sprintf("%s:%d", name, kind))
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"qp_sys_a_table:0", "qp_sys_pub:1", "qp_sys_z_peer:1"}, publications)

			reader := connectAs(cn1, "qp_lock_sub1#admin")
			execSQLRequire(t, ctx, reader, "create database qp_peer_sub from sys publication qp_sys_z_peer")
			var got int
			require.NoError(t, reader.QueryRowContext(ctx, "select * from qp_peer_sub.qp_sys_z_peer").Scan(&got))
			require.Equal(t, 12, got)
			execSQLRequire(t, ctx, reader, "drop database qp_peer_sub")
		})
	})
}
