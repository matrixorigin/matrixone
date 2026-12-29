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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// Bound each scenario group independently while keeping one shared cluster.
func boundedPickScenario(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// Observe the transaction outcome before the scheduled task handles contention.
type lineageGCTestExecutor struct {
	executor.SQLExecutor
	txnErr error
}

func (e *lineageGCTestExecutor) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	e.txnErr = e.SQLExecutor.ExecTxn(ctx, fn, opts)
	return e.txnErr
}

func TestBoundedPickRestoreLevels(t *testing.T) {
	cluster, err := startBasicCluster(t.Context(), WithCNCount(1), WithDataPath(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	server := fmt.Sprintf("tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
	system, err := sql.Open("mysql", "dump:111@"+server)
	require.NoError(t, err)
	defer system.Close()

	run := func(t *testing.T, ctx context.Context, db *sql.DB, statements ...string) {
		t.Helper()
		for _, stmt := range statements {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	scopes := []struct {
		name, snapshotScope, restoreSnapshot, pitrScope, restorePitr string
	}{
		{"table", "table pick_scope dst", "restore table pick_scope.dst", "table pick_scope dst", "restore database pick_scope table dst"},
		{"database", "database pick_scope", "restore database pick_scope", "database pick_scope", "restore database pick_scope"},
		{"sys_account", "account sys", "restore account sys", "account", "restore"},
		{"cluster", "cluster", "restore cluster", "cluster", "restore cluster"},
	}
	checkPick := func(t *testing.T, ctx context.Context, db *sql.DB) {
		t.Helper()
		run(t, ctx, db,
			"create snapshot pick_scope_lo for database pick_scope",
			"update pick_scope.src set v=52 where k=2", "insert into pick_scope.src values(3,80)",
			"create snapshot pick_scope_hi for database pick_scope")
		const pick = "data branch pick pick_scope.src into pick_scope.dst between snapshot pick_scope_lo and pick_scope_hi"
		const query = "select group_concat(concat_ws(':',k,v) order by k) from pick_scope.dst"
		for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
			_, err := db.ExecContext(ctx, pick+mode)
			require.ErrorContains(t, err, "branch history unavailable after restore")
			var rows string
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&rows))
			require.Equal(t, "1:10", rows)
		}
		run(t, ctx, db, pick+" when conflict accept")
		var rows string
		require.NoError(t, db.QueryRowContext(ctx, query).Scan(&rows))
		require.Equal(t, "1:10,2:52,3:80", rows)
		run(t, ctx, db, "drop snapshot pick_scope_lo", "drop snapshot pick_scope_hi")
	}
	fixture := func(t *testing.T, ctx context.Context, db *sql.DB) {
		t.Helper()
		run(t, ctx, db, "create database pick_scope")
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		for _, stmt := range []string{
			"begin", "create table pick_scope.root(k int primary key,v int)", "insert into pick_scope.root values(1,10),(2,20)",
			"data branch create table pick_scope.src from pick_scope.root", "data branch create table pick_scope.dst from pick_scope.root",
			"delete from pick_scope.dst where k=2", "commit",
		} {
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}

	t.Run("lineage_gc", func(t *testing.T) {
		ctx := boundedPickScenario(t)
		fixture(t, ctx, system)
		defer run(t, ctx, system, "drop database pick_scope")

		// A live CLONE tree alone is no longer a GC candidate. Add a
		// retired orphan to exercise the locked recheck and actual reclaim.
		exec := &lineageGCTestExecutor{SQLExecutor: cn.RawService().(cnservice.Service).GetSQLExecutor()}
		res, err := exec.Exec(ctx, "insert into mo_catalog.mo_branch_metadata values (987654321,1,987654320,0,'alter',true)",
			executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied())
		res.Close()
		require.NoError(t, err)

		// Hold the foreground lock until GC has returned. A waiting GC cannot
		// make progress here, just as it cannot while restore needs its locks.
		tx, err := system.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		var id uint64
		require.NoError(t, tx.QueryRowContext(ctx,
			"select table_id from mo_catalog.mo_branch_metadata where table_id=987654321 for update").Scan(&id))

		gc := compile.DataBranchLineageGCExecutor(exec)
		gcCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		require.NoError(t, gc(gcCtx, nil))
		require.True(t, moerr.IsMoErrCode(exec.txnErr, moerr.ErrLockConflict), "%v", exec.txnErr)
		require.NoError(t, tx.Commit())

		// A lock on the live branch must not prevent collecting the orphan.
		other, err := system.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer other.Rollback()
		require.NoError(t, other.QueryRowContext(ctx,
			"select table_id from mo_catalog.mo_branch_metadata where level='table' limit 1 for update").Scan(&id))
		require.NoError(t, gc(gcCtx, nil))
		require.NoError(t, exec.txnErr)
		require.NoError(t, other.Commit())
		var remaining int
		require.NoError(t, system.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_branch_metadata where table_id=987654321").Scan(&remaining))
		require.Zero(t, remaining)
	})

	withPITR := func(t *testing.T, ctx context.Context, scope string, restore func(string)) {
		t.Helper()
		run(t, ctx, system, "create pitr pick_scope_policy for "+scope+" range 1 'h'")
		// A failed restore must not leave this policy behind for cross_account.
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			run(t, cleanupCtx, system, "drop pitr pick_scope_policy")
		}()
		restore(time.Now().Format("2006-01-02 15:04:05.999999999"))
	}

	for _, tc := range scopes {
		for _, method := range []string{"snapshot", "pitr"} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				ctx := boundedPickScenario(t)
				run(t, ctx, system, "drop snapshot if exists pick_scope_lo", "drop snapshot if exists pick_scope_hi",
					"drop snapshot if exists pick_scope_state", "drop pitr if exists pick_scope_policy", "drop database if exists pick_scope")
				fixture(t, ctx, system)
				if method == "snapshot" {
					run(t, ctx, system, "create snapshot pick_scope_state for "+tc.snapshotScope,
						"update pick_scope.dst set v=99 where k=1", tc.restoreSnapshot+" {snapshot=pick_scope_state}",
						"drop snapshot pick_scope_state")
				} else {
					withPITR(t, ctx, tc.pitrScope, func(at string) {
						run(t, ctx, system, "update pick_scope.dst set v=99 where k=1",
							tc.restorePitr+" from pitr pick_scope_policy '"+at+"'")
					})
				}
				checkPick(t, ctx, system)
				run(t, ctx, system, "drop database pick_scope")
			})
		}
	}

	t.Run("pruned_fork", func(t *testing.T) {
		for _, scenario := range []string{"ordinary", "after_restore"} {
			t.Run(scenario, func(t *testing.T) {
				ctx := boundedPickScenario(t)
				run(t, ctx, system, "create database pick_pruned")
				t.Cleanup(func() {
					cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
					defer cancel()
					run(t, cleanupCtx, system, "drop snapshot if exists pick_pruned_after",
						"drop snapshot if exists pick_pruned_empty",
						"drop snapshot if exists pick_pruned_lo",
						"drop snapshot if exists pick_pruned_saved",
						"drop database if exists pick_pruned")
				})
				run(t, ctx, system, "create table pick_pruned.parent(k int primary key,v int)",
					"insert into pick_pruned.parent values(1,10)")
				if scenario == "after_restore" {
					run(t, ctx, system, "create snapshot pick_pruned_saved for database pick_pruned",
						"drop database pick_pruned",
						"restore database pick_pruned {snapshot=pick_pruned_saved}")
				}
				// The clone reads exactly the lower snapshot, and its creation
				// commits later. The inherited row must stay outside the PICK.
				run(t, ctx, system, "create snapshot pick_pruned_lo for database pick_pruned",
					"data branch create table pick_pruned.src from pick_pruned.parent {snapshot=pick_pruned_lo}",
					"create snapshot pick_pruned_empty for database pick_pruned",
					"insert into pick_pruned.src values(2,20)",
					"create snapshot pick_pruned_after for database pick_pruned")
				for _, window := range []struct{ upper, want string }{
					{"pick_pruned_empty", ""},
					{"pick_pruned_after", "2:20"},
				} {
					for _, options := range []struct{ name, clause string }{
						{"default", ""},
						{"fail", " when conflict fail"},
						{"skip_keys", " keys(1,2) when conflict skip"},
						{"accept", " when conflict accept"},
					} {
						t.Run(window.upper+"/"+options.name, func(t *testing.T) {
							run(t, ctx, system, "create table pick_pruned.dst(k int primary key,v int)")
							t.Cleanup(func() {
								cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
								defer cancel()
								run(t, cleanupCtx, system, "drop table pick_pruned.dst")
							})
							run(t, ctx, system, "data branch pick pick_pruned.src into pick_pruned.dst between snapshot pick_pruned_lo and "+window.upper+options.clause)
							var rows string
							require.NoError(t, system.QueryRowContext(ctx,
								"select coalesce(group_concat(concat_ws(':',k,v) order by k),'') from pick_pruned.dst").Scan(&rows))
							require.Equal(t, window.want, rows)
						})
					}
				}
			})
		}
	})

	t.Run("accept_delta", func(t *testing.T) {
		ctx := boundedPickScenario(t)
		testRestoredBoundedPickAccept(t, ctx, system)
	})

	t.Run("cross_account", func(t *testing.T) {
		ctx := boundedPickScenario(t)
		run(t, ctx, system,
			"create account pick_scope_source admin_name='admin' identified by '111'",
			"create account pick_scope_target admin_name='admin' identified by '111'")
		source, err := sql.Open("mysql", "pick_scope_source#admin#accountadmin:111@"+server)
		require.NoError(t, err)
		defer source.Close()
		target, err := sql.Open("mysql", "pick_scope_target#admin#accountadmin:111@"+server)
		require.NoError(t, err)
		defer target.Close()
		fixture(t, ctx, source)
		run(t, ctx, system, "create snapshot pick_scope_state for cluster",
			"restore account pick_scope_source {snapshot=pick_scope_state} to account pick_scope_target",
			"drop snapshot pick_scope_state")
		checkPick(t, ctx, target)
		withPITR(t, ctx, "cluster", func(at string) {
			run(t, ctx, system, "restore account pick_scope_target from pitr pick_scope_policy '"+at+"' pick_scope_source")
		})
		checkPick(t, ctx, target)
		run(t, ctx, system, "drop account pick_scope_target", "drop account pick_scope_source")
	})
}

func testRestoredBoundedPickAccept(t *testing.T, ctx context.Context, db *sql.DB) {
	exec := func(t *testing.T, ctx context.Context, statements ...string) {
		t.Helper()
		for _, stmt := range statements {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	fixture := func(t *testing.T, values string) {
		t.Helper()
		exec(t, ctx, "create database pick_accept")
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			exec(t, cleanupCtx, "drop snapshot if exists pick_accept_saved", "drop snapshot if exists pick_accept_lo",
				"drop snapshot if exists pick_accept_hi", "drop database if exists pick_accept")
		})
		exec(t, ctx, "create table pick_accept.root(k int primary key,v int)",
			"insert into pick_accept.root values "+values,
			"data branch create table pick_accept.src from pick_accept.root")
	}
	restore := func(t *testing.T, table string) {
		t.Helper()
		exec(t, ctx, "create snapshot pick_accept_saved for table pick_accept "+table,
			"restore table pick_accept."+table+" {snapshot=pick_accept_saved}",
			"drop snapshot pick_accept_saved")
	}
	checkRows := func(t *testing.T, table, want string) {
		t.Helper()
		var rows string
		require.NoError(t, db.QueryRowContext(ctx, "select coalesce(group_concat(concat_ws(':',k,coalesce(cast(v as varchar),'NULL')) order by k),'') from pick_accept."+table).Scan(&rows))
		require.Equal(t, want, rows)
	}
	const (
		lo     = "create snapshot pick_accept_lo for database pick_accept"
		hi     = "create snapshot pick_accept_hi for database pick_accept"
		bounds = " between snapshot pick_accept_lo and pick_accept_hi"
		accept = " when conflict accept"
	)

	t.Run("restored_source_pure_delete", func(t *testing.T) {
		fixture(t, "(1,10),(2,20)")
		restore(t, "src")
		exec(t, ctx, lo, "delete from pick_accept.src where k=2", hi)
		pick := "data branch pick pick_accept.src into pick_accept.root" + bounds
		for _, mode := range []string{"", " when conflict fail", " keys(2) when conflict skip"} {
			_, err := db.ExecContext(ctx, pick+mode)
			require.ErrorContains(t, err, "branch history unavailable after restore")
			checkRows(t, "root", "1:10,2:20")
		}
		exec(t, ctx, pick+accept)
		checkRows(t, "root", "1:10")
	})

	for _, topology := range []string{"destination", "both", "detached"} {
		t.Run(topology, func(t *testing.T) {
			fixture(t, "(1,10),(2,20),(3,30),(4,40),(5,50)")
			if topology == "detached" {
				exec(t, ctx, "data branch create table pick_accept.dst from pick_accept.root",
					"drop table pick_accept.root", "create snapshot pick_accept_saved for database pick_accept",
					"drop database pick_accept", "restore database pick_accept {snapshot=pick_accept_saved}")
			} else {
				exec(t, ctx, "data branch create table pick_accept.dst from pick_accept.src")
				restore(t, "dst")
				if topology == "both" {
					restore(t, "src")
				}
			}
			exec(t, ctx, "delete from pick_accept.dst where k=3",
				"update pick_accept.dst set v=45 where k=4",
				"insert into pick_accept.dst values(6,65)",
				lo, "delete from pick_accept.src where k in (2,4,5)",
				"update pick_accept.src set v=31 where k=3",
				"insert into pick_accept.src values(4,40),(5,51),(6,60),(7,70),(8,80)",
				"delete from pick_accept.src where k=6", hi)
			exec(t, ctx, "data branch pick pick_accept.src into pick_accept.dst"+bounds+" keys(2,3,4,5,6,7)"+accept)
			checkRows(t, "dst", "1:10,3:31,4:45,5:51,6:65,7:70")
		})
	}

	t.Run("restore_inside_window", func(t *testing.T) {
		fixture(t, "(1,10),(2,20)")
		exec(t, ctx, "create snapshot pick_accept_saved for table pick_accept src",
			"delete from pick_accept.src where k=2", "delete from pick_accept.root where k=2",
			lo, "restore table pick_accept.src {snapshot=pick_accept_saved}", hi,
			"data branch pick pick_accept.src into pick_accept.root"+bounds+accept)
		checkRows(t, "root", "1:10")
	})

	t.Run("restore_inside_window_independent", func(t *testing.T) {
		fixture(t, "(1,10),(2,20)")
		modes := []struct{ name, clause string }{
			{"implicit", ""}, {"fail", " when conflict fail"},
			{"skip", " when conflict skip"}, {"accept", accept},
		}
		for _, mode := range modes {
			exec(t, ctx, "create table pick_accept.dst_"+mode.name+"(k int primary key,v int)")
		}
		exec(t, ctx, "create snapshot pick_accept_saved for table pick_accept src",
			"delete from pick_accept.src where k=2", lo,
			"restore table pick_accept.src {snapshot=pick_accept_saved}", hi)
		check := func(t *testing.T, want string) {
			t.Helper()
			for _, mode := range modes {
				t.Run(mode.name, func(t *testing.T) {
					dst := "dst_" + mode.name
					exec(t, ctx, "data branch pick pick_accept.src into pick_accept."+dst+bounds+mode.clause)
					checkRows(t, dst, want)
				})
			}
		}
		t.Run("restore_only", func(t *testing.T) { check(t, "") })
		exec(t, ctx, "drop snapshot pick_accept_hi", "insert into pick_accept.src values(3,80)", hi)
		t.Run("post_restore_insert", func(t *testing.T) { check(t, "3:80") })
	})

	t.Run("shared_restored_root", func(t *testing.T) {
		fixture(t, "(1,10),(2,20)")
		exec(t, ctx, "drop table pick_accept.src")
		restore(t, "root")
		exec(t, ctx, "data branch create table pick_accept.src from pick_accept.root",
			"update pick_accept.src set v=11 where k=1", "insert into pick_accept.src values(8,80)",
			"update pick_accept.root set v=12 where k=1", "insert into pick_accept.root values(8,85)",
			lo, "update pick_accept.src set v=10 where k=1", "delete from pick_accept.src where k=8", hi,
			"data branch pick pick_accept.src into pick_accept.root"+bounds+accept)
		checkRows(t, "root", "1:10,2:20")
	})

	for _, table := range []string{"src", "root"} {
		t.Run("recreated_column_"+table, func(t *testing.T) {
			fixture(t, "(1,10),(2,20)")
			restore(t, "src")
			exec(t, ctx, "alter table pick_accept."+table+" drop column v, algorithm=copy",
				"alter table pick_accept."+table+" add column v int, algorithm=copy",
				lo, "insert into pick_accept.src values(3,80)", hi)
			_, err := db.ExecContext(ctx, "data branch pick pick_accept.src into pick_accept.root"+bounds+accept)
			require.ErrorContains(t, err, "column 'v' has different identity")
			if table == "root" {
				checkRows(t, "root", "1:NULL,2:NULL")
			} else {
				checkRows(t, "root", "1:10,2:20")
			}
		})
	}

	t.Run("renamed_column", func(t *testing.T) {
		fixture(t, "(1,10),(2,20)")
		restore(t, "src")
		exec(t, ctx, lo, "alter table pick_accept.src change column v renamed int, algorithm=copy",
			"delete from pick_accept.src where k=2", "insert into pick_accept.src values(3,80)", hi,
			"data branch pick pick_accept.src into pick_accept.root"+bounds+accept)
		checkRows(t, "root", "1:10,3:80")
	})

	t.Run("renamed_column_to_null", func(t *testing.T) {
		fixture(t, "(1,10),(2,20)")
		restore(t, "src")
		exec(t, ctx, lo, "alter table pick_accept.src change column v intermediate int, algorithm=copy",
			"alter table pick_accept.src change column intermediate renamed int, algorithm=copy",
			"update pick_accept.src set renamed=null where k=1", hi,
			"data branch pick pick_accept.src into pick_accept.root"+bounds+accept)
		checkRows(t, "root", "1:NULL,2:20")
	})

	t.Run("renamed_column_equal_reinsert", func(t *testing.T) {
		fixture(t, "(1,10),(2,20)")
		restore(t, "src")
		exec(t, ctx, "update pick_accept.root set v=99 where k=2", lo,
			"alter table pick_accept.src change column v renamed int, algorithm=copy",
			"delete from pick_accept.src where k=2", "insert into pick_accept.src values(2,20)", hi,
			"data branch pick pick_accept.src into pick_accept.root"+bounds+" keys(2)"+accept)
		checkRows(t, "root", "1:10,2:99")
	})

	t.Run("renamed_primary_key_delete", func(t *testing.T) {
		fixture(t, "(1,10),(2,20),(3,30)")
		restore(t, "src")
		exec(t, ctx, lo, "alter table pick_accept.src change column k intermediate int, algorithm=copy",
			"alter table pick_accept.src change column intermediate renamed int, algorithm=copy",
			"delete from pick_accept.src where renamed in (2,3)", hi,
			"data branch pick pick_accept.src into pick_accept.root"+bounds+" keys(2)"+accept)
		checkRows(t, "root", "1:10,3:30")
	})
}
