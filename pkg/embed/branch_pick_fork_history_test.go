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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestBoundedPickWithRestoredForkAndIndependentTable(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		ctx := t.Context()
		run := func(statements ...string) {
			t.Helper()
			for _, statement := range statements {
				_, err := db.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
		}
		checkRows := func(table, want string) {
			t.Helper()
			var rows string
			require.NoError(t, db.QueryRowContext(ctx,
				"select coalesce(group_concat(concat_ws(':',k,v) order by k),'') from "+table).Scan(&rows))
			require.Equal(t, want, rows)
		}

		run("create database pick_restore",
			"create table pick_restore.parent(k int primary key, v int)",
			"insert into pick_restore.parent values(1,10),(2,20)",
			"data branch create table pick_restore.src from pick_restore.parent",
			"delete from pick_restore.parent where k=2",
			"create snapshot fork_restore for table pick_restore src",
			"restore table pick_restore.src {snapshot=fork_restore}",
			"create table pick_restore.dst_fail(k int primary key, v int)",
			"create table pick_restore.dst_skip(k int primary key, v int)",
			"create table pick_restore.src_new(k int primary key, v int)",
			"create table pick_restore.dst_fail_after_src_rename(k int primary key, v int)",
			"create table pick_restore.dst_skip_after_src_rename(k int primary key, v int)",
			"create snapshot pick_restore_catalog for account sys",
			"alter table pick_restore.dst_fail algorithm=inplace, rename column v to w",
			"alter table pick_restore.dst_fail algorithm=inplace, rename column w to v",
			"rename table pick_restore.dst_skip to pick_restore.dst_renamed",
			"create snapshot pick_restore_lo for account sys",
			"update pick_restore.src set v=52 where k=2",
			"insert into pick_restore.src values(3,80)",
			"insert into pick_restore.src_new values(4,90)",
			"create snapshot pick_restore_hi for account sys")

		window := " between snapshot pick_restore_lo and pick_restore_hi"
		for _, conflict := range []string{" when conflict fail", " when conflict skip"} {
			_, err := db.ExecContext(ctx, "data branch pick pick_restore.src into pick_restore.parent"+window+conflict)
			require.ErrorContains(t, err, "branch history unavailable after restore")
			checkRows("pick_restore.parent", "1:10")
		}

		run("data branch pick pick_restore.src into pick_restore.dst_fail"+window,
			"data branch pick pick_restore.src into pick_restore.dst_renamed"+window+" when conflict skip")
		checkRows("pick_restore.dst_fail", "2:52,3:80")
		checkRows("pick_restore.dst_renamed", "2:52,3:80")

		run("alter table pick_restore.src algorithm=inplace, rename column v to w",
			"alter table pick_restore.src algorithm=inplace, rename column w to v",
			"data branch pick pick_restore.src into pick_restore.dst_fail_after_src_rename"+window+" when conflict fail",
			"data branch pick pick_restore.src into pick_restore.dst_skip_after_src_rename"+window+" when conflict skip")
		checkRows("pick_restore.dst_fail_after_src_rename", "2:52,3:80")
		checkRows("pick_restore.dst_skip_after_src_rename", "2:52,3:80")

		run("data branch pick pick_restore.src_new into pick_restore.src" + window + " when conflict fail")
		checkRows("pick_restore.src", "1:10,2:52,3:80,4:90")

		run("drop snapshot pick_restore_hi", "drop snapshot pick_restore_lo",
			"drop snapshot pick_restore_catalog", "drop snapshot fork_restore", "drop database pick_restore")
	})
}

func TestBoundedPickWithRestoredAndRebuiltTables(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()

		for _, tc := range []struct {
			name          string
			beforeTarget  []string
			rebuild       []string
			catalog       bool
			fork          bool
			dropRoot      bool
			sameTxn       bool
			cloneRestored bool
			cloneFromSave bool
			missingOrigin bool
		}{
			{name: "copy_target", catalog: true, rebuild: []string{
				"alter table dst_fail algorithm=copy, modify column v int",
				"alter table dst_skip algorithm=copy, modify column v int",
			}},
			{name: "truncate_target", catalog: true, rebuild: []string{"truncate table dst_fail", "truncate table dst_skip"}},
			{name: "copy_source", catalog: true, rebuild: []string{"alter table src algorithm=copy, modify column v int"}},
			{name: "independent_targets_between_source_copies",
				beforeTarget: []string{"drop snapshot rebuild_restore", "alter table src algorithm=copy, modify column v int"},
				rebuild:      []string{"alter table src algorithm=copy, modify column v int"}},
			{name: "rebuild_both", catalog: true, rebuild: []string{
				"alter table src algorithm=copy, modify column v int",
				"alter table parent algorithm=copy, modify column v int",
				"alter table dst_fail algorithm=copy, modify column v int",
				"truncate table dst_skip",
			}},
			{name: "copy_without_rebuild_edge", rebuild: []string{
				"alter table dst_fail algorithm=copy, modify column v int",
				"alter table dst_skip algorithm=copy, modify column v int",
			}},
			{name: "fork_of_independent_root", fork: true},
			{name: "fork_and_root_in_same_transaction", fork: true, sameTxn: true, dropRoot: true},
			{name: "fork_from_restored_source", fork: true, cloneRestored: true},
			{name: "fork_from_dropped_restored_source", cloneFromSave: true,
				beforeTarget: []string{"create snapshot saved_restored_root for account sys", "drop table src"}},
			{name: "root_replaced_before_first_commit", fork: true, sameTxn: true, dropRoot: true, missingOrigin: true, rebuild: []string{
				"alter table independent_root algorithm=copy, modify column v int",
			}},
			{name: "fork_of_rebuilt_and_dropped_root", fork: true, dropRoot: true, rebuild: []string{
				"alter table independent_root algorithm=copy, modify column v int",
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				run := func(stmts ...string) {
					t.Helper()
					for _, stmt := range stmts {
						_, err := conn.ExecContext(ctx, stmt)
						require.NoError(t, err, stmt)
					}
				}
				checkRows := func(table, want string) {
					t.Helper()
					var rows string
					require.NoError(t, conn.QueryRowContext(ctx,
						"select group_concat(concat_ws(':',k,v) order by k) from "+table).Scan(&rows))
					require.Equal(t, want, rows)
				}
				run("create database pick_rebuild", "use pick_rebuild")
				t.Cleanup(func() {
					for _, stmt := range []string{
						"drop snapshot if exists rebuild_hi",
						"drop snapshot if exists rebuild_lo",
						"drop snapshot if exists rebuild_catalog",
						"drop snapshot if exists saved_restored_root",
						"drop snapshot if exists rebuild_restore",
						"drop database if exists pick_rebuild",
					} {
						_, err := conn.ExecContext(context.Background(), stmt)
						require.NoError(t, err, stmt)
					}
				})
				run("create table parent(k int primary key, v int)", "insert into parent values(1,10),(2,20)",
					"data branch create table src from parent", "delete from parent where k=2",
					"create snapshot rebuild_restore for table pick_rebuild src",
					"restore table pick_rebuild.src {snapshot=rebuild_restore}")
				run(tc.beforeTarget...)
				want := "2:52,3:80"
				if tc.fork {
					if tc.sameTxn {
						run("begin")
						t.Cleanup(func() { _, _ = conn.ExecContext(context.Background(), "rollback") })
					}
					run("create table independent_root(k int primary key, v int)",
						"insert into independent_root values(9,90)")
					run(tc.rebuild...)
					run("data branch create table dst_fail from independent_root",
						"data branch create table dst_skip from independent_root")
					if tc.sameTxn {
						run("commit")
					}
					if tc.dropRoot {
						run("drop table independent_root")
					}
					want += ",9:90"
				} else {
					run("create table dst_fail(k int primary key, v int)", "create table dst_skip(k int primary key, v int)")
					if tc.catalog {
						run("create snapshot rebuild_catalog for account sys")
					}
					run(tc.rebuild...)
				}
				source := "src"
				switch {
				case tc.cloneRestored:
					run("data branch create table newer from src")
					source = "newer"
				case tc.cloneFromSave:
					run("data branch create table newer from src{snapshot='saved_restored_root'}")
					source = "newer"
				}
				run("create snapshot rebuild_lo for account sys", "update "+source+" set v=52 where k=2",
					"insert into "+source+" values(3,80)", "create snapshot rebuild_hi for account sys")

				const window = " between snapshot rebuild_lo and rebuild_hi"
				pick := "data branch pick " + source + " into "
				for _, policy := range []string{"fail", "skip"} {
					conflict := " when conflict " + policy
					_, err := conn.ExecContext(ctx, pick+"parent"+window+conflict)
					require.ErrorContains(t, err, "branch history unavailable after restore")
					checkRows("parent", "1:10")

					dst := "dst_" + policy
					_, err = conn.ExecContext(ctx, pick+dst+window+conflict)
					if tc.missingOrigin {
						require.ErrorContains(t, err, "branch history unavailable after restore")
						checkRows(dst, "9:90")
					} else {
						require.NoError(t, err)
						checkRows(dst, want)
					}
				}
			})
		}
	})
}

func TestBoundedPickWithRestoredBranchCatalog(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		sys := recoverySQLClient(t, cn)
		defer sys.Close()
		ctx := t.Context()
		run := func(db *sql.DB, stmts ...string) {
			t.Helper()
			for _, stmt := range stmts {
				_, err := db.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
		}
		run(sys, "create account pick_tenant admin_name 'tester' identified by '111'")
		tenant := recoverySQLClientWithUser(t, cn, "pick_tenant#tester")
		defer tenant.Close()
		run(tenant, "create database branch_probe", "create table branch_probe.parent(k int primary key,v int)",
			"insert into branch_probe.parent values(1,10),(2,20)",
			"data branch create table branch_probe.src from branch_probe.parent",
			"create snapshot src_restore for table branch_probe src",
			"restore table branch_probe.src {snapshot=src_restore}")
		run(sys, "create snapshot system_before for account sys")
		run(tenant, "data branch create table branch_probe.dst from branch_probe.parent", "delete from branch_probe.dst where k=2")
		run(sys, "restore account sys {snapshot=system_before}")
		run(tenant, "create snapshot probe_lo for account pick_tenant",
			"update branch_probe.src set v=52 where k=2", "insert into branch_probe.src values(3,80)",
			"create snapshot probe_hi for account pick_tenant")
		_, err = tenant.ExecContext(ctx, "data branch pick branch_probe.src into branch_probe.dst between snapshot probe_lo and probe_hi when conflict skip")
		var result string
		require.NoError(t, tenant.QueryRowContext(ctx, "select group_concat(concat_ws(':',k,v) order by k) from branch_probe.dst").Scan(&result))
		require.Equal(t, "1:10", result)
		require.ErrorContains(t, err, "branch history unavailable after restore")
		run(tenant, "drop snapshot probe_hi", "drop snapshot probe_lo", "drop snapshot src_restore", "drop database branch_probe")
		run(sys, "drop snapshot system_before", "drop account pick_tenant")
	})
}

func TestBoundedPickAfterSystemAccountRestore(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		sys := recoverySQLClient(t, cn)
		defer sys.Close()
		run := func(db *sql.DB, stmts ...string) {
			t.Helper()
			for _, stmt := range stmts {
				_, err := db.ExecContext(t.Context(), stmt)
				require.NoError(t, err, stmt)
			}
		}
		run(sys, "create account pick_sys_restore admin_name 'tester' identified by '111'",
			"create snapshot pick_system_state for account sys")
		tenant := recoverySQLClientWithUser(t, cn, "pick_sys_restore#tester")
		defer tenant.Close()
		run(tenant, "create database pick_sys_restore",
			"begin", "create table pick_sys_restore.parent(k int primary key,v int)",
			"insert into pick_sys_restore.parent values(1,10),(2,20)",
			"data branch create table pick_sys_restore.src from pick_sys_restore.parent",
			"data branch create table pick_sys_restore.dst_fail from pick_sys_restore.parent",
			"data branch create table pick_sys_restore.dst_skip from pick_sys_restore.parent",
			"commit",
			"delete from pick_sys_restore.dst_fail where k=2",
			"delete from pick_sys_restore.dst_skip where k=2")
		run(sys, "restore account sys {snapshot=pick_system_state}")
		run(tenant, "create snapshot pick_restore_lo for account pick_sys_restore",
			"update pick_sys_restore.src set v=52 where k=2",
			"insert into pick_sys_restore.src values(3,80)",
			"create snapshot pick_restore_hi for account pick_sys_restore")

		checkRows := func(table, want string) {
			t.Helper()
			var rows string
			require.NoError(t, tenant.QueryRowContext(t.Context(),
				"select group_concat(concat_ws(':',k,v) order by k) from pick_sys_restore."+table).Scan(&rows))
			require.Equal(t, want, rows)
		}
		const pick = "data branch pick pick_sys_restore.src into pick_sys_restore."
		const window = " between snapshot pick_restore_lo and pick_restore_hi"
		_, err = tenant.ExecContext(t.Context(), pick+"dst_fail"+window+" when conflict fail")
		require.ErrorContains(t, err, "conflict:")
		checkRows("dst_fail", "1:10")
		run(tenant, pick+"dst_skip"+window+" when conflict skip")
		checkRows("dst_skip", "1:10,3:80")

		run(tenant, "drop snapshot pick_restore_hi", "drop snapshot pick_restore_lo", "drop database pick_sys_restore")
		run(sys, "drop snapshot pick_system_state", "drop account pick_sys_restore")
	})
}

func TestBoundedPickWithMissingForkEvidence(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(t.Context(), "select key_bytes from mo_catalog.mo_branch_fork_keys")
		var sqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &sqlErr)
		require.EqualValues(t, 1146, sqlErr.Number)

		var noAutoIncrement bool
		err = conn.QueryRowContext(t.Context(), "select auto_increment is null from information_schema.tables where table_schema='mo_catalog' and table_name='mo_branch_fork_keys'").Scan(&noAutoIncrement)
		require.NoError(t, err)
		require.True(t, noAutoIncrement)

		for _, tc := range []struct {
			name         string
			setup        []string
			evidenceRows int
			windowWrite  string
			legacyMarker bool
		}{
			{"transaction-local parent", []string{
				"begin", "create table root(k int primary key, v int)",
				"insert into root values(1,10),(2,20)",
				"data branch create table src from root",
				"data branch create table dst from root",
				"delete from dst where k=2", "commit",
			}, 5, "update src set v=52 where k=2", false},
			{"parent key restored in the fork commit", []string{
				"create table root(k int primary key, v int)",
				"insert into root values(1,10),(2,20)", "begin",
				"delete from root where k=2",
				"data branch create table dst from root",
				"insert into root values(2,20)",
				"data branch create table src from root", "commit",
			}, 3, "update src set v=52 where k=2", false},
			{"window insert after an unobservable fork", []string{
				"begin", "create table root(k int primary key, v int)",
				"insert into root values(1,10),(2,20)",
				"data branch create table src from root",
				"data branch create table dst from root",
				"delete from src where k=2", "delete from dst where k=2",
				"drop table root", "commit",
			}, 5, "insert into src values(2,52)", false},
			{"old partition completeness marker", []string{
				"create table root(k int primary key, v int) partition by hash(k) partitions 2",
				"insert into root values(1,10)", "begin", "insert into root values(2,20)",
				"data branch create table src from root",
				"data branch create table dst from root", "commit",
				"delete from dst where k=2",
			}, 5, "update src set v=52 where k=2", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				run := func(statements ...string) {
					t.Helper()
					for _, statement := range statements {
						_, err := conn.ExecContext(t.Context(), statement)
						require.NoError(t, err, statement)
					}
				}
				checkDestination := func(want string) {
					t.Helper()
					var rows string
					require.NoError(t, conn.QueryRowContext(t.Context(),
						"select group_concat(concat_ws(':',k,v) order by k) from dst").Scan(&rows))
					require.Equal(t, want, rows)
				}

				run("create database pick_fork_evidence", "use pick_fork_evidence")
				run(tc.setup...)
				run("create snapshot fork_evidence_lo for account sys",
					tc.windowWrite, "insert into src values(3,80)",
					"create snapshot fork_evidence_hi for account sys")

				// Simulate a branch created without a fork ledger.
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				ctx = context.WithValue(defines.AttachAccountId(ctx, 0), defines.BranchForkKeyAccess{}, true)
				result, err := cn.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx,
					"delete from mo_catalog.mo_branch_fork_keys where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase='pick_fork_evidence' and relname='dst')",
					executor.Options{})
				require.NoError(t, err)
				result.Close()
				require.EqualValues(t, tc.evidenceRows, result.AffectedRows)
				if tc.legacyMarker {
					// An old partition clone could claim completeness
					// even though its pre-commit scan returned no keys.
					result, err = cn.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx,
						"insert into mo_catalog.mo_branch_fork_keys(table_id,key_bytes) select rel_id,null from mo_catalog.mo_tables where reldatabase='pick_fork_evidence' and relname='dst'",
						executor.Options{})
					require.NoError(t, err)
					result.Close()
					require.EqualValues(t, 1, result.AffectedRows)
				}

				const pick = "data branch pick src into dst between snapshot fork_evidence_lo and fork_evidence_hi keys(2,3) when conflict "
				_, err = conn.ExecContext(t.Context(), pick+"skip")
				require.ErrorContains(t, err, "cannot distinguish an inherited deletion from an absent key without fork history")
				checkDestination("1:10")
				_, err = conn.ExecContext(t.Context(), pick+"fail")
				require.ErrorAs(t, err, &sqlErr)
				require.Contains(t, []uint16{20105, 22501}, sqlErr.Number)
				checkDestination("1:10")
				run(pick + "accept")
				checkDestination("1:10,2:52,3:80")
				run("drop snapshot fork_evidence_hi", "drop snapshot fork_evidence_lo", "drop database pick_fork_evidence")
			})
		}
	})
}

func TestBoundedPickForkEvidenceSurvivesPublisherDrop(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		sys := recoverySQLClient(t, cn)
		defer sys.Close()
		control, err := sys.Conn(t.Context())
		require.NoError(t, err)
		defer control.Close()
		run := func(conn *sql.Conn, statements ...string) {
			t.Helper()
			for _, statement := range statements {
				_, err := conn.ExecContext(t.Context(), statement)
				require.NoError(t, err, statement)
			}
		}

		run(control, "create account fork_publisher admin_name 'tester' identified by '111'")
		publisher := recoverySQLClientWithUser(t, cn, "fork_publisher#tester")
		defer publisher.Close()
		owned, err := publisher.Conn(t.Context())
		require.NoError(t, err)
		defer owned.Close()
		run(owned, "create database published", "use published", "begin",
			"create table root(k int primary key,v int)", "insert into root values(1,10),(2,20)",
			"data branch create table dst from root", "delete from dst where k=2",
			"data branch create table src from root", "commit",
			"create publication fork_pub database published account sys")
		run(control, "create database fork_subscription from fork_publisher publication fork_pub",
			"create database fork_survivor", "use fork_survivor",
			"data branch create table src from fork_subscription.src",
			"data branch create table dst from fork_subscription.dst")
		require.NoError(t, owned.Close())
		run(control, "drop account fork_publisher", "create snapshot surviving_fork_lo for account sys",
			"update src set v=52 where k=2", "insert into src values(3,80)",
			"create snapshot surviving_fork_hi for account sys")

		const pick = "data branch pick src into dst between snapshot surviving_fork_lo and surviving_fork_hi when conflict "
		_, err = control.ExecContext(t.Context(), pick+"fail")
		require.ErrorContains(t, err, "conflict:")
		var rows string
		require.NoError(t, control.QueryRowContext(t.Context(),
			"select group_concat(concat_ws(':',k,v) order by k) from dst").Scan(&rows))
		require.Equal(t, "1:10", rows)
		run(control, pick+"skip")
		require.NoError(t, control.QueryRowContext(t.Context(),
			"select group_concat(concat_ws(':',k,v) order by k) from dst").Scan(&rows))
		require.Equal(t, "1:10,3:80", rows)
		run(control, "drop snapshot surviving_fork_hi", "drop snapshot surviving_fork_lo",
			"drop database fork_survivor", "drop database if exists fork_subscription")
	})
}

func TestBoundedPickForkCapture(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(t.Context(), statement)
			require.NoError(t, err, statement)
		}
		exec("create database bounded_fork_capture")
		defer exec("drop database bounded_fork_capture")
		exec("use bounded_fork_capture")
		exec("create table root(k int primary key,v int,n bf16,f float16,g float8,h float4,a vecf4(4),b vecf8(4),shape geometry32,scores array(int),labels set('x','y'))")
		exec("begin")
		exec("insert into root values (2,20,1.5,null,1,1,'[1,2,3,4]','[4,3,2,1]',cast(st_geomfromtext('POINT(1 2)') as geometry32),'[7,9]','x,y')")
		exec("data branch create table src from root")
		for _, dst := range []string{"dst_fail", "dst_skip"} {
			exec("data branch create table " + dst + " from root")
		}
		exec("commit")
		exec("create snapshot capture_lo for table bounded_fork_capture src")
		defer exec("drop snapshot capture_lo")
		exec("update src set v=52 where k=2")
		exec("create snapshot capture_hi for table bounded_fork_capture src")
		defer exec("drop snapshot capture_hi")
		for _, policy := range []string{"fail", "skip"} {
			dst := "dst_" + policy
			exec("data branch pick src into " + dst + " between snapshot capture_lo and capture_hi when conflict " + policy)
			var v int
			require.NoError(t, conn.QueryRowContext(t.Context(), "select v from "+dst+" where k=2").Scan(&v))
			require.Equal(t, 52, v)
		}
		exec("create table part(k int primary key) partition by hash(k) partitions 2")
		exec("insert into part values(1),(2)")
		exec("data branch create table cloned from part")
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		ctx = context.WithValue(defines.AttachAccountId(ctx, 0), defines.BranchForkKeyAccess{}, true)
		result, err := cn.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx,
			"select count(*) from mo_catalog.mo_branch_fork_keys where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase='bounded_fork_capture' and relname='cloned')", executor.Options{})
		require.NoError(t, err)
		defer result.Close()
		require.Len(t, result.Batches, 1)
		require.EqualValues(t, 1, executor.GetFixedRows[int64](result.Batches[0].Vecs[0])[0])

		exec("data branch create database bounded_fork_copy from bounded_fork_capture")
		defer exec("drop database bounded_fork_copy")
		batchResult, err := cn.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx,
			"select count(*), count(distinct f.table_id) from mo_catalog.mo_branch_fork_keys f "+
				"join mo_catalog.mo_tables t on t.rel_id=f.table_id "+
				"where t.reldatabase='bounded_fork_copy' and t.relname in ('root','part')", executor.Options{})
		require.NoError(t, err)
		defer batchResult.Close()
		require.Len(t, batchResult.Batches, 1)
		require.EqualValues(t, 2, executor.GetFixedRows[int64](batchResult.Batches[0].Vecs[0])[0])
		require.EqualValues(t, 2, executor.GetFixedRows[int64](batchResult.Batches[0].Vecs[1])[0])
	})
}

func TestBoundedPickPagedForkImage(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(t.Context(), statement)
			require.NoError(t, err, statement)
		}
		exec("create database pick_paged")
		defer exec("drop database pick_paged")
		exec("use pick_paged")
		exec("create table root(k int primary key, v int)")
		exec("begin")
		exec("insert into root select result,result from generate_series(1,8000) g")
		exec("data branch create table src from root")
		exec("data branch create table dst from root")
		exec("commit")
		exec("create snapshot paged_lo for table pick_paged src")
		defer exec("drop snapshot paged_lo")
		exec("update src set v=k+1")
		exec("create snapshot paged_hi for table pick_paged src")
		defer exec("drop snapshot paged_hi")
		start := time.Now()
		exec("data branch pick src into dst between snapshot paged_lo and paged_hi when conflict fail")
		t.Logf("8000-row full-image PICK took %s", time.Since(start))
		var total, updated int
		require.NoError(t, conn.QueryRowContext(t.Context(), "select count(*),sum(v=k+1) from dst").Scan(&total, &updated))
		require.Equal(t, 8000, total)
		require.Equal(t, total, updated)
	})
}

func TestBoundedPickWithCommittedRootAndCopyColumns(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		run := func(sqls ...string) {
			t.Helper()
			for _, q := range sqls {
				_, err := conn.ExecContext(t.Context(), q)
				require.NoError(t, err, q)
			}
		}
		run("create database pick_committed_root", "use pick_committed_root",
			"create table root(k int primary key,v int)",
			"insert into root values(1,10),(2,20),(3,30),(4,40)",
			"begin",
			"update root set v = v + 1",
			"data branch create table src from root",
			"data branch create table dst from root",
			"commit",
			"alter table src algorithm=copy, add column tag int default 7",
			"alter table dst algorithm=copy, modify column v int first, add column tag int default 7",
			"alter table dst alter column tag set default null",
			"update dst set tag=null where k=4",
			"create snapshot pick_committed_lo for account sys",
			"update src set v=52 where k=2",
			"delete from src where k in (3,4)",
			"insert into src(k,v) values(5,80)",
			"create snapshot pick_committed_hi for account sys")
		check := func(want string) {
			t.Helper()
			var rows string
			err := conn.QueryRowContext(t.Context(), "select group_concat(concat(k,':',v,':',coalesce(cast(tag as varchar),'NULL')) order by k) from dst").Scan(&rows)
			require.NoError(t, err)
			require.Equal(t, want, rows)
		}
		window := "data branch pick src into dst between snapshot pick_committed_lo and pick_committed_hi when conflict "
		_, err = conn.ExecContext(t.Context(), window+"fail")
		require.ErrorContains(t, err, "pk(4)")
		check("1:11:7,2:21:7,3:31:7,4:41:NULL")
		run(window + "skip")
		check("1:11:7,2:52:7,4:41:NULL,5:80:7")
		run("drop snapshot pick_committed_hi", "drop snapshot pick_committed_lo", "drop database pick_committed_root")
	})
}

func TestBoundedPickWithEnumForkKeys(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		run := func(sqls ...string) {
			t.Helper()
			for _, q := range sqls {
				_, err := conn.ExecContext(t.Context(), q)
				require.NoError(t, err, q)
			}
		}
		run("create database pick_enum_fork", "use pick_enum_fork",
			"create table root(k enum('aa','bb','cc') primary key,v int)",
			"insert into root values('aa',10)",
			"begin",
			"insert into root values('bb',20),('cc',30)",
			"data branch create table src from root",
			"data branch create table dst from root",
			"delete from dst where k='bb'",
			"commit",
			"create snapshot pick_enum_lo for account sys",
			"update src set v=52 where k='bb'",
			"update src set v=63 where k='cc'",
			"create snapshot pick_enum_hi for account sys")
		check := func(want string) {
			t.Helper()
			var rows string
			err := conn.QueryRowContext(t.Context(), "select group_concat(concat(k,':',v) order by k) from dst").Scan(&rows)
			require.NoError(t, err)
			require.Equal(t, want, rows)
		}
		window := "data branch pick src into dst between snapshot pick_enum_lo and pick_enum_hi when conflict "
		_, err = conn.ExecContext(t.Context(), window+"fail")
		require.ErrorContains(t, err, "conflict:")
		check("aa:10,cc:30")
		run(window + "skip")
		check("aa:10,cc:63")
		run("drop snapshot pick_enum_hi", "drop snapshot pick_enum_lo", "drop database pick_enum_fork")
	})
}
