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

package embed

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPitrRecoveryWindowMatchesRestore(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		system := openRecoveryWindowSession(t, ctx, port, "dump")
		exec := func(query string) {
			t.Helper()
			_, err := system.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		restore := func(what, policy string, at time.Time) error {
			_, err := system.ExecContext(ctx, fmt.Sprintf("restore %s from pitr %s '%s'",
				what, policy, at.UTC().Format("2006-01-02 15:04:05.999999")))
			return err
		}
		assertID := func(table string, id int) {
			t.Helper()
			rows, err := system.QueryContext(ctx, "select id from recovery_window_34635."+table)
			require.NoError(t, err)
			defer rows.Close()
			var found []int
			for rows.Next() {
				var got int
				require.NoError(t, rows.Scan(&got))
				found = append(found, got)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []int{id}, found)
		}
		cleanup := []string{
			"drop pitr if exists recovery_window_34635_db",
			"drop pitr if exists recovery_window_34635_account",
			"drop database if exists recovery_window_34635",
			"drop account if exists recovery_window_34635_other",
		}
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			for _, statement := range cleanup {
				_, err := system.ExecContext(cleanupCtx, statement)
				assert.NoError(t, err, statement)
			}
		}()
		for _, statement := range cleanup {
			exec(statement)
		}
		exec("create database recovery_window_34635")
		exec("create pitr recovery_window_34635_db for database recovery_window_34635 range 1 'h'")
		beforeCreate := system.point(t, ctx)
		exec("create table recovery_window_34635.after_t (id int primary key)")
		exec("insert into recovery_window_34635.after_t values (1)")
		t0 := system.point(t, ctx)
		for _, query := range recoveryWindowQueries("after_t") {
			windows := readPitrWindows(t, ctx, system, query, "sys", "after_t", "recovery_window_34635_db")
			if assert.Len(t, windows, 1, query) {
				assert.True(t, windows[0].covers(t0), query)
				assert.True(t, windows[0].start.After(beforeCreate), query)
			}
		}
		exec("insert into recovery_window_34635.after_t values (2)")
		require.NoError(t, restore("database recovery_window_34635", "recovery_window_34635_db", t0))
		assertID("after_t", 1)
		exec("drop pitr recovery_window_34635_db")
		exec("drop database recovery_window_34635")

		exec("create account recovery_window_34635_other admin_name='admin' identified by '111'")
		other := openRecoveryWindowSession(t, ctx, port, "recovery_window_34635_other#admin#accountadmin")
		for _, query := range []string{
			"create database recovery_window_34635",
			"create table recovery_window_34635.t (id int primary key)",
			"insert into recovery_window_34635.t values (99)",
			"create pitr recovery_window_34635_other_pitr for account range 1 'h'",
		} {
			_, err := other.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := other.ExecContext(cleanupCtx, "drop pitr if exists recovery_window_34635_other_pitr")
			assert.NoError(t, err)
		}()

		exec("create pitr recovery_window_34635_account for account range 1 'h'")
		exec("create database recovery_window_34635")
		exec("create table recovery_window_34635.t (id int primary key)")
		exec("insert into recovery_window_34635.t values (11)")
		tOld := system.point(t, ctx)
		time.Sleep(time.Second)
		exec("drop database recovery_window_34635")
		tGap := system.point(t, ctx)
		time.Sleep(time.Second)
		exec("create database recovery_window_34635")
		exec("create table recovery_window_34635.t (id int primary key)")
		exec("insert into recovery_window_34635.t values (22)")
		tNew := system.point(t, ctx)

		for _, query := range recoveryWindowQueries("t") {
			windows := readPitrWindows(t, ctx, system, query, "sys", "t", "recovery_window_34635_account")
			if assert.Len(t, windows, 2, query) {
				assert.True(t, windows[0].covers(tOld) && windows[0].end.Before(tGap), "%s: window %v; old %v; gap %v", query, windows[0], tOld, tGap)
				assert.True(t, windows[1].covers(tNew) && windows[1].start.After(tGap), "%s: window %v; new %v; gap %v", query, windows[1], tNew, tGap)
			}
		}
		assert.Len(t, readPitrWindows(t, ctx, other, "show recovery_window for table recovery_window_34635 t",
			"recovery_window_34635_other", "t", "recovery_window_34635_other_pitr"), 1)
		assertID("t", 22)
		err = restore("database recovery_window_34635 table t", "recovery_window_34635_account", tGap)
		assert.ErrorContains(t, err, "table 't' does not exists at timestamp")
		assertID("t", 22)
		require.NoError(t, restore("database recovery_window_34635 table t", "recovery_window_34635_account", tOld))
		assertID("t", 11)
		require.NoError(t, restore("database recovery_window_34635 table t", "recovery_window_34635_account", tNew))
		assertID("t", 22)
	})
}

func TestAlterPitrRecoveryWindowMatchesRestore(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		system := openRecoveryWindowSession(t, ctx, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		exec := func(query string) {
			t.Helper()
			_, err := system.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		cleanup := func() {
			exec("drop pitr if exists recovery_window_34635_db")
			exec("drop database if exists recovery_window_34635")
		}
		cleanup()
		defer cleanup()

		exec("create database recovery_window_34635")
		exec("create pitr recovery_window_34635_db for database recovery_window_34635 range 1 'd'")
		exec("create table recovery_window_34635.after_t (id int primary key)")
		exec("insert into recovery_window_34635.after_t values (1)")
		oldPoint := system.point(t, ctx)
		exec("insert into recovery_window_34635.after_t values (2)")
		exec("alter pitr recovery_window_34635_db range 1 'h'")
		exec("insert into recovery_window_34635.after_t values (3)")
		newPoint := system.point(t, ctx)

		readWindow := func() observedRecoveryWindow {
			t.Helper()
			windows := readPitrWindows(t, ctx, system,
				"show recovery_window for database recovery_window_34635",
				"sys", "after_t", "recovery_window_34635_db")
			require.Len(t, windows, 1)
			return windows[0]
		}
		// The start is fixed, while the end advances with each SHOW. Read the
		// same boundary and restore the UTC points in a different session zone.
		utcWindow := readWindow()
		system.setOffset(t, ctx, 5*time.Hour+30*time.Minute)
		window := readWindow()
		require.True(t, window.start.Equal(utcWindow.start), "SHOW start changed from %v to %v", utcWindow.start, window.start)
		for _, w := range []observedRecoveryWindow{utcWindow, window} {
			require.True(t, w.covers(oldPoint), "window %v must include retained point %v", w, oldPoint)
			require.True(t, w.covers(newPoint), "window %v must include point %v after ALTER PITR", w, newPoint)
		}

		restore := func(at time.Time) error {
			_, err := system.ExecContext(ctx, fmt.Sprintf(
				"restore database recovery_window_34635 from pitr recovery_window_34635_db '%s'",
				at.UTC().Format("2006-01-02 15:04:05.999999999")))
			return err
		}
		assertIDs := func(want string) {
			t.Helper()
			var ids sql.NullString
			require.NoError(t, system.QueryRowContext(ctx,
				"select group_concat(id order by id) from recovery_window_34635.after_t").Scan(&ids))
			if !ids.Valid {
				ids.String = ""
			}
			require.Equal(t, want, ids.String)
		}

		// The exact SHOW start is an accepted restore boundary. The BVT also
		// checks that a point before the table entered the window is rejected.
		require.NoError(t, restore(window.start))
		assertIDs("")

		require.NoError(t, restore(oldPoint))
		assertIDs("1")
		require.NoError(t, restore(newPoint))
		assertIDs("1,2,3")
	})
}

func TestTablePitrRecoveryWindowRetainsBoundName(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowSession(t, ctx, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		exec := func(query string) {
			t.Helper()
			_, err := db.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		restore := func(table, policy string, at time.Time) error {
			_, err := db.ExecContext(ctx, fmt.Sprintf("restore database recovery_window_34635 table %s from pitr %s '%s'",
				table, policy, at.UTC().Format("2006-01-02 15:04:05.999999")))
			return err
		}
		const tablePolicy, dbPolicy, accountPolicy = "rw34635_table", "rw34635_db", "rw34635_account"
		cleanup := []string{
			"drop pitr if exists " + tablePolicy,
			"drop pitr if exists " + dbPolicy,
			"drop pitr if exists " + accountPolicy,
			"drop database if exists recovery_window_34635",
		}
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			for _, statement := range cleanup {
				_, err := db.ExecContext(cleanupCtx, statement)
				assert.NoError(t, err, statement)
			}
		}()
		for _, statement := range cleanup {
			exec(statement)
		}
		exec("create database recovery_window_34635")
		exec("create table recovery_window_34635.t (id int primary key)")
		exec("create pitr " + tablePolicy + " for table recovery_window_34635 t range 1 'h'")
		exec("create pitr " + dbPolicy + " for database recovery_window_34635 range 1 'h'")
		exec("create pitr " + accountPolicy + " for account range 1 'h'")
		exec("insert into recovery_window_34635.t values (11)")
		beforeRename := db.point(t, ctx)
		exec("rename table recovery_window_34635.t to recovery_window_34635.u")
		exec("insert into recovery_window_34635.u values (12)")
		renamed := db.point(t, ctx)

		checkRenamed := func() {
			for _, query := range recoveryWindowQueries("u") {
				policies := readRecoveryWindowPolicies(t, ctx, db, query, "sys", "u")
				assert.NotContains(t, policies, tablePolicy, query)
				for _, policy := range []string{dbPolicy, accountPolicy} {
					if windows := policies[policy]; assert.Len(t, windows, 1, query) {
						assert.True(t, windows[0].covers(renamed) && windows[0].start.After(beforeRename), query)
					}
				}
			}
		}
		checkRenamed()

		exec("create table recovery_window_34635.t (id int primary key)")
		recreated := db.point(t, ctx)
		for _, query := range recoveryWindowQueries("t") {
			windows := readRecoveryWindowPolicies(t, ctx, db, query, "sys", "t")[tablePolicy]
			if assert.Len(t, windows, 1, query) {
				assert.True(t, windows[0].covers(beforeRename) && windows[0].end.Before(renamed), query)
			}
		}
		exec("drop table recovery_window_34635.t")
		exec("alter table recovery_window_34635.u rename to t")
		renamedBack := db.point(t, ctx)
		exec("truncate table recovery_window_34635.t")
		exec("insert into recovery_window_34635.t values (13)")
		truncated := db.point(t, ctx)

		checkRenamed()
		for _, query := range recoveryWindowQueries("t") {
			policies := readRecoveryWindowPolicies(t, ctx, db, query, "sys", "t")
			windows := policies[tablePolicy]
			if assert.NotEmpty(t, windows, query) {
				for _, at := range []time.Time{beforeRename, renamedBack, truncated} {
					assert.True(t, slices.ContainsFunc(windows, func(w observedRecoveryWindow) bool { return w.covers(at) }), "%s: %v not covered by %v", query, at, windows)
				}
				for _, w := range windows {
					assert.False(t, w.covers(renamed) || w.covers(recreated), "%s: borrowed table policy window %v", query, w)
				}
			}
			for _, policy := range []string{dbPolicy, accountPolicy} {
				assert.True(t, slices.ContainsFunc(policies[policy], func(w observedRecoveryWindow) bool { return w.covers(truncated) }), "%s: %s does not cover the truncated table", query, policy)
			}
		}
		require.ErrorContains(t, restore("u", tablePolicy, renamed), "is not allowed to restore table recovery_window_34635.u")
		require.NoError(t, restore("u", dbPolicy, renamed))
		var ids string
		require.NoError(t, db.QueryRowContext(ctx, "select group_concat(id order by id) from recovery_window_34635.u").Scan(&ids))
		require.Equal(t, "11,12", ids)
		require.NoError(t, restore("t", tablePolicy, beforeRename))
		require.NoError(t, db.QueryRowContext(ctx, "select group_concat(id order by id) from recovery_window_34635.t").Scan(&ids))
		require.Equal(t, "11", ids)
		require.NoError(t, restore("t", tablePolicy, truncated))
		require.NoError(t, db.QueryRowContext(ctx, "select group_concat(id order by id) from recovery_window_34635.t").Scan(&ids))
		require.Equal(t, "13", ids)
	})
}

func TestRestoreTableAfterRenameBack(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		for _, mode := range []string{"pitr", "snapshot"} {
			t.Run(mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				exec := func(q string) {
					t.Helper()
					_, err := db.ExecContext(ctx, q)
					require.NoError(t, err, q)
				}
				cleanup := func() {
					exec("drop snapshot if exists snap31918")
					exec("drop pitr if exists table31918")
					exec("drop pitr if exists db31918")
					exec("drop database if exists recovery_window_34635")
				}
				cleanup()
				defer cleanup()
				exec("set time_zone = '+00:00'")
				exec("create database recovery_window_34635")
				exec("create table recovery_window_34635.t(id int primary key)")
				exec("insert into recovery_window_34635.t values (11)")
				exec("create pitr table31918 for table recovery_window_34635 t range 1 'h'")
				exec("create pitr db31918 for database recovery_window_34635 range 1 'h'")
				var original, after uint64
				const policy = "select obj_id from mo_catalog.mo_pitr where pitr_name = 'table31918'"
				require.NoError(t, db.QueryRowContext(ctx, policy).Scan(&original))
				exec("rename table recovery_window_34635.t to recovery_window_34635.u")
				exec("create table recovery_window_34635.t(id int primary key)")
				exec("insert into recovery_window_34635.t values (99)")
				var at string
				require.NoError(t, db.QueryRowContext(ctx, "select now(6)").Scan(&at))
				if mode == "snapshot" {
					exec("create snapshot snap31918 for account")
				}
				exec("drop table recovery_window_34635.t")
				exec("rename table recovery_window_34635.u to recovery_window_34635.t")
				restore := "restore database recovery_window_34635 table t from pitr "
				_, err := db.ExecContext(ctx, restore+"table31918 '"+at+"'")
				require.ErrorContains(t, err, "was not active")
				var id int
				const read = "select id from recovery_window_34635.t"
				require.NoError(t, db.QueryRowContext(ctx, read).Scan(&id))
				require.Equal(t, 11, id)
				if mode == "snapshot" {
					exec("restore table recovery_window_34635.t{snapshot='snap31918'}")
					exec("drop snapshot snap31918")
				} else {
					exec(restore + "db31918 '" + at + "'")
				}
				require.NoError(t, db.QueryRowContext(ctx, read).Scan(&id))
				require.Equal(t, 99, id)
				require.NoError(t, db.QueryRowContext(ctx, policy+" and pitr_status=0").Scan(&after))
				require.Equal(t, original, after)
				unrelated, err := time.Parse("2006-01-02 15:04:05.999999", at)
				require.NoError(t, err)
				windows := readRecoveryWindowPolicies(t, ctx, db, recoveryWindowQueries("t")[2], "sys", "t")
				require.NotEmpty(t, windows["table31918"])
				for _, window := range windows["table31918"] {
					require.False(t, window.covers(unrelated))
				}
			})
		}
	})
}

func TestPitrReplacementIdentity(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		for _, mode := range []string{"ordinary", "internal", "rename-truncate", "rename-copy", "legacy"} {
			t.Run(mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				exec := func(q string) {
					t.Helper()
					_, err := db.ExecContext(ctx, q)
					require.NoError(t, err, q)
				}
				cleanup := func() {
					exec("drop pitr if exists identity31918")
					exec("drop database if exists recovery_window_34635")
				}
				cleanup()
				defer cleanup()
				exec("set time_zone = '+00:00'")
				exec("create database recovery_window_34635")
				exec("create table recovery_window_34635.t(id int primary key)")
				const create = "create pitr identity31918 for table recovery_window_34635 t range 1 'h'"
				const binding = "select count(*) from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on t.account_id=p.account_id and t.reldatabase=p.database_name and t.relname=p.table_name where p.pitr_name='identity31918' and p.pitr_status=1 and p.obj_id=t.rel_id"
				checkBinding := func() {
					t.Helper()
					var n int
					require.NoError(t, db.QueryRowContext(ctx, binding).Scan(&n))
					assert.Equal(t, 1, n)
				}
				switch mode {
				case "rename-truncate", "rename-copy":
					exec(create)
					exec("rename table recovery_window_34635.t to recovery_window_34635.u")
					exec("create table recovery_window_34635.t(id int primary key)")
					if mode == "rename-copy" {
						exec("alter table recovery_window_34635.u add column z int, add index(z)")
					} else {
						exec("truncate table recovery_window_34635.u")
					}
					const owner = "select t.relname from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id=t.rel_id where p.pitr_name='identity31918' and p.table_name='t'"
					var name string
					require.NoError(t, db.QueryRowContext(ctx, owner).Scan(&name))
					assert.Equal(t, "u", name)
					exec("drop table recovery_window_34635.t")
					exec("rename table recovery_window_34635.u to recovery_window_34635.t")
				case "internal":
					exec("alter table recovery_window_34635.t add column z int, add index(z)")
					exec(create + " internal")
				default:
					exec("truncate table recovery_window_34635.t")
					exec(create)
				}
				if mode == "legacy" {
					// Simulate the row written by an older ordinary CREATE PITR.
					internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
					const legacy = "update mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id=t.rel_id set p.obj_id=t.rel_logical_id where p.pitr_name='identity31918' and t.rel_id<>t.rel_logical_id"
					result, err := internal.Exec(defines.AttachAccountId(ctx, 0), legacy, executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied())
					require.NoError(t, err)
					result.Close()
					var n int
					require.NoError(t, db.QueryRowContext(ctx, binding).Scan(&n))
					require.Zero(t, n)
				} else {
					checkBinding()
				}
				exec("insert into recovery_window_34635.t(id) values (31918)")
				var at string
				require.NoError(t, db.QueryRowContext(ctx, "select now(6)").Scan(&at))
				point, err := time.Parse("2006-01-02 15:04:05.999999", at)
				require.NoError(t, err)
				windows := readPitrWindows(t, ctx, db, "show recovery_window for account sys", "sys", "t", "identity31918")
				require.True(t, slices.ContainsFunc(windows, func(w observedRecoveryWindow) bool { return w.covers(point) }))
				exec("delete from recovery_window_34635.t")
				exec("restore database recovery_window_34635 table t from pitr identity31918 '" + at + "'")
				var id int
				require.NoError(t, db.QueryRowContext(ctx, "select id from recovery_window_34635.t").Scan(&id))
				require.Equal(t, 31918, id)
				checkBinding()
			})
		}
	})
}

func TestPitrSequenceAndViewReplacement(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := db.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		cleanup := func() {
			exec(t, "drop pitr if exists rel31918")
			exec(t, "drop database if exists recovery_window_34635")
		}
		cleanup()
		defer cleanup()
		exec(t, "set time_zone = '+00:00'")
		exec(t, "create database recovery_window_34635")
		exec(t, "use recovery_window_34635")
		for _, tc := range []struct {
			name, table, create, first, second, third, suffix, read string
		}{
			{"view", "v", "create view v as select 1 as x", "alter view v as select 2 as x", "create or replace view v as select 3 as x", "alter view v as select 4 as x", "", "select x from v"},
			{"sequence", "s", "create sequence s start with 1", "alter sequence s start with 2", "alter sequence s start with 3", "alter sequence s start with 4", " internal", "select nextval('s')"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := tc.table
				exec(t, tc.create)
				exec(t, tc.first)
				exec(t, "create pitr rel31918 for table recovery_window_34635 "+table+" range 1 'h'"+tc.suffix)
				defer exec(t, "drop pitr rel31918")
				exec(t, tc.second)
				var at string
				require.NoError(t, db.QueryRowContext(ctx, "select now(6)").Scan(&at))
				point, err := time.Parse("2006-01-02 15:04:05.999999", at)
				require.NoError(t, err)
				exec(t, tc.third)
				windows := readPitrWindows(t, ctx, db, "show recovery_window for table recovery_window_34635 "+table, "sys", table, "rel31918")
				require.True(t, slices.ContainsFunc(windows, func(w observedRecoveryWindow) bool { return w.covers(point) }))
				exec(t, "restore database recovery_window_34635 table "+table+" from pitr rel31918 '"+at+"'")
				var value int
				require.NoError(t, db.QueryRowContext(ctx, tc.read).Scan(&value))
				require.Equal(t, 3, value)
				const binding = "select count(*) from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id=t.rel_id and p.account_id=t.account_id where p.pitr_name='rel31918' and p.pitr_status=1 and t.reldatabase=p.database_name and t.relname=p.table_name"
				require.NoError(t, db.QueryRowContext(ctx, binding).Scan(&value))
				require.Equal(t, 1, value)
			})
		}
	})
}

func TestSnapshotRestorePrePolicyIdentity(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		for _, level := range []string{"database", "table"} {
			scenarios := []string{"expired", "recreated"}
			if level == "table" {
				scenarios = append(scenarios, "truncate", "truncate-internal", "copy", "copy-internal")
			}
			for _, scenario := range scenarios {
				t.Run(level+"/"+scenario, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
					defer cancel()
					exec := func(q string) {
						t.Helper()
						_, err := db.ExecContext(ctx, q)
						require.NoError(t, err, q)
					}
					cleanup := func() {
						exec("drop snapshot if exists old31918")
						exec("drop pitr if exists active31918")
						exec("drop database if exists restore31918")
					}
					cleanup()
					defer cleanup()
					create := func() {
						exec("create database restore31918")
						exec("create table restore31918.t(id int primary key)")
					}
					create()
					replacement := scenario != "expired" && scenario != "recreated"
					if replacement {
						exec("insert into restore31918.t values (42)")
					}
					exec("create snapshot old31918 for database restore31918")
					policy := "create pitr active31918 for " + level + " restore31918"
					if level == "table" {
						policy += " t"
					}
					policy += " range 1 'h'"
					const restore = "restore database sys.restore31918{snapshot='old31918'}"
					if replacement {
						if scenario == "truncate" || scenario == "truncate-internal" {
							exec("truncate table restore31918.t")
						} else {
							exec("alter table restore31918.t add column z int, add index(z)")
							exec("delete from restore31918.t")
						}
						var replaced bool
						require.NoError(t, db.QueryRowContext(ctx, "select rel_id <> rel_logical_id from mo_catalog.mo_tables where account_id=0 and reldatabase='restore31918' and relname='t'").Scan(&replaced))
						require.True(t, replaced)
						if scenario == "copy-internal" || scenario == "truncate-internal" {
							policy += " internal"
						}
						exec(policy)
					} else if scenario == "expired" {
						exec(policy)
						exec(restore)
						// Model a compacted history containing only the current
						// binding by giving it a UUID with no earlier versions.
						internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
						result, err := internal.Exec(defines.AttachAccountId(ctx, 0),
							"update mo_catalog.mo_pitr set pitr_id=uuid() where pitr_name='active31918'",
							executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied())
						require.NoError(t, err)
						result.Close()
					} else {
						exec("drop database restore31918")
						create()
						exec(policy)
					}
					exec("insert into restore31918.t(id) values (31918)")
					binding := func() string {
						t.Helper()
						var id string
						require.NoError(t, db.QueryRowContext(ctx, "select cast(p.pitr_id as varchar(36)) from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase where t.relname='t' and p.pitr_name='active31918' and p.pitr_status=1 and p.obj_id=if(p.level='table',t.rel_id,t.reldatabase_id)").Scan(&id))
						return id
					}
					before := binding()
					restores := []string{restore}
					if replacement {
						const tableRestore = "restore table restore31918.t{snapshot='old31918'}"
						restores = append(restores, restore, tableRestore, tableRestore)
					}
					for i, statement := range restores {
						if i > 0 {
							exec("update restore31918.t set id=31918")
						}
						_, err := db.ExecContext(ctx, statement)
						want := 31918
						if replacement {
							require.NoError(t, err)
							want = 42
						} else {
							require.ErrorContains(t, err, "cannot verify PITR policy")
						}
						require.Equal(t, before, binding())
						var marker int
						require.NoError(t, db.QueryRowContext(ctx, "select id from restore31918.t").Scan(&marker))
						require.Equal(t, want, marker)
					}
				})
			}
		}
	})
}

func TestPitrBulkSequenceAndViewRestore(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		for _, mode := range []string{"pitr", "snapshot", "snapshot-before-policy"} {
			t.Run(mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				exec := func(q string) {
					t.Helper()
					_, err := db.ExecContext(ctx, q)
					require.NoError(t, err, q)
				}
				capture := func() string {
					t.Helper()
					var at string
					require.NoError(t, db.QueryRowContext(ctx, "select now(6)").Scan(&at))
					return at
				}
				cleanup := func() {
					exec("drop snapshot if exists bulk31918")
					for _, name := range []string{"db31918", "s31918", "v31918"} {
						exec("drop pitr if exists " + name)
					}
					exec("drop database if exists recovery_window_34635")
				}
				cleanup()
				defer cleanup()
				exec("set time_zone = '+00:00'")
				exec("create database recovery_window_34635")
				exec("use recovery_window_34635")
				exec("create sequence s start with 10")
				exec("create view v as select 10 as x")
				if mode == "snapshot-before-policy" {
					exec("create snapshot bulk31918 for database recovery_window_34635")
				}
				exec("create pitr s31918 for table recovery_window_34635 s range 1 'h'")
				exec("create pitr v31918 for table recovery_window_34635 v range 1 'h' internal")
				exec("create pitr db31918 for database recovery_window_34635 range 1 'h'")
				restore := "restore database recovery_window_34635 from pitr db31918 '" + capture() + "'"
				if mode == "snapshot" {
					exec("create snapshot bulk31918 for database recovery_window_34635")
				}
				if mode != "pitr" {
					restore = "restore database sys.recovery_window_34635{snapshot='bulk31918'}"
				}
				exec("alter sequence s start with 20")
				exec("alter view v as select 20 as x")
				exec(restore)
				if mode == "snapshot-before-policy" {
					exec(restore)
					var bound int
					require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_pitr p join mo_catalog.mo_database d "+
						"on p.account_id=d.account_id and p.database_name=d.datname and p.obj_id=d.dat_id where p.pitr_name='db31918' and p.pitr_status=1").Scan(&bound))
					require.Equal(t, 1, bound)
				}
				if mode != "pitr" {
					exec("drop snapshot bulk31918")
				}
				at := capture()
				point, err := time.Parse("2006-01-02 15:04:05.999999", at)
				require.NoError(t, err)
				checkBindings := func() {
					t.Helper()
					var bound int
					require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_pitr p join mo_catalog.mo_tables t "+
						"on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id "+
						"where p.database_name='recovery_window_34635' and p.pitr_name in ('s31918','v31918') and p.pitr_status=1").Scan(&bound))
					require.Equal(t, 2, bound)
				}
				checkBindings()
				exec("use recovery_window_34635")
				exec("alter sequence s start with 30")
				exec("create or replace view v as select 30 as x")
				for _, tc := range []struct{ name, read string }{{"s", "select nextval('s')"}, {"v", "select x from v"}} {
					policy := tc.name + "31918"
					windows := readRecoveryWindowPolicies(t, ctx, db, "show recovery_window for table recovery_window_34635 "+tc.name, "sys", tc.name)
					require.True(t, slices.ContainsFunc(windows[policy], func(w observedRecoveryWindow) bool { return w.covers(point) }), policy)
					exec("restore database recovery_window_34635 table " + tc.name + " from pitr " + policy + " '" + at + "'")
					var value int
					require.NoError(t, db.QueryRowContext(ctx, tc.read).Scan(&value))
					require.Equal(t, 10, value)
					checkBindings()
				}
				exec("drop database recovery_window_34635")
				var retired int
				require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_pitr where pitr_name in ('s31918','v31918','db31918') and pitr_status=0").Scan(&retired))
				require.Equal(t, 3, retired)
			})
		}
	})
}

func TestRetiredPitrRecoveryWindowEndpoints(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		for _, tc := range []struct{ level, suffix string }{
			{"table", ""}, {"database", ""}, {"table", " internal"}, {"database", " internal"},
		} {
			t.Run(tc.level+tc.suffix, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				exec := func(query string) {
					t.Helper()
					_, err := db.ExecContext(ctx, query)
					require.NoError(t, err, query)
				}
				exec("set time_zone = '+00:00'")
				cleanup := func() {
					exec("drop pitr if exists rw31918")
					exec("drop database if exists recovery_window_34635")
				}
				cleanup()
				defer cleanup()
				exec("create database recovery_window_34635")
				exec("create table recovery_window_34635.t (id int primary key)")
				if tc.level == "table" {
					exec("truncate table recovery_window_34635.t")
				}
				exec("insert into recovery_window_34635.t values (1)")
				target, scope := "database recovery_window_34635", "database recovery_window_34635"
				if tc.level == "table" {
					target += " table t"
					scope = "table recovery_window_34635 t"
				}
				exec("create pitr rw31918 for " + scope + " range 1 'h'" + tc.suffix)
				restore := func(at string) error {
					_, err := db.ExecContext(ctx, fmt.Sprintf("restore %s from pitr rw31918 '%s'", target, at))
					return err
				}
				first := readPitrWindows(t, ctx, db, "show recovery_window for account sys", "sys", "t", "rw31918")[0].start
				if tc.level == "table" {
					exec("truncate table recovery_window_34635.t")
				} else {
					require.NoError(t, restore(first.Format("2006-01-02 15:04:05.999999999")))
				}
				require.NoError(t, restore(first.Format("2006-01-02 15:04:05.999999999")))
				var bound int
				require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on t.reldatabase=p.database_name where p.pitr_name='rw31918' and p.pitr_status=1 and t.relname='t' and p.obj_id=if(p.level='table',t.rel_id,t.reldatabase_id)").Scan(&bound))
				require.Equal(t, 1, bound)
				exec("insert into recovery_window_34635.t values (2)")
				if tc.level == "table" {
					exec("drop table recovery_window_34635.t")
				} else {
					exec("drop database recovery_window_34635")
					exec("create database recovery_window_34635")
				}
				exec("create table recovery_window_34635.t (id int primary key)")
				exec("insert into recovery_window_34635.t values (99)")
				windows := readPitrWindows(t, ctx, db, "show recovery_window for account sys", "sys", "t", "rw31918")
				require.NotEmpty(t, windows)
				var now string
				require.NoError(t, db.QueryRowContext(ctx, "select now(6)").Scan(&now))
				require.ErrorContains(t, restore(now), "was not active")
				end := slices.MaxFunc(windows, func(a, b observedRecoveryWindow) int { return a.end.Compare(b.end) }).end
				for i, at := range []time.Time{first, end} {
					require.NoError(t, restore(at.Format("2006-01-02 15:04:05.999999999")))
					var ids string
					require.NoError(t, db.QueryRowContext(ctx, "select group_concat(id order by id) from recovery_window_34635.t").Scan(&ids))
					require.Equal(t, []string{"1", "1,2"}[i], ids)
				}
			})
		}
	})
}

const recoveryWindowLayout = "2006-01-02 15:04:05.999999999"

// Keep SET time_zone and every subsequent statement on the same SQL session.
type recoveryWindowSession struct {
	*sql.Conn
	loc *time.Location
}

func openRecoveryWindowSession(t *testing.T, ctx context.Context, port int64, user string) *recoveryWindowSession {
	t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	s := &recoveryWindowSession{Conn: conn}
	s.setOffset(t, ctx, 0)
	return s
}

func (s *recoveryWindowSession) setOffset(t *testing.T, ctx context.Context, offset time.Duration) {
	t.Helper()
	loc := time.FixedZone("", int(offset/time.Second))
	zone := time.Time{}.In(loc).Format("-07:00")
	_, err := s.ExecContext(ctx, "set time_zone = '"+zone+"'")
	require.NoError(t, err)
	s.loc = loc
}

func (s *recoveryWindowSession) point(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	var value string
	require.NoError(t, s.QueryRowContext(ctx, "select now(6)").Scan(&value))
	at, err := time.ParseInLocation(recoveryWindowLayout, value, s.loc)
	require.NoError(t, err)
	return at
}

func (s *recoveryWindowSession) timestamp(at time.Time) string {
	return at.In(s.loc).Format(recoveryWindowLayout)
}

func recoveryWindowQueries(table string) []string {
	return []string{
		"show recovery_window for account sys",
		"show recovery_window for database recovery_window_34635",
		"show recovery_window for table recovery_window_34635 " + table,
	}
}

type observedRecoveryWindow struct {
	start, end time.Time
}

func (w observedRecoveryWindow) covers(at time.Time) bool {
	return !at.Before(w.start) && !at.After(w.end)
}

func readPitrWindows(t *testing.T, ctx context.Context, db *recoveryWindowSession,
	query, wantAccount, wantTable, wantPolicy string,
) []observedRecoveryWindow {
	t.Helper()
	policies := readRecoveryWindowPolicies(t, ctx, db, query, wantAccount, wantTable)
	assert.Len(t, policies, 1, query)
	assert.Contains(t, policies, wantPolicy, query)
	return policies[wantPolicy]
}

func readRecoveryWindowPolicies(t *testing.T, ctx context.Context, db *recoveryWindowSession,
	query, wantAccount, wantTable string,
) map[string][]observedRecoveryWindow {
	t.Helper()
	rows, err := db.QueryContext(ctx, query)
	require.NoError(t, err, query)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"RecoveryWindowLevel", "AccountName", "DatabaseName", "TableName", "RecoveryWindows"}, columns)
	policies := make(map[string][]observedRecoveryWindow)
	var matches int
	for rows.Next() {
		var level, account, database, table, encoded string
		require.NoError(t, rows.Scan(&level, &account, &database, &table, &encoded))
		if database != "recovery_window_34635" || table != wantTable {
			continue
		}
		matches++
		assert.Equal(t, strings.Fields(query)[3], level, query)
		assert.Equal(t, wantAccount, account, query)
		var values []struct {
			Source string `json:"source"`
			Name   string `json:"source_name"`
			Start  string `json:"start_time"`
			End    string `json:"end_time"`
		}
		// The wire field currently uses single quotes around these tokens.
		require.NoError(t, json.Unmarshal([]byte(strings.ReplaceAll(encoded, "'", "\"")), &values), query)
		for _, value := range values {
			assert.Equal(t, "pitr", value.Source, query)
			start, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", value.Start, time.UTC)
			require.NoError(t, err)
			end, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", value.End, time.UTC)
			require.NoError(t, err)
			assert.False(t, end.Before(start), query)
			policies[value.Name] = append(policies[value.Name], observedRecoveryWindow{start, end})
		}
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, 1, matches, query)
	return policies
}
