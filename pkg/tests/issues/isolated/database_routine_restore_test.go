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
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func TestDatabaseRoutineRestore(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(c *embed.ServiceConfig) { c.CN.Frontend.SkipCheckUser = false })
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	writerCN, err := cluster.GetCNService(0)
	require.NoError(t, err)
	readerCN, err := cluster.GetCNService(1)
	require.NoError(t, err)
	open := func(t *testing.T, user string, cn embed.ServiceOperator, database string) *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/%s", user, cn.GetServiceConfig().CN.Frontend.Port, database))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	sys := open(t, "dump", writerCN, "")
	require.NoError(t, waitSystemBootstrap(ctx, sys))
	require.NoError(t, waitSystemBootstrap(ctx, open(t, "dump", readerCN, "")))

	for _, tc := range []struct {
		name      string
		pitr      bool
		account   bool
		falsifier bool
	}{
		{name: "database_snapshot"},
		{name: "database_pitr", pitr: true},
		{name: "snapshot_rollback_and_retry", falsifier: true},
		{name: "pitr_rollback_and_retry", pitr: true, falsifier: true},
		{name: "account_snapshot", account: true},
		{name: "account_pitr", pitr: true, account: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			account := "rr_" + tc.name
			execSQLRequire(t, ctx, sys, "create account "+account+" admin_name 'root' identified by '111'")
			writer := open(t, account+"#root#accountadmin", writerCN, "")
			reader := open(t, account+"#root#accountadmin", readerCN, "routine_db")
			exec := func(db *sql.DB, statements ...string) {
				t.Helper()
				for _, stmt := range statements {
					execSQLRequire(t, ctx, db, stmt)
				}
			}
			value := func(db *sql.DB, query string, want any) {
				t.Helper()
				var got string
				require.NoError(t, db.QueryRowContext(ctx, query).Scan(&got), query)
				require.Equal(t, fmt.Sprint(want), got, query)
			}
			catalog := func(table, want string) {
				t.Helper()
				value(reader, "select coalesce(group_concat(name order by name separator ','), '') from mo_catalog."+table+" where db = 'routine_db'", want)
			}
			missing := func(query, message string) {
				t.Helper()
				var unexpected string
				require.ErrorContains(t, reader.QueryRowContext(ctx, query).Scan(&unexpected), message, query)
			}
			exec(writer,
				"create database routine_db",
				"create table routine_db.t(id int primary key)",
				"insert into routine_db.t values (1)",
				"create procedure routine_db.p_before() 'begin select id from routine_db.t order by id; end'",
				"create function routine_db.f_before() returns int language sql as 'select id from routine_db.t limit 1'",
				"create function routine_db.f_rev() returns int language sql as 'select 1'",
			)

			checkOutside := func() {}
			changeOutside := func() {}
			if tc.falsifier {
				viewWriter := open(t, account+"#root#accountadmin", writerCN, "routine_db")
				exec(viewWriter, "create view v as select f_before() as id")
				otherAccount := account + "_other"
				exec(sys, "create account "+otherAccount+" admin_name 'root' identified by '111'")
				otherTenant := open(t, otherAccount+"#root#accountadmin", readerCN, "")
				exec(writer, "create database other_db")
				exec(otherTenant, "create database routine_db")
				otherDBReader := open(t, account+"#root#accountadmin", readerCN, "other_db")
				otherTenantReader := open(t, otherAccount+"#root#accountadmin", readerCN, "routine_db")
				installControls := func(db *sql.DB, schema string) {
					exec(db,
						"create table "+schema+".allowed(id int primary key)",
						"insert into "+schema+".allowed values (7)",
						"create table "+schema+".denied(id int primary key)",
						"create role rr_reader",
						"create user rr_user identified by '111' default role rr_reader",
						"create procedure "+schema+".p_before() 'begin select 3 as id; end'",
						"create function "+schema+".f_rev() returns int language sql as 'select 3'",
					)
				}
				installControls(writer, "other_db")
				installControls(otherTenant, "routine_db")
				changeControls := func(db *sql.DB, schema string, n int) {
					exec(db,
						fmt.Sprintf("create or replace procedure %s.p_before() 'begin select %d as id; end'", schema, n),
						fmt.Sprintf("create or replace function %s.f_rev() returns int language sql as 'select %d'", schema, n),
						"grant select on table "+schema+".allowed to rr_reader",
					)
				}
				grantee := open(t, account+"#rr_user#rr_reader", readerCN, "")
				otherGrantee := open(t, otherAccount+"#rr_user#rr_reader", readerCN, "")
				checkOutside = func() {
					t.Helper()
					value(reader, "call other_db.p_before()", 70)
					value(otherDBReader, "select f_rev()", 70)
					value(otherTenant, "call routine_db.p_before()", 80)
					value(otherTenantReader, "select f_rev()", 80)
					for _, control := range []struct {
						db     *sql.DB
						schema string
					}{
						{grantee, "other_db"},
						{otherGrantee, "routine_db"},
					} {
						value(control.db, "select id from "+control.schema+".allowed", 7)
						_, err := control.db.ExecContext(ctx, "select id from "+control.schema+".denied")
						require.Error(t, err)
					}
				}
				changeOutside = func() {
					changeControls(writer, "other_db", 70)
					changeControls(otherTenant, "routine_db", 80)
				}
			}
			restore := routineRestoreStatement(t, ctx, writer, account+"_point", account, "routine_db", tc.pitr, tc.account)
			changeOutside()
			assertRoutineRestore(t, ctx, writer, reader, restore, tc.falsifier, value, catalog, missing, checkOutside)
		})
	}
	for _, pitr := range []bool{false, true} {
		mode := "snapshot"
		if pitr {
			mode = "pitr"
		}
		t.Run(mode+"_routine_principals", func(t *testing.T) {
			sharedAccounts := make(map[string]bool)
			for _, test := range []struct {
				name      string
				create    string
				call      string
				mutations []string
				wantError string
			}{
				{"stable", "create procedure routine_db.p() 'begin select 17; end'", "call routine_db.p()", nil, ""},
				{"renamed", "create procedure routine_db.p() 'begin select 17; end'", "call routine_db.p()", []string{
					"drop procedure routine_db.p", "rename user author to renamed",
				}, "a routine definer or creator changed or no longer exists"},
				{"reused", "create function routine_db.f() returns int language sql as 'select 17'", "select f()", []string{
					"drop function routine_db.f()", "rename user author to renamed", "create user author identified by '111'",
				}, "a routine definer or creator changed or no longer exists"},
				{"deleted", "create procedure routine_db.p() 'begin select 17; end'", "call routine_db.p()", []string{
					"drop procedure routine_db.p", "drop user author",
				}, "a routine definer or creator changed or no longer exists"},
				{"lost_owner", "create function routine_db.f() returns int language sql as 'select 17'", "select f()", []string{
					"drop function routine_db.f()", "drop role routine_owner",
				}, "a routine owner role no longer exists"},
				{"catalog_rebuilt", "create function routine_db.f() returns int language sql as 'select 17'", "select f()", []string{
					"drop function routine_db.f()",
				}, "identity continuity cannot be established"},
			} {
				t.Run(test.name, func(t *testing.T) {
					// A database restore validates only the principals of the
					// restored database's routines, so the database-scoped cases
					// share one account per mode and give the database, user and
					// role per-case names. catalog_rebuilt restores the whole
					// account and therefore keeps an account of its own.
					restorePoint := "rp_" + mode + "_" + test.name + "_point"
					account, names := "rp_"+mode+"_"+test.name, strings.NewReplacer()
					if test.name != "catalog_rebuilt" {
						account = "rp_" + mode
						suffix := "_" + test.name
						names = strings.NewReplacer(
							"routine_db", "routine_db"+suffix,
							"routine_owner", "routine_owner"+suffix,
							"author", "author"+suffix,
							"renamed", "renamed"+suffix,
							"replacement", "replacement"+suffix,
						)
					}
					if !sharedAccounts[account] {
						execSQLRequire(t, ctx, sys, "create account "+account+" admin_name 'root' identified by '111'")
						sharedAccounts[account] = true
					}
					database := names.Replace("routine_db")
					writer := open(t, account+"#root#accountadmin", writerCN, "")
					reader := open(t, account+"#root#accountadmin", readerCN, database)
					author := open(t, account+"#"+names.Replace("author#routine_owner"), writerCN, database)
					for _, statement := range []string{
						"create database routine_db",
						"create table routine_db.t(id int primary key)",
						"insert into routine_db.t values (1)",
						"create role routine_owner",
						"create user author identified by '111'",
						"grant all on database routine_db to routine_owner",
						"grant routine_owner to author",
					} {
						execSQLRequire(t, ctx, writer, names.Replace(statement))
					}
					execSQLRequire(t, ctx, author, names.Replace(test.create))
					restore := routineRestoreStatement(t, ctx, writer, restorePoint, account, database, pitr, false)
					for _, statement := range test.mutations {
						execSQLRequire(t, ctx, writer, names.Replace(statement))
					}
					execSQLRequire(t, ctx, writer, names.Replace("update routine_db.t set id = 2"))
					if test.name == "catalog_rebuilt" {
						point := account + "_rebuild"
						execSQLRequire(t, ctx, sys, "create snapshot "+point+" for account "+account)
						execSQLRequire(t, ctx, sys, "restore account "+account+"{snapshot='"+point+"'}")
						execSQLRequire(t, ctx, sys, "drop snapshot "+point)
					}
					_, err := writer.ExecContext(ctx, restore)
					var id int
					if test.wantError == "" {
						require.NoError(t, err)
						require.NoError(t, reader.QueryRowContext(ctx, "select id from t").Scan(&id))
						require.Equal(t, 1, id)
						require.NoError(t, reader.QueryRowContext(ctx, names.Replace(test.call)).Scan(&id))
						require.Equal(t, 17, id)
						return
					}
					require.ErrorContains(t, err, test.wantError)
					require.NoError(t, reader.QueryRowContext(ctx, "select id from t").Scan(&id))
					require.Equal(t, 2, id)
					require.Error(t, reader.QueryRowContext(ctx, names.Replace(test.call)).Scan(&id))
					if test.name == "reused" {
						execSQLRequire(t, ctx, writer, names.Replace("rename user author to replacement"))
					}
				})
			}
		})
	}
}

func routineRestoreStatement(t *testing.T, ctx context.Context, writer *sql.DB, name, account, database string, pitr, wholeAccount bool) string {
	t.Helper()
	scope := "database " + database
	if wholeAccount {
		scope = "account " + account
	}
	if !pitr {
		execSQLRequire(t, ctx, writer, "create snapshot "+name+" for "+scope)
		return "restore " + scope + "{snapshot='" + name + "'}"
	}
	if wholeAccount {
		scope = "account"
	}
	execSQLRequire(t, ctx, writer, "create pitr "+name+" for "+scope+" range 1 'h'")
	// PITR parses wall time at second precision. Select a second strictly
	// after the committed setup, and only then allow the mutations.
	previous := time.Now().Truncate(time.Second)
	var at time.Time
	require.Eventually(t, func() bool {
		at = time.Now().Truncate(time.Second)
		return at.After(previous)
	}, 5*time.Second, 20*time.Millisecond)
	if wholeAccount {
		scope = ""
	} else {
		scope = " " + scope
	}
	return fmt.Sprintf("restore%s from pitr %s '%s'", scope, name, at.Format(time.DateTime))
}

func assertRoutineRestore(
	t *testing.T, ctx context.Context, writer, reader *sql.DB, restore string, falsifier bool,
	value func(*sql.DB, string, any), catalog func(string, string), missing func(string, string), checkOutside func(),
) {
	t.Helper()
	for _, stmt := range []string{
		"drop procedure routine_db.p_before",
		"drop function routine_db.f_before()",
		"create procedure routine_db.p_after() 'begin select 99 as id; end'",
		"create function routine_db.f_after() returns int language sql as 'select 99'",
		"create or replace function routine_db.f_rev() returns int language sql as 'select 99'",
		"update routine_db.t set id = 2",
	} {
		execSQLRequire(t, ctx, writer, stmt)
	}
	const tableRows = "select group_concat(id order by id) from routine_db.t"
	const procedures = "mo_stored_procedure"
	const functions = "mo_user_defined_function"

	if falsifier {
		var afterID uint64
		require.NoError(t, reader.QueryRowContext(ctx,
			"select function_id from mo_catalog.mo_user_defined_function where db = 'routine_db' and name = 'f_after'").Scan(&afterID))
		const faultName = "restore-after-database-routines"
		if fault.Enable() {
			t.Cleanup(func() { fault.Disable() })
		}
		require.NoError(t, fault.AddFaultPoint(ctx, faultName, ":::", "echo", 0, "routine_db", false))
		t.Cleanup(func() { _, _ = fault.RemoveFaultPoint(context.Background(), faultName) })
		_, err := writer.ExecContext(ctx, restore)
		require.ErrorContains(t, err, "injected failure after database routine restore")
		_, err = fault.RemoveFaultPoint(ctx, faultName)
		require.NoError(t, err)
		checkRollback := func() {
			t.Helper()
			value(reader, tableRows, 2)
			catalog(procedures, "p_after")
			catalog(functions, "f_after,f_rev")
			missing("call routine_db.p_before()", "doesn't exist")
			missing("select f_before()", "not supported: function or operator")
			value(reader, "call routine_db.p_after()", 99)
			value(reader, "select f_after()", 99)
			value(reader, "select f_rev()", 99)
			checkOutside()
		}
		checkRollback()
		killDatabaseRoutineRestore(t, ctx, writer, restore, faultName)
		checkRollback()
		for range 2 {
			execSQLRequire(t, ctx, writer, restore)
			assertRestoredRoutineValues(reader, tableRows, value, catalog, missing)
			value(reader, "select id from routine_db.v", 1)
			value(reader, fmt.Sprintf("select count(*) from mo_catalog.mo_function_revisions where function_id = %d", afterID), 0)
			value(reader, "select count(*) from mo_catalog.mo_user_defined_function f join mo_catalog.mo_function_revisions r on r.function_id = f.function_id and r.revision = f.active_revision and r.namespace_version = f.namespace_version where f.db = 'routine_db'", 2)
			checkOutside()
		}
		return
	}
	execSQLRequire(t, ctx, writer, restore)
	assertRestoredRoutineValues(reader, tableRows, value, catalog, missing)
}

func killDatabaseRoutineRestore(t *testing.T, ctx context.Context, writer *sql.DB, restore, barrier string) {
	t.Helper()
	conn, err := writer.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	var connectionID uint64
	require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connectionID))

	queryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	waiters := barrier + "-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, barrier, ":::", "wait", 0, "", false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), barrier) }()
	require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, barrier, false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), waiters) }()
	done := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(queryCtx, restore)
		done <- err
	}()
	require.Eventually(t, func() bool {
		count, _, enabled := fault.TriggerFault(waiters)
		return enabled && count == 1
	}, 10*time.Second, 10*time.Millisecond, "restore stalled before the post-replay barrier")
	execSQLRequire(t, ctx, writer, fmt.Sprintf("kill query %d", connectionID))
	select {
	case err := <-done:
		var sqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, uint16(moerr.ER_QUERY_INTERRUPTED), sqlErr.Number)
	case <-queryCtx.Done():
		t.Fatal("KILL QUERY did not interrupt routine restore")
	}
}

func assertRestoredRoutineValues(
	reader *sql.DB, tableRows string, value func(*sql.DB, string, any), catalog func(string, string), missing func(string, string),
) {
	value(reader, tableRows, 1)
	catalog("mo_stored_procedure", "p_before")
	catalog("mo_user_defined_function", "f_before,f_rev")
	value(reader, "call routine_db.p_before()", 1)
	value(reader, "select f_before()", 1)
	value(reader, "select f_rev()", 1)
	missing("call routine_db.p_after()", "doesn't exist")
	missing("select f_after()", "not supported: function or operator")
}
