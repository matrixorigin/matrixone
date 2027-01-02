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
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestShowMetaWire(t *testing.T) {
	// One disposable catalog for all subtests, including real login and role changes.
	cluster, err := NewCluster(WithTesting(), WithDataPath(t.TempDir()), WithPreStart(func(s ServiceOperator) {
		if s.ServiceType() == metadata.ServiceType_CN {
			s.Adjust(func(cfg *ServiceConfig) {
				cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				cfg.CN.Frontend.SkipCheckUser = false
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	require.NoError(t, cluster.Start())
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	connect := func(t *testing.T, ctx context.Context, login string) *sql.Conn {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s@tcp(127.0.0.1:%d)/", login, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		return conn
	}
	query := func(t *testing.T, ctx context.Context, conn *sql.Conn, stmt string, columns []string) [][]string {
		t.Helper()
		rows, err := conn.QueryContext(ctx, stmt)
		require.NoError(t, err, stmt)
		defer rows.Close()
		names, err := rows.Columns()
		require.NoError(t, err)
		require.Equal(t, columns, names, stmt)
		if names[0] == "Engine" || names[0] == "Privilege" {
			types, err := rows.ColumnTypes()
			require.NoError(t, err)
			for _, typ := range types {
				require.Equal(t, "VARCHAR", typ.DatabaseTypeName(), typ.Name())
			}
		}
		var result [][]string
		for rows.Next() {
			values := make([]string, len(columns))
			dest := make([]any, len(columns))
			for i := range dest {
				dest[i] = &values[i]
			}
			require.NoError(t, rows.Scan(dest...))
			result = append(result, values)
		}
		require.NoError(t, rows.Err())
		require.NotEmpty(t, result, stmt)
		return result
	}
	missing := func(t *testing.T, ctx context.Context, conn *sql.Conn, stmt string, code uint16, state, message string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, stmt)
		var e *mysql.MySQLError
		require.ErrorAs(t, err, &e)
		require.Equal(t, code, e.Number)
		require.Equal(t, state, string(e.SQLState[:]))
		require.Contains(t, e.Message, message)
	}

	runShowMetaCase(t, "engines", func(t *testing.T, ctx context.Context) {
		conn := connect(t, ctx, "dump:111")
		columns := []string{"Engine", "Support", "Comment", "Transactions", "XA", "Savepoints"}
		engines := query(t, ctx, conn, "show engines", columns)
		require.Len(t, engines, 2)
		for i, row := range engines {
			require.Equal(t, [][]string{{"InnoDB", "DEFAULT"}, {"TAE", "YES"}}[i], row[:2])
			require.NotEmpty(t, row[2])
			require.Equal(t, []string{"YES", "NO", "YES"}, row[3:])
		}
		mustExecAll(t, ctx, conn, "prepare se from 'show storage engines'")
		require.Equal(t, engines, query(t, ctx, conn, "execute se", columns))
	})

	runShowMetaCase(t, "privileges", func(t *testing.T, ctx context.Context) {
		conn := connect(t, ctx, "dump:111")
		columns := []string{"Privilege", "Context", "Comment"}
		privileges := query(t, ctx, conn, "show privileges", columns)
		seen := make(map[string]bool)
		for _, row := range privileges {
			require.NotEmpty(t, row[1])
			require.NotEmpty(t, row[2])
			require.False(t, seen[row[0]], row[0])
			seen[row[0]] = true
		}
		for _, name := range []string{"Select", "Insert", "Update", "Delete", "Create", "Drop", "Alter", "Index",
			"Grant option", "References", "Create view", "Show view", "Execute", "Show databases",
			"Create user", "Super", "Process", "Reload", "File", "All"} {
			require.Contains(t, seen, name)
		}
		mustExecAll(t, ctx, conn, "prepare sp from 'show privileges'")
		require.Equal(t, privileges, query(t, ctx, conn, "execute sp", columns))
	})

	procedure := func(t *testing.T, ctx context.Context, conn *sql.Conn, stmt string) []string {
		t.Helper()
		rows := query(t, ctx, conn, stmt, []string{"Procedure", "sql_mode", "Create Procedure",
			"character_set_client", "collation_connection", "Database Collation"})
		require.Len(t, rows, 1)
		return rows[0]
	}
	runShowMetaCase(t, "procedure", func(t *testing.T, ctx context.Context) {
		conn := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, conn, "create database meta_db", "use meta_db", "set sql_mode = 'PIPES_AS_CONCAT'",
			"create procedure calc(in n int, out v int) 'begin set v = n + 17; end'", "set sql_mode = ''")
		got := procedure(t, ctx, conn, "show create procedure CaLc")
		require.Equal(t, []string{"calc", "PIPES_AS_CONCAT"}, got[:2])
		require.Equal(t, []string{"utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"}, got[3:])
		require.Contains(t, got[2], "set v = n + 17")
		mustExecAll(t, ctx, conn, "prepare unqualified from 'show create procedure calc'", "use information_schema",
			"prepare scp from 'show create procedure meta_db.calc'")
		require.Equal(t, got, procedure(t, ctx, conn, "execute unqualified"))
		require.Equal(t, got, procedure(t, ctx, conn, "execute scp"))
		mustExecAll(t, ctx, conn, "use meta_db", "drop procedure calc")
		missing(t, ctx, conn, "execute scp", 1305, "42000", "PROCEDURE meta_db.calc does not exist")
		mustExecAll(t, ctx, conn, got[2], "call calc(25, @v)")
		var v int
		require.NoError(t, conn.QueryRowContext(ctx, "select @v").Scan(&v))
		require.Equal(t, 42, v)
	})

	runShowMetaCase(t, "procedure_float_scales", func(t *testing.T, ctx context.Context) {
		conn := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, conn,
			"create procedure meta_db.float_scales("+
				"in f_plain float, "+
				"in f_omit float(8), "+
				"in f_zero float(8, 0), "+
				"inout f_pos float(8, 2), "+
				"in d_omit double(10), "+
				"out d_zero double(10, 0), "+
				"in d_pos double(10, 2), "+
				"in r_zero real(12, 0), "+
				"in fu_zero float(8, 0) unsigned, "+
				"in du_zero double(10, 0) unsigned zerofill, "+
				"in dec_omit decimal(10), "+
				"in dec_zero decimal(10, 0), "+
				"in dec_pos decimal(10, 2)"+
				") 'begin select 1; end'",
		)
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			mustExecAll(t, cleanup, conn, "drop procedure if exists meta_db.float_scales")
		})
		var origArgs string
		require.NoError(t, conn.QueryRowContext(ctx,
			"select args from mo_catalog.mo_stored_procedure where db = 'meta_db' and name = 'float_scales'").Scan(&origArgs))
		first := procedure(t, ctx, conn, "show create procedure meta_db.float_scales")
		for _, want := range []string{
			"in `f_plain` float,",
			"in `f_omit` float(8),",
			"in `f_zero` float(8, 0),",
			"inout `f_pos` float(8, 2),",
			"in `d_omit` double(10),",
			"out `d_zero` double(10, 0),",
			"in `d_pos` double(10, 2),",
			"in `r_zero` real(12, 0),",
			"in `fu_zero` float(8, 0) unsigned,",
			"in `du_zero` double(10, 0) unsigned zerofill,",
			"in `dec_omit` decimal(10),",
			"in `dec_zero` decimal(10),",
			"in `dec_pos` decimal(10, 2))",
		} {
			require.Contains(t, first[2], want, first[2])
		}
		mustExecAll(t, ctx, conn, "drop procedure meta_db.float_scales", first[2])
		second := procedure(t, ctx, conn, "show create procedure meta_db.float_scales")
		require.Equal(t, first, second)
		var replayedArgs string
		require.NoError(t, conn.QueryRowContext(ctx,
			"select args from mo_catalog.mo_stored_procedure where db = 'meta_db' and name = 'float_scales'").Scan(&replayedArgs))
		require.Equal(t, origArgs, replayedArgs)
	})

	hash := regexp.MustCompile(`\*[0-9a-fA-F]{40}`)
	user := func(t *testing.T, ctx context.Context, conn *sql.Conn, stmt, identity string) string {
		t.Helper()
		rows := query(t, ctx, conn, stmt, []string{"CREATE USER for " + strings.ReplaceAll(identity, "'", "")})
		require.Len(t, rows, 1)
		ddl := rows[0][0]
		require.False(t, hash.MatchString(ddl) || strings.Contains(ddl, "wire-secret"))
		require.Contains(t, strings.ToUpper(ddl), "CREATE USER "+strings.ToUpper(identity))
		return ddl
	}
	runShowMetaCase(t, "user", func(t *testing.T, ctx context.Context) {
		conn := connect(t, ctx, "dump:111")
		missing(t, ctx, conn, "show create user 'suspended'", 1396, "HY000", "Operation SHOW CREATE USER failed for")
		const identity = "'wire_locked'@'client.test'"
		mustExecAll(t, ctx, conn, "create user "+identity+" identified by 'wire-secret' account lock")
		ddl := user(t, ctx, conn, "show create user "+identity, identity)
		require.Contains(t, strings.ToUpper(ddl), "ACCOUNT LOCK")
		missing(t, ctx, conn, "show create user 'wire_locked'@'wrong.test'", 1396, "HY000", "Operation SHOW CREATE USER failed for")
		mustExecAll(t, ctx, conn, "drop user "+identity)
		missing(t, ctx, conn, "show create user "+identity, 1396, "HY000", "Operation SHOW CREATE USER failed for "+identity)
		mustExecAll(t, ctx, conn, ddl)
		require.Contains(t, strings.ToUpper(user(t, ctx, conn, "show create user "+identity, identity)), "ACCOUNT LOCK")
	})

	runShowMetaCase(t, "roles", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin, "create role meta_manager", "grant create user on account * to meta_manager",
			"create user meta_reader identified by 'wire-secret' default role meta_manager",
			"create user meta_other identified by 'wire-secret'", "create database meta_private",
			"create procedure meta_private.hidden_proc() 'begin select 71; end'")
		conn := connect(t, ctx, "sys#meta_reader#meta_manager:wire-secret")
		mustExecAll(t, ctx, conn, "set secondary role none", "prepare scu from 'show create user meta_other'")
		user(t, ctx, conn, "execute scu", "'meta_other'@'localhost'")
		mustExecAll(t, ctx, conn, "set role public")
		for _, stmt := range []string{"execute scu", "show create user meta_other"} {
			missing(t, ctx, conn, stmt, 1044, "42000", "Access denied")
		}
		missing(t, ctx, conn, "show create procedure meta_private.hidden_proc", 1305, "42000", "does not exist")
		for _, target := range []string{"current_user", "current_user()", "meta_reader", "'meta_reader'", "'meta_reader'@'localhost'"} {
			user(t, ctx, conn, "show create user "+target, "'meta_reader'@'localhost'")
		}
		prepared, err := conn.PrepareContext(ctx, "show create user current_user()")
		require.NoError(t, err)
		defer prepared.Close()
		var ddl string
		require.NoError(t, prepared.QueryRowContext(ctx).Scan(&ddl))
		require.Contains(t, ddl, "'meta_reader'@'localhost'")
		require.False(t, hash.MatchString(ddl) || strings.Contains(ddl, "wire-secret"))
	})

	runShowMetaCase(t, "tenant", func(t *testing.T, ctx context.Context) {
		sys := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, sys, "create account meta_peer admin_name 'admin' identified by '111'",
			"create database meta_shared", "create procedure meta_shared.p() 'begin select 11; end'",
			"create user meta_same identified by 'wire-secret' account lock")
		peer := connect(t, ctx, "meta_peer#admin#accountadmin:111")
		mustExecAll(t, ctx, peer, "create database meta_shared")
		missing(t, ctx, peer, "show create procedure meta_shared.p", 1305, "42000", "PROCEDURE meta_shared.p does not exist")
		missing(t, ctx, peer, "show create user meta_same", 1396, "HY000", "Operation SHOW CREATE USER failed for")
		mustExecAll(t, ctx, peer, "create procedure meta_shared.p() 'begin select 22; end'",
			"create user meta_same identified by 'wire-secret'")
		const stmt = "show create procedure meta_shared.p"
		require.Contains(t, procedure(t, ctx, peer, stmt)[2], "select 22")
		require.Contains(t, procedure(t, ctx, sys, stmt)[2], "select 11")
		const who = "'meta_same'@'localhost'"
		require.NotContains(t, strings.ToUpper(user(t, ctx, peer, "show create user meta_same", who)), "ACCOUNT LOCK")
		require.Contains(t, strings.ToUpper(user(t, ctx, sys, "show create user meta_same", who)), "ACCOUNT LOCK")
	})

	runShowMetaCase(t, "readonly", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "sys#root#moadmin:111")
		missing(t, ctx, admin, "show create procedure mysql.missing", 1305, "42000", "PROCEDURE mysql.missing does not exist")
		mustExecAll(t, ctx, admin, "prepare meta_missing from 'show create procedure mysql.missing'")
		missing(t, ctx, admin, "execute meta_missing", 1305, "42000", "PROCEDURE mysql.missing does not exist")
	})

	runShowMetaCase(t, "protected_database", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin, "create database meta_guarded",
			"create procedure meta_guarded.readable() 'begin select 7; end'",
			"create role meta_inspect", "grant connect on account * to meta_inspect",
			"grant create view on database meta_guarded to meta_inspect",
			"create user meta_inspector identified by 'fixture' default role meta_inspect",
			"set global protected_databases = 'meta_guarded'")
		reader := connect(t, ctx, "sys#meta_inspector#meta_inspect:fixture")
		mustExecAll(t, ctx, reader, "use meta_guarded")
		_, err := reader.ExecContext(ctx, "create procedure cannot_write() 'begin select 1; end'")
		require.Error(t, err)
		require.Contains(t, procedure(t, ctx, reader, "show create procedure readable")[2], "select 7")
	})

	runShowMetaCase(t, "definer_reuse", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin, "create database meta_history", "create role meta_author",
			"grant connect on account * to meta_author", "grant create view on database meta_history to meta_author",
			"create user meta_creator identified by 'oldpwd' default role meta_author")
		owner := connect(t, ctx, "sys#meta_creator#meta_author:oldpwd")
		mustExecAll(t, ctx, owner, "use meta_history", "create procedure earlier() 'begin select 809; end'")
		const stmt = "show create procedure meta_history.earlier"
		require.Contains(t, procedure(t, ctx, owner, stmt)[2], "select 809")
		id := func() int {
			var result int
			require.NoError(t, admin.QueryRowContext(ctx, "select user_id from mo_catalog.mo_user where user_name='meta_creator'").Scan(&result))
			return result
		}
		first := id()
		mustExecAll(t, ctx, admin, "drop user meta_creator", "create user meta_creator identified by 'newpwd'")
		require.NotEqual(t, first, id())
		replacement := connect(t, ctx, "sys#meta_creator#public:newpwd")
		mustExecAll(t, ctx, replacement, "prepare prior from '"+stmt+"'")
		for _, q := range []string{stmt, "execute prior"} {
			t.Run(q, func(t *testing.T) {
				missing(t, ctx, replacement, q, 1305, "42000", "PROCEDURE meta_history.earlier does not exist")
			})
		}
		require.Contains(t, procedure(t, ctx, admin, stmt)[2], "select 809")
	})

	runShowMetaCase(t, "diagnostics", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin, "create database meta_diag",
			"create procedure meta_diag.secret() 'begin select 1; end'",
			"create user meta_public identified by 'fixture'", "create user meta_existing identified by 'fixture'")
		reader := connect(t, ctx, "sys#meta_public#public:fixture")
		for _, tc := range []struct {
			stmt string
			code uint16
			msg  string
		}{
			{"show create procedure meta_diag.secret", 1305, "PROCEDURE meta_diag.secret does not exist"},
			{"show create procedure meta_diag.unknown_proc", 1305, "PROCEDURE meta_diag.unknown_proc does not exist"},
			{"show create user meta_existing", 1044, "Access denied"},
			{"show create user nobody_here", 1044, "Access denied"},
		} {
			t.Run(tc.stmt, func(t *testing.T) {
				missing(t, ctx, reader, tc.stmt, tc.code, "42000", tc.msg)
				rows := query(t, ctx, reader, "show errors", []string{"Level", "Code", "Message"})
				require.Equal(t, []string{"Error", fmt.Sprint(tc.code)}, rows[0][:2])
				require.Contains(t, rows[0][2], tc.msg)
			})
		}
	})

	runShowMetaCase(t, "revoke_and_drop", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin, "create database meta_live",
			"create procedure meta_live.live_p() 'begin select 17; end'",
			"create role meta_priv", "grant create user on account * to meta_priv",
			"grant create view on database meta_live to meta_priv",
			"create user meta_actor identified by 'fixture' default role meta_priv",
			"create user meta_subject identified by 'fixture'")
		actor := connect(t, ctx, "sys#meta_actor#meta_priv:fixture")
		mustExecAll(t, ctx, actor, "set secondary role none",
			"prepare live_u from 'show create user meta_subject'",
			"prepare live_p from 'show create procedure meta_live.live_p'")
		for _, tc := range []struct {
			name, stmt, privilege, drop string
			denied, absent              uint16
		}{
			{"user", "show create user meta_subject", "create user on account *", "drop user meta_subject", 1044, 1396},
			{"procedure", "show create procedure meta_live.live_p", "create view on database meta_live", "drop procedure meta_live.live_p", 1305, 1305},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec := "execute live_" + tc.name[:1]
				prepared, err := actor.PrepareContext(ctx, tc.stmt)
				require.NoError(t, err)
				defer prepared.Close()
				check := func(t *testing.T, code uint16) {
					t.Helper()
					for _, q := range []string{exec, "binary"} {
						t.Run(q, func(t *testing.T) {
							var rows *sql.Rows
							var err error
							if q == "binary" {
								rows, err = prepared.QueryContext(ctx)
							} else {
								rows, err = actor.QueryContext(ctx, q)
							}
							if rows != nil {
								defer rows.Close()
							}
							if code == 0 {
								require.NoError(t, err)
								require.True(t, rows.Next())
								require.NoError(t, rows.Err())
								return
							}
							var mysqlErr *mysql.MySQLError
							require.ErrorAs(t, err, &mysqlErr)
							require.Equal(t, code, mysqlErr.Number)
							state := "42000"
							if code == 1396 {
								state = "HY000"
							}
							require.Equal(t, state, string(mysqlErr.SQLState[:]))
						})
					}
				}
				check(t, 0)
				mustExecAll(t, ctx, admin, "revoke "+tc.privilege+" from meta_priv")
				check(t, tc.denied)
				mustExecAll(t, ctx, admin, "grant "+tc.privilege+" to meta_priv")
				check(t, 0)
				mustExecAll(t, ctx, admin, tc.drop)
				check(t, tc.absent)
			})
		}
	})

	runShowMetaCase(t, "unsupported_filters", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		for _, stmt := range []string{"show engines like 'absent'", "show storage engines where false", "show privileges ilike 'Select'"} {
			for _, q := range []string{stmt, "prepare invalid from '" + strings.ReplaceAll(stmt, "'", "''") + "'"} {
				t.Run(q, func(t *testing.T) { missing(t, ctx, admin, q, 1064, "42000", "syntax") })
			}
		}
	})

	port := cn.GetServiceConfig().CN.Frontend.Port
	internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
	testShowMetaAccount(t, connect, port, internal)
	testShowMetaPackets(t, port)
}

func runShowMetaCase(t *testing.T, name string, check func(*testing.T, context.Context)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		check(t, ctx)
	})
}
