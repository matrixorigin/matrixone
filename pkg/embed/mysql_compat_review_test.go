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

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

func reviewSQLDB(t *testing.T, cluster Cluster) *sql.DB {
	t.Helper()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	db.SetMaxIdleConns(0)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func TestTxnReadOnlyAssignmentSQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		db := reviewSQLDB(t, cluster)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		_, err := db.ExecContext(ctx, "create database read_only_assignment")
		require.NoError(t, err)
		defer func() {
			_, err := db.ExecContext(ctx, "drop database read_only_assignment")
			require.NoError(t, err)
		}()
		_, err = db.ExecContext(ctx, "create table read_only_assignment.t (id int primary key)")
		require.NoError(t, err)

		run := func(name string, test func(t *testing.T, exec func(string) error, conn *sql.Conn)) {
			t.Run(name, func(t *testing.T) {
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				defer conn.Close()
				exec := func(query string) error {
					_, err := conn.ExecContext(ctx, query)
					return err
				}
				require.NoError(t, exec("use read_only_assignment"))
				test(t, exec, conn)
			})
		}
		mysqlError := func(t *testing.T, err error, code uint16, state string) {
			t.Helper()
			var myErr *mysql.MySQLError
			require.ErrorAs(t, err, &myErr)
			require.Equal(t, code, myErr.Number)
			require.Equal(t, state, string(myErr.SQLState[:]))
		}
		checkDefaults := func(t *testing.T, conn *sql.Conn, want int) {
			t.Helper()
			var unqualified, session int
			require.NoError(t, conn.QueryRowContext(ctx, "select @@transaction_read_only, @@session.transaction_read_only").Scan(&unqualified, &session))
			require.Equal(t, want, unqualified)
			require.Equal(t, want, session)
		}
		run("nested CALL transaction assignment namespaces", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set session transaction_read_only=0, @local_seen=0"))
			require.NoError(t, exec("create procedure p_inner() 'begin declare transaction_read_only int default 7; set transaction_read_only=8; set @@session.transaction_read_only=1; set @local_seen=transaction_read_only; insert into t values (31); end'"))
			require.NoError(t, exec("create procedure p_outer() 'begin call p_inner(); end'"))
			require.NoError(t, exec("call p_outer()"))
			checkDefaults(t, conn, 1)
			var seen int
			require.NoError(t, conn.QueryRowContext(ctx, "select @local_seen").Scan(&seen))
			require.Equal(t, 8, seen)
			mysqlError(t, exec("insert into t values (32)"), 1792, "25006")
			require.NoError(t, exec("set session transaction_read_only=0"))
			require.NoError(t, exec("drop procedure p_inner"))
			require.NoError(t, exec("create procedure p_inner() 'begin declare transaction_read_only int default 7; set @local_seen=99, @@transaction_read_only=1; end'"))
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("call p_outer()"), 1568, "25001")
			require.NoError(t, exec("rollback"))
			checkDefaults(t, conn, 0)
			require.NoError(t, conn.QueryRowContext(ctx, "select @local_seen").Scan(&seen))
			require.Equal(t, 8, seen)
		})
		run("CALL DO and prepared SET retain explicit USING values", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("create procedure d() 'begin do @seen := 1; end'"))
			require.NoError(t, exec("call d()"))
			var seen int
			require.NoError(t, conn.QueryRowContext(ctx, "select @seen").Scan(&seen))
			require.Equal(t, 1, seen)
			require.NoError(t, exec("create table procedure_args(n int, b varbinary(8))"))
			require.NoError(t, exec("set @arg=42, @bytes=_binary X'00FF', @seen=0"))
			require.NoError(t, exec("create procedure bind_args() 'begin declare arg varchar(5) default ''local''; declare bytes int default 7; prepare d_arg from ''do @seen := ?''; execute d_arg using @arg; deallocate prepare d_arg; prepare s_arg from ''set @seen_bytes = ?''; execute s_arg using @bytes; deallocate prepare s_arg; prepare ins from ''insert into procedure_args values(?, ?)''; execute ins using @arg, @bytes; deallocate prepare ins; end'"))
			require.NoError(t, exec("call bind_args()"))
			var binary string
			require.NoError(t, conn.QueryRowContext(ctx, "select @seen, hex(@seen_bytes)").Scan(&seen, &binary))
			require.Equal(t, 42, seen)
			require.Equal(t, "00FF", binary)
			require.NoError(t, conn.QueryRowContext(ctx, "select n, hex(b) from procedure_args").Scan(&seen, &binary))
			require.Equal(t, 42, seen)
			require.Equal(t, "00FF", binary)

			require.NoError(t, exec("create sequence call_do_seq start with 10"))
			require.NoError(t, exec("create procedure do_next() 'begin do nextval(''call_do_seq''); end'"))
			require.NoError(t, exec("start transaction read only"))
			mysqlError(t, exec("call do_next()"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, conn.QueryRowContext(ctx, "select nextval('call_do_seq')").Scan(&seen))
			require.Equal(t, 10, seen)
		})

		run("read-only transaction blocks sequence mutations", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("create sequence s start with 1"))
			assertNextValue := func(want int) {
				t.Helper()
				var value int
				require.NoError(t, conn.QueryRowContext(ctx, "select nextval('s')").Scan(&value))
				require.Equal(t, want, value)
			}
			assertNextValue(1)
			require.NoError(t, exec("prepare p from 'select nextval(''s'')'"))
			require.NoError(t, exec("set @x = 7"))
			require.NoError(t, exec("create procedure ps() 'begin set @x=42, @y=nextval(''s''); end'"))
			require.NoError(t, exec("create temporary table tt (a int)"))
			require.NoError(t, exec("insert into tt values(1)"))
			require.NoError(t, exec("start transaction read only"))
			for _, probe := range []string{
				"select nextval('s')",
				"select setval('s', '10')",
				"set @x = nextval('s')",
				"do nextval('s')",
				"with c as (select nextval('s') as n) select n from c",
				"select (select setval('s', '10'))",
				"execute p",
			} {
				t.Run(probe, func(t *testing.T) {
					mysqlError(t, exec(probe), 1792, "25006")
					var one, current, last int
					require.NoError(t, conn.QueryRowContext(ctx, "select 1, currval('s'), lastval()").Scan(&one, &current, &last))
					require.Equal(t, 1, one)
					require.Equal(t, 1, current)
					require.Equal(t, 1, last)
				})
			}
			t.Run("rejects before evaluating earlier assignments", func(t *testing.T) {
				for _, probe := range []string{
					"set @x = 42, @y = nextval('s')",
					"do @x := 42, setval('s', '10')",
					"call ps()",
				} {
					mysqlError(t, exec(probe), 1792, "25006")
					var value int
					require.NoError(t, conn.QueryRowContext(ctx, "select @x").Scan(&value))
					require.Equal(t, 7, value, probe)
				}
			})
			for _, probe := range []string{
				"insert into tt select nextval('s') where false",
				"update tt set a=nextval('s')",
				"replace into tt values(setval('s','10'))",
			} {
				mysqlError(t, exec(probe), 1792, "25006")
			}
			var temporaryValue int
			require.NoError(t, conn.QueryRowContext(ctx, "select a from tt").Scan(&temporaryValue))
			require.Equal(t, 1, temporaryValue)
			// Unrelated writes still fail after the read probes, so the
			// sequence error did not end the original read-only transaction.
			mysqlError(t, exec("insert into t values (30)"), 1792, "25006")
			require.NoError(t, exec("commit"))
			require.NoError(t, exec("deallocate prepare p"))
			assertNextValue(2)
		})
		run("conflicting SET workspace modes", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set @x=7"))
			require.NoError(t, exec("prepare set_seq from 'set @x=?, @y=nextval(''s'')'"))
			require.NoError(t, exec("set @arg=42"))
			for _, tc := range []struct{ session, next, set string }{
				{"1", "write", "set @x=42, @y=nextval('s')"},
				{"0", "only", "set @x=42, @y=nextval('s')"},
				{"1", "write", "execute set_seq using @arg"},
				{"0", "only", "execute set_seq using @arg"},
			} {
				require.NoError(t, exec("set session transaction_read_only="+tc.session))
				require.NoError(t, exec("set transaction read "+tc.next))
				mysqlError(t, exec(tc.set), 1792, "25006")
				var value int
				require.NoError(t, conn.QueryRowContext(ctx, "select @x").Scan(&value))
				require.Equal(t, 7, value)
			}
			require.NoError(t, exec("set session transaction_read_only=0"))
			require.NoError(t, exec("set transaction read write"))
			require.NoError(t, exec("execute set_seq using @arg"))
			var value int
			require.NoError(t, conn.QueryRowContext(ctx, "select @x").Scan(&value))
			require.Equal(t, 42, value)
		})
		run("CALL assigns the explicit session variable", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set session transaction_read_only=0"))
			require.NoError(t, exec("create procedure set_ro() 'begin declare transaction_read_only int default 0; set @@session.transaction_read_only=1; end'"))
			require.NoError(t, exec("call set_ro()"))
			checkDefaults(t, conn, 1)
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (60)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("set session transaction_read_only=0"))
		})

		run("read-only SET rejects exclusive locks before assignments", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("create table perm_t (id int primary key, v int)"))
			require.NoError(t, exec("insert into perm_t values (1, 4096)"))
			require.NoError(t, exec("set session group_concat_max_len = 2048"))
			require.NoError(t, exec("set @a = 7, @b = 8"))
			require.NoError(t, exec("create procedure ps_lock() 'begin set @a = 1, @b = (select v from perm_t limit 1 for update); end'"))
			require.NoError(t, exec("start transaction read only"))
			for _, stmt := range []string{
				"set session group_concat_max_len = (select v from perm_t limit 1 for update)",
				"set @a = 1, @b = (select v from perm_t limit 1 for update)",
				"call ps_lock()",
			} {
				mysqlError(t, exec(stmt), 1792, "25006")
				var maxLen, a, b, value int
				require.NoError(t, conn.QueryRowContext(ctx, "select @@session.group_concat_max_len, @a, @b, v from perm_t where id=1").
					Scan(&maxLen, &a, &b, &value))
				require.Equal(t, 2048, maxLen, stmt)
				require.Equal(t, 7, a, stmt)
				require.Equal(t, 8, b, stmt)
				require.Equal(t, 4096, value, stmt)
			}

			// A writer on another connection must be able to update the row
			// while this transaction is still open.
			writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := db.ExecContext(writeCtx, "update read_only_assignment.perm_t set v=8192 where id=1")
			require.NoError(t, err)
			mysqlError(t, exec("insert into perm_t values (2, 4096)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
		})
		run("session mode preserves the active transaction", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("begin"))
			require.NoError(t, exec("insert into t values (20)"))
			require.NoError(t, exec("set session transaction_read_only = 1"))
			require.NoError(t, exec("rollback"))
			var rows int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t where id=20").Scan(&rows))
			require.Zero(t, rows)
			mysqlError(t, exec("insert into t values (20)"), 1792, "25006")
		})
		run("session-only statements preserve next mode", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set @@transaction_read_only = 1"))
			checkDefaults(t, conn, 0)
			require.NoError(t, exec("set @mode = 1"))
			require.NoError(t, exec("prepare probe from 'select 1'"))
			require.NoError(t, exec("deallocate prepare probe"))
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (21)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("insert into t values (21)"))
		})
		for _, scalar := range []string{"select case when 1=1 then 7 else 8 end", "do 1"} {
			run(scalar+" preserves the next transaction", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
				require.NoError(t, exec("set transaction read only"))
				if scalar == "do 1" {
					require.NoError(t, exec(scalar))
				} else {
					var value int
					require.NoError(t, conn.QueryRowContext(ctx, scalar).Scan(&value))
					require.Equal(t, 7, value)
				}
				require.NoError(t, exec("begin"))
				mysqlError(t, exec("insert into t values (26)"), 1792, "25006")
				require.NoError(t, exec("rollback"))
			})
		}
		for _, name := range []string{"transaction_read_only", "tx_read_only"} {
			run("session "+name+" replaces the pending mode", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
				require.NoError(t, exec("set transaction read write"))
				require.NoError(t, exec("set session "+name+"=1"))
				checkDefaults(t, conn, 1)
				require.NoError(t, exec("begin"))
				mysqlError(t, exec("insert into t values (27)"), 1792, "25006")
				require.NoError(t, exec("set session "+name+"='OFF'"))
				mysqlError(t, exec("insert into t values (27)"), 1792, "25006")
				require.NoError(t, exec("rollback"))
			})
		}
		run("table read consumes next mode", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set @@transaction_read_only = 1"))
			var rows int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t").Scan(&rows))
			require.NoError(t, exec("insert into t values (22)"))
		})
		run("binary statement close preserves next mode", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			func() {
				stmt, err := conn.PrepareContext(ctx, "set @@transaction_read_only = 1")
				require.NoError(t, err)
				defer func() { require.NoError(t, stmt.Close()) }()
				_, err = stmt.ExecContext(ctx)
				require.NoError(t, err)
			}()
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (23)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("insert into t values (23)"))
		})
		run("session alias", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set session tx_read_only = 1"))
			checkDefaults(t, conn, 1)
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (24)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("set session transaction_read_only = 0"))
			var alias int
			require.NoError(t, conn.QueryRowContext(ctx, "select @@session.tx_read_only").Scan(&alias))
			require.Zero(t, alias)
		})
		run("empty transaction consumes the setting", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set @@transaction_read_only = 1"))
			require.NoError(t, exec("begin"))
			require.NoError(t, exec("commit"))
			require.NoError(t, exec("insert into t values (1)"))
			checkDefaults(t, conn, 0)
		})
		run("read-only transaction and rollback", func(t *testing.T, exec func(string) error, _ *sql.Conn) {
			require.NoError(t, exec("set @@transaction_read_only = 1"))
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (2)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("insert into t values (2)"))
		})
		run("active transaction rejects the entire SET", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("begin"))
			require.NoError(t, exec("insert into t values (3)"))
			mysqlError(t, exec("set @@transaction_read_only = 1"), 1568, "25001")
			mysqlError(t, exec("set transaction read only"), 1568, "25001")
			mysqlError(t, exec("set @changed = 1, autocommit = 0, @@transaction_read_only = 1"), 1568, "25001")
			var changed sql.NullInt64
			var autocommit int
			require.NoError(t, conn.QueryRowContext(ctx, "select @changed, @@autocommit").Scan(&changed, &autocommit))
			require.False(t, changed.Valid)
			require.Equal(t, 1, autocommit)
			var rows int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t where id = 3").Scan(&rows))
			require.Equal(t, 1, rows)
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("insert into t values (3)"))
		})
		for i, target := range []string{"session transaction_read_only", "@@session.transaction_read_only", "transaction_read_only"} {
			run(target+" persists and supports one-shot overrides", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
				require.NoError(t, exec("set "+target+" = 1"))
				require.NoError(t, exec("begin"))
				require.NoError(t, exec("commit"))
				insert := fmt.Sprintf("insert into t values (%d)", 10+i)
				mysqlError(t, exec(insert), 1792, "25006")
				require.NoError(t, exec("set @@transaction_read_only = 0"))
				require.NoError(t, exec("begin"))
				require.NoError(t, exec(insert))
				require.NoError(t, exec("commit"))
				mysqlError(t, exec("insert into t values (4)"), 1792, "25006")
				checkDefaults(t, conn, 1)
			})
		}
		run("invalid values preserve the pending read-only mode", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set @@transaction_read_only = on"))
			mysqlError(t, exec("set @changed = 1, @@transaction_read_only = 2"), 1231, "42000")
			mysqlError(t, exec("set @@transaction_read_only = 'bad'"), 1231, "42000")
			require.Error(t, exec("set @@transaction_read_only = 0, autocommit = 'bad'"))
			require.NoError(t, exec("begin"))
			var changed sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select @changed").Scan(&changed))
			require.False(t, changed.Valid)
			mysqlError(t, exec("insert into t values (5)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("insert into t values (5)"))
		})
		run("mixed SET and implicit transaction", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set @a = 7, @@transaction_read_only = true, autocommit = 0"))
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (6)"), 1792, "25006")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("insert into t values (6)"))
			var a int
			require.NoError(t, conn.QueryRowContext(ctx, "select @a").Scan(&a))
			require.Equal(t, 7, a)
			require.NoError(t, exec("rollback"))
		})
		run("DEFAULT resolves the global value", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("set session transaction_read_only = 1"))
			require.NoError(t, exec("set @@transaction_read_only = default"))
			require.NoError(t, exec("begin"))
			require.NoError(t, exec("insert into t values (7)"))
			require.NoError(t, exec("rollback"))
			checkDefaults(t, conn, 1)
		})
		run("binary and text prepared SET", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			stmt, err := conn.PrepareContext(ctx, "set @@tx_read_only = ?")
			require.NoError(t, err)
			defer stmt.Close()
			_, err = stmt.ExecContext(ctx, 1)
			require.NoError(t, err)
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (8)"), 1792, "25006")
			_, err = stmt.ExecContext(ctx, 0)
			mysqlError(t, err, 1568, "25001")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("prepare ro from 'set @@transaction_read_only = ?'"))
			require.NoError(t, exec("set @mode = 1"))
			require.NoError(t, exec("execute ro using @mode"))
			require.NoError(t, exec("begin"))
			mysqlError(t, exec("insert into t values (8)"), 1792, "25006")
			mysqlError(t, exec("execute ro using @mode"), 1568, "25001")
			require.NoError(t, exec("rollback"))
			require.NoError(t, exec("insert into t values (8)"))
		})
		run("global modes and alias", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				defer cancel()
				_, err := db.ExecContext(cleanup, "set global transaction read write")
				require.NoError(t, err)
			})
			checkGlobal := func(want int) {
				var canonical, alias int
				require.NoError(t, conn.QueryRowContext(ctx, "select @@global.transaction_read_only, @@global.tx_read_only").Scan(&canonical, &alias))
				require.Equal(t, want, canonical)
				require.Equal(t, want, alias)
			}
			require.NoError(t, exec("set global transaction read only"))
			checkGlobal(1)
			fresh, err := db.Conn(ctx)
			require.NoError(t, err)
			defer fresh.Close()
			checkDefaults(t, fresh, 1)
			_, err = fresh.ExecContext(ctx, "insert into read_only_assignment.t values (25)")
			mysqlError(t, err, 1792, "25006")
			require.NoError(t, exec("set global tx_read_only = 0"))
			checkGlobal(0)
			require.NoError(t, exec("set global tx_read_only = 1"))
			checkGlobal(1)
			for _, name := range []string{"transaction_read_only", "tx_read_only"} {
				for _, access := range []struct {
					sql   string
					value int
				}{{"ON", 1}, {"'OFF'", 0}, {"TRUE", 1}, {"FALSE", 0}, {"1", 1}, {"0", 0}} {
					require.NoError(t, exec("set global "+name+"="+access.sql))
					checkGlobal(access.value)
					require.NoError(t, exec("set session "+name+"="+access.sql))
					checkDefaults(t, conn, access.value)
					require.NoError(t, exec("set @@"+name+"="+access.sql))
					require.NoError(t, exec("begin"))
					err := exec("insert into t values (28)")
					if access.value == 1 {
						mysqlError(t, err, 1792, "25006")
					} else {
						require.NoError(t, err)
					}
					require.NoError(t, exec("rollback"))
				}
				for _, target := range []string{"global " + name, "session " + name, "@@" + name} {
					mysqlError(t, exec("set "+target+"='bad'"), 1231, "42000")
				}
			}
			require.NoError(t, exec("set global transaction read write"))
			checkGlobal(0)
		})
	})
}

func TestReconstructionPreservesLegacyExpressionsSQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		db := reviewSQLDB(t, cluster)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		const database = "legacy_schema_expr"
		exec("create database " + database)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_, err := conn.ExecContext(cleanup, "drop database "+database)
			require.NoError(t, err)
		}()
		exec("use " + database)
		exec("set time_zone='+00:00'")
		exec("set sql_mode='STRICT_TRANS_TABLES'")

		t.Run("renamed CHECK input keeps its identity", func(t *testing.T) {
			exec("create table rename_check(a int, constraint ck check(a>0))")
			exec("alter table rename_check algorithm=copy, rename column a to b, add column a int first")
			_, err := conn.ExecContext(ctx, "insert into rename_check(b,a) values(-1,1)")
			var myErr *mysql.MySQLError
			require.ErrorAs(t, err, &myErr)
			require.EqualValues(t, 3819, myErr.Number)
			exec("insert into rename_check(b,a) values(1,-1)")
			var table, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table rename_check").Scan(&table, &ddl))
			require.Contains(t, ddl, "CHECK (`b` > 0)")
			_, err = conn.ExecContext(ctx, "alter table rename_check algorithm=copy, drop column b, add column b int")
			require.ErrorContains(t, err, "references a dropped column")
		})
		t.Run("CHANGE rebinds the generated overload", func(t *testing.T) {
			exec("create table retype_generated(d double, dt datetime(6) generated always as (from_unixtime(d)) stored)")
			exec("insert into retype_generated(d) values(2)")
			exec("alter table retype_generated algorithm=copy, change column d d bigint")
			exec("insert into retype_generated(d) values(10)")
			rows, err := conn.QueryContext(ctx, "select dt from retype_generated order by d")
			require.NoError(t, err)
			defer rows.Close()
			var got []string
			for rows.Next() {
				var dt string
				require.NoError(t, rows.Scan(&dt))
				got = append(got, dt)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"1970-01-01 00:00:02.000000", "1970-01-01 00:00:10.000000"}, got)
		})

		t.Run("INPLACE CHECK rename survives COPY retype", func(t *testing.T) {
			for _, table := range []string{"empty_check", "populated_check"} {
				exec("create table " + table + "(a int, constraint ck check(a>0))")
				if table == "populated_check" {
					exec("insert into " + table + " values(3)")
				}
				exec("alter table " + table + " algorithm=inplace, rename column a to b")
				var name, ddl string
				require.NoError(t, conn.QueryRowContext(ctx, "show create table "+table).Scan(&name, &ddl))
				require.Contains(t, ddl, "CHECK (`b` > 0)")
				exec("alter table " + table + " algorithm=copy, change column b b bigint, add column a int")
				_, err := conn.ExecContext(ctx, "insert into "+table+"(b,a) values(-1,1)")
				var myErr *mysql.MySQLError
				require.ErrorAs(t, err, &myErr)
				require.EqualValues(t, 3819, myErr.Number)
				exec("insert into " + table + "(b,a) values(1,-1)")
				if table == "populated_check" {
					var count int
					require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+table+" where b=3").Scan(&count))
					require.Equal(t, 1, count)
				}
			}
		})
		for _, tc := range []struct {
			name, columns string
			alter         [2]string
			query, want   string
		}{
			{"generated_rename", "a int,b int,g int generated always as (a+1) stored",
				[2]string{"rename column g to h", "change column a a int after b"}, "select group_concat(h order by a) from ", "8,9"},
			{"generated_add", "a int,b int",
				[2]string{"add column g int generated always as (a+1) stored", "change column a a int after b"}, "select group_concat(k order by a) from ", "9,10"},
			{"generated_chain", "a int,b int,g int generated always as (a+1) stored,k int generated always as (g+1) stored",
				[2]string{"change column g g int generated always as (a+2) stored", "change column a a int after b"}, "select group_concat(k order by a) from ", "10,11"},
			{"generated_retype", "a double,b int,dt datetime(6) generated always as (from_unixtime(a)) stored",
				[2]string{"rename column dt to stamp", "change column a a bigint"}, "select group_concat(stamp order by a) from ", "1970-01-01 00:00:07,1970-01-01 00:00:08"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for i := range tc.alter {
					table := fmt.Sprintf("%s_%d", tc.name, i)
					exec("create table " + table + "(" + tc.columns + ")")
					exec("insert into " + table + "(a,b) values(7,99)")
					options := tc.alter[i] + ", " + tc.alter[1-i]
					if tc.name == "generated_add" {
						options += ", add column k int generated always as (g+1) stored"
					}
					exec("alter table " + table + " algorithm=copy, " + options)
					exec("insert into " + table + "(a,b) values(8,199)")
					var got string
					require.NoError(t, conn.QueryRowContext(ctx, tc.query+table).Scan(&got))
					require.Equal(t, tc.want, got)
				}
			})
		}

		t.Run("UNIX_TIMESTAMP agrees across SQL parameter paths", func(t *testing.T) {
			const preEpoch = "1969-12-31 23:59:59"
			exec("set @epoch_probe='" + preEpoch + "'")
			var literal, variable, prepared, invalid, nullValue sql.NullFloat64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select unix_timestamp('"+preEpoch+"'), unix_timestamp(@epoch_probe), unix_timestamp(?), unix_timestamp('invalid'), unix_timestamp(NULL)", preEpoch).
				Scan(&literal, &variable, &prepared, &invalid, &nullValue))
			want := sql.NullFloat64{Valid: true}
			require.Equal(t, want, literal)
			require.Equal(t, want, variable)
			require.Equal(t, want, prepared)
			require.False(t, invalid.Valid)
			require.False(t, nullValue.Valid)
		})

		// Seed catalog trees using the v4.2.9 function IDs while retaining the
		// original CREATE text. All subsequent rebuilds use the regular SQL paths.
		double := plan.Type{Id: int32(types.T_float64)}
		text := plan.Type{Id: int32(types.T_varchar), Width: 10}
		date := plan.Type{Id: int32(types.T_datetime), Scale: 6}
		signed := plan.Type{Id: int32(types.T_int64)}
		ref := func(pos int32, typ plan.Type) *plan.Expr {
			return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
		}
		call := func(name string, id, overload int32, typ plan.Type, args ...*plan.Expr) *plan.Expr {
			return &plan.Expr{Typ: typ, Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: name, Obj: function.EncodeOverloadID(id, overload)}, Args: args,
			}}}
		}
		dt := call("from_unixtime", function.FROM_UNIXTIME, 2, date, ref(1, double))
		n := call("cast", function.CAST, 1, signed, ref(2, text), &plan.Expr{Typ: signed, Expr: &plan.Expr_T{T: &plan.TargetType{}}})
		dateCheck, err := sqlplan.BindFuncExprImplByPlanExpr(ctx, "isnull", []*plan.Expr{dt})
		require.NoError(t, err)
		numberCheck, err := sqlplan.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{n, {
			Typ: signed, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 5}}},
		}})
		require.NoError(t, err)
		legacy := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "pad"}, {Name: "d"}, {Name: "v"},
				{Name: "dt", GeneratedCol: &plan.GeneratedCol{Expr: dt, IsStored: true, OriginString: "from_unixtime(d)"}},
				{Name: "n", GeneratedCol: &plan.GeneratedCol{Expr: n, IsStored: true, OriginString: "cast(v as signed)"}},
			},
			Checks: []*plan.CheckDef{
				{Name: "date_check", OriginSql: "from_unixtime(d) is null", Check: dateCheck},
				{Name: "number_check", OriginSql: "cast(v as signed) = 5", Check: numberCheck},
			},
		}
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
		t.Run("released UNIX_TIMESTAMP DEFAULT overloads", func(t *testing.T) {
			const preEpoch = "1969-12-31 23:59:59"
			const preEpochFraction = "1969-12-31 23:59:59.500000"
			const epoch = "1970-01-01 00:00:00.000000"
			const stmt = "create table %s (id int primary key, " +
				"ts bigint default (unix_timestamp(cast('" + preEpoch + "' as timestamp))), " +
				"whole bigint default (unix_timestamp('" + preEpoch + "')), " +
				"pre_fraction decimal(38,6) not null default (unix_timestamp('" + preEpochFraction + "')), " +
				"fraction decimal(38,6) default (unix_timestamp('" + epoch + "')))"
			tsType := plan.Type{Id: int32(types.T_timestamp)}
			decimal := plan.Type{Id: int32(types.T_decimal128), Width: 38, Scale: 6}
			ts := &plan.Expr{Typ: tsType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_Timestampval{Timestampval: int64(types.UnixToTimestamp(-1))},
			}}}
			preEpochText := sqlplan.MakePlan2StringConstExprWithType(preEpoch)
			preEpochFractionText := sqlplan.MakePlan2StringConstExprWithType(preEpochFraction)
			epochText := sqlplan.MakePlan2StringConstExprWithType(epoch)
			intSelector := &plan.Expr{Typ: signed, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{}}}}
			decimalSelector := &plan.Expr{Typ: decimal, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
			// Install the released physical plans so INSERT has to execute the
			// catalog IDs without using the fresh binder.
			defaults := map[string]*plan.Default{
				"ts": {NullAbility: true, OriginString: "unix_timestamp(cast('" + preEpoch + "' as timestamp))",
					Expr: call("unix_timestamp", function.UNIX_TIMESTAMP, 1, signed, ts)},
				"whole": {NullAbility: true, OriginString: "unix_timestamp('" + preEpoch + "')",
					Expr: call("unix_timestamp", function.UNIX_TIMESTAMP, 2, signed, preEpochText, intSelector)},
				"pre_fraction": {NullAbility: false, OriginString: "unix_timestamp('" + preEpochFraction + "')",
					Expr: call("unix_timestamp", function.UNIX_TIMESTAMP, 3, decimal, preEpochFractionText, decimalSelector)},
				"fraction": {NullAbility: true, OriginString: "unix_timestamp('" + epoch + "')",
					Expr: call("unix_timestamp", function.UNIX_TIMESTAMP, 3, decimal, epochText, decimalSelector)},
			}
			res, err := internal.Exec(defines.AttachAccountId(ctx, 0), fmt.Sprintf(stmt, "old_unix"),
				executor.Options{}.WithDatabase(database).WithWaitCommittedLogApplied().
					WithStatementOption(executor.StatementOption{}.WithInheritedDefaults(defaults)))
			require.NoError(t, err)
			res.Close()
			check := func(table string, id int, valid bool) {
				t.Helper()
				exec(fmt.Sprintf("insert into %s(id) values(%d)", table, id))
				var ts, whole sql.NullInt64
				var preFraction, fraction sql.NullString
				require.NoError(t, conn.QueryRowContext(ctx, "select ts,whole,pre_fraction,fraction from "+table+" where id=?", id).Scan(&ts, &whole, &preFraction, &fraction))
				require.Equal(t, sql.NullInt64{Valid: valid}, ts)
				require.Equal(t, sql.NullInt64{Valid: valid}, whole)
				if valid {
					require.Equal(t, sql.NullString{Valid: true, String: "0.000000"}, preFraction)
					require.Equal(t, sql.NullString{Valid: true, String: "0.000000"}, fraction)
				} else {
					require.Equal(t, sql.NullString{Valid: true, String: "18446744073709.051616"}, preFraction)
					require.False(t, fraction.Valid)
				}
			}
			check("old_unix", 1, false)
			exec("create table like_unix like old_unix")
			check("like_unix", 1, false)
			exec("alter table old_unix algorithm=copy, add column pad int")
			check("old_unix", 2, false)
			exec("truncate table old_unix")
			check("old_unix", 3, false)
			exec(fmt.Sprintf(stmt, "fresh_unix"))
			check("fresh_unix", 1, true)
		})

		createBoundTable := func(name, partition string) {
			t.Helper()
			res, err := internal.Exec(defines.AttachAccountId(ctx, 0), "create table "+name+"(pad int, d double, v varchar(10), "+
				"dt datetime(6) generated always as (from_unixtime(d)) stored, "+
				"n bigint generated always as (cast(v as signed)) stored, "+
				"constraint date_check check (from_unixtime(d) is null), constraint number_check check (cast(v as signed)=5))"+partition,
				executor.Options{}.WithDatabase(database).WithWaitCommittedLogApplied().
					WithStatementOption(executor.StatementOption{}.WithInheritedExpressions(legacy)))
			require.NoError(t, err)
			res.Close()
		}
		createBoundTable("g", "")

		check := func(table, dateColumn string) {
			t.Helper()
			exec("insert into " + table + "(d,v) values(32536771199.5,'5x')")
			var dt sql.NullString
			var value int64
			require.NoError(t, conn.QueryRowContext(ctx, "select "+dateColumn+", n from "+table).Scan(&dt, &value))
			require.False(t, dt.Valid)
			require.EqualValues(t, 5, value)
			_, err := conn.ExecContext(ctx, "insert into "+table+"(d,v) values(32536771199.5,'4x')")
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 3819, mysqlErr.Number)
		}
		check("g", "dt")
		exec("create table copied like g")
		check("copied", "dt")
		exec("truncate table g")
		check("g", "dt")
		for _, alter := range []string{
			"add column extra int", "rename column dt to renamed",
			"modify column pad int after n", "drop column pad, add column pad int first",
		} {
			exec("delete from g")
			exec("alter table g algorithm=copy, " + alter)
			column := "dt"
			if alter != "add column extra int" {
				column = "renamed"
			}
			check("g", column)
		}
		t.Run("HASH and KEY repartitioning", func(t *testing.T) {
			createBoundTable("partitioned_g", " partition by hash(pad) partitions 2")
			check("partitioned_g", "dt")
			for _, partition := range []string{"key(pad) partitions 3", "hash(pad) partitions 4"} {
				exec("alter table partitioned_g partition by " + partition)
				var value int64
				require.NoError(t, conn.QueryRowContext(ctx, "select n from partitioned_g").Scan(&value))
				require.EqualValues(t, 5, value)
				exec("delete from partitioned_g")
				check("partitioned_g", "dt")
			}
		})

		exec("truncate table g")
		exec("alter table g algorithm=copy, modify column n bigint generated always as (cast(concat(v,'') as signed)) stored first")
		_, err = conn.ExecContext(ctx, "insert into g(d,v) values(32536771199.5,'5x')")
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1292, mysqlErr.Number)
	})
}

type sleepKillCase struct {
	name, query, setup string
	binary             bool
	args               []any
}

func TestSleepArithmeticKilledSQL(t *testing.T) {
	testStandaloneSleepKill(t, []sleepKillCase{
		{name: "text", query: "select sleep(2 + 3)"},
		{name: "prepared constant", query: "select sleep(2 + 3)", binary: true},
		{name: "prepared parameters", query: "select sleep(? + ?)", binary: true, args: []any{2, 3}},
	})
}

func TestSleepVariableKilledSQL(t *testing.T) {
	testStandaloneSleepKill(t, []sleepKillCase{
		{name: "user variable", setup: "set @d=60", query: "select sleep(@d)"},
	})
}

func testStandaloneSleepKill(t *testing.T, cases []sleepKillCase) {
	t.Helper()
	RunBaseClusterTests(t, func(cluster Cluster) {
		db := reviewSQLDB(t, cluster)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		killer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer killer.Close()

		var id uint32
		require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&id))
		const sleepPoint = "sleepSeconds_wait"
		const waiters = "sleepSeconds_waiters"
		if fault.Enable() {
			defer fault.Disable()
		}
		require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, sleepPoint, false))
		defer func() {
			removed, err := fault.RemoveFaultPoint(context.WithoutCancel(ctx), waiters)
			require.NoError(t, err)
			require.True(t, removed)
		}()

		for _, tt := range cases {
			t.Run(tt.name, func(t *testing.T) {
				if tt.setup != "" {
					_, err := conn.ExecContext(ctx, tt.setup)
					require.NoError(t, err)
				}
				query := func(ctx context.Context) (*sql.Rows, error) {
					return conn.QueryContext(ctx, tt.query)
				}
				if tt.binary {
					stmt, err := conn.PrepareContext(ctx, tt.query)
					require.NoError(t, err)
					defer stmt.Close()
					query = func(ctx context.Context) (*sql.Rows, error) {
						return stmt.QueryContext(ctx, tt.args...)
					}
				}

				require.NoError(t, fault.AddFaultPoint(ctx, sleepPoint, ":::", "wait", 0, "", false))
				removed := false
				defer func() {
					if !removed {
						_, _ = fault.RemoveFaultPoint(context.WithoutCancel(ctx), sleepPoint)
					}
				}()
				queryCtx, cancelQuery := context.WithCancel(ctx)
				defer cancelQuery()
				type result struct {
					rows []int
					err  error
				}
				resultCh := make(chan result, 1)
				go func() {
					rows, err := query(queryCtx)
					if err != nil {
						resultCh <- result{err: err}
						return
					}
					defer rows.Close()
					var values []int
					for rows.Next() {
						var value int
						if err := rows.Scan(&value); err != nil {
							resultCh <- result{err: err}
							return
						}
						values = append(values, value)
					}
					resultCh <- result{rows: values, err: rows.Err()}
				}()
				require.Eventually(t, func() bool {
					n, _, ok := fault.TriggerFault(waiters)
					return ok && n == 1
				}, 5*time.Second, 10*time.Millisecond)
				_, err := killer.ExecContext(ctx, fmt.Sprintf("kill query %d", id))
				require.NoError(t, err)
				removed, err = fault.RemoveFaultPoint(ctx, sleepPoint)
				require.NoError(t, err)
				require.True(t, removed)
				select {
				case got := <-resultCh:
					require.NoError(t, got.err)
					require.Equal(t, []int{1}, got.rows)
				case <-queryCtx.Done():
					require.NoError(t, queryCtx.Err())
				}
			})
		}
	})
}

func TestJSONPathEscapedMemberPreparedSQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		db := reviewSQLDB(t, cluster)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		stmt, err := db.PrepareContext(ctx, `select json_array_append('{"a/b":[1]}', ?, 2)`)
		require.NoError(t, err)
		defer stmt.Close()
		var result string
		require.NoError(t, stmt.QueryRowContext(ctx, `$."a\/b"`).Scan(&result))
		require.Equal(t, `{"a/b": [1, 2]}`, result)
	})
}
