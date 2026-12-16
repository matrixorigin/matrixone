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
				} {
					mysqlError(t, exec(probe), 1792, "25006")
					var value int
					require.NoError(t, conn.QueryRowContext(ctx, "select @x").Scan(&value))
					require.Equal(t, 7, value, probe)
				}
			})
			// Unrelated writes still fail after the read probes, so the
			// sequence error did not end the original read-only transaction.
			mysqlError(t, exec("insert into t values (30)"), 1792, "25006")
			require.NoError(t, exec("commit"))
			require.NoError(t, exec("deallocate prepare p"))
			assertNextValue(2)
		})
		run("session mode preserves the active transaction", func(t *testing.T, exec func(string) error, conn *sql.Conn) {
			require.NoError(t, exec("begin"))
			require.NoError(t, exec("insert into t values (20)"))
			require.NoError(t, exec("set session transaction_read_only = 1"))
			require.NoError(t, exec("rollback"))
			var rows int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t").Scan(&rows))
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
			require.NoError(t, exec("set global transaction read write"))
			checkGlobal(0)
		})
	})
}

func TestSleepArithmeticKilledSQL(t *testing.T) {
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
		require.True(t, fault.Enable())
		defer fault.Disable()
		require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, sleepPoint, false))

		for _, tt := range []struct {
			name, query string
			binary      bool
			args        []any
		}{
			{name: "text", query: "select sleep(2 + 3)"},
			{name: "prepared constant", query: "select sleep(2 + 3)", binary: true},
			{name: "prepared parameters", query: "select sleep(? + ?)", binary: true, args: []any{2, 3}},
		} {
			t.Run(tt.name, func(t *testing.T) {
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
						_, _ = fault.RemoveFaultPoint(ctx, sleepPoint)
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
