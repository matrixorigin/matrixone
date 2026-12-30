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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMultiAssignmentSetOverMySQLProtocol(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		// Each case starts on a new physical connection. Within a case all
		// commands, including queries after an error, run on that connection.
		db.SetMaxIdleConns(0)

		withConn := func(t *testing.T, run func(context.Context, *sql.Conn)) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			run(ctx, conn)
		}
		exec := func(t *testing.T, ctx context.Context, conn *sql.Conn, statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		check := func(t *testing.T, ctx context.Context, conn *sql.Conn, predicate string) {
			t.Helper()
			var got sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select "+predicate).Scan(&got), predicate)
			require.Equal(t, sql.NullInt64{Int64: 1, Valid: true}, got, predicate)
		}
		checkError := func(t *testing.T, err error) {
			t.Helper()
			var serverErr *mysql.MySQLError
			require.ErrorAs(t, err, &serverErr, "expected a SQL error from the server")
		}

		t.Run("text_fresh_and_initialized", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				var a int64
				var b sql.NullInt64
				exec(t, ctx, conn, "set @a = 1, @b = @a + 1")
				require.NoError(t, conn.QueryRowContext(ctx, "select @a, @b").Scan(&a, &b))
				require.Equal(t, int64(1), a)
				assert.False(t, b.Valid, "expected NULL, got %d", b.Int64)
				exec(t, ctx, conn, "set @a = 3, @b = @a + 1")
				require.NoError(t, conn.QueryRowContext(ctx, "select @a, @b").Scan(&a, &b))
				require.Equal(t, int64(3), a)
				require.Equal(t, sql.NullInt64{Int64: 2, Valid: true}, b)
				exec(t, ctx, conn, "set @a = @b, @A = @a + 1, @b = @a + 2, @c = @b + 3")
				check(t, ctx, conn, "@a = 4 and @b = 5 and @c = 5")
			})
		})
		t.Run("text_pagination", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				exec(t, ctx, conn, "set @page = 2, @size = 2, @rn = (@page - 1) * @size")
				check(t, ctx, conn, "@page = 2 and @size = 2 and @rn is null")
				exec(t, ctx, conn, "set @page = 3, @rn = (@page - 1) * @size")
				check(t, ctx, conn, "@page = 3 and @size = 2 and @rn = 2")
			})
		})
		t.Run("text_null_and_order", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				// A forward reference still reads the previous value, if any.
				exec(t, ctx, conn, "set @before = @future + 1, @future = 8")
				check(t, ctx, conn, "@before is null and @future = 8")
				exec(t, ctx, conn, "set @before = @future + 1, @future = 9")
				check(t, ctx, conn, "@before = 9 and @future = 9")
				exec(t, ctx, conn, "set @a = 4, @b = 2")
				exec(t, ctx, conn, "set @a = NULL, @b = @a + 5, @c = @a")
				check(t, ctx, conn, "@a is null and @b = 9 and @c = 4")
				exec(t, ctx, conn, "set @a = 0, @b = @a + 5")
				check(t, ctx, conn, "@a = 0 and @b is null and @c = 4")
			})
		})
		t.Run("text_error_isolation", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				exec(t, ctx, conn, "set @a = 7, @b = 8")
				exec(t, ctx, conn, "set session lock_wait_timeout = 17")
				_, err := conn.ExecContext(ctx, "set @a = 99, @fresh = @a + 1, session lock_wait_timeout = 18, @b = cast('invalid_json' as json)")
				checkError(t, err)
				check(t, ctx, conn, "@a = 7 and @b = 8 and @fresh is null and @@lock_wait_timeout = 18")
				exec(t, ctx, conn, "set @b = @a + 5, @a = 10")
				check(t, ctx, conn, "@a = 10 and @b = 12 and @fresh is null")
			})
		})
		t.Run("text_system_validation_error", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				exec(t, ctx, conn, "set @a = 7, @b = 8")
				exec(t, ctx, conn, "set session lock_wait_timeout = 17")
				_, err := conn.ExecContext(ctx, "set @a = 99, session lock_wait_timeout = 18, @b = 100, session lock_wait_timeout = 'invalid'")
				checkError(t, err)
				check(t, ctx, conn, "@a = 7 and @b = 8 and @@lock_wait_timeout = 18")
				exec(t, ctx, conn, "set session lock_wait_timeout = 19, @a = @@lock_wait_timeout")
				check(t, ctx, conn, "@a = 19 and @b = 8 and @@lock_wait_timeout = 19")
			})
		})
		t.Run("transaction_rollback", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				// Successful user-variable assignments are session state and
				// survive a normal SQL transaction rollback.
				exec(t, ctx, conn, "set @a = 7")
				exec(t, ctx, conn, "begin")
				exec(t, ctx, conn, "set @a = 10, @b = @a + 5")
				exec(t, ctx, conn, "rollback")
				check(t, ctx, conn, "@a = 10 and @b = 12")
			})
		})
		t.Run("sql_prepare_execute", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				exec(t, ctx, conn, "set @a = 'old', @p = 19, @q = 2")
				exec(t, ctx, conn, "prepare multi_set from 'set @a = ?, @b = @a + ?'")
				exec(t, ctx, conn, "execute multi_set using @p, @q")
				check(t, ctx, conn, "@a = 19 and @b = 21")
				exec(t, ctx, conn, "set @p = NULL, @q = 3")
				exec(t, ctx, conn, "execute multi_set using @p, @q")
				check(t, ctx, conn, "@a is null and @b is null")
				exec(t, ctx, conn, "set @p = 25")
				exec(t, ctx, conn, "execute multi_set using @p, @q")
				check(t, ctx, conn, "@a = 25 and @b = 28")
				exec(t, ctx, conn, "deallocate prepare multi_set")
			})
		})
		t.Run("binary_prepare_execute", func(t *testing.T) {
			withConn(t, func(ctx context.Context, conn *sql.Conn) {
				exec(t, ctx, conn, "set @a = 'old'")
				stmt, err := conn.PrepareContext(ctx, "set @a = ?, @b = @a + ?")
				require.NoError(t, err)
				defer stmt.Close()
				_, err = stmt.ExecContext(ctx, int64(19), int64(2))
				require.NoError(t, err)
				check(t, ctx, conn, "@a = 19 and @b = 21")
				_, err = stmt.ExecContext(ctx, nil, int64(3))
				require.NoError(t, err)
				check(t, ctx, conn, "@a is null and @b is null")
				_, err = stmt.ExecContext(ctx, int64(25), int64(3))
				require.NoError(t, err)
				check(t, ctx, conn, "@a = 25 and @b = 28")
			})
		})
		for _, binary := range []bool{false, true} {
			t.Run(fmt.Sprintf("prepared_error_isolation/binary=%t", binary), func(t *testing.T) {
				withConn(t, func(ctx context.Context, conn *sql.Conn) {
					exec(t, ctx, conn, "set @a = 7, @b = 8")
					exec(t, ctx, conn, "set @bad = 'invalid_json'")
					const assignment = "set @a = 99, @fresh = @a + 1, @b = cast(@bad as json)"
					if binary {
						stmt, err := conn.PrepareContext(ctx, assignment)
						require.NoError(t, err)
						defer stmt.Close()
						_, err = stmt.ExecContext(ctx)
						checkError(t, err)
					} else {
						exec(t, ctx, conn, "prepare failed_set from '"+assignment+"'")
						_, err := conn.ExecContext(ctx, "execute failed_set")
						checkError(t, err)
						exec(t, ctx, conn, "deallocate prepare failed_set")
					}
					check(t, ctx, conn, "@a = 7 and @b = 8 and @fresh is null")
					exec(t, ctx, conn, "set @b = @a + 5, @a = 10")
					check(t, ctx, conn, "@a = 10 and @b = 12")
				})
			})
		}
	})
}
