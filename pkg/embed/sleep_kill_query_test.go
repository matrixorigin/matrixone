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

func TestSleepKillQuerySQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		_, err = db.ExecContext(ctx, "create database sleep_kill_query_test")
		require.NoError(t, err)
		defer func() {
			_, _ = db.ExecContext(ctx, "drop database if exists sleep_kill_query_test")
		}()
		_, err = db.ExecContext(ctx, "create table sleep_kill_query_test.t (id int primary key)")
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "insert into sleep_kill_query_test.t values (1)")
		require.NoError(t, err)

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		killer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer killer.Close()

		var id uint32
		require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&id))
		_, err = conn.ExecContext(ctx, "set @seconds = 5")
		require.NoError(t, err)

		const sleepPoint = "sleepSeconds_wait"
		const waiters = "sleepSeconds_waiters"
		if fault.Enable() {
			defer fault.Disable()
		}
		require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, sleepPoint, false))
		defer func() {
			_, _ = fault.RemoveFaultPoint(ctx, waiters)
		}()

		for _, tt := range []struct {
			name, query     string
			binary          bool
			args            []any
			wantInterrupted bool
		}{
			{name: "bare text", query: "select sleep(5)"},
			{name: "arithmetic text", query: "select sleep(2 + 3)"},
			{name: "bitwise text", query: "select sleep(4 | 1)"},
			{name: "session variable text", query: "select sleep(@seconds)"},
			{name: "cast session variable text", query: "select sleep(cast(@seconds as unsigned))"},
			{name: "prepared constant", query: "select sleep(2 + 3)", binary: true},
			{name: "prepared parameters", query: "select sleep(? + ?)", binary: true, args: []any{2, 3}},
			{name: "compound expression interrupted", query: "select sleep(5) + 0", wantInterrupted: true},
			{name: "table predicate interrupted", query: "select id from sleep_kill_query_test.t where sleep(5) = 0", wantInterrupted: true},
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
					if tt.wantInterrupted {
						var myErr *mysql.MySQLError
						require.ErrorAs(t, got.err, &myErr)
						require.Equal(t, uint16(1317), myErr.Number)
						require.Equal(t, "70100", string(myErr.SQLState[:]))
					} else {
						require.NoError(t, got.err)
						require.Equal(t, []int{1}, got.rows)
					}
				case <-queryCtx.Done():
					require.NoError(t, queryCtx.Err())
				}

				// Connection must remain healthy and reusable after KILL QUERY.
				var alive int
				require.NoError(t, conn.QueryRowContext(ctx, "select 1").Scan(&alive))
				require.Equal(t, 1, alive)
			})
		}
	})
}
