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
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	pblock "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue34411ConcurrentNextval(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(5)
		name := testutils.GetDatabaseName(t)
		_, err = db.ExecContext(ctx, "create database `"+name+"`")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cleanupCancel()
			_, err := db.ExecContext(cleanupCtx, "drop database `"+name+"`")
			require.NoError(t, err)
		}()
		lockService := lockservice.GetLockServiceByServiceID(cn.ServiceID())
		require.NotNil(t, lockService)
		runContention := func(t *testing.T, action string) {
			t.Helper()
			sequence := fmt.Sprintf("wait_%s", action)
			_, err := db.ExecContext(ctx, "create sequence `"+name+"`.`"+sequence+"` increment 1 start with 1 no cycle")
			require.NoError(t, err)
			var sequenceTableID uint64
			require.NoError(t, db.QueryRowContext(ctx,
				"select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = ?",
				strings.ToLower(name), sequence).Scan(&sequenceTableID))

			holder, err := db.Conn(ctx)
			require.NoError(t, err)
			defer holder.Close()
			waiter, err := db.Conn(ctx)
			require.NoError(t, err)
			defer waiter.Close()
			for _, conn := range []*sql.Conn{holder, waiter} {
				_, err = conn.ExecContext(ctx, "use `"+name+"`")
				require.NoError(t, err)
			}
			if action == "timeout" {
				// A server-side lock timeout is deterministic here.  Unlike a
				// client context cancellation, it waits for the frontend to
				// finish the statement and rollback before the holder is released.
				_, err = waiter.ExecContext(ctx, "set session lock_wait_timeout = 1")
				require.NoError(t, err)
			}

			holderTx, err := holder.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer holderTx.Rollback()
			var held int
			require.NoError(t, holderTx.QueryRowContext(ctx, "select nextval('"+sequence+"')").Scan(&held))
			require.Equal(t, 1, held)

			query := "select nextval('" + sequence + "')"
			multi := strings.HasPrefix(action, "multi_")
			if multi {
				// The first statement publishes a value before the second
				// waits. The third and fourth read both statement results.
				first := "prior_" + sequence
				_, err = waiter.ExecContext(ctx, "create sequence "+first+" start with 11")
				require.NoError(t, err)
				query = "select nextval('" + first + "');" + query + ";select currval('" + first + "');select lastval()"
			}
			waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			type allocation struct {
				values []int
				err    error
			}
			waitDone := make(chan allocation, 1)
			go func() {
				var result allocation
				defer func() { waitDone <- result }()
				rows, err := waiter.QueryContext(waitCtx, query)
				if err != nil {
					result.err = err
					return
				}
				defer rows.Close()
				for {
					for rows.Next() {
						var value int
						if result.err = rows.Scan(&value); result.err != nil {
							return
						}
						result.values = append(result.values, value)
					}
					if !rows.NextResultSet() {
						result.err = rows.Err()
						return
					}
				}
			}()

			// Release the holder only once NEXTVAL is queued on this sequence.
			require.Eventually(t, func() bool {
				var foundWaiter bool
				lockService.IterLocks(func(lockedTableID uint64, _ [][]byte, lock lockservice.Lock) bool {
					if lockedTableID != sequenceTableID {
						return true
					}
					lock.IterWaiters(func(_ pblock.WaitTxn) bool {
						foundWaiter = true
						return false
					})
					return !foundWaiter
				})
				return foundWaiter
			}, 15*time.Second, 10*time.Millisecond, "NEXTVAL did not enter the sequence row-lock wait queue")

			if action == "timeout" {
				select {
				case result := <-waitDone:
					require.Error(t, result.err)
					require.ErrorContains(t, result.err, "Lock wait timeout exceeded")
				case <-time.After(15 * time.Second):
					t.Fatal("timed-out NEXTVAL did not return")
				}
				require.NoError(t, holderTx.Rollback())
				var usable int
				require.NoError(t, waiter.QueryRowContext(ctx, "select 1").Scan(&usable))
				require.Equal(t, 1, usable, "waiter connection must remain usable after lock timeout")
				fresh, err := db.Conn(ctx)
				require.NoError(t, err)
				defer fresh.Close()
				_, err = fresh.ExecContext(ctx, "use `"+name+"`")
				require.NoError(t, err)
				var next int
				require.NoError(t, fresh.QueryRowContext(ctx, "select nextval('"+sequence+"')").Scan(&next))
				require.Equal(t, 1, next, "a timed-out waiter must not consume the value")
				return
			}

			want := 2
			if strings.HasSuffix(action, "rollback") {
				require.NoError(t, holderTx.Rollback())
				want = 1
			} else {
				require.NoError(t, holderTx.Commit())
			}
			result := <-waitDone
			require.NoError(t, result.err)
			if multi {
				require.Equal(t, []int{11, want, 11, want}, result.values)
			} else {
				require.Equal(t, []int{want}, result.values)
			}
			var next int
			require.NoError(t, waiter.QueryRowContext(ctx, "select nextval('"+sequence+"')").Scan(&next))
			require.Equal(t, want+1, next, "the waiter connection must remain usable after lock handoff")
		}

		for _, action := range []string{"commit", "rollback", "multi_commit", "multi_rollback", "timeout"} {
			t.Run(action, func(t *testing.T) { runContention(t, action) })
		}
	})
}
