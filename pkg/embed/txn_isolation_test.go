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
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSetTransactionIsolationSnapshot(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		address := fmt.Sprintf("tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		admin, err := sql.Open("mysql", "dump:111@"+address)
		require.NoError(t, err)
		defer admin.Close()
		_, err = admin.ExecContext(ctx, "create account txn_isolation_test admin_name 'admin' identified by '111'")
		require.NoError(t, err)
		defer func() {
			_, err := admin.ExecContext(ctx, "drop account txn_isolation_test")
			require.NoError(t, err)
		}()

		db, err := sql.Open("mysql", "txn_isolation_test#admin#accountadmin:111@"+address)
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)

		reader, err := db.Conn(ctx)
		require.NoError(t, err)
		defer reader.Close()
		writer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer writer.Close()

		exec := func(t *testing.T, conn *sql.Conn, stmts ...string) {
			t.Helper()
			for _, stmt := range stmts {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
		}
		check := func(t *testing.T, conn *sql.Conn, stmt, want string) {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, stmt).Scan(&got), stmt)
			require.Equal(t, want, got, stmt)
		}
		const selectValue = "select n from txn_isolation_probe.items where id = 1"
		exec(t, writer, "create database txn_isolation_probe",
			"create table txn_isolation_probe.items (id int primary key, n int)",
			"insert into txn_isolation_probe.items values (1, 0)")
		defer exec(t, writer, "drop database txn_isolation_probe")

		snapshot := func(t *testing.T, conn *sql.Conn, before, after int, repeatable bool) {
			t.Helper()
			check(t, conn, selectValue, strconv.Itoa(before))
			exec(t, writer, fmt.Sprintf("update txn_isolation_probe.items set n = %d where id = 1", after))
			// Check visibility on the writer before probing the reader on the same CN.
			check(t, writer, selectValue, strconv.Itoa(after))
			if repeatable {
				after = before
			}
			check(t, conn, selectValue, strconv.Itoa(after))
		}
		for _, tc := range []struct {
			name, session, next, finish string
			repeatable                  bool
		}{
			{"read committed through commit", "repeatable read", "read committed", "commit", false},
			{"repeatable read through rollback", "read committed", "repeatable read", "rollback", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defer exec(t, reader, "rollback")
				exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
				exec(t, reader, "set session transaction isolation level "+tc.session,
					"set transaction isolation level "+tc.next)
				check(t, reader, "select 1", "1")
				exec(t, reader, "start transaction")
				snapshot(t, reader, 0, 1, tc.repeatable)
				exec(t, reader, tc.finish, "start transaction")
				snapshot(t, reader, 1, 2, !tc.repeatable)
			})
		}

		t.Run("active transaction rejects a change and keeps its snapshot", func(t *testing.T) {
			defer exec(t, reader, "rollback")
			exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
			exec(t, reader, "set session transaction isolation level repeatable read", "start transaction")
			check(t, reader, selectValue, "0")
			const stmt = "set transaction isolation level read committed"
			_, err := reader.ExecContext(ctx, stmt)
			requireReadOnlySQLError(t, stmt, err, 1568, "25001")
			exec(t, reader, "set session transaction isolation level read committed")
			snapshot(t, reader, 0, 1, true)
			exec(t, reader, "rollback", "start transaction")
			snapshot(t, reader, 1, 2, false)
		})

		t.Run("combined characteristics survive chaining", func(t *testing.T) {
			defer exec(t, reader, "rollback")
			exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
			exec(t, reader, "set session transaction isolation level read committed, read write",
				"set transaction isolation level repeatable read, read only", "start transaction")
			const write = "update txn_isolation_probe.items set n = 99 where id = 1"
			for i, terminal := range []string{"commit and chain", "rollback and chain", "rollback"} {
				_, err := reader.ExecContext(ctx, write)
				requireReadOnlySQLError(t, write, err, 1792, "25006")
				snapshot(t, reader, i, i+1, true)
				exec(t, reader, terminal)
			}
			exec(t, reader, "set session transaction read only",
				"set transaction read write, isolation level read committed", "start transaction", write, "rollback")
		})

		t.Run("repeatable read first statement matches session snapshot", func(t *testing.T) {
			defer exec(t, reader, "rollback")
			exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
			exec(t, reader, "set session transaction isolation level read committed, read write",
				"set transaction isolation level repeatable read", "start transaction")
			exec(t, writer, "update txn_isolation_probe.items set n = 1 where id = 1")
			check(t, writer, selectValue, "1")
			snapshot(t, reader, 1, 2, true)
		})

		var tableID uint64
		require.NoError(t, writer.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where reldatabase='txn_isolation_probe' and relname='items'").Scan(&tableID))
		for _, tc := range []struct {
			name   string
			update bool
		}{
			{"repeatable read FOR UPDATE retry", false},
			{"repeatable read UPDATE retry", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defer exec(t, reader, "rollback")
				exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1",
					"begin", "update txn_isolation_probe.items set n = 1 where id = 1")
				defer exec(t, writer, "rollback")
				exec(t, reader, "set session transaction isolation level read committed, read write",
					"set transaction isolation level repeatable read", "start transaction")
				queryCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				type outcome struct {
					value int64
					err   error
				}
				done := make(chan outcome, 1)
				go func() {
					var result outcome
					if tc.update {
						var affected sql.Result
						affected, result.err = reader.ExecContext(queryCtx,
							"update txn_isolation_probe.items set n = n + 1 where id = 1")
						if result.err == nil {
							result.value, result.err = affected.RowsAffected()
						}
					} else {
						result.err = reader.QueryRowContext(queryCtx, selectValue+" for update").Scan(&result.value)
					}
					done <- result
				}()
				received := false
				defer func() {
					if !received {
						_, _ = writer.ExecContext(ctx, "rollback")
						cancel()
						<-done
					}
				}()
				// Release the holder only after the lock service sees the reader waiting.
				service := lockservice.GetLockServiceByServiceID(cn.ServiceID())
				ticker := time.NewTicker(5 * time.Millisecond)
				defer ticker.Stop()
				for {
					waiting := false
					service.IterLocks(func(id uint64, _ [][]byte, lock lockservice.Lock) bool {
						if id == tableID {
							lock.IterWaiters(func(_ lockpb.WaitTxn) bool {
								waiting = true
								return false
							})
						}
						return !waiting
					})
					if waiting {
						break
					}
					select {
					case result := <-done:
						received = true
						t.Fatalf("query returned before lock release: %+v", result)
					case <-queryCtx.Done():
						t.Fatal(queryCtx.Err())
					case <-ticker.C:
					}
				}
				exec(t, writer, "commit")
				select {
				case result := <-done:
					received = true
					require.NoError(t, result.err)
					require.Equal(t, int64(1), result.value)
				case <-queryCtx.Done():
					t.Fatal(queryCtx.Err())
				}
				exec(t, reader, "commit")
				if tc.update {
					check(t, writer, selectValue, "2")
				} else {
					check(t, writer, selectValue, "1")
				}
			})
		}

		for _, alias := range []string{"transaction_isolation", "tx_isolation"} {
			t.Run("next scope "+alias, func(t *testing.T) {
				defer exec(t, reader, "rollback")
				exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
				exec(t, reader, "set session transaction isolation level repeatable read, read write",
					"set @@"+alias+"='READ-COMMITTED'")
				check(t, reader, "select @@session.transaction_isolation", "REPEATABLE-READ")
				exec(t, reader, "start transaction")
				snapshot(t, reader, 0, 1, false)
				exec(t, reader, "commit", "start transaction")
				snapshot(t, reader, 1, 2, true)
			})
			t.Run("active rejection "+alias, func(t *testing.T) {
				defer exec(t, reader, "rollback")
				exec(t, reader, "start transaction")
				stmt := "set @@" + alias + "='READ-COMMITTED'"
				_, err := reader.ExecContext(ctx, stmt)
				requireReadOnlySQLError(t, stmt, err, 1568, "25001")
			})
		}

		t.Run("global isolation applies to new sessions", func(t *testing.T) {
			exec(t, reader, "set session transaction isolation level read committed",
				"set global transaction isolation level repeatable read, read only")
			check(t, reader, "select @@global.tx_isolation", "REPEATABLE-READ")
			check(t, reader, "select @@session.transaction_isolation", "READ-COMMITTED")
			fresh, err := db.Conn(ctx)
			require.NoError(t, err)
			defer fresh.Close()
			check(t, fresh, "select @@session.transaction_isolation", "REPEATABLE-READ")
			check(t, fresh, "select @@session.transaction_read_only", "1")
			exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
			exec(t, fresh, "start transaction")
			defer exec(t, fresh, "rollback")
			snapshot(t, fresh, 0, 1, true)
		})

		t.Run("mixed unsupported isolation rejects without partial state", func(t *testing.T) {
			defer exec(t, reader, "rollback",
				"set session transaction isolation level repeatable read, read write",
				"set global transaction isolation level repeatable read, read write")
			assertNotSupported := func(t *testing.T, stmt string, err error, want string) {
				t.Helper()
				var sqlErr *mysql.MySQLError
				if assert.ErrorAs(t, err, &sqlErr, stmt) {
					assert.Equal(t, moerr.ErrNotSupported, sqlErr.Number, stmt)
					assert.Equal(t, "HY000", string(sqlErr.SQLState[:]), stmt)
					assert.Contains(t, sqlErr.Message, want, stmt)
				}
			}
			assertVar := func(t *testing.T, conn *sql.Conn, stmt, want string) {
				t.Helper()
				var got string
				if assert.NoError(t, conn.QueryRowContext(ctx, stmt).Scan(&got), stmt) {
					assert.Equal(t, want, got, stmt)
				}
			}

			t.Run("one-shot", func(t *testing.T) {
				defer exec(t, reader, "rollback")
				exec(t, reader, "set session transaction isolation level read committed, read write")
				for _, tc := range []struct{ stmt, want string }{
					{"set transaction isolation level serializable, read only", "isolation level serializable"},
					{"set transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
				} {
					_, err := reader.ExecContext(ctx, tc.stmt)
					assertNotSupported(t, tc.stmt, err, tc.want)
				}
				exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
				exec(t, reader, "start transaction")
				_, err := reader.ExecContext(ctx, "update txn_isolation_probe.items set n = 5 where id = 1")
				assert.NoError(t, err, "transaction after rejected one-shot must stay read-write")
				exec(t, reader, "rollback", "start transaction")
				snapshot(t, reader, 0, 1, false)
				exec(t, reader, "rollback")
			})

			t.Run("valid mixed control", func(t *testing.T) {
				defer exec(t, reader, "rollback")
				exec(t, reader, "set session transaction isolation level read committed, read write")
				exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
				exec(t, reader, "set transaction isolation level repeatable read, read only", "start transaction")
				const blockedWrite = "update txn_isolation_probe.items set n = 99 where id = 1"
				_, err := reader.ExecContext(ctx, blockedWrite)
				requireReadOnlySQLError(t, blockedWrite, err, 1792, "25006")
				snapshot(t, reader, 0, 1, true)
				exec(t, reader, "rollback")
			})

			t.Run("session", func(t *testing.T) {
				defer exec(t, reader, "rollback",
					"set session transaction isolation level read committed, read write")
				exec(t, reader, "set session transaction isolation level read committed, read write")
				for _, tc := range []struct{ stmt, want string }{
					{"set session transaction isolation level serializable, read only", "isolation level serializable"},
					{"set session transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
				} {
					_, err := reader.ExecContext(ctx, tc.stmt)
					assertNotSupported(t, tc.stmt, err, tc.want)
				}
				assertVar(t, reader, "select @@session.transaction_isolation", "READ-COMMITTED")
				assertVar(t, reader, "select @@session.transaction_read_only", "0")
				exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
				exec(t, reader, "start transaction")
				_, err := reader.ExecContext(ctx, "update txn_isolation_probe.items set n = 7 where id = 1")
				assert.NoError(t, err, "session after rejected SET SESSION must stay read-write")
				exec(t, reader, "rollback", "start transaction")
				snapshot(t, reader, 0, 1, false)
				exec(t, reader, "rollback")
			})

			t.Run("global", func(t *testing.T) {
				defer exec(t, reader, "rollback",
					"set global transaction isolation level read committed, read write")
				exec(t, reader,
					"set session transaction isolation level read committed, read write",
					"set global transaction isolation level read committed, read write")
				for _, tc := range []struct{ stmt, want string }{
					{"set global transaction isolation level serializable, read only", "isolation level serializable"},
					{"set global transaction read only, isolation level read uncommitted", "isolation level read uncommitted"},
				} {
					_, err := reader.ExecContext(ctx, tc.stmt)
					assertNotSupported(t, tc.stmt, err, tc.want)
				}
				assertVar(t, reader, "select @@global.transaction_isolation", "READ-COMMITTED")
				assertVar(t, reader, "select @@global.transaction_read_only", "0")
				fresh, err := db.Conn(ctx)
				require.NoError(t, err)
				defer fresh.Close()
				assertVar(t, fresh, "select @@session.transaction_isolation", "READ-COMMITTED")
				assertVar(t, fresh, "select @@session.transaction_read_only", "0")
				exec(t, writer, "update txn_isolation_probe.items set n = 0 where id = 1")
				exec(t, fresh, "start transaction")
				_, err = fresh.ExecContext(ctx, "update txn_isolation_probe.items set n = 8 where id = 1")
				assert.NoError(t, err, "new session after rejected SET GLOBAL must stay read-write")
				exec(t, fresh, "rollback", "start transaction")
				snapshot(t, fresh, 0, 1, false)
				exec(t, fresh, "rollback")
			})

			t.Run("legacy duplicate-isolation control", func(t *testing.T) {
				defer exec(t, reader, "set global transaction read write")
				exec(t, reader,
					"set session transaction isolation level read committed, read write",
					"set global transaction isolation level read committed, read write",
					"set global transaction isolation level read committed, read write, isolation level serializable, read only")
				check(t, reader, "select @@global.transaction_isolation", "READ-COMMITTED")
				check(t, reader, "select @@global.transaction_read_only", "1")
			})
		})
	})
}
