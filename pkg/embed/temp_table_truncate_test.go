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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tempTruncateSubtestEnv struct {
	t          testing.TB
	ctx        context.Context
	db         *sql.DB
	conn       *sql.Conn
	sqlExec    executor.SQLExecutor
	sessionMgr *queryservice.SessionManager
	dbName     string
}

func (e *tempTruncateSubtestEnv) exec(conn *sql.Conn, stmt string) {
	e.t.Helper()
	_, err := conn.ExecContext(e.ctx, stmt)
	require.NoError(e.t, err, stmt)
}

func (e *tempTruncateSubtestEnv) queryInt(conn *sql.Conn, query string, args ...any) int {
	e.t.Helper()
	var v int
	require.NoError(e.t, conn.QueryRowContext(e.ctx, query, args...).Scan(&v), query)
	return v
}

func (e *tempTruncateSubtestEnv) queryIntWithType(conn *sql.Conn, query string) (int, string) {
	e.t.Helper()
	rows, err := conn.QueryContext(e.ctx, query)
	require.NoError(e.t, err, query)
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	require.NoError(e.t, err, query)
	require.Len(e.t, colTypes, 1, query)

	require.True(e.t, rows.Next(), "expected one row for %s", query)
	var v int
	require.NoError(e.t, rows.Scan(&v), query)
	require.False(e.t, rows.Next(), "expected single row for %s", query)
	require.NoError(e.t, rows.Err(), query)
	return v, colTypes[0].DatabaseTypeName()
}

func (e *tempTruncateSubtestEnv) queryIntPairs(conn *sql.Conn, query string, args ...any) [][2]int {
	e.t.Helper()
	rows, err := conn.QueryContext(e.ctx, query, args...)
	require.NoError(e.t, err, query)
	defer rows.Close()
	var out [][2]int
	for rows.Next() {
		var a, b int
		require.NoError(e.t, rows.Scan(&a, &b), query)
		out = append(out, [2]int{a, b})
	}
	require.NoError(e.t, rows.Err(), query)
	return out
}

func (e *tempTruncateSubtestEnv) queryStrings(conn *sql.Conn, query string, args ...any) []string {
	e.t.Helper()
	rows, err := conn.QueryContext(e.ctx, query, args...)
	require.NoError(e.t, err, query)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		require.NoError(e.t, rows.Scan(&s), query)
		out = append(out, s)
	}
	require.NoError(e.t, rows.Err(), query)
	return out
}

type catalogRelInfo struct {
	name string
	kind string
}

func (e *tempTruncateSubtestEnv) catalogRelations(dbName string) []catalogRelInfo {
	e.t.Helper()
	queryCtx, cancel := context.WithTimeout(e.ctx, 10*time.Second)
	defer cancel()
	opts := executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied()
	res, err := e.sqlExec.Exec(
		queryCtx,
		fmt.Sprintf("SELECT relname, relkind FROM mo_catalog.mo_tables WHERE reldatabase = '%s' ORDER BY relname", dbName),
		opts,
	)
	require.NoError(e.t, err)
	defer res.Close()
	var out []catalogRelInfo
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			out = append(out, catalogRelInfo{
				name: cols[0].GetStringAt(i),
				kind: cols[1].GetStringAt(i),
			})
		}
		return true
	})
	return out
}

func (e *tempTruncateSubtestEnv) waitForCatalogCount(dbName string, want int64) {
	e.t.Helper()
	opts := executor.Options{}.WithAccountID(0)
	require.EventuallyWithT(e.t, func(check *assert.CollectT) {
		queryCtx, cancel := context.WithTimeout(e.ctx, 3*time.Second)
		defer cancel()
		res, err := e.sqlExec.Exec(
			queryCtx,
			fmt.Sprintf("SELECT COUNT(1) FROM mo_catalog.mo_tables WHERE reldatabase = '%s'", dbName),
			opts,
		)
		if !assert.NoError(check, err) {
			return
		}
		defer res.Close()
		count := int64(-1)
		res.ReadRows(func(_ int, cols []*vector.Vector) bool {
			count = executor.GetFixedRows[int64](cols[0])[0]
			return false
		})
		assert.Equal(check, want, count)
	}, 15*time.Second, 100*time.Millisecond)
}

func (e *tempTruncateSubtestEnv) connSessionUUIDPrefix(conn *sql.Conn) string {
	e.t.Helper()
	var connID uint32
	require.NoError(e.t, conn.QueryRowContext(e.ctx, "SELECT CONNECTION_ID()").Scan(&connID))
	for _, ss := range e.sessionMgr.GetAllSessions() {
		st := ss.StatusSession(query.ProcessListFormat_LegacyProcessList)
		if st != nil && st.ConnID == connID {
			return strings.ReplaceAll(ss.GetUUIDString(), "-", "")
		}
	}
	e.t.Fatalf("live session for connection_id %d not found in SessionManager", connID)
	return ""
}

func (e *tempTruncateSubtestEnv) activeSessionUUIDPrefixes() map[string]struct{} {
	e.t.Helper()
	active := e.sessionMgr.GetAllSessions()
	out := make(map[string]struct{}, len(active))
	for _, ss := range active {
		out[strings.ReplaceAll(ss.GetUUIDString(), "-", "")] = struct{}{}
	}
	return out
}

func (e *tempTruncateSubtestEnv) tempRelationUUIDPrefix(relName string) string {
	e.t.Helper()
	parts := strings.SplitN(strings.TrimPrefix(relName, defines.TempTableNamePrefix), "_", 2)
	require.Len(e.t, parts, 2, "malformed temporary physical name: %s", relName)
	return parts[0]
}

func (e *tempTruncateSubtestEnv) assertTempRelationsOwnedBy(dbName, wantPrefix string, wantCount int) {
	e.t.Helper()
	activeSet := e.activeSessionUUIDPrefixes()
	require.Contains(e.t, activeSet, wantPrefix, "owner session prefix must remain active for orphan GC")

	rels := e.catalogRelations(dbName)
	tempRels := make([]catalogRelInfo, 0, len(rels))
	for _, r := range rels {
		if !defines.IsTempTableName(r.name) {
			continue
		}
		tempRels = append(tempRels, r)
		if strings.Contains(r.name, "__mo_index_") {
			require.Equal(e.t, catalog.SystemIndexRel, r.kind, "temp index %s must stay SystemIndexRel", r.name)
		} else {
			require.Equal(e.t, catalog.SystemTemporaryTable, r.kind, "temp owner %s must stay SystemTemporaryTable", r.name)
		}
		prefix := e.tempRelationUUIDPrefix(r.name)
		require.Equal(e.t, wantPrefix, prefix,
			"temp relation %s must keep client owner UUID prefix %s (orphan-GC safe)", r.name, wantPrefix)
		require.Contains(e.t, activeSet, prefix,
			"temp relation %s must be recognized as live by orphan GC", r.name)
	}
	require.Len(e.t, tempRels, wantCount, "unexpected temp relation count in %s: %+v", dbName, tempRels)
}

func (e *tempTruncateSubtestEnv) assertEmptyQueryWithTypes(conn *sql.Conn, query string, wantTypes []string) {
	e.t.Helper()
	rows, err := conn.QueryContext(e.ctx, query)
	require.NoError(e.t, err, query)
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	require.NoError(e.t, err, query)
	require.Len(e.t, colTypes, len(wantTypes), query)
	for i, want := range wantTypes {
		require.Equal(e.t, want, colTypes[i].DatabaseTypeName(), "%s col %d", query, i)
	}
	require.False(e.t, rows.Next(), "expected empty result for %s", query)
	require.NoError(e.t, rows.Err(), query)
}

func (e *tempTruncateSubtestEnv) assertDatabaseDropped(dbName string) {
	e.t.Helper()
	var cnt int
	err := e.db.QueryRowContext(
		e.ctx,
		"SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
		dbName,
	).Scan(&cnt)
	require.NoError(e.t, err)
	require.Zero(e.t, cnt, "database %s must be removed", dbName)
}

func requireMySQLErrCode(t testing.TB, err error, wantCode uint16) {
	t.Helper()
	require.Error(t, err)
	var mysqlErr *mysqldriver.MySQLError
	require.True(t, errors.As(err, &mysqlErr), "expected MySQL error %d, got %T: %v", wantCode, err, err)
	require.Equal(t, wantCode, mysqlErr.Number, "unexpected MySQL error: %v", err)
}

// runLockstepBarrierRounds runs workers in lockstep across rounds start barriers.
// Any worker error or parent cancellation cancels the shared worker context
// immediately so neither the controller nor any peer worker can stall on a
// later barrier; all workers join before returning the first worker error.
func runLockstepBarrierRounds(
	parentCtx context.Context,
	rounds int,
	workers ...func(ctx context.Context, round int) error,
) error {
	runCtx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	n := len(workers)
	readyChs := make([]chan struct{}, rounds)
	startChs := make([]chan struct{}, rounds)
	for i := 0; i < rounds; i++ {
		readyChs[i] = make(chan struct{}, n)
		startChs[i] = make(chan struct{})
	}

	var firstErrMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(n)
	for _, fn := range workers {
		workerFn := fn
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				select {
				case readyChs[r] <- struct{}{}:
				case <-runCtx.Done():
					return
				}
				select {
				case <-startChs[r]:
				case <-runCtx.Done():
					return
				}
				if err := workerFn(runCtx, r); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}

	for r := 0; r < rounds; r++ {
		for arrived := 0; arrived < n; arrived++ {
			select {
			case <-readyChs[r]:
			case <-runCtx.Done():
				wg.Wait()
				firstErrMu.Lock()
				err := firstErr
				firstErrMu.Unlock()
				if err != nil {
					return err
				}
				return runCtx.Err()
			}
		}
		close(startChs[r])
	}

	wg.Wait()
	firstErrMu.Lock()
	err := firstErr
	firstErrMu.Unlock()
	if err != nil {
		return err
	}
	return parentCtx.Err()
}

func TestRunLockstepBarrierRoundsCancellation(t *testing.T) {
	t.Run("happy_path_simultaneous_rounds", func(t *testing.T) {
		const rounds = 4
		roundChs := make([]chan int, rounds)
		for i := range roundChs {
			roundChs[i] = make(chan int, 2)
		}
		err := runLockstepBarrierRounds(t.Context(), rounds,
			func(_ context.Context, r int) error {
				roundChs[r] <- 1
				return nil
			},
			func(_ context.Context, r int) error {
				roundChs[r] <- 2
				return nil
			},
		)
		require.NoError(t, err)
		for r := 0; r < rounds; r++ {
			require.Len(t, roundChs[r], 2, "round %d must run both workers", r)
		}
	})

	t.Run("early_worker_error_unblocks_peer_and_controller_promptly", func(t *testing.T) {
		wantErr := errors.New("injected round-0 truncate failure")
		peerReachedRound1 := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- runLockstepBarrierRounds(t.Context(), 4,
				func(_ context.Context, r int) error {
					if r == 0 {
						// Wait for peer to finish round 0 and enter round 1 ready/start wait,
						// reproducing the exact R2-M1 schedule where one worker stops before round 1.
						<-peerReachedRound1
						return wantErr
					}
					return nil
				},
				func(_ context.Context, r int) error {
					if r == 0 {
						close(peerReachedRound1)
					}
					return nil
				},
			)
		}()
		select {
		case err := <-done:
			require.ErrorIs(t, err, wantErr)
		case <-time.After(1 * time.Second):
			t.Fatal("runLockstepBarrierRounds deadlocked after early worker failure")
		}
	})

	t.Run("worker_error_cancels_slow_peer_and_preserves_first_error", func(t *testing.T) {
		wantErr := errors.New("injected round-1 failure")
		peerCanceled := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- runLockstepBarrierRounds(t.Context(), 4,
				func(_ context.Context, r int) error {
					if r == 1 {
						return wantErr
					}
					return nil
				},
				func(ctx context.Context, r int) error {
					if r == 1 {
						<-ctx.Done()
						close(peerCanceled)
						return ctx.Err()
					}
					return nil
				},
			)
		}()
		select {
		case err := <-done:
			require.ErrorIs(t, err, wantErr)
			select {
			case <-peerCanceled:
			default:
				t.Fatal("peer worker was not joined after cancellation")
			}
		case <-time.After(1 * time.Second):
			t.Fatal("runLockstepBarrierRounds deadlocked while waiting for slow peer")
		}
	})

	t.Run("parent_cancellation_unblocks_barrier_wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		worker0Started := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- runLockstepBarrierRounds(ctx, 4,
				func(wCtx context.Context, r int) error {
					if r == 0 {
						close(worker0Started)
					}
					return wCtx.Err()
				},
				func(wCtx context.Context, r int) error {
					if r == 0 {
						<-worker0Started
						cancel()
						<-wCtx.Done()
					}
					return wCtx.Err()
				},
			)
		}()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(1 * time.Second):
			t.Fatal("runLockstepBarrierRounds deadlocked on parent context cancellation")
		}
	})
}

func TestTemporaryTableTruncate(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		const timeout = 3 * time.Minute

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		sqlExec := cn.RawService().(cnservice.Service).GetSQLExecutor()
		sessionMgr := cn.RawService().(interface {
			SessionMgr() *queryservice.SessionManager
		}).SessionMgr()
		require.NotNil(t, sessionMgr)

		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		runCase := func(name, dbName string, body func(e *tempTruncateSubtestEnv)) {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				env := &tempTruncateSubtestEnv{
					t:          t,
					ctx:        ctx,
					db:         db,
					conn:       conn,
					sqlExec:    sqlExec,
					sessionMgr: sessionMgr,
					dbName:     dbName,
				}
				defer func() {
					cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer stop()
					if _, err := db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS `"+dbName+"`"); err != nil {
						t.Errorf("cleanup DROP DATABASE %s failed: %v", dbName, err)
					}
				}()
				defer func() {
					if env.conn != nil {
						if err := env.conn.Close(); err != nil {
							t.Errorf("close conn for %s failed: %v", dbName, err)
						}
						env.conn = nil
					}
				}()
				env.exec(env.conn, "DROP DATABASE IF EXISTS `"+dbName+"`")
				env.exec(env.conn, "CREATE DATABASE `"+dbName+"`")
				env.exec(env.conn, "USE `"+dbName+"`")
				body(env)
			})
		}

		// Permanent-table control: must pass on both base and HEAD.
		runCase("permanent_table_control", "temp_trunc_perm_ctrl", func(e *tempTruncateSubtestEnv) {
			e.exec(e.conn, "CREATE TABLE perm_t (id INT AUTO_INCREMENT PRIMARY KEY, k INT, u INT, UNIQUE KEY uk_u (u), INDEX idx_k (k))")
			e.exec(e.conn, "INSERT INTO perm_t (k, u) VALUES (7, 70), (8, 80)")
			require.Equal(e.t, 2, e.queryInt(e.conn, "SELECT COUNT(*) FROM perm_t"))

			e.exec(e.conn, "TRUNCATE TABLE perm_t")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM perm_t"))
			require.Empty(e.t, e.queryIntPairs(e.conn, "SELECT id, k FROM perm_t WHERE k = 7"))

			e.exec(e.conn, "INSERT INTO perm_t (k, u) VALUES (7, 70)")
			require.Equal(e.t, [][2]int{{1, 7}}, e.queryIntPairs(e.conn, "SELECT id, k FROM perm_t WHERE k = 7"))

			e.exec(e.conn, "TRUNCATE TABLE perm_t")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM perm_t"))
		})

		runCase("direct_truncate_repeated_autoinc_indexes_and_shadow_isolation", "temp_trunc_direct", func(e *tempTruncateSubtestEnv) {
			sess2, err := db.Conn(e.ctx)
			require.NoError(e.t, err)
			defer func() { require.NoError(e.t, sess2.Close()) }()

			e.exec(e.conn, "CREATE TABLE shadow (id INT PRIMARY KEY, k INT, u INT, UNIQUE KEY uk_u (u), INDEX idx_k (k))")
			e.exec(e.conn, "INSERT INTO shadow VALUES (100, 7, 700), (101, 8, 800)")

			e.exec(e.conn, "CREATE TEMPORARY TABLE shadow (id INT AUTO_INCREMENT PRIMARY KEY, k INT, u INT, UNIQUE KEY uk_u (u), INDEX idx_k (k))")

			// Repeated TRUNCATE (3 rounds) verifying AUTO_INCREMENT reset,
			// secondary & unique index cleanup, and zero leaked catalog relations.
			e.exec(e.conn, "INSERT INTO shadow (k, u) VALUES (7, 700)")
			for round := 1; round <= 3; round++ {
				e.exec(e.conn, "INSERT INTO shadow (k, u) VALUES (8, 800)")
				require.Equal(e.t, 2, e.queryInt(e.conn, "SELECT COUNT(*) FROM shadow"), "round %d", round)

				// Unique key must reject duplicates before TRUNCATE.
				_, dupErr := e.conn.ExecContext(e.ctx, "INSERT INTO shadow (k, u) VALUES (9, 700)")
				require.Error(e.t, dupErr, "round %d: unique key must reject duplicate before truncate", round)

				e.exec(e.conn, "TRUNCATE TABLE shadow")
				require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM shadow"), "round %d", round)
				require.Empty(e.t, e.queryIntPairs(e.conn, "SELECT id, k FROM shadow WHERE k = 7"), "round %d: secondary index must be empty", round)

				// Re-inserting previously present unique key must succeed with AUTO_INCREMENT reset to 1.
				e.exec(e.conn, "INSERT INTO shadow (k, u) VALUES (7, 700)")
				require.Equal(e.t, [][2]int{{1, 7}}, e.queryIntPairs(e.conn, "SELECT id, k FROM shadow WHERE k = 7"), "round %d", round)
				require.Equal(e.t, [][2]int{{1, 700}}, e.queryIntPairs(e.conn, "SELECT id, u FROM shadow WHERE u = 700"), "round %d", round)
			}

			// Verify physical catalog entries: permanent table + its 2 indexes (3),
			// plus temporary table + its 2 indexes (3) = 6 total, all matching exact live client UUID.
			e.assertTempRelationsOwnedBy(e.dbName, e.connSessionUUIDPrefix(e.conn), 3)

			// Session 2 must still observe untouched permanent shadow rows.
			e.exec(sess2, "USE `"+e.dbName+"`")
			require.Equal(e.t, [][2]int{{100, 7}, {101, 8}}, e.queryIntPairs(sess2, "SELECT id, k FROM shadow ORDER BY id"))

			// Dropping the temporary table exposes untouched permanent shadow to session 1.
			e.exec(e.conn, "DROP TEMPORARY TABLE shadow")
			require.Equal(e.t, [][2]int{{100, 7}, {101, 8}}, e.queryIntPairs(e.conn, "SELECT id, k FROM shadow ORDER BY id"))

			// Verify #36044 ALTER TABLE + #28257 TRUNCATE interaction on temporary tables
			// (add column/index, truncate preserves altered schema & resets AUTO_INCREMENT,
			// rename alias, then truncate renamed temporary table).
			clientPrefix := e.connSessionUUIDPrefix(e.conn)
			e.exec(e.conn, "CREATE TEMPORARY TABLE alter_trunc (id INT AUTO_INCREMENT PRIMARY KEY, k INT)")
			e.exec(e.conn, "ALTER TABLE alter_trunc ADD COLUMN v INT DEFAULT 9")
			e.exec(e.conn, "ALTER TABLE alter_trunc ADD INDEX idx_v (v)")
			e.exec(e.conn, "INSERT INTO alter_trunc (k, v) VALUES (1, 10), (2, 20)")
			e.exec(e.conn, "TRUNCATE TABLE alter_trunc")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM alter_trunc"))
			e.exec(e.conn, "INSERT INTO alter_trunc (k) VALUES (3)")
			require.Equal(e.t, [][2]int{{1, 9}}, e.queryIntPairs(e.conn, "SELECT id, v FROM alter_trunc WHERE v = 9"))
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 2)

			e.exec(e.conn, "ALTER TABLE alter_trunc RENAME TO alter_trunc_renamed")
			e.exec(e.conn, "TRUNCATE TABLE alter_trunc_renamed")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM alter_trunc_renamed"))
			e.exec(e.conn, "INSERT INTO alter_trunc_renamed (k, v) VALUES (4, 40)")
			require.Equal(e.t, [][2]int{{1, 40}}, e.queryIntPairs(e.conn, "SELECT id, v FROM alter_trunc_renamed WHERE v = 40"))
			_, oldNameErr := e.conn.ExecContext(e.ctx, "SELECT * FROM alter_trunc")
			requireMySQLErrCode(e.t, oldNameErr, 1146)
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 2)
			e.exec(e.conn, "DROP TEMPORARY TABLE alter_trunc_renamed")
		})

		runCase("stored_procedure_truncate_preserves_client_owner_gc_and_rollback", "temp_trunc_proc", func(e *tempTruncateSubtestEnv) {
			sess2, err := db.Conn(e.ctx)
			require.NoError(e.t, err)
			defer func() { require.NoError(e.t, sess2.Close()) }()
			e.exec(sess2, "USE `"+e.dbName+"`")

			clientPrefix := e.connSessionUUIDPrefix(e.conn)

			e.exec(e.conn, "CREATE TABLE shadow (id INT PRIMARY KEY, v INT)")
			e.exec(e.conn, "INSERT INTO shadow VALUES (100, 7)")

			e.exec(e.conn, "CREATE TEMPORARY TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, v INT, INDEX idx_v (v))")
			e.exec(e.conn, "INSERT INTO t (v) VALUES (10)")
			require.Equal(e.t, [][2]int{{1, 10}}, e.queryIntPairs(e.conn, "SELECT id, v FROM t WHERE v = 10"))
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 2)

			// Direct stored-procedure TRUNCATE must preserve client owner & index UUIDs.
			e.exec(e.conn, "CREATE PROCEDURE proc_trunc_t() 'BEGIN TRUNCATE TABLE t; END'")
			e.exec(e.conn, "CALL proc_trunc_t()")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM t"))
			require.Empty(e.t, e.queryIntPairs(e.conn, "SELECT id, v FROM t WHERE v = 10"))
			e.exec(e.conn, "INSERT INTO t (v) VALUES (20)")
			require.Equal(e.t, [][2]int{{1, 20}}, e.queryIntPairs(e.conn, "SELECT id, v FROM t WHERE v = 20"))
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 2)

			// Nested stored-procedure CALL must also preserve the root client owner UUID.
			e.exec(e.conn, "CREATE PROCEDURE proc_trunc_outer() 'BEGIN CALL proc_trunc_t(); END'")
			e.exec(e.conn, "CALL proc_trunc_outer()")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM t"))
			e.exec(e.conn, "INSERT INTO t (v) VALUES (30)")
			require.Equal(e.t, [][2]int{{1, 30}}, e.queryIntPairs(e.conn, "SELECT id, v FROM t WHERE v = 30"))
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 2)

			// Failing procedure after TRUNCATE rolls back storage; alias must still address
			// the restored client-owned physical relation with original rows & index intact.
			e.exec(e.conn, "CREATE PROCEDURE proc_trunc_fail() 'BEGIN TRUNCATE TABLE t; INSERT INTO nonexistent_tbl_28257 VALUES (1); END'")
			_, failErr := e.conn.ExecContext(e.ctx, "CALL proc_trunc_fail()")
			require.Error(e.t, failErr)
			require.Equal(e.t, [][2]int{{1, 30}}, e.queryIntPairs(e.conn, "SELECT id, v FROM t ORDER BY id"))
			require.Equal(e.t, [][2]int{{1, 30}}, e.queryIntPairs(e.conn, "SELECT id, v FROM t WHERE v = 30"))
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 2)
			e.exec(e.conn, "INSERT INTO t (v) VALUES (40)")
			require.Equal(e.t, [][2]int{{1, 30}, {2, 40}}, e.queryIntPairs(e.conn, "SELECT id, v FROM t ORDER BY id"))

			// Procedure TRUNCATE on shadowed temporary table isolates permanent shadow on both commit and rollback.
			e.exec(e.conn, "CREATE TEMPORARY TABLE shadow (id INT AUTO_INCREMENT PRIMARY KEY, v INT, INDEX idx_v (v))")
			e.exec(e.conn, "INSERT INTO shadow (v) VALUES (55)")
			e.exec(e.conn, "CREATE PROCEDURE proc_trunc_shadow() 'BEGIN TRUNCATE TABLE shadow; END'")
			e.exec(e.conn, "CALL proc_trunc_shadow()")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM shadow"))
			require.Equal(e.t, [][2]int{{100, 7}}, e.queryIntPairs(sess2, "SELECT id, v FROM shadow ORDER BY id"))
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 4)

			e.exec(e.conn, "INSERT INTO shadow (v) VALUES (66)")
			e.exec(e.conn, "CREATE PROCEDURE proc_trunc_shadow_fail() 'BEGIN TRUNCATE TABLE shadow; INSERT INTO nonexistent_shadow_28257 VALUES (1); END'")
			_, shadowFailErr := e.conn.ExecContext(e.ctx, "CALL proc_trunc_shadow_fail()")
			require.Error(e.t, shadowFailErr)
			require.Equal(e.t, [][2]int{{1, 66}}, e.queryIntPairs(e.conn, "SELECT id, v FROM shadow WHERE v = 66"))
			require.Equal(e.t, [][2]int{{100, 7}}, e.queryIntPairs(sess2, "SELECT id, v FROM shadow ORDER BY id"))
			e.assertTempRelationsOwnedBy(e.dbName, clientPrefix, 4)

			// Disconnecting the client must clean up all 4 procedure-truncated temp tables & indexes,
			// leaving only permanent table shadow.
			require.NoError(e.t, e.conn.Close())
			e.conn = nil
			e.waitForCatalogCount(e.dbName, 1)
			require.Equal(e.t, [][2]int{{100, 7}}, e.queryIntPairs(sess2, "SELECT id, v FROM shadow ORDER BY id"))
		})

		runCase("concurrent_two_sessions_same_temp_name_truncate", "temp_trunc_two_sess", func(e *tempTruncateSubtestEnv) {
			sess2, err := db.Conn(e.ctx)
			require.NoError(e.t, err)
			defer func() { require.NoError(e.t, sess2.Close()) }()

			e.exec(sess2, "USE `"+e.dbName+"`")
			prefix1 := e.connSessionUUIDPrefix(e.conn)
			prefix2 := e.connSessionUUIDPrefix(sess2)
			require.NotEqual(e.t, prefix1, prefix2)

			e.exec(e.conn, "CREATE TEMPORARY TABLE shared_tmp (id INT AUTO_INCREMENT PRIMARY KEY, v INT, INDEX idx_v (v))")
			e.exec(sess2, "CREATE TEMPORARY TABLE shared_tmp (id INT AUTO_INCREMENT PRIMARY KEY, v INT, INDEX idx_v (v))")
			e.exec(e.conn, "INSERT INTO shared_tmp (v) VALUES (10), (11)")
			e.exec(sess2, "INSERT INTO shared_tmp (v) VALUES (20), (21)")

			// Run 4 lockstep concurrent rounds behind context-aware per-round start barriers
			// so both sessions execute TRUNCATE/INSERT/SELECT on same-named temp tables simultaneously
			// and any early worker error cancels the peer and controller promptly.
			const rounds = 4
			makeRoundWorker := func(conn *sql.Conn, base int) func(context.Context, int) error {
				return func(wCtx context.Context, r int) error {
					if _, err := conn.ExecContext(wCtx, "TRUNCATE TABLE shared_tmp"); err != nil {
						return fmt.Errorf("base=%d round=%d truncate: %w", base, r, err)
					}
					v1, v2 := base+r*10+1, base+r*10+2
					if _, err := conn.ExecContext(wCtx, "INSERT INTO shared_tmp (v) VALUES (?), (?)", v1, v2); err != nil {
						return fmt.Errorf("base=%d round=%d insert: %w", base, r, err)
					}
					got, err := func() ([][2]int, error) {
						rows, qErr := conn.QueryContext(wCtx, "SELECT id, v FROM shared_tmp ORDER BY id")
						if qErr != nil {
							return nil, fmt.Errorf("base=%d round=%d select all: %w", base, r, qErr)
						}
						defer rows.Close()
						var pairs [][2]int
						for rows.Next() {
							var id, v int
							if sErr := rows.Scan(&id, &v); sErr != nil {
								return nil, fmt.Errorf("base=%d round=%d scan all: %w", base, r, sErr)
							}
							pairs = append(pairs, [2]int{id, v})
						}
						if rErr := rows.Err(); rErr != nil {
							return nil, fmt.Errorf("base=%d round=%d rows err: %w", base, r, rErr)
						}
						return pairs, nil
					}()
					if err != nil {
						return err
					}
					want := [][2]int{{1, v1}, {2, v2}}
					if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
						return fmt.Errorf("base=%d round=%d row image mismatch: got %v want %v", base, r, got, want)
					}

					var idxID, idxV int
					if err := conn.QueryRowContext(wCtx, "SELECT id, v FROM shared_tmp WHERE v = ?", v2).Scan(&idxID, &idxV); err != nil {
						return fmt.Errorf("base=%d round=%d index lookup: %w", base, r, err)
					}
					if idxID != 2 || idxV != v2 {
						return fmt.Errorf("base=%d round=%d index lookup mismatch: got (%d,%d) want (2,%d)", base, r, idxID, idxV, v2)
					}
					return nil
				}
			}

			require.NoError(e.t, runLockstepBarrierRounds(
				e.ctx,
				rounds,
				makeRoundWorker(e.conn, 1000),
				makeRoundWorker(sess2, 2000),
			))

			// Verify full final row images & one-sided truncate isolation.
			last1 := 1000 + (rounds-1)*10
			last2 := 2000 + (rounds-1)*10
			require.Equal(e.t, [][2]int{{1, last1 + 1}, {2, last1 + 2}}, e.queryIntPairs(e.conn, "SELECT id, v FROM shared_tmp ORDER BY id"))
			require.Equal(e.t, [][2]int{{1, last2 + 1}, {2, last2 + 2}}, e.queryIntPairs(sess2, "SELECT id, v FROM shared_tmp ORDER BY id"))

			e.exec(e.conn, "TRUNCATE TABLE shared_tmp")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM shared_tmp"))
			require.Equal(e.t, [][2]int{{1, last2 + 1}, {2, last2 + 2}}, e.queryIntPairs(sess2, "SELECT id, v FROM shared_tmp ORDER BY id"))

			// Verify exact client owner UUID prefixes (owner + index per session) and live GC membership.
			activeSet := e.activeSessionUUIDPrefixes()
			require.Contains(e.t, activeSet, prefix1)
			require.Contains(e.t, activeSet, prefix2)
			rels := e.catalogRelations(e.dbName)
			prefixCounts := make(map[string]int)
			for _, r := range rels {
				if defines.IsTempTableName(r.name) {
					p := e.tempRelationUUIDPrefix(r.name)
					require.Contains(e.t, activeSet, p, "temp relation %s must belong to a live client session", r.name)
					prefixCounts[p]++
				}
			}
			require.Equal(e.t, map[string]int{prefix1: 2, prefix2: 2}, prefixCounts,
				"both sessions must retain exact client owner & index prefixes after concurrent truncates")
		})

		runCase("prepare_execute_across_permanent_temp_drop_transitions", "temp_trunc_prepare", func(e *tempTruncateSubtestEnv) {
			sess2, err := db.Conn(e.ctx)
			require.NoError(e.t, err)
			defer func() { require.NoError(e.t, sess2.Close()) }()
			e.exec(sess2, "USE `"+e.dbName+"`")

			e.exec(e.conn, "CREATE TABLE shadow (id INT PRIMARY KEY, k INT, INDEX idx_k (k))")
			e.exec(e.conn, "INSERT INTO shadow VALUES (100, 7), (101, 8)")

			// Prepare BEFORE temporary shadow exists.
			e.exec(e.conn, "PREPARE trunc_before FROM 'TRUNCATE TABLE shadow'")

			// Create temporary shadow and prepare WHILE temporary shadow exists.
			e.exec(e.conn, "CREATE TEMPORARY TABLE shadow (id INT AUTO_INCREMENT PRIMARY KEY, k INT, INDEX idx_k (k))")
			e.exec(e.conn, "INSERT INTO shadow (k) VALUES (10), (20)")
			e.exec(e.conn, "PREPARE trunc_during FROM 'TRUNCATE TABLE shadow'")

			// EXECUTE trunc_before must rebind to temporary shadow and leave permanent shadow untouched.
			e.exec(e.conn, "EXECUTE trunc_before")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM shadow"))
			e.exec(e.conn, "INSERT INTO shadow (k) VALUES (30)")
			require.Equal(e.t, [][2]int{{1, 30}}, e.queryIntPairs(e.conn, "SELECT id, k FROM shadow"))
			require.Equal(e.t, [][2]int{{100, 7}, {101, 8}}, e.queryIntPairs(sess2, "SELECT id, k FROM shadow ORDER BY id"))

			// Repeated EXECUTE trunc_during must refresh table ID cleanly each time.
			for range 2 {
				e.exec(e.conn, "INSERT INTO shadow (k) VALUES (40)")
				e.exec(e.conn, "EXECUTE trunc_during")
				require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM shadow"))
				e.exec(e.conn, "INSERT INTO shadow (k) VALUES (50)")
				require.Equal(e.t, [][2]int{{1, 50}}, e.queryIntPairs(e.conn, "SELECT id, k FROM shadow"))
			}
			require.Equal(e.t, [][2]int{{100, 7}, {101, 8}}, e.queryIntPairs(sess2, "SELECT id, k FROM shadow ORDER BY id"))

			// Temp-only table: PREPARE -> DROP TEMPORARY TABLE -> EXECUTE must fail cleanly with 1146.
			e.exec(e.conn, "CREATE TEMPORARY TABLE temp_only (id INT PRIMARY KEY)")
			e.exec(e.conn, "PREPARE trunc_only FROM 'TRUNCATE TABLE temp_only'")
			e.exec(e.conn, "DROP TEMPORARY TABLE temp_only")
			_, staleErr := e.conn.ExecContext(e.ctx, "EXECUTE trunc_only")
			requireMySQLErrCode(e.t, staleErr, 1146)
			e.exec(e.conn, "DEALLOCATE PREPARE trunc_only")

			// After DROP TEMPORARY TABLE shadow, EXECUTE trunc_during rebinds to the now-visible permanent shadow.
			e.exec(e.conn, "DROP TEMPORARY TABLE shadow")
			e.exec(e.conn, "EXECUTE trunc_during")
			require.Equal(e.t, 0, e.queryInt(sess2, "SELECT COUNT(*) FROM shadow"))

			e.exec(e.conn, "DEALLOCATE PREPARE trunc_before")
			e.exec(e.conn, "DEALLOCATE PREPARE trunc_during")
		})

		runCase("transactions_default_native_and_delete_row_path", "temp_trunc_tx", func(e *tempTruncateSubtestEnv) {
			// 1. Default MySQL mode: TRUNCATE implicitly commits prior transaction state.
			e.exec(e.conn, "CREATE TEMPORARY TABLE tx_default (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
			e.exec(e.conn, "INSERT INTO tx_default (v) VALUES (10)")
			e.exec(e.conn, "BEGIN")
			e.exec(e.conn, "INSERT INTO tx_default (v) VALUES (20)")
			e.exec(e.conn, "TRUNCATE TABLE tx_default")
			e.exec(e.conn, "INSERT INTO tx_default (v) VALUES (30)")
			e.exec(e.conn, "ROLLBACK")
			require.Equal(e.t, [][2]int{{1, 30}}, e.queryIntPairs(e.conn, "SELECT id, v FROM tx_default ORDER BY id"))

			// 2. MATRIXONE_NATIVE mode: TRUNCATE on temporary table is transactional (ROLLBACK & COMMIT).
			var savedMode string
			require.NoError(e.t, e.conn.QueryRowContext(e.ctx, "SELECT @@sql_mode").Scan(&savedMode))
			defer func() {
				_, _ = e.conn.ExecContext(context.WithoutCancel(e.ctx), "SET sql_mode = ?", savedMode)
			}()
			e.exec(e.conn, "SET sql_mode = 'MATRIXONE_NATIVE'")

			e.exec(e.conn, "CREATE TEMPORARY TABLE tx_native (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
			e.exec(e.conn, "INSERT INTO tx_native (v) VALUES (10), (20)")

			e.exec(e.conn, "BEGIN")
			e.exec(e.conn, "INSERT INTO tx_native (v) VALUES (30)")
			e.exec(e.conn, "TRUNCATE TABLE tx_native")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM tx_native"))
			e.exec(e.conn, "INSERT INTO tx_native (v) VALUES (40)")
			require.Equal(e.t, [][2]int{{1, 40}}, e.queryIntPairs(e.conn, "SELECT id, v FROM tx_native ORDER BY id"))
			e.exec(e.conn, "ROLLBACK")
			require.Equal(e.t, [][2]int{{1, 10}, {2, 20}}, e.queryIntPairs(e.conn, "SELECT id, v FROM tx_native ORDER BY id"))

			e.exec(e.conn, "BEGIN")
			e.exec(e.conn, "TRUNCATE TABLE tx_native")
			e.exec(e.conn, "INSERT INTO tx_native (v) VALUES (60)")
			e.exec(e.conn, "COMMIT")
			require.Equal(e.t, [][2]int{{1, 60}}, e.queryIntPairs(e.conn, "SELECT id, v FROM tx_native ORDER BY id"))

			// 3. Unrestricted DELETE FROM temp table stays on transactional row path
			// (preserves AUTO_INCREMENT, supports ROLLBACK, and keeps relkind = 't').
			_, err := e.conn.ExecContext(e.ctx, "SET sql_mode = ?", savedMode)
			require.NoError(e.t, err)
			e.exec(e.conn, "SET delete_opt_to_truncate = 1")
			e.exec(e.conn, "BEGIN")
			e.exec(e.conn, "DELETE FROM tx_native")
			require.Equal(e.t, 0, e.queryInt(e.conn, "SELECT COUNT(*) FROM tx_native"))
			e.exec(e.conn, "ROLLBACK")
			require.Equal(e.t, [][2]int{{1, 60}}, e.queryIntPairs(e.conn, "SELECT id, v FROM tx_native ORDER BY id"))

			e.exec(e.conn, "DELETE FROM tx_native")
			e.exec(e.conn, "INSERT INTO tx_native (v) VALUES (70)")
			require.Equal(e.t, [][2]int{{2, 70}}, e.queryIntPairs(e.conn, "SELECT id, v FROM tx_native ORDER BY id"))
			for _, r := range e.catalogRelations(e.dbName) {
				require.Equal(e.t, catalog.SystemTemporaryTable, r.kind, "DELETE must keep temporary relkind on %s", r.name)
			}
		})

		runCase("special_names_show_tables_and_disconnect_cleanup", "temp_trunc_cleanup", func(e *tempTruncateSubtestEnv) {
			ephemeralConn, err := db.Conn(e.ctx)
			require.NoError(e.t, err)
			e.exec(ephemeralConn, "USE `"+e.dbName+"`")

			e.exec(ephemeralConn, "CREATE TEMPORARY TABLE `select` (id INT AUTO_INCREMENT PRIMARY KEY, k INT, INDEX idx_k (k))")
			e.exec(ephemeralConn, "CREATE TEMPORARY TABLE `temp-dash` (id INT AUTO_INCREMENT PRIMARY KEY, u INT, UNIQUE KEY uk_u (u))")
			e.exec(ephemeralConn, "INSERT INTO `select` (k) VALUES (1), (2)")
			e.exec(ephemeralConn, "INSERT INTO `temp-dash` (u) VALUES (10), (20)")

			e.exec(ephemeralConn, "TRUNCATE TABLE `select`")
			e.exec(ephemeralConn, "TRUNCATE TABLE `temp-dash`")
			e.exec(ephemeralConn, "INSERT INTO `select` (k) VALUES (3)")
			e.exec(ephemeralConn, "INSERT INTO `temp-dash` (u) VALUES (10)")
			require.Equal(e.t, [][2]int{{1, 3}}, e.queryIntPairs(ephemeralConn, "SELECT id, k FROM `select` WHERE k = 3"))
			require.Equal(e.t, [][2]int{{1, 10}}, e.queryIntPairs(ephemeralConn, "SELECT id, u FROM `temp-dash` WHERE u = 10"))

			// SHOW TABLES must not leak physical __mo_tmp_ names.
			for _, tbl := range e.queryStrings(ephemeralConn, "SHOW TABLES") {
				require.False(e.t, defines.IsTempTableName(tbl), "SHOW TABLES leaked physical temp table %s", tbl)
			}

			// DROP TABLE drops the temporary table cleanly.
			e.exec(ephemeralConn, "DROP TABLE `select`")
			_, goneErr := ephemeralConn.ExecContext(e.ctx, "SELECT * FROM `select`")
			requireMySQLErrCode(e.t, goneErr, 1146)

			// Leave `temp-dash` (with unique index) open, truncate once more, then disconnect.
			e.exec(ephemeralConn, "TRUNCATE TABLE `temp-dash`")
			require.NoError(e.t, ephemeralConn.Close())

			// Session disconnect must clean up the truncated temp table and its index table.
			e.waitForCatalogCount(e.dbName, 0)
		})

		// Live 2x same-instance embedded replay of all four updated 4.2-dev BVT flows
		// with wire-type checks and per-round zero-residue verification.
		t.Run("bvt_live_replay_2x_zero_residue", func(t *testing.T) {
			replayDBs := []string{
				"temp_shadow_truncate",
				"temp_trunc_bvt_table2",
				"temp_trunc_bvt_limit",
				"temp_operations",
			}
			exportDir := t.TempDir()
			defer func() {
				cleanupCtx, stop := context.WithTimeout(t.Context(), 30*time.Second)
				defer stop()
				for _, dbName := range replayDBs {
					_, _ = db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS `"+dbName+"`")
				}
			}()

			for round := 1; round <= 2; round++ {
				t.Run(fmt.Sprintf("round_%d", round), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), timeout)
					defer cancel()
					re := &tempTruncateSubtestEnv{t: t, ctx: ctx, db: db, sqlExec: sqlExec, sessionMgr: sessionMgr}

					// Replay 1: temporary_table_truncate_shadow.sql (exact statements + wire types).
					c1, err := db.Conn(ctx)
					require.NoError(t, err)
					c2, err := db.Conn(ctx)
					require.NoError(t, err)

					re.exec(c1, "drop database if exists temp_shadow_truncate")
					re.exec(c1, "create database temp_shadow_truncate")
					re.exec(c1, "use temp_shadow_truncate")
					re.exec(c1, "create table shadow(id int primary key, k int, index idx_k(k))")
					re.exec(c1, "insert into shadow values (100, 7), (101, 8)")
					re.exec(c1, "prepare truncate_shadow_before_temp from 'truncate table shadow'")
					re.exec(c1, "create temporary table shadow(id int auto_increment primary key, k int, index idx_k(k))")
					re.exec(c1, "insert into shadow(k) values (7), (8)")
					re.exec(c1, "truncate table shadow")

					v, typ := re.queryIntWithType(c1, "select count(*) as temp_rows_after_direct from shadow")
					require.Equal(t, 0, v)
					require.Equal(t, "BIGINT", typ)

					re.exec(c1, "insert into shadow(k) values (9)")
					v, typ = re.queryIntWithType(c1, "select id as auto_id_after_direct from shadow")
					require.Equal(t, 1, v)
					require.Equal(t, "INT", typ)

					re.exec(c1, "prepare truncate_shadow_after_temp from 'truncate table shadow'")
					require.Equal(t, 1, re.queryInt(c1, "select count(*) as temp_rows_after_prepare from shadow"))
					re.exec(c1, "insert into shadow(k) values (10), (11)")
					re.exec(c1, "execute truncate_shadow_before_temp")
					require.Equal(t, 0, re.queryInt(c1, "select count(*) as temp_rows_after_execute from shadow"))
					re.exec(c1, "insert into shadow(k) values (12)")
					v, typ = re.queryIntWithType(c1, "select id as auto_id_after_prepared_before from shadow")
					require.Equal(t, 1, v)
					require.Equal(t, "INT", typ)

					re.exec(c1, "execute truncate_shadow_after_temp")
					require.Equal(t, 0, re.queryInt(c1, "select count(*) as auto_rows_after_prepared from shadow"))
					re.exec(c1, "insert into shadow(k) values (13)")
					v, typ = re.queryIntWithType(c1, "select id as auto_id_after_prepared_visible from shadow")
					require.Equal(t, 1, v)
					require.Equal(t, "INT", typ)

					re.exec(c2, "use temp_shadow_truncate")
					require.Equal(t, 2, re.queryInt(c2, "select count(*) as permanent_rows from shadow"))
					v, typ = re.queryIntWithType(c2, "select min(id) as permanent_min_id from shadow")
					require.Equal(t, 100, v)
					require.Equal(t, "INT", typ)

					re.exec(c1, "deallocate prepare truncate_shadow_before_temp")
					re.exec(c1, "deallocate prepare truncate_shadow_after_temp")
					re.exec(c1, "drop table shadow")
					re.exec(c1, "drop database temp_shadow_truncate")
					require.NoError(t, c2.Close())
					require.NoError(t, c1.Close())

					// Replay 2: truncate_table_2.sql temporary table trun_table_02 flow.
					c3, err := db.Conn(ctx)
					require.NoError(t, err)
					re.exec(c3, "drop database if exists temp_trunc_bvt_table2")
					re.exec(c3, "create database temp_trunc_bvt_table2")
					re.exec(c3, "use temp_trunc_bvt_table2")
					re.exec(c3, "create table trun_table_01(clo1 tinyint AUTO_INCREMENT,clo2 smallint not null,clo3 int,clo4 bigint,clo5 tinyint unsigned,clo6 smallint unsigned,clo7 int unsigned,clo8 bigint unsigned,col9 float,col10 double,col11 varchar(255) default 'style',col12 Date,col13 DateTime,col14 timestamp,col15 bool,col16 decimal(5,2),col17 text,col18 json,primary key(clo3,col12),unique key uk1 (col16),key k1 (clo1))")
					re.exec(c3, `insert into trun_table_01 values (1,-2,3,56,9,8,10,50,99.0,82.99,'yellllow','1999-11-11','1999-11-11 12:00:00','2010-11-11 11:00:00.00',false,23.98430943,'tttext','{"a": "3","b": [0,1,2]}')`)
					re.exec(c3, "create temporary table trun_table_02(clo1 tinyint AUTO_INCREMENT,clo2 smallint not null,clo3 int,clo4 bigint,clo5 tinyint unsigned,clo6 smallint unsigned,clo7 int unsigned,clo8 bigint unsigned,col9 float,col10 double,col11 varchar(255) default 'style',col12 Date,col13 DateTime,col14 timestamp,col15 bool,col16 decimal(5,2),col17 text,col18 json,primary key(clo3,col12),unique key uk1 (col16),key k1 (clo1))")
					re.exec(c3, `insert into trun_table_02 values (1,-2,3,56,9,8,10,50,99.0,82.99,'yellllow','1999-11-11','1999-11-11 12:00:00','2010-11-11 11:00:00.00',false,23.98430943,'tttext','{"a": "3","b": [0,1,2]}')`)
					re.exec(c3, `insert into trun_table_02 values (2,-2,90,56,9,8,10,50,99.0,82.99,'yellllow','2011-01-21','1999-11-11 12:00:00','2010-11-11 11:00:00.00',false,98.23,'tttext','{"a": "3","b": [0,1,2]}')`)
					re.exec(c3, `insert into trun_table_02 values (3,-2,100,56,9,8,10,50,99.0,82.99,'yellllow','2021-01-21','1999-11-11 12:00:00','2010-11-11 11:00:00.00',false,77.3,'tttext','{"a": "3","b": [0,1,2]}')`)
					re.exec(c3, `insert into trun_table_02 values (4,-2,102,56,9,8,10,50,99.0,82.99,'yellllow','2022-10-11','1999-11-11 12:00:00','2010-11-11 11:00:00.00',false,209.43,'tttext','{"a": "3","b": [0,1,2]}')`)
					re.exec(c3, "truncate table trun_table_02")
					require.Equal(t, 0, re.queryInt(c3, "select count(*) from trun_table_02"))
					re.exec(c3, "delete from trun_table_02 where clo1=1")
					re.exec(c3, `insert into trun_table_02 values (3,-2,100,56,9,8,10,50,99.0,82.99,'yellllow','2021-01-21','1999-11-11 12:00:00','2010-11-11 11:00:00.00',false,23.98430943,'tttext','{"a": "3","b": [0,1,2]}')`)
					re.exec(c3, `insert into trun_table_02 values (4,-2,102,56,9,8,10,50,99.0,82.99,'yellllow','2022-10-11','1999-11-11 12:00:00','2010-11-11 11:00:00.00',false,2.43,'tttext','{"a": "3","b": [0,1,2]}')`)
					require.Equal(t, [][2]int{{3, 100}, {4, 102}}, re.queryIntPairs(c3, "select clo1, clo3 from trun_table_02 order by clo1"))
					re.exec(c3, "delete from trun_table_02 where clo1=3")
					require.Equal(t, [][2]int{{4, 102}}, re.queryIntPairs(c3, "select clo1, clo3 from trun_table_02"))
					re.exec(c3, "truncate table trun_table_02")
					require.Equal(t, 0, re.queryInt(c3, "select count(*) from trun_table_02"))
					re.exec(c3, "insert into trun_table_02 select * from trun_table_01")
					re.exec(c3, "update trun_table_02 set clo3=90 where clo1=1")
					re.exec(c3, "update trun_table_02 set clo3=90, col12='1992-11-01' where clo1=1")
					require.Equal(t, [][2]int{{1, 90}}, re.queryIntPairs(c3, "select clo1, clo3 from trun_table_02"))
					re.exec(c3, "truncate table trun_table_02")
					require.Equal(t, 0, re.queryInt(c3, "select count(*) from trun_table_02"))
					re.exec(c3, "drop table trun_table_02")
					re.exec(c3, "drop table trun_table_01")
					re.exec(c3, "drop database temp_trunc_bvt_table2")
					require.NoError(t, c3.Close())

					// Replay 3: temporary_table_limitation.sql section 1.1 flow
					// verifying emptiness & wire types immediately after TRUNCATE before DELETE.
					c4, err := db.Conn(ctx)
					require.NoError(t, err)
					re.exec(c4, "drop database if exists temp_trunc_bvt_limit")
					re.exec(c4, "create database temp_trunc_bvt_limit")
					re.exec(c4, "use temp_trunc_bvt_limit")
					re.exec(c4, "create temporary table temp_truncate_test (id int, data varchar(50))")
					re.exec(c4, "insert into temp_truncate_test values (1, 'test1')")
					re.exec(c4, "insert into temp_truncate_test values (2, 'test2')")
					re.exec(c4, "truncate table temp_truncate_test")
					re.assertEmptyQueryWithTypes(c4, "select * from temp_truncate_test", []string{"INT", "VARCHAR"})
					re.exec(c4, "delete from temp_truncate_test")
					re.assertEmptyQueryWithTypes(c4, "select * from temp_truncate_test", []string{"INT", "VARCHAR"})
					re.exec(c4, "drop table temp_truncate_test")
					re.exec(c4, "drop database temp_trunc_bvt_limit")
					require.NoError(t, c4.Close())

					// Replay 4: temporary_table_operations.sql section 1.3 export -> TRUNCATE -> LOAD DATA flow.
					c5, err := db.Conn(ctx)
					require.NoError(t, err)
					csvPath := filepath.Join(exportDir, fmt.Sprintf("temp1_round_%d.csv", round))
					csvSQLPath := strings.ReplaceAll(filepath.ToSlash(csvPath), "'", "''")
					re.exec(c5, "drop database if exists temp_operations")
					re.exec(c5, "create database temp_operations")
					re.exec(c5, "use temp_operations")
					re.exec(c5, "drop table if exists t1")
					re.exec(c5, "create temporary table t1(a bigint, b vecf32(3), c varchar(10), d double)")
					re.exec(c5, `insert into t1 values(1, "[-1,-1,-1]", "aaaa", 1.213)`)
					re.exec(c5, `insert into t1 values(2, "[-1, -1, 0]", "bbbb", 11.213)`)
					re.exec(c5, `insert into t1 values(3, "[1,1,1]", "cccc", 111.213)`)
					v, typ = re.queryIntWithType(c5, "select count(*) from t1")
					require.Equal(t, 3, v)
					require.Equal(t, "BIGINT", typ)

					re.exec(c5, fmt.Sprintf("select * from t1 into outfile '%s'", csvSQLPath))
					re.exec(c5, "truncate table t1")
					require.Equal(t, 0, re.queryInt(c5, "select count(*) from t1"))
					re.exec(c5, fmt.Sprintf("load data infile '%s' into table t1 ignore 1 lines", csvSQLPath))

					v, typ = re.queryIntWithType(c5, "select count(*) from t1")
					require.Equal(t, 3, v)
					require.Equal(t, "BIGINT", typ)

					type opRow struct {
						a int64
						b string
						c string
						d float64
					}
					gotRows := func() []opRow {
						rows, qErr := c5.QueryContext(ctx, "select a, b, c, d from t1 order by a")
						require.NoError(t, qErr)
						defer rows.Close()
						colTypes, ctErr := rows.ColumnTypes()
						require.NoError(t, ctErr)
						require.Len(t, colTypes, 4)
						require.Equal(t, "BIGINT", colTypes[0].DatabaseTypeName())
						require.Equal(t, "VARCHAR", colTypes[1].DatabaseTypeName())
						require.Equal(t, "VARCHAR", colTypes[2].DatabaseTypeName())
						require.Equal(t, "DOUBLE", colTypes[3].DatabaseTypeName())
						var scanned []opRow
						for rows.Next() {
							var r opRow
							require.NoError(t, rows.Scan(&r.a, &r.b, &r.c, &r.d))
							scanned = append(scanned, r)
						}
						require.NoError(t, rows.Err())
						return scanned
					}()
					require.Equal(t, []opRow{
						{a: 1, b: "[-1, -1, -1]", c: "aaaa", d: 1.213},
						{a: 2, b: "[-1, -1, 0]", c: "bbbb", d: 11.213},
						{a: 3, b: "[1, 1, 1]", c: "cccc", d: 111.213},
					}, gotRows)

					re.exec(c5, "drop table t1")
					re.exec(c5, "drop database temp_operations")
					require.NoError(t, c5.Close())
					require.NoError(t, os.Remove(csvPath))
					_, statErr := os.Stat(csvPath)
					require.ErrorIs(t, statErr, os.ErrNotExist)

					// Per-round zero-residue check across all replay databases.
					for _, dbName := range replayDBs {
						re.assertDatabaseDropped(dbName)
						re.waitForCatalogCount(dbName, 0)
					}
				})
			}
		})
	})
}
