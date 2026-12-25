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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestForUpdateNowait(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		const dbName = "for_update_nowait_test"
		_, err = db.ExecContext(ctx, "drop database if exists "+dbName)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "create database "+dbName)
		require.NoError(t, err)
		defer func() {
			_, _ = db.ExecContext(ctx, "drop database if exists "+dbName)
		}()

		openSession := func(t *testing.T) *sql.Conn {
			t.Helper()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			_, err = conn.ExecContext(ctx, "use "+dbName)
			require.NoError(t, err)
			return conn
		}

		assertNowaitErr := func(t *testing.T, elapsed time.Duration, err error) {
			t.Helper()
			require.Error(t, err)
			require.Less(t, elapsed, 2*time.Second, "NOWAIT must fail immediately without blocking")
			var mysqlErr *mysql.MySQLError
			require.True(t, errors.As(err, &mysqlErr), "expected MySQLError, got %T: %v", err, err)
			require.Equal(t, uint16(3572), mysqlErr.Number, "expected ER_LOCK_NOWAIT (3572), got %v", mysqlErr)
			require.Equal(t, [5]byte{'H', 'Y', '0', '0', '0'}, mysqlErr.SQLState)
		}

		queryIDs := func(t *testing.T, conn *sql.Conn, query string, args ...any) ([]int, time.Duration, error) {
			t.Helper()
			start := time.Now()
			rows, err := conn.QueryContext(ctx, query, args...)
			elapsed := time.Since(start)
			if err != nil {
				return nil, elapsed, err
			}
			defer rows.Close()
			var ids []int
			for rows.Next() {
				var id int
				if scanErr := rows.Scan(&id); scanErr != nil {
					return nil, time.Since(start), scanErr
				}
				ids = append(ids, id)
			}
			return ids, time.Since(start), rows.Err()
		}

		setup := openSession(t)
		_, err = setup.ExecContext(ctx, "create table t (id int primary key, k int, v varchar(32), key idx_k(k))")
		require.NoError(t, err)
		// Insert rows across separate transactions to exercise both single-batch and multi-batch scans.
		_, err = setup.ExecContext(ctx, "insert into t values (1, 100, 'r1')")
		require.NoError(t, err)
		_, err = setup.ExecContext(ctx, "insert into t values (2, 200, 'r2')")
		require.NoError(t, err)
		_, err = setup.ExecContext(ctx, "insert into t values (3, 300, 'r3')")
		require.NoError(t, err)

		// 1. Exact SQL-T02 repro: FOR UPDATE NOWAIT returns 3572/HY000 immediately and preserves earlier writes in explicit txn.
		t.Run("ExactSQLT02PreservesEarlierWriteAndCommits", func(t *testing.T) {
			s1 := openSession(t)
			s2 := openSession(t)

			_, err := s1.ExecContext(ctx, "begin")
			require.NoError(t, err)
			defer func() { _, _ = s1.ExecContext(ctx, "rollback") }()

			ids, _, err := queryIDs(t, s1, "select id from t where id = 1 for update")
			require.NoError(t, err)
			require.Equal(t, []int{1}, ids)

			_, err = s2.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "insert into t values (10, 1000, 'earlier')")
			require.NoError(t, err)

			_, elapsed, err := queryIDs(t, s2, "select id from t where id = 1 for update nowait")
			assertNowaitErr(t, elapsed, err)

			// Explicit transaction in s2 must remain open with earlier insert intact and committable.
			var v string
			require.NoError(t, s2.QueryRowContext(ctx, "select v from t where id = 10").Scan(&v))
			require.Equal(t, "earlier", v)

			_, err = s2.ExecContext(ctx, "update t set v = 'earlier_updated' where id = 10")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "commit")
			require.NoError(t, err)

			_, err = s1.ExecContext(ctx, "rollback")
			require.NoError(t, err)

			require.NoError(t, setup.QueryRowContext(ctx, "select v from t where id = 10").Scan(&v))
			require.Equal(t, "earlier_updated", v)
		})

		// 2. FOR SHARE NOWAIT vs FOR UPDATE (3572, preserves earlier writes) and FOR SHARE NOWAIT vs FOR SHARE (compatible),
		// plus shared->exclusive upgrade conflict preserving earlier writes and shared lock.
		t.Run("ForShareNowaitConflictCompatibleAndUpgrade", func(t *testing.T) {
			s1 := openSession(t)
			s2 := openSession(t)

			// 2a. FOR SHARE NOWAIT vs FOR UPDATE -> 3572 and earlier write preserved.
			_, err := s1.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, _, err = queryIDs(t, s1, "select id from t where id = 1 for update")
			require.NoError(t, err)

			_, err = s2.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "insert into t values (11, 1100, 'share_earlier')")
			require.NoError(t, err)

			_, elapsed, err := queryIDs(t, s2, "select id from t where id = 1 for share nowait")
			assertNowaitErr(t, elapsed, err)

			var v string
			require.NoError(t, s2.QueryRowContext(ctx, "select v from t where id = 11").Scan(&v))
			require.Equal(t, "share_earlier", v)
			_, err = s2.ExecContext(ctx, "commit")
			require.NoError(t, err)
			_, err = s1.ExecContext(ctx, "rollback")
			require.NoError(t, err)

			// 2b. FOR SHARE NOWAIT vs FOR SHARE -> succeeds; upgrade conflict returns 3572 without releasing shared lock.
			_, err = s1.ExecContext(ctx, "begin")
			require.NoError(t, err)
			ids, _, err := queryIDs(t, s1, "select id from t where id = 1 for share")
			require.NoError(t, err)
			require.Equal(t, []int{1}, ids)

			_, err = s2.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "update t set v = 'kept_share' where id = 11")
			require.NoError(t, err)

			ids, elapsed, err = queryIDs(t, s2, "select id from t where id = 1 for share nowait")
			require.NoError(t, err)
			require.Less(t, elapsed, 2*time.Second)
			require.Equal(t, []int{1}, ids)

			// Both s1 and s2 hold SHARE on id=1 -> s2 upgrading to FOR UPDATE NOWAIT must fail 3572.
			_, elapsed, err = queryIDs(t, s2, "select id from t where id = 1 for update nowait")
			assertNowaitErr(t, elapsed, err)

			// s2's earlier write AND s2's SHARE lock on id=1 must both remain intact.
			require.NoError(t, s2.QueryRowContext(ctx, "select v from t where id = 11").Scan(&v))
			require.Equal(t, "kept_share", v)
			_, elapsed, err = queryIDs(t, s1, "select id from t where id = 1 for update nowait")
			assertNowaitErr(t, elapsed, err)

			_, err = s2.ExecContext(ctx, "commit")
			require.NoError(t, err)
			_, err = s1.ExecContext(ctx, "rollback")
			require.NoError(t, err)
		})

		// 3. Multi-row partial-grant cleanup: failing on id=2 leaves ZERO leaked lock on id=1 while preserving id=10 write/lock.
		t.Run("MultiRowPartialGrantCleanup", func(t *testing.T) {
			s1 := openSession(t)
			s2 := openSession(t)
			s3 := openSession(t)

			_, err := s1.ExecContext(ctx, "begin")
			require.NoError(t, err)
			defer func() { _, _ = s1.ExecContext(ctx, "rollback") }()

			ids, _, err := queryIDs(t, s1, "select id from t where id = 2 for update")
			require.NoError(t, err)
			require.Equal(t, []int{2}, ids)

			_, err = s2.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "update t set v = 'kept' where id = 10")
			require.NoError(t, err)

			_, elapsed, err := queryIDs(t, s2, "select id from t where id in (1, 2) for update nowait")
			assertNowaitErr(t, elapsed, err)

			// s2's earlier write on id=10 is preserved.
			var v string
			require.NoError(t, s2.QueryRowContext(ctx, "select v from t where id = 10").Scan(&v))
			require.Equal(t, "kept", v)

			// s3 must immediately acquire id=1 -> proves ZERO leaked lock on id=1 from s2's failed NOWAIT statement.
			_, err = s3.ExecContext(ctx, "begin")
			require.NoError(t, err)
			ids, elapsed, err = queryIDs(t, s3, "select id from t where id = 1 for update nowait")
			require.NoError(t, err)
			require.Less(t, elapsed, 2*time.Second)
			require.Equal(t, []int{1}, ids)

			// s2's earlier lock on id=10 is still held -> s3 attempting NOWAIT on id=10 fails 3572.
			_, elapsed, err = queryIDs(t, s3, "select id from t where id = 10 for update nowait")
			assertNowaitErr(t, elapsed, err)

			_, err = s3.ExecContext(ctx, "rollback")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "commit")
			require.NoError(t, err)
			_, err = s1.ExecContext(ctx, "rollback")
			require.NoError(t, err)

			require.NoError(t, setup.QueryRowContext(ctx, "select v from t where id = 10").Scan(&v))
			require.Equal(t, "kept", v)
		})

		// 4. Self-reentrance, SQL PREPARE/EXECUTE, binary COM_STMT_PREPARE, secondary index, ORDER BY/LIMIT,
		// non-conflicting lock acquisition, and unquoted `nowait` identifier compatibility.
		t.Run("SelfReentrantPreparedSecondaryIndexOrderLimitAndIdent", func(t *testing.T) {
			s1 := openSession(t)
			s2 := openSession(t)

			// 4a. Non-conflicting NOWAIT acquires lock and self-reentrant NOWAIT succeeds.
			_, err := s1.ExecContext(ctx, "begin")
			require.NoError(t, err)
			defer func() { _, _ = s1.ExecContext(ctx, "rollback") }()

			ids, _, err := queryIDs(t, s1, "select id from t where id = 1 for update nowait")
			require.NoError(t, err)
			require.Equal(t, []int{1}, ids)

			// Self-reentrant FOR UPDATE NOWAIT and FOR SHARE NOWAIT on own locked row succeed.
			ids, _, err = queryIDs(t, s1, "select id from t where id = 1 for update nowait")
			require.NoError(t, err)
			require.Equal(t, []int{1}, ids)
			ids, _, err = queryIDs(t, s1, "select id from t where id = 1 for share nowait")
			require.NoError(t, err)
			require.Equal(t, []int{1}, ids)

			// 4b. SQL PREPARE/EXECUTE and binary COM_STMT_PREPARE/COM_STMT_EXECUTE return 3572 and preserve txn.
			_, err = s2.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "insert into t values (12, 1200, 'prep_kept')")
			require.NoError(t, err)

			_, err = s2.ExecContext(ctx, "prepare p_nowait from 'select id from t where id = ? for update nowait'")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "set @target_id = 1")
			require.NoError(t, err)
			_, elapsed, err := queryIDs(t, s2, "execute p_nowait using @target_id")
			assertNowaitErr(t, elapsed, err)
			_, err = s2.ExecContext(ctx, "deallocate prepare p_nowait")
			require.NoError(t, err)

			// Binary protocol COM_STMT_PREPARE / COM_STMT_EXECUTE.
			func() {
				stmt, err := s2.PrepareContext(ctx, "select id from t where id = ? for update nowait")
				require.NoError(t, err)
				defer stmt.Close()
				start := time.Now()
				rows, err := stmt.QueryContext(ctx, 1)
				elapsed := time.Since(start)
				if err == nil {
					defer rows.Close()
					for rows.Next() {
					}
					err = rows.Err()
				}
				assertNowaitErr(t, elapsed, err)
			}()

			// Secondary index lookup + ORDER BY/LIMIT with FOR UPDATE NOWAIT.
			_, elapsed, err = queryIDs(t, s2, "select id from t where k = 100 for update nowait")
			assertNowaitErr(t, elapsed, err)
			_, elapsed, err = queryIDs(t, s2, "select id from t where id = 1 order by id limit 1 for update nowait")
			assertNowaitErr(t, elapsed, err)

			// Earlier insert in s2 survived all four failed NOWAIT statements.
			var v string
			require.NoError(t, s2.QueryRowContext(ctx, "select v from t where id = 12").Scan(&v))
			require.Equal(t, "prep_kept", v)
			_, err = s2.ExecContext(ctx, "commit")
			require.NoError(t, err)
			_, err = s1.ExecContext(ctx, "rollback")
			require.NoError(t, err)

			// 4c. Unquoted `nowait` identifier remains usable as table/column/alias.
			_, err = setup.ExecContext(ctx, "create table nowait (nowait int primary key)")
			require.NoError(t, err)
			_, err = setup.ExecContext(ctx, "insert into nowait values (42)")
			require.NoError(t, err)
			var got int
			require.NoError(t, setup.QueryRowContext(ctx, "select nowait as nowait from nowait where nowait = 42 for update nowait").Scan(&got))
			require.Equal(t, 42, got)
		})

		// 5. Cross-target JOIN rejection & SHARE->EXCLUSIVE multi-row conflict preserve zero leaked locks,
		// original SHARE mode, and earlier writes in explicit transactions (F1).
		t.Run("CrossTargetJoinAndShareUpgradeNoLeak", func(t *testing.T) {
			_, err := setup.ExecContext(ctx, "create table a (id int primary key, v int)")
			require.NoError(t, err)
			_, err = setup.ExecContext(ctx, "create table b (id int primary key)")
			require.NoError(t, err)
			_, err = setup.ExecContext(ctx, "insert into a values (1, 0), (2, 0), (9, 0)")
			require.NoError(t, err)
			_, err = setup.ExecContext(ctx, "insert into b values (1)")
			require.NoError(t, err)

			s1 := openSession(t)
			s2 := openSession(t)
			s3 := openSession(t)

			// 5a. Multi-table JOIN with FOR UPDATE NOWAIT must fail closed BEFORE locking table a(1),
			// while preserving s2's earlier write & lock on a(9).
			_, err = s1.ExecContext(ctx, "begin")
			require.NoError(t, err)
			defer func() { _, _ = s1.ExecContext(ctx, "rollback") }()
			_, _, err = queryIDs(t, s1, "select id from b where id = 1 for update")
			require.NoError(t, err)

			_, err = s2.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, err = s2.ExecContext(ctx, "update a set v = v + 1 where id = 9")
			require.NoError(t, err)

			_, _, err = queryIDs(t, s2, "select a.id from a join b on a.id = b.id where a.id = 1 for update nowait")
			require.Error(t, err)

			// s3 must immediately acquire a(1) (zero leaked lock) while a(9) remains locked by s2.
			_, err = s3.ExecContext(ctx, "begin")
			require.NoError(t, err)
			ids, elapsed, err := queryIDs(t, s3, "select id from a where id = 1 for update nowait")
			require.NoError(t, err)
			require.Less(t, elapsed, 2*time.Second)
			require.Equal(t, []int{1}, ids)
			_, elapsed, err = queryIDs(t, s3, "select id from a where id = 9 for update nowait")
			assertNowaitErr(t, elapsed, err)
			_, err = s3.ExecContext(ctx, "rollback")
			require.NoError(t, err)

			// 5b. Earlier SHARE lock on a(1) must NOT be upgraded to EXCLUSIVE when a multi-row
			// FOR UPDATE NOWAIT on a(1), a(2) conflicts on a(2).
			_, _, err = queryIDs(t, s1, "select id from a where id = 2 for update")
			require.NoError(t, err)
			ids, _, err = queryIDs(t, s2, "select id from a where id = 1 for share")
			require.NoError(t, err)
			require.Equal(t, []int{1}, ids)

			_, elapsed, err = queryIDs(t, s2, "select id from a where id in (1, 2) for update nowait")
			assertNowaitErr(t, elapsed, err)

			// s3 FOR SHARE NOWAIT on a(1) must succeed (not upgraded to EXCLUSIVE),
			// while s3 FOR UPDATE NOWAIT on a(1) must fail 3572 (s2's earlier SHARE preserved).
			_, err = s3.ExecContext(ctx, "begin")
			require.NoError(t, err)
			ids, elapsed, err = queryIDs(t, s3, "select id from a where id = 1 for share nowait")
			require.NoError(t, err)
			require.Less(t, elapsed, 2*time.Second)
			require.Equal(t, []int{1}, ids)
			_, elapsed, err = queryIDs(t, s3, "select id from a where id = 1 for update nowait")
			assertNowaitErr(t, elapsed, err)
			_, err = s3.ExecContext(ctx, "rollback")
			require.NoError(t, err)

			_, err = s2.ExecContext(ctx, "commit")
			require.NoError(t, err)
			_, err = s1.ExecContext(ctx, "rollback")
			require.NoError(t, err)

			var v int
			require.NoError(t, setup.QueryRowContext(ctx, "select v from a where id = 9").Scan(&v))
			require.Equal(t, 1, v)
		})
	})
}
