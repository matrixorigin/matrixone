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
	"database/sql/driver"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/stretchr/testify/require"
)

type truncatePartitionSubtestEnv struct {
	t      testing.TB
	ctx    context.Context
	conn   *sql.Conn
	dbName string
}

func (e *truncatePartitionSubtestEnv) requireConn() *sql.Conn {
	e.t.Helper()
	require.NotNil(e.t, e.conn, "subtest connection for %s already discarded", e.dbName)
	return e.conn
}

func (e *truncatePartitionSubtestEnv) exec(stmt string) {
	e.t.Helper()
	_, err := e.requireConn().ExecContext(e.ctx, stmt)
	require.NoError(e.t, err, stmt)
}

func (e *truncatePartitionSubtestEnv) queryStrings(query string, args ...any) []string {
	e.t.Helper()
	rows, err := e.requireConn().QueryContext(e.ctx, query, args...)
	require.NoError(e.t, err, query)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		require.NoError(e.t, rows.Scan(&s))
		out = append(out, s)
	}
	require.NoError(e.t, rows.Err())
	return out
}

func (e *truncatePartitionSubtestEnv) queryIntPairs(query string, args ...any) [][2]int {
	e.t.Helper()
	rows, err := e.requireConn().QueryContext(e.ctx, query, args...)
	require.NoError(e.t, err, query)
	defer rows.Close()
	var out [][2]int
	for rows.Next() {
		var a, b int
		require.NoError(e.t, rows.Scan(&a, &b))
		out = append(out, [2]int{a, b})
	}
	require.NoError(e.t, rows.Err())
	return out
}

func (e *truncatePartitionSubtestEnv) assertVisibleTables(want []string) {
	e.t.Helper()
	gotShow := e.queryStrings(fmt.Sprintf("SHOW TABLES FROM `%s`", e.dbName))
	require.Equal(e.t, want, gotShow, "SHOW TABLES must not expose internal partition tables")

	gotInfo := e.queryStrings(
		"SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? ORDER BY TABLE_NAME",
		e.dbName,
	)
	require.Equal(e.t, want, gotInfo, "information_schema.TABLES must not expose internal partition tables")
}

func (e *truncatePartitionSubtestEnv) assertPartitionMetadata(tableName string, wantCount int) {
	e.t.Helper()
	conn := e.requireConn()
	var parentID uint64
	err := conn.QueryRowContext(e.ctx,
		"SELECT rel_id FROM mo_catalog.mo_tables WHERE account_id = 0 AND reldatabase = ? AND relname = ?",
		e.dbName, tableName,
	).Scan(&parentID)
	require.NoError(e.t, err)
	require.NotZero(e.t, parentID)

	rows, err := conn.QueryContext(e.ctx, `
		SELECT p.partition_name, t.relname, t.relkind, t.extra_info
		FROM mo_catalog.mo_partition_tables p
		JOIN mo_catalog.mo_tables t ON t.rel_id = p.partition_id
		WHERE p.primary_table_id = ? AND t.account_id = 0 AND t.reldatabase = ?
		ORDER BY p.partition_ordinal_position`,
		parentID, e.dbName,
	)
	require.NoError(e.t, err)
	defer rows.Close()

	count := 0
	for rows.Next() {
		var partName, relName, relKind string
		var extraBytes []byte
		require.NoError(e.t, rows.Scan(&partName, &relName, &relKind, &extraBytes))
		count++
		require.Equal(e.t, catalog.SystemPartitionRel, relKind,
			"partition %s (%s) must preserve SystemPartitionRel relkind", partName, relName)
		extra := api.MustUnmarshalTblExtra(extraBytes)
		require.True(e.t, features.IsPartition(extra.FeatureFlag),
			"partition %s (%s) must preserve features.Partition flag", partName, relName)
		require.Equal(e.t, parentID, extra.ParentTableID,
			"partition %s (%s) must preserve ParentTableID", partName, relName)
	}
	require.NoError(e.t, rows.Err())
	require.Equal(e.t, wantCount, count)
}

func (e *truncatePartitionSubtestEnv) assertDatabaseDropped() {
	e.t.Helper()
	var cnt int
	err := e.requireConn().QueryRowContext(e.ctx,
		"SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
		e.dbName,
	).Scan(&cnt)
	require.NoError(e.t, err)
	require.Zero(e.t, cnt, "database %s should be removed after DROP DATABASE", e.dbName)
}

// runExplicitTxn guards a pinned-connection transaction so any assertion
// failure rolls back on the lock-holding connection before the subtest's
// deferred connection close and DROP DATABASE cleanup run.
func (e *truncatePartitionSubtestEnv) runExplicitTxn(fn func(finish func(termStmt string))) {
	e.t.Helper()
	e.exec("BEGIN")
	active := true
	defer func() {
		if !active || e.conn == nil {
			return
		}
		rbCtx, stop := context.WithTimeout(context.WithoutCancel(e.ctx), 10*time.Second)
		defer stop()
		if _, err := e.conn.ExecContext(rbCtx, "ROLLBACK"); err != nil {
			e.t.Errorf("cleanup ROLLBACK on %s failed: %v", e.dbName, err)
			if closeErr := e.conn.Close(); closeErr != nil && !errors.Is(closeErr, sql.ErrConnDone) {
				e.t.Errorf("close connection after failed ROLLBACK on %s: %v", e.dbName, closeErr)
			}
			e.conn = nil
			e.t.FailNow()
		}
	}()
	fn(func(termStmt string) {
		e.t.Helper()
		e.exec(termStmt)
		active = false
	})
}

func TestTruncatePartitionPreservesMetadataAndDropDatabase(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		runCase := func(name, dbName string, body func(e *truncatePartitionSubtestEnv)) {
			t.Run(name, func(t *testing.T) {
				conn, err := db.Conn(ctx)
				require.NoError(t, err)

				env := &truncatePartitionSubtestEnv{
					t:      t,
					ctx:    ctx,
					conn:   conn,
					dbName: dbName,
				}
				// LIFO cleanup order:
				// 1. Any active explicit transaction rolls back on env.conn (inside runExplicitTxn).
				// 2. env.conn closes, isolating sibling subtests and releasing session locks.
				// 3. DROP DATABASE IF EXISTS runs with a bounded timeout and reports errors.
				defer func() {
					cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer stop()
					if _, err := db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+dbName); err != nil {
						t.Errorf("cleanup DROP DATABASE %s failed: %v", dbName, err)
					}
				}()
				defer func() {
					if env.conn != nil {
						if err := env.conn.Close(); err != nil {
							t.Errorf("close subtest connection for %s: %v", dbName, err)
						}
						env.conn = nil
					}
				}()

				env.exec("DROP DATABASE IF EXISTS " + dbName)
				body(env)
			})
		}

		runCase("issue_31915_direct_drop_database_repro", "trunc_part_issue_31915", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec("CREATE TABLE p1 (id INT, v INT) PARTITION BY HASH(id) PARTITIONS 2")
			e.exec("INSERT INTO p1 VALUES (1, 10), (2, 20)")
			e.exec("ALTER TABLE p1 TRUNCATE PARTITION p0")
			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()

			// Recreating the same database and table must succeed cleanly.
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec("CREATE TABLE p1 (id INT, v INT) PARTITION BY HASH(id) PARTITIONS 2")
			e.exec("INSERT INTO p1 VALUES (1, 100), (2, 200)")
			require.Equal(e.t, [][2]int{{1, 100}, {2, 200}}, e.queryIntPairs("SELECT id, v FROM p1 ORDER BY id"))
			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()
		})

		runCase("named_partition_replay", "named_part_replay", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec("CREATE TABLE src (id INT PRIMARY KEY) PARTITION BY KEY(id) (PARTITION `east's`, PARTITION `west``side`)")
			e.exec("INSERT INTO src VALUES (1), (2)")
			e.exec("CREATE TABLE copy_src LIKE src")
			e.exec("RENAME TABLE copy_src TO dst")
			e.exec("ALTER TABLE src ADD COLUMN v INT, ALGORITHM=COPY")
			for _, table := range []string{"src", "dst"} {
				got := e.queryStrings("SELECT partition_name FROM information_schema.partitions WHERE table_schema=? AND table_name=? ORDER BY partition_ordinal_position", e.dbName, table)
				require.Equal(e.t, []string{"east's", "west`side"}, got, table)
				var name, ddl string
				require.NoError(e.t, e.requireConn().QueryRowContext(e.ctx, "SHOW CREATE TABLE "+table).Scan(&name, &ddl))
				require.Contains(e.t, ddl, "partition `east's`, partition `west``side`")
			}
			require.Equal(e.t, []string{"1", "2"}, e.queryStrings("SELECT cast(id as char) FROM src ORDER BY id"))
			e.exec("ALTER TABLE src TRUNCATE PARTITION `east's`, `west``side`")
			require.Empty(e.t, e.queryStrings("SELECT cast(id as char) FROM src"))
			e.exec("DROP TABLE dst, src")

			e.exec("CREATE TABLE implicit_src (id INT) PARTITION BY HASH(id) PARTITIONS 2")
			e.exec("CREATE TABLE implicit_dst LIKE implicit_src")
			got := e.queryStrings("SELECT partition_name FROM information_schema.partitions WHERE table_schema=? AND table_name='implicit_dst' ORDER BY partition_ordinal_position", e.dbName)
			require.Equal(e.t, []string{"p0", "p1"}, got)
			e.exec("DROP TABLE implicit_dst, implicit_src")
		})

		runCase("hash_partition_indexes_repeated_and_all", "trunc_part_hash_db", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec("CREATE TABLE p1 (id INT PRIMARY KEY, v INT, INDEX idx_v (v)) PARTITION BY HASH(id) PARTITIONS 2")
			e.exec("INSERT INTO p1 VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)")
			initialRows := e.queryIntPairs("SELECT id, v FROM p1 ORDER BY id")
			require.Len(e.t, initialRows, 6)

			// Truncate p0 and verify p0 rows were removed while p1 rows and index lookups remain intact.
			e.exec("ALTER TABLE p1 TRUNCATE PARTITION p0")
			e.assertVisibleTables([]string{"p1"})
			e.assertPartitionMetadata("p1", 2)
			retained := e.queryIntPairs("SELECT id, v FROM p1 ORDER BY id")
			require.NotEmpty(e.t, retained)
			require.Less(e.t, len(retained), len(initialRows))
			retainedSet := make(map[int]bool, len(retained))
			for _, row := range retained {
				retainedSet[row[0]] = true
			}
			require.Equal(e.t, [][2]int{retained[0]},
				e.queryIntPairs("SELECT id, v FROM p1 WHERE v = ?", retained[0][1]))

			// Re-insert the truncated p0 rows with updated values, verify all rows visible,
			// then truncate p0 a second time and verify the exact same p1 rows survive.
			for _, row := range initialRows {
				if !retainedSet[row[0]] {
					e.exec(fmt.Sprintf("INSERT INTO p1 VALUES (%d, %d)", row[0], row[1]*10))
				}
			}
			require.Len(e.t, e.queryIntPairs("SELECT id, v FROM p1 ORDER BY id"), len(initialRows))
			e.exec("ALTER TABLE p1 TRUNCATE PARTITION p0")
			e.assertVisibleTables([]string{"p1"})
			e.assertPartitionMetadata("p1", 2)
			require.Equal(e.t, retained, e.queryIntPairs("SELECT id, v FROM p1 ORDER BY id"))

			// Truncate ALL partitions, verify empty and reusable, then DROP DATABASE directly.
			e.exec("ALTER TABLE p1 TRUNCATE PARTITION ALL")
			e.assertVisibleTables([]string{"p1"})
			e.assertPartitionMetadata("p1", 2)
			require.Empty(e.t, e.queryIntPairs("SELECT id, v FROM p1 ORDER BY id"))

			e.exec("INSERT INTO p1 VALUES (6, 60), (7, 70)")
			require.Equal(e.t, [][2]int{{6, 60}, {7, 70}}, e.queryIntPairs("SELECT id, v FROM p1 ORDER BY id"))
			require.Equal(e.t, [][2]int{{6, 60}}, e.queryIntPairs("SELECT id, v FROM p1 WHERE v = 60"))

			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()
		})

		runCase("key_partition_auto_increment_and_repartition", "trunc_part_key_db", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec("CREATE TABLE p_key (id INT AUTO_INCREMENT PRIMARY KEY, v INT, UNIQUE KEY uk_id_v (id, v)) PARTITION BY KEY(id) PARTITIONS 2")
			e.exec("INSERT INTO p_key (v) VALUES (10), (20), (30), (40)")

			e.exec("ALTER TABLE p_key TRUNCATE PARTITION p0")
			e.assertVisibleTables([]string{"p_key"})
			e.assertPartitionMetadata("p_key", 2)

			e.exec("INSERT INTO p_key (v) VALUES (50)")
			var maxID int
			require.NoError(e.t, e.requireConn().QueryRowContext(e.ctx, "SELECT MAX(id) FROM p_key").Scan(&maxID))
			require.GreaterOrEqual(e.t, maxID, 5)

			// Follow TRUNCATE PARTITION with ADD and COALESCE PARTITION.
			e.exec("ALTER TABLE p_key ADD PARTITION PARTITIONS 2")
			e.assertVisibleTables([]string{"p_key"})
			e.assertPartitionMetadata("p_key", 4)

			e.exec("ALTER TABLE p_key COALESCE PARTITION 1")
			e.assertVisibleTables([]string{"p_key"})
			e.assertPartitionMetadata("p_key", 3)

			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()
		})

		runCase("range_partition_multi_add_drop_and_drop_db", "trunc_part_range_db", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec(`CREATE TABLE p_range (
				id INT PRIMARY KEY,
				v INT,
				INDEX idx_v (v)
			) PARTITION BY RANGE(id) (
				PARTITION p0 VALUES LESS THAN (10),
				PARTITION p1 VALUES LESS THAN (20),
				PARTITION p2 VALUES LESS THAN (30)
			)`)
			e.exec("INSERT INTO p_range VALUES (1, 10), (5, 50), (15, 150), (25, 250)")

			e.exec("ALTER TABLE p_range TRUNCATE PARTITION p0")
			e.assertVisibleTables([]string{"p_range"})
			e.assertPartitionMetadata("p_range", 3)
			require.Equal(e.t, [][2]int{{15, 150}, {25, 250}}, e.queryIntPairs("SELECT id, v FROM p_range ORDER BY id"))

			e.exec("INSERT INTO p_range VALUES (2, 20)")
			require.Equal(e.t, [][2]int{{2, 20}, {15, 150}, {25, 250}}, e.queryIntPairs("SELECT id, v FROM p_range ORDER BY id"))

			// Truncate multiple partitions in one statement, then ADD + DROP PARTITION.
			e.exec("ALTER TABLE p_range TRUNCATE PARTITION p0, p1")
			e.assertVisibleTables([]string{"p_range"})
			e.assertPartitionMetadata("p_range", 3)
			require.Equal(e.t, [][2]int{{25, 250}}, e.queryIntPairs("SELECT id, v FROM p_range ORDER BY id"))

			e.exec("ALTER TABLE p_range ADD PARTITION (PARTITION p3 VALUES LESS THAN (40))")
			e.exec("INSERT INTO p_range VALUES (35, 350)")
			e.assertVisibleTables([]string{"p_range"})
			e.assertPartitionMetadata("p_range", 4)

			e.exec("ALTER TABLE p_range DROP PARTITION p0")
			e.assertVisibleTables([]string{"p_range"})
			e.assertPartitionMetadata("p_range", 3)
			require.Equal(e.t, [][2]int{{25, 250}, {35, 350}}, e.queryIntPairs("SELECT id, v FROM p_range ORDER BY id"))

			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()
		})

		runCase("list_partition_empty_populated_and_all", "trunc_part_list_db", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec(`CREATE TABLE p_list (
				id INT PRIMARY KEY,
				v INT
			) PARTITION BY LIST(id) (
				PARTITION p0 VALUES IN (1, 2),
				PARTITION p1 VALUES IN (3, 4),
				PARTITION p2 VALUES IN (5, 6)
			)`)

			// Empty table truncate.
			e.exec("ALTER TABLE p_list TRUNCATE PARTITION p0")
			e.assertVisibleTables([]string{"p_list"})
			e.assertPartitionMetadata("p_list", 3)

			// Populated table truncate.
			e.exec("INSERT INTO p_list VALUES (1, 10), (3, 30), (5, 50)")
			e.exec("ALTER TABLE p_list TRUNCATE PARTITION p0")
			e.assertVisibleTables([]string{"p_list"})
			e.assertPartitionMetadata("p_list", 3)
			require.Equal(e.t, [][2]int{{3, 30}, {5, 50}}, e.queryIntPairs("SELECT id, v FROM p_list ORDER BY id"))

			e.exec("INSERT INTO p_list VALUES (2, 20)")
			require.Equal(e.t, [][2]int{{2, 20}, {3, 30}, {5, 50}}, e.queryIntPairs("SELECT id, v FROM p_list ORDER BY id"))

			e.exec("ALTER TABLE p_list TRUNCATE PARTITION ALL")
			e.assertVisibleTables([]string{"p_list"})
			e.assertPartitionMetadata("p_list", 3)
			require.Empty(e.t, e.queryIntPairs("SELECT id, v FROM p_list ORDER BY id"))

			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()
		})

		runCase("explicit_txn_rollback_and_commit", "trunc_part_txn_db", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec(`CREATE TABLE p_txn (
				id INT PRIMARY KEY,
				v INT
			) PARTITION BY RANGE(id) (
				PARTITION p0 VALUES LESS THAN (10),
				PARTITION p1 VALUES LESS THAN (20)
			)`)
			e.exec("INSERT INTO p_txn VALUES (1, 10), (11, 110)")

			// Rollback must restore pre-truncate rows and partition metadata.
			e.runExplicitTxn(func(finish func(string)) {
				e.exec("ALTER TABLE p_txn TRUNCATE PARTITION p0")
				require.Equal(e.t, [][2]int{{11, 110}}, e.queryIntPairs("SELECT id, v FROM p_txn ORDER BY id"))
				finish("ROLLBACK")
			})
			require.Equal(e.t, [][2]int{{1, 10}, {11, 110}}, e.queryIntPairs("SELECT id, v FROM p_txn ORDER BY id"))
			e.assertVisibleTables([]string{"p_txn"})
			e.assertPartitionMetadata("p_txn", 2)

			// Commit preserves partition metadata and allows subsequent SHOW TABLES / INSERT / DROP DATABASE.
			e.runExplicitTxn(func(finish func(string)) {
				e.exec("ALTER TABLE p_txn TRUNCATE PARTITION p0")
				e.exec("INSERT INTO p_txn VALUES (2, 20)")
				e.assertVisibleTables([]string{"p_txn"})
				finish("COMMIT")
			})

			require.Equal(e.t, [][2]int{{2, 20}, {11, 110}}, e.queryIntPairs("SELECT id, v FROM p_txn ORDER BY id"))
			e.assertVisibleTables([]string{"p_txn"})
			e.assertPartitionMetadata("p_txn", 2)

			// An interrupted explicit transaction (unwinding before finish) must roll back on
			// the pinned connection so a separate connection can DROP DATABASE without lock wait.
			e.runExplicitTxn(func(func(string)) {
				e.exec("ALTER TABLE p_txn TRUNCATE PARTITION p0")
				require.Equal(e.t, [][2]int{{11, 110}}, e.queryIntPairs("SELECT id, v FROM p_txn ORDER BY id"))
			})
			require.Equal(e.t, [][2]int{{2, 20}, {11, 110}}, e.queryIntPairs("SELECT id, v FROM p_txn ORDER BY id"))
			e.assertVisibleTables([]string{"p_txn"})
			e.assertPartitionMetadata("p_txn", 2)

			dropCtx, stopDrop := context.WithTimeout(e.ctx, 15*time.Second)
			defer stopDrop()
			_, err := db.ExecContext(dropCtx, "DROP DATABASE "+e.dbName)
			require.NoError(e.t, err, "cross-connection DROP DATABASE after deferred rollback must not block on locks")
			e.assertDatabaseDropped()
		})

		runCase("truncate_parent_table_and_drop_db", "trunc_parent_part_db", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec("CREATE TABLE p_hash (id INT PRIMARY KEY, v INT) PARTITION BY HASH(id) PARTITIONS 2")
			e.exec(`CREATE TABLE p_range (
				id INT PRIMARY KEY,
				v INT
			) PARTITION BY RANGE(id) (
				PARTITION p0 VALUES LESS THAN (10),
				PARTITION p1 VALUES LESS THAN (20)
			)`)
			e.exec("INSERT INTO p_hash VALUES (1, 10), (2, 20)")
			e.exec("INSERT INTO p_range VALUES (1, 10), (11, 110)")

			e.exec("TRUNCATE TABLE p_hash")
			e.exec("TRUNCATE TABLE p_range")
			e.assertVisibleTables([]string{"p_hash", "p_range"})
			e.assertPartitionMetadata("p_hash", 2)
			e.assertPartitionMetadata("p_range", 2)
			require.Empty(e.t, e.queryIntPairs("SELECT id, v FROM p_hash ORDER BY id"))
			require.Empty(e.t, e.queryIntPairs("SELECT id, v FROM p_range ORDER BY id"))

			e.exec("INSERT INTO p_hash VALUES (3, 30), (4, 40)")
			e.exec("INSERT INTO p_range VALUES (2, 20), (12, 120)")
			require.Equal(e.t, [][2]int{{3, 30}, {4, 40}}, e.queryIntPairs("SELECT id, v FROM p_hash ORDER BY id"))
			require.Equal(e.t, [][2]int{{2, 20}, {12, 120}}, e.queryIntPairs("SELECT id, v FROM p_range ORDER BY id"))

			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()
		})

		runCase("drop_table_then_drop_db_control", "trunc_part_drop_table_ctrl", func(e *truncatePartitionSubtestEnv) {
			e.exec("CREATE DATABASE " + e.dbName)
			e.exec("USE " + e.dbName)
			e.exec("CREATE TABLE p1 (id INT PRIMARY KEY, v INT) PARTITION BY HASH(id) PARTITIONS 2")
			e.exec("INSERT INTO p1 VALUES (1, 10), (2, 20)")
			e.exec("ALTER TABLE p1 TRUNCATE PARTITION p0")
			e.assertVisibleTables([]string{"p1"})
			e.assertPartitionMetadata("p1", 2)

			e.exec("DROP TABLE p1")
			e.assertVisibleTables(nil)
			e.exec("DROP DATABASE " + e.dbName)
			e.assertDatabaseDropped()
		})
	})
}

type noopSQLConnector struct{}

func (noopSQLConnector) Connect(context.Context) (driver.Conn, error) { return noopSQLConn{}, nil }
func (noopSQLConnector) Driver() driver.Driver                        { return nil }

type noopSQLConn struct{}

func (noopSQLConn) Prepare(string) (driver.Stmt, error) { return nil, nil }
func (noopSQLConn) Close() error                        { return nil }
func (noopSQLConn) Begin() (driver.Tx, error)           { return nil, nil }
func (noopSQLConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}

type recordingFailNowTB struct {
	testing.TB
	errors []string
	failed bool
}

func (*recordingFailNowTB) Helper() {}
func (tb *recordingFailNowTB) Errorf(format string, args ...any) {
	tb.errors = append(tb.errors, fmt.Sprintf(format, args...))
	tb.failed = true
}
func (tb *recordingFailNowTB) FailNow() {
	tb.failed = true
	runtime.Goexit()
}

func TestTruncatePartitionSubtestEnvFailedRollbackAbortsCleanly(t *testing.T) {
	db := sql.OpenDB(noopSQLConnector{})
	defer func() { require.NoError(t, db.Close()) }()

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)

	probe := &recordingFailNowTB{TB: t}
	env := &truncatePartitionSubtestEnv{
		t:      probe,
		ctx:    t.Context(),
		conn:   conn,
		dbName: "fault_probe_db",
	}

	outerCleanupRan := false
	resumedAfterTxn := false
	var forcedCloseErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { outerCleanupRan = true }()
		env.runExplicitTxn(func(func(string)) {
			// Force the deferred ROLLBACK to fail with sql.ErrConnDone.
			forcedCloseErr = env.conn.Close()
		})
		resumedAfterTxn = true
		_ = env.queryIntPairs("SELECT 1, 2")
	}()
	<-done

	require.NoError(t, forcedCloseErr)

	require.True(t, probe.failed, "failed deferred ROLLBACK must fail the subtest")
	require.NotEmpty(t, probe.errors)
	require.Contains(t, probe.errors[0], "cleanup ROLLBACK on fault_probe_db failed")
	require.Nil(t, env.conn, "failed connection handle must be discarded")
	require.False(t, resumedAfterTxn, "subtest must stop via FailNow instead of continuing on nil conn")
	require.True(t, outerCleanupRan, "outer deferred cleanup must still run after FailNow")

	// Direct helper calls on a discarded connection must also abort cleanly without panicking.
	nilProbe := &recordingFailNowTB{TB: t}
	nilEnv := &truncatePartitionSubtestEnv{t: nilProbe, ctx: t.Context(), dbName: "nil_conn_db"}
	nilDone := make(chan struct{})
	go func() {
		defer close(nilDone)
		_ = nilEnv.queryIntPairs("SELECT 1, 2")
	}()
	<-nilDone
	require.True(t, nilProbe.failed)
	require.NotEmpty(t, nilProbe.errors)
}
