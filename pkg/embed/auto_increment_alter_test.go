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

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	metricv2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestAutoIncrementAlterCopyRenameAndUnicodeLiveSQL(t *testing.T) {
	cluster, err := startBasicCluster(t.Context(), WithCNCount(1), WithDataPath(t.TempDir()))
	if cluster != nil {
		defer func() {
			if closeErr := cluster.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		}()
	}
	require.NoError(t, err)

	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()

	const testDB = "auto_incr_alter_live_r4"

	verifyClean := func(ctx context.Context) {
		t.Helper()
		var dbCount, tblCount int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?", testDB,
		).Scan(&dbCount))
		require.Zero(t, dbCount, "residual test database %s remained", testDB)
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ?", testDB,
		).Scan(&tblCount))
		require.Zero(t, tblCount, "residual test tables in %s remained", testDB)
	}

	runOnce := func(run int) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		conn2, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn2.Close()

		execOn := func(c *sql.Conn, q string) {
			t.Helper()
			_, err := c.ExecContext(ctx, q)
			require.NoError(t, err, "run %d failed SQL: %s", run, q)
		}
		queryIDs := func(c *sql.Conn, q string) []uint64 {
			t.Helper()
			rows, err := c.QueryContext(ctx, q)
			require.NoError(t, err, "run %d query failed: %s", run, q)
			defer rows.Close()
			var out []uint64
			for rows.Next() {
				var v uint64
				require.NoError(t, rows.Scan(&v))
				out = append(out, v)
			}
			require.NoError(t, rows.Err())
			return out
		}

		execOn(conn, "DROP DATABASE IF EXISTS "+testDB)
		execOn(conn, "CREATE DATABASE "+testDB)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			if _, dropErr := db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+testDB); dropErr != nil {
				t.Errorf("run %d cleanup drop database failed: %v", run, dropErr)
			}
		}()
		execOn(conn, "USE "+testDB)
		execOn(conn2, "USE "+testDB)

		// 1a. Partitioned table + comments containing " partition by " / " cluster by " + Unicode İ under COPY AUTO_INCREMENT.
		execOn(conn, "CREATE TABLE copy_part_t ("+
			"id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT 'col partition by cluster by İ', "+
			"v INT"+
			") COMMENT='table partition by hash(id) cluster by (id) İ' "+
			"PARTITION BY HASH(id) PARTITIONS 2")
		execOn(conn, "INSERT INTO copy_part_t (v) VALUES (1)")
		execOn(conn, "ALTER TABLE copy_part_t ADD COLUMN extra INT, AUTO_INCREMENT = 500")
		execOn(conn, "INSERT INTO copy_part_t (v, extra) VALUES (2, 20)")
		require.Equal(t, []uint64{1, 500}, queryIDs(conn, "SELECT id FROM copy_part_t ORDER BY id"))

		// 1b. Clustered table + comments containing " cluster by " / " partition by " + Unicode İ under COPY AUTO_INCREMENT.
		execOn(conn, "CREATE TABLE copy_cluster_t ("+
			"id BIGINT AUTO_INCREMENT COMMENT 'col cluster by partition by İ', "+
			"v INT"+
			") COMMENT='table cluster by (id) partition by İ' "+
			"CLUSTER BY (id)")
		execOn(conn, "INSERT INTO copy_cluster_t (v) VALUES (1)")
		execOn(conn, "ALTER TABLE copy_cluster_t ADD COLUMN extra INT, AUTO_INCREMENT = 700")
		execOn(conn, "INSERT INTO copy_cluster_t (v, extra) VALUES (2, 20)")
		require.Equal(t, []uint64{1, 700}, queryIDs(conn, "SELECT id FROM copy_cluster_t ORDER BY id"))

		// 2. ADD COLUMN FIRST + INSTANT RENAME COLUMN (verifies TAE SeqNum check passes and allocator slot matches).
		execOn(conn, "CREATE TABLE seqnum_t (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
		execOn(conn, "INSERT INTO seqnum_t (v) VALUES (10)")
		execOn(conn, "ALTER TABLE seqnum_t ADD COLUMN x INT FIRST")
		execOn(conn, "ALTER TABLE seqnum_t RENAME COLUMN id TO k")
		execOn(conn, "INSERT INTO seqnum_t (x, v) VALUES (1, 20)")
		execOn(conn, "ALTER TABLE seqnum_t AUTO_INCREMENT = 500")
		execOn(conn, "INSERT INTO seqnum_t (x, v) VALUES (2, 30)")
		require.Equal(t, []uint64{1, 2, 500}, queryIDs(conn, "SELECT k FROM seqnum_t ORDER BY k"))

		// 3. Chained RENAME COLUMN id TO a, RENAME COLUMN a TO b in a single ALTER TABLE.
		execOn(conn, "CREATE TABLE chained_t (x INT, id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
		execOn(conn, "INSERT INTO chained_t (x, v) VALUES (1, 10)")
		execOn(conn, "ALTER TABLE chained_t RENAME COLUMN id TO a, RENAME COLUMN a TO b")
		execOn(conn, "INSERT INTO chained_t (x, v) VALUES (2, 20)")
		execOn(conn, "ALTER TABLE chained_t AUTO_INCREMENT = 300")
		execOn(conn, "INSERT INTO chained_t (x, v) VALUES (3, 30)")
		require.Equal(t, []uint64{1, 2, 300}, queryIDs(conn, "SELECT b FROM chained_t ORDER BY b"))

		// 4. Repeated-rename rollback preserves committed resident cache and concurrent snapshot visibility.
		execOn(conn, "CREATE TABLE rollback_t (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
		execOn(conn, "INSERT INTO rollback_t (v) VALUES (10)")
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "ALTER TABLE rollback_t RENAME COLUMN id TO a")
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "ALTER TABLE rollback_t RENAME COLUMN a TO b")
		require.NoError(t, err)

		// Concurrent connection must still read the committed column name "id" and its next auto-increment value.
		var snapNext uint64
		require.NoError(t, conn2.QueryRowContext(ctx, "SELECT internal_auto_increment(?, ?)", testDB, "rollback_t").Scan(&snapNext))
		require.Equal(t, uint64(2), snapNext)

		require.NoError(t, tx.Rollback())
		execOn(conn, "INSERT INTO rollback_t (v) VALUES (20)")
		execOn(conn, "ALTER TABLE rollback_t AUTO_INCREMENT = 400")
		execOn(conn, "INSERT INTO rollback_t (v) VALUES (30)")
		require.Equal(t, []uint64{1, 2, 400}, queryIDs(conn, "SELECT id FROM rollback_t ORDER BY id"))

		// 5. Unicode İ (U+0130) column name: CurrentValue via internal_auto_increment + INSTANT rename + reset.
		execOn(conn, "CREATE TABLE unicode_t (pk INT PRIMARY KEY, `İD` BIGINT AUTO_INCREMENT, v INT)")
		execOn(conn, "INSERT INTO unicode_t (pk, v) VALUES (1, 10)")
		var gotNext uint64
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT internal_auto_increment(?, ?)", testDB, "unicode_t").Scan(&gotNext))
		require.Equal(t, uint64(2), gotNext)

		execOn(conn, "ALTER TABLE unicode_t RENAME COLUMN `İD` TO `NewİD`")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT internal_auto_increment(?, ?)", testDB, "unicode_t").Scan(&gotNext))
		require.Equal(t, uint64(2), gotNext)

		execOn(conn, "ALTER TABLE unicode_t AUTO_INCREMENT = 600")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT internal_auto_increment(?, ?)", testDB, "unicode_t").Scan(&gotNext))
		require.Equal(t, uint64(600), gotNext)

		execOn(conn, "INSERT INTO unicode_t (pk, v) VALUES (2, 20)")
		require.Equal(t, []uint64{1, 600}, queryIDs(conn, "SELECT `NewİD` FROM unicode_t ORDER BY pk"))
	}

	for run := 1; run <= 2; run++ {
		t.Run(fmt.Sprintf("run_%d", run), func(t *testing.T) {
			runOnce(run)
			checkCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			verifyClean(checkCtx)
		})
	}
}

func TestAutoIncrementAlterConsecutiveCopySameTxn(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), copyScenarioTimeout)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const db = "auto_increment_consecutive_copy"

		mustExecAll(t, ctx, conn, "DROP DATABASE IF EXISTS "+db, "CREATE DATABASE "+db)
		defer func() {
			cleanup, stop := context.WithTimeout(t.Context(), copyScenarioTimeout)
			defer stop()
			mustExecAll(t, cleanup, conn, "DROP DATABASE IF EXISTS "+db)
		}()
		mustExecAll(t, ctx, conn, "SET mo_rollback_txn_on_error=0")

		run := func(name string, check func(*testing.T, copyScenario)) {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), copyScenarioTimeout)
				defer cancel()
				check(t, copyScenario{t: t, ctx: ctx, conn: conn, db: db})
			})
		}
		for _, sameTxn := range []bool{false, true} {
			name := "committed_control"
			if sameTxn {
				name = "same_transaction"
			}
			run(name, func(t *testing.T, c copyScenario) {
				table := c.seed(name, "BIGINT")
				if sameTxn {
					c.begin()
				}
				c.copyAdd(table, "a")
				c.copyAdd(table, "b")
				if sameTxn {
					c.exec("COMMIT")
				}
				c.insert(table, 1)
				require.Equal(t, []uint64{31, 32}, c.ids(table, "id"))
			})
		}

		run("interleaved_insert", func(t *testing.T, c copyScenario) {
			table := c.seed("interleaved_insert", "BIGINT")
			c.begin()
			c.copyAdd(table, "a")
			c.insert(table, 1)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "id"))
			c.copyAdd(table, "b")
			c.exec("COMMIT")
			c.insert(table, 2)
			require.Equal(t, []uint64{31, 32, 33}, c.ids(table, "id"))
		})

		run("three_consecutive_copies", func(t *testing.T, c copyScenario) {
			table := c.seed("three_consecutive_copies", "BIGINT")
			c.begin()
			c.copyAdd(table, "a")
			c.copyAdd(table, "b")
			c.copyAdd(table, "c")
			c.exec("COMMIT")
			c.insert(table, 1)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "id"))
		})

		run("create_then_copy", func(t *testing.T, c copyScenario) {
			table := db + ".create_then_copy"
			c.begin()
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT) AUTO_INCREMENT=31")
			c.copyAdd(table, "a")
			c.exec("COMMIT")
			c.insert(table, 1)
			require.Equal(t, []uint64{31}, c.ids(table, "id"))
		})

		run("copy_rename_copy", func(t *testing.T, c copyScenario) {
			table := c.seed("copy_rename_copy", "BIGINT")
			c.begin()
			c.copyAdd(table, "a")
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.copyAdd(table, "b")
			c.exec("COMMIT")
			c.insert(table, 1)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "k"))
		})

		run("inplace_rename_committed_control", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_committed_control"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.exec("COMMIT")
			c.insert(table, 1)
			c.copyAdd(table, "a")
			c.insert(table, 2)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "k"))
		})

		run("inplace_rename_insert_commit_copy", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_insert_commit_copy"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			// ABA INPLACE rename (id -> k -> id) advances AutoIncrEpoch twice,
			// stages renameStates, builds rs.private on INSERT, and promotes it
			// to the resident cache on COMMIT while keeping the column name
			// aligned with pre-existing TAE memoryNode.ApplyAppendLocked.
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.exec("ALTER TABLE " + table + " RENAME COLUMN k TO id, ALGORITHM=INPLACE")
			c.insert(table, 1)
			c.exec("COMMIT")
			c.copyAdd(table, "a")
			c.insert(table, 2)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "id"))
		})

		run("inplace_rename_insert_copy", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_insert_copy"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.insert(table, 1)
			c.copyAdd(table, "a")
			c.exec("COMMIT")
			c.insert(table, 2)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "k"))
		})

		run("inplace_rename_no_insert_copy", func(t *testing.T, c copyScenario) {
			table := c.seed("inplace_rename_no_insert_copy", "BIGINT")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.copyAdd(table, "a")
			c.exec("COMMIT")
			c.insert(table, 1)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "k"))
		})

		run("inplace_rename_insert_rename_copy", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_insert_rename_copy"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO a, ALGORITHM=INPLACE")
			c.insert(table, 1)
			c.exec("ALTER TABLE " + table + " RENAME COLUMN a TO b, ALGORITHM=INPLACE")
			c.copyAdd(table, "c")
			c.exec("COMMIT")
			c.insert(table, 2)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "b"))
		})

		run("inplace_rename_insert_case_only_rename_copy", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_insert_case_only_rename_copy"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.insert(table, 1)
			c.exec("ALTER TABLE " + table + " RENAME COLUMN k TO K, ALGORITHM=INPLACE")
			c.copyAdd(table, "a")
			c.exec("COMMIT")
			c.insert(table, 2)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "K"))
		})

		for _, resetFirst := range []bool{true, false} {
			name := "inplace_rename_reset_insert_copy"
			if resetFirst {
				name = "inplace_reset_rename_insert_copy"
			}
			run(name, func(t *testing.T, c copyScenario) {
				table := c.seed(name, "BIGINT")
				c.begin()
				if resetFirst {
					c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=500, ALGORITHM=INPLACE")
					c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
				} else {
					c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
					c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=500, ALGORITHM=INPLACE")
				}
				c.insert(table, 1)
				c.copyAdd(table, "a")
				c.exec("COMMIT")
				c.insert(table, 2)
				require.Equal(t, []uint64{31, 500, 501}, c.ids(table, "k"))
			})
		}

		run("inplace_rename_insert_statement_rollback_copy", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_insert_statement_rollback_copy"
			c.exec("CREATE TABLE " + table + " (id SMALLINT AUTO_INCREMENT PRIMARY KEY, v INT)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.insert(table, 1)
			_, err := conn.ExecContext(c.ctx, "ALTER TABLE "+table+" AUTO_INCREMENT=32768, ALGORITHM=INPLACE")
			require.Error(t, err)
			c.copyAdd(table, "a")
			c.exec("COMMIT")
			c.insert(table, 2)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "k"))
		})

		run("inplace_rename_insert_duplicate_statement_rollback_copy", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_insert_duplicate_statement_rollback_copy"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, u INT UNIQUE, v INT)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.exec("INSERT INTO " + table + " (u, v) VALUES (10, 1)")
			_, err := conn.ExecContext(c.ctx, "INSERT INTO "+table+" (u, v) VALUES (10, 2)")
			require.Error(t, err)
			c.copyAdd(table, "a")
			c.exec("COMMIT")
			c.exec("INSERT INTO " + table + " (u, v) VALUES (20, 3)")
			require.Equal(t, []uint64{31, 32}, c.ids(table, "k"))
		})

		run("inplace_rename_insert_check_enforcement_copy", func(t *testing.T, c copyScenario) {
			table := db + ".inplace_rename_insert_check_enforcement_copy"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT, CONSTRAINT c CHECK(v>0) NOT ENFORCED)")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=31, ALGORITHM=INPLACE")
			c.begin()
			c.exec("ALTER TABLE " + table + " RENAME COLUMN id TO k, ALGORITHM=INPLACE")
			c.insert(table, 1)
			c.exec("ALTER TABLE " + table + " ADD COLUMN a INT, ALTER CHECK c ENFORCED, ALGORITHM=COPY")
			c.exec("COMMIT")
			c.insert(table, 2)
			got := c.ids(table, "k")
			require.Len(t, got, 2)
			require.EqualValues(t, 31, got[0])
			require.Greater(t, got[1], uint64(10000))
		})

		for _, withInsert := range []bool{false, true} {
			name := "inplace_reset_without_insert"
			if withInsert {
				name = "inplace_reset_with_insert"
			}
			run(name, func(t *testing.T, c copyScenario) {
				table := c.seed(name, "BIGINT")
				c.begin()
				c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=500, ALGORITHM=INPLACE")
				if withInsert {
					c.insert(table, 1)
				}
				c.copyAdd(table, "a")
				c.exec("COMMIT")
				c.insert(table, 2)
				want := []uint64{31, 500}
				if withInsert {
					want = []uint64{31, 500, 501}
				}
				require.Equal(t, want, c.ids(table, "id"))
			})
		}

		run("creator_reset_then_copy", func(t *testing.T, c copyScenario) {
			table := db + ".creator_reset_then_copy"
			c.begin()
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT) AUTO_INCREMENT=31")
			c.exec("ALTER TABLE " + table + " AUTO_INCREMENT=500, ALGORITHM=INPLACE")
			c.insert(table, 1)
			c.copyAdd(table, "a")
			c.exec("COMMIT")
			c.insert(table, 2)
			require.Equal(t, []uint64{500, 501}, c.ids(table, "id"))
		})

		run("check_enforcement_preserves_durable", func(t *testing.T, c copyScenario) {
			table := db + ".check_enforcement_preserves_durable"
			c.exec("CREATE TABLE " + table + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT, CONSTRAINT c CHECK(v>0) NOT ENFORCED) AUTO_INCREMENT=31")
			c.insert(table, 1)
			c.begin()
			c.copyAdd(table, "a")
			c.exec("ALTER TABLE " + table + " ADD COLUMN b INT, ALTER CHECK c ENFORCED, ALGORITHM=COPY")
			c.exec("COMMIT")
			c.insert(table, 2)
			got := c.ids(table, "id")
			require.Len(t, got, 2)
			require.EqualValues(t, 31, got[0])
			require.Greater(t, got[1], uint64(10000))
		})

		run("transaction_rollback", func(t *testing.T, c copyScenario) {
			table := c.seed("transaction_rollback", "BIGINT")
			c.begin()
			c.copyAdd(table, "a")
			c.copyAdd(table, "b")
			c.exec("ROLLBACK")
			c.insert(table, 1)
			require.Equal(t, []uint64{31, 32}, c.ids(table, "id"))
		})

		run("statement_rollback", func(t *testing.T, c copyScenario) {
			table := c.seed("statement_rollback", "SMALLINT")
			c.begin()
			c.copyAdd(table, "a")
			_, err := conn.ExecContext(c.ctx, "ALTER TABLE "+table+" ADD COLUMN b INT, AUTO_INCREMENT=32768, ALGORITHM=COPY")
			require.Error(t, err)
			c.exec("COMMIT")
			c.exec("INSERT INTO " + table + " (v, a) VALUES (1, 10)")
			require.Equal(t, []uint64{31, 32}, c.ids(table, "id"))
		})
	})
}

const copyScenarioTimeout = 2 * time.Minute

type copyScenario struct {
	t    *testing.T
	ctx  context.Context
	conn *sql.Conn
	db   string
}

func (c copyScenario) exec(stmt string) {
	c.t.Helper()
	alterCheckExec(c.t, c.ctx, c.conn, stmt)
}

func (c copyScenario) begin() {
	c.t.Helper()
	c.exec("BEGIN")
	c.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(c.ctx), copyScenarioTimeout)
		defer cancel()
		_, err := c.conn.ExecContext(ctx, "ROLLBACK")
		require.NoError(c.t, err)
	})
}

func (c copyScenario) seed(name, typ string) string {
	c.t.Helper()
	table := c.db + "." + name
	c.exec("CREATE TABLE " + table + " (id " + typ + " AUTO_INCREMENT PRIMARY KEY, v INT) AUTO_INCREMENT=31")
	c.exec("INSERT INTO " + table + " (v) VALUES (0)")
	return table
}

func (c copyScenario) copyAdd(table, column string) {
	c.t.Helper()
	c.exec("ALTER TABLE " + table + " ADD COLUMN " + column + " INT, ALGORITHM=COPY")
}

func (c copyScenario) insert(table string, value int) {
	c.t.Helper()
	c.exec(fmt.Sprintf("INSERT INTO %s (v) VALUES (%d)", table, value))
}

func (c copyScenario) ids(table, column string) []uint64 {
	c.t.Helper()
	rows, err := c.conn.QueryContext(c.ctx, "SELECT "+column+" FROM "+table+" ORDER BY "+column)
	require.NoError(c.t, err)
	defer rows.Close()
	var out []uint64
	for rows.Next() {
		var id uint64
		require.NoError(c.t, rows.Scan(&id))
		out = append(out, id)
	}
	require.NoError(c.t, rows.Err())
	return out
}
func TestAutoIncrementAlterCopySourceSlot(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const db = "auto_increment_copy_source_slot"
		alterCheckExec(t, ctx, conn, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, conn, "CREATE DATABASE "+db)
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()

		for _, tc := range []struct {
			name           string
			explicitColumn string
			next           uint64
		}{
			{"retained_column_higher", "b", 3},
			{"dropped_column_higher", "a", 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := db + "." + tc.name
				exec := func(stmt string) { alterCheckExec(t, ctx, conn, stmt) }
				exec("CREATE TABLE " + table + " (k INT PRIMARY KEY, a BIGINT AUTO_INCREMENT, b BIGINT AUTO_INCREMENT)")
				exec("INSERT INTO " + table + "(k) VALUES (1)")
				exec("INSERT INTO " + table + "(k," + tc.explicitColumn + ") VALUES (2,1)")
				exec("DELETE FROM " + table + " WHERE k=2")
				exec("ALTER TABLE " + table + " ALGORITHM=COPY, DROP COLUMN b, RENAME COLUMN a TO b")
				exec("INSERT INTO " + table + "(k) VALUES (3)")

				rows, err := conn.QueryContext(ctx, "SELECT k,b FROM "+table+" ORDER BY k")
				require.NoError(t, err)
				defer rows.Close()
				var got [][2]uint64
				for rows.Next() {
					var row [2]uint64
					require.NoError(t, rows.Scan(&row[0], &row[1]))
					got = append(got, row)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, [][2]uint64{{1, 1}, {3, tc.next}}, got)
			})
		}
	})
}

func TestAutoIncrementAlterCreatorRename(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const table = "auto_increment_creator_rename.t"
		alterCheckExec(t, ctx, conn, "DROP DATABASE IF EXISTS auto_increment_creator_rename")
		alterCheckExec(t, ctx, conn, "CREATE DATABASE auto_increment_creator_rename")
		defer func() {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS auto_increment_creator_rename")
		}()
		alterCheckExec(t, ctx, conn, "BEGIN")
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }()
		alterCheckExec(t, ctx, conn, "CREATE TABLE "+table+" (id BIGINT AUTO_INCREMENT PRIMARY KEY)")
		alterCheckExec(t, ctx, conn, "ALTER TABLE "+table+" RENAME COLUMN id TO a")
		alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL)")
		alterCheckExec(t, ctx, conn, "ALTER TABLE "+table+" RENAME COLUMN a TO b")
		alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL)")
		alterCheckExec(t, ctx, conn, "COMMIT")
		alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL)")
		var count, maxID uint64
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*), MAX(b) FROM "+table).Scan(&count, &maxID))
		require.Equal(t, uint64(3), count)
		require.Equal(t, uint64(3), maxID)
		var name, ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+table).Scan(&name, &ddl))
		require.Contains(t, ddl, "`b`")
	})
}

func TestAutoIncrementAlterTypeBoundary(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const db = "auto_increment_type_boundary"
		alterCheckExec(t, ctx, conn, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, conn, "CREATE DATABASE "+db)
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		for i, tc := range []struct {
			typ   string
			limit uint64
		}{
			{"TINYINT", 127}, {"TINYINT UNSIGNED", 255},
			{"SMALLINT", 32767}, {"SMALLINT UNSIGNED", 65535},
			{"INT", 2147483647}, {"INT UNSIGNED", 4294967295},
			{"BIGINT", 9223372036854775807}, {"BIGINT UNSIGNED", 18446744073709551615},
		} {
			for _, alg := range []string{"INPLACE", "COPY"} {
				t.Run(tc.typ+"/"+alg, func(t *testing.T) {
					table := fmt.Sprintf("%s.t%d_%s", db, i, alg)
					alterCheckExec(t, ctx, conn, "CREATE TABLE "+table+" (id "+tc.typ+" AUTO_INCREMENT PRIMARY KEY)")
					alter := func(value uint64) error {
						_, err := conn.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s AUTO_INCREMENT=%d, ALGORITHM=%s", table, value, alg))
						return err
					}
					require.NoError(t, alter(0))
					require.NoError(t, alter(tc.limit))
					if tc.limit != ^uint64(0) {
						require.Error(t, alter(tc.limit+1))
					}
					alterCheckExec(t, ctx, conn, fmt.Sprintf("INSERT INTO %s VALUES (%d)", table, tc.limit))
					require.NoError(t, alter(0))
					var maxID uint64
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT MAX(id) FROM "+table).Scan(&maxID))
					require.Equal(t, tc.limit, maxID)
				})
			}
		}
	})
}

func TestAutoIncrementAlterCaseOnlyCreatorRename(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const db = "auto_increment_case_rename"
		const table = db + ".t"
		alterCheckExec(t, ctx, conn, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, conn, "CREATE DATABASE "+db)
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		alterCheckExec(t, ctx, conn, "BEGIN")
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }()
		alterCheckExec(t, ctx, conn, "CREATE TABLE "+table+" (id BIGINT AUTO_INCREMENT PRIMARY KEY)")
		alterCheckExec(t, ctx, conn, "ALTER TABLE "+table+" RENAME COLUMN id TO ID, ALGORITHM=INPLACE")
		alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL)")
		alterCheckExec(t, ctx, conn, "COMMIT")
		alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL)")
		var count, maxID uint64
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*), MAX(ID) FROM "+table).Scan(&count, &maxID))
		require.Equal(t, uint64(2), count)
		require.Equal(t, uint64(2), maxID)
	})
}

func TestAutoIncrementAlterLegacyMultiColumnRename(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const db = "auto_increment_legacy_multi_rename"
		alterCheckExec(t, ctx, conn, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, conn, "CREATE DATABASE "+db)
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		accountCtx := defines.AttachAccountId(ctx, catalog.System_Account)
		internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
		svc := incrservice.GetAutoIncrementService(cn.ServiceID())

		for _, name := range []string{"cold", "warm", "cycle"} {
			t.Run(name, func(t *testing.T) {
				table := db + "." + name
				first, renamed := "a", "b"
				if name == "cycle" {
					first, renamed = "b", "a"
				}
				alterCheckExec(t, ctx, conn, "CREATE TABLE "+table+" ("+first+" BIGINT AUTO_INCREMENT PRIMARY KEY, "+renamed+" BIGINT AUTO_INCREMENT)")
				var id uint64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", db, name).Scan(&id))
				// Recreate the durable layout left by a pre-upgrade rename id -> a.
				for slot, key := range []string{"id", "b"} {
					res, err := internal.Exec(accountCtx, fmt.Sprintf(
						"UPDATE mo_catalog.mo_increment_columns SET col_name='%s', offset=%d WHERE table_id=%d AND col_index=%d",
						key, []int{100, 500}[slot], id, slot),
						executor.Options{}.WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied())
					require.NoError(t, err)
					affected := res.AffectedRows
					res.Close()
					require.EqualValues(t, 1, affected)
				}
				require.NoError(t, svc.Reload(accountCtx, id))
				readSlot := func(slot int) (string, uint64) {
					t.Helper()
					var key string
					var offset uint64
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT col_name, offset FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_index=?", id, slot).Scan(&key, &offset))
					return key, offset
				}
				nextA, nextB := uint64(101), uint64(501)
				if name == "warm" {
					alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL,NULL)")
					nextA++
					nextB++
				}
				_, offsetA := readSlot(0)
				_, offsetB := readSlot(1)
				assertSlots := func(first, second string) {
					t.Helper()
					keyA, gotA := readSlot(0)
					keyB, gotB := readSlot(1)
					require.Equal(t, first, keyA)
					require.Equal(t, second, keyB)
					require.Equal(t, offsetA, gotA)
					require.Equal(t, offsetB, gotB)
				}
				alterCheckExec(t, ctx, conn, "BEGIN")
				defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }()
				alterCheckExec(t, ctx, conn, "ALTER TABLE "+table+" RENAME COLUMN "+renamed+" TO id, ALGORITHM=INPLACE")
				assertSlots(first, "id")
				alterCheckExec(t, ctx, conn, "ROLLBACK")
				assertSlots("id", "b")
				alterCheckExec(t, ctx, conn, "ALTER TABLE "+table+" RENAME COLUMN "+renamed+" TO id, ALGORITHM=INPLACE")
				assertSlots(first, "id")
				alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL,NULL)")
				var a, b uint64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT MAX("+first+"), MAX(id) FROM "+table).Scan(&a, &b))
				require.Equal(t, nextA, a)
				require.Equal(t, nextB, b)
				alterCheckExec(t, ctx, conn, "ALTER TABLE "+table+" RENAME COLUMN id TO c, ALGORITHM=INPLACE")
				alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES (NULL,NULL)")
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT MAX("+first+"), MAX(c) FROM "+table).Scan(&a, &b))
				require.Equal(t, nextA+1, a)
				require.Equal(t, nextB+1, b)
			})
		}
	})
}

func TestAutoIncrementAlterStatementRollback(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const db = "auto_increment_statement_rollback"
		alterCheckExec(t, ctx, conn, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, conn, "CREATE DATABASE "+db)
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		alterCheckExec(t, ctx, conn, "SET mo_rollback_txn_on_error=0")
		t.Run("case-only", func(t *testing.T) {
			const table = db + ".t"
			alterCheckExec(t, ctx, conn, "CREATE TABLE "+table+"(id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT, CONSTRAINT c CHECK(v>0) NOT ENFORCED)")
			alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES(NULL,-1)")
			alterCheckExec(t, ctx, conn, "BEGIN")
			defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }()
			alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES(NULL,1)")
			_, err := conn.ExecContext(ctx, "ALTER TABLE "+table+" RENAME COLUMN id TO ID, ALTER CHECK c ENFORCED, ALGORITHM=INPLACE")
			require.ErrorContains(t, err, "constraint")
			alterCheckExec(t, ctx, conn, "COMMIT")
			retries := testutil.ToFloat64(metricv2.TxnStatementRetryCounter)
			alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES(NULL,2)")
			require.Equal(t, retries, testutil.ToFloat64(metricv2.TxnStatementRetryCounter))
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count))
			require.Equal(t, 3, count)
		})
		t.Run("legacy-displacement", func(t *testing.T) {
			const table = db + ".legacy"
			alterCheckExec(t, ctx, conn, "CREATE TABLE "+table+"(a BIGINT AUTO_INCREMENT PRIMARY KEY, b BIGINT AUTO_INCREMENT, v INT, CONSTRAINT c CHECK(v>0) NOT ENFORCED)")
			var id uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname='legacy'", db).Scan(&id))
			internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
			accountCtx := defines.AttachAccountId(ctx, catalog.System_Account)
			res, err := internal.Exec(accountCtx, fmt.Sprintf("UPDATE mo_catalog.mo_increment_columns SET col_name='id' WHERE table_id=%d AND col_index=0", id), executor.Options{}.WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied())
			require.NoError(t, err)
			res.Close()
			require.NoError(t, incrservice.GetAutoIncrementService(cn.ServiceID()).Reload(accountCtx, id))
			alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES(NULL,NULL,-1)")
			alterCheckExec(t, ctx, conn, "BEGIN")
			defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }()
			alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES(NULL,NULL,1)")
			_, err = conn.ExecContext(ctx, "ALTER TABLE "+table+" RENAME COLUMN b TO id, ALTER CHECK c ENFORCED, ALGORITHM=INPLACE")
			require.ErrorContains(t, err, "constraint")
			alterCheckExec(t, ctx, conn, "COMMIT")
			var key string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT col_name FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_index=0", id).Scan(&key))
			require.Equal(t, "id", key)
			alterCheckExec(t, ctx, conn, "INSERT INTO "+table+" VALUES(NULL,NULL,2)")
		})
	})
}

func TestAutoIncrementAlterStatementRollbackTwoCN(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cnA, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cnB, err := cluster.GetCNService(1)
		require.NoError(t, err)
		a, b := alterCheckConnection(t, ctx, cnA), alterCheckConnection(t, ctx, cnB)
		const db = "auto_increment_grant_rollback"
		alterCheckExec(t, ctx, a, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, a, "CREATE DATABASE "+db)
		defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		alterCheckExec(t, ctx, a, "SET mo_rollback_txn_on_error=0")
		for _, tc := range []struct{ name, failedInsert, reason string }{
			{"overflow", "(2,NULL,NULL)", "data type tinyint, value 128"},
			{"duplicate", "(1,NULL,1)", "Duplicate entry '1' for key 'k'"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := db + "." + tc.name
				alterCheckExec(t, ctx, a, "CREATE TABLE "+table+"(k INT PRIMARY KEY, id BIGINT AUTO_INCREMENT, b TINYINT AUTO_INCREMENT)")
				alterCheckExec(t, ctx, a, "INSERT INTO "+table+" VALUES(1,NULL,127)")
				var id, offset, firstID uint64
				require.NoError(t, a.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE k=1").Scan(&firstID))
				require.NoError(t, a.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", db, tc.name).Scan(&id))
				const offsetSQL = "SELECT offset FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_index=1"
				require.NoError(t, a.QueryRowContext(ctx, offsetSQL, id).Scan(&offset))
				alterCheckExec(t, ctx, a, "BEGIN")
				defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }()
				alterCheckExec(t, ctx, a, "ALTER TABLE "+table+" RENAME COLUMN id TO ID, ALGORITHM=INPLACE")
				_, err := a.ExecContext(ctx, "INSERT INTO "+table+" VALUES"+tc.failedInsert)
				require.ErrorContains(t, err, tc.reason)
				alterCheckExec(t, ctx, a, "COMMIT")
				var got uint64
				require.NoError(t, a.QueryRowContext(ctx, offsetSQL, id).Scan(&got))
				require.Equal(t, offset, got)
				alterCheckExec(t, ctx, a, "INSERT INTO "+table+" VALUES(3,NULL,1)")
				waitAlterCheckCommit(t, ctx, cnA, cnB)
				alterCheckExec(t, ctx, b, "INSERT INTO "+table+" VALUES(4,NULL,2),(5,NULL,3)")
				waitAlterCheckCommit(t, ctx, cnB, cnA)
				var count, distinct int
				require.NoError(t, a.QueryRowContext(ctx, "SELECT COUNT(*), COUNT(DISTINCT ID) FROM "+table).Scan(&count, &distinct))
				require.Equal(t, 4, count)
				require.Equal(t, count, distinct)
				require.NoError(t, a.QueryRowContext(ctx, offsetSQL, id).Scan(&got))
				require.Greater(t, got, offset)
				var warmID, coldMin uint64
				require.NoError(t, a.QueryRowContext(ctx, "SELECT ID FROM "+table+" WHERE k=3").Scan(&warmID))
				require.NoError(t, a.QueryRowContext(ctx, "SELECT MIN(ID) FROM "+table+" WHERE k IN (4,5)").Scan(&coldMin))
				require.Greater(t, warmID, firstID)
				require.Greater(t, coldMin, max(warmID, offset))
			})
		}
	})
}
