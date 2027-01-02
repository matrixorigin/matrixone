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
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestHashKeyPartitionGrowthAutoIncrementContinuity(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		const timeout = 2 * time.Minute
		setup, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()

		const dbName = "hash_key_auto_incr_growth_test"
		_, err = db.ExecContext(setup, "drop database if exists "+dbName)
		require.NoError(t, err)
		_, err = db.ExecContext(setup, "create database "+dbName)
		require.NoError(t, err)
		defer func() {
			cleanup, stop := context.WithTimeout(t.Context(), timeout)
			defer stop()
			_, err := db.ExecContext(cleanup, "drop database if exists "+dbName)
			require.NoError(t, err)
		}()

		conn, err := db.Conn(setup)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(setup, "use "+dbName)
		require.NoError(t, err)

		for _, tc := range []struct {
			name string
			part string
		}{
			{"hash", "partition by hash(id) partitions 4"},
			{"key", "partition by key(id) partitions 4"},
			{"linear_hash", "partition by linear hash(id) partitions 4"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				tbl := "t_" + tc.name
				_, err := conn.ExecContext(ctx, fmt.Sprintf(
					"create table %s (id int auto_increment primary key, v int) %s",
					tbl, tc.part,
				))
				require.NoError(t, err)

				// 1. Delete the highest issued ID, then ADD PARTITION.
				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (10), (20), (30)", tbl))
				require.NoError(t, err)
				var maxIssued int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select max(id) from %s", tbl)).Scan(&maxIssued))
				require.EqualValues(t, 3, maxIssued)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("delete from %s where id = %d", tbl, maxIssued))
				require.NoError(t, err)

				_, err = conn.ExecContext(ctx, fmt.Sprintf("alter table %s add partition partitions 2", tbl))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (40)", tbl))
				require.NoError(t, err)
				var afterAdd int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select id from %s where v = 40", tbl)).Scan(&afterAdd))
				require.Greater(t, afterAdd, maxIssued, "ADD PARTITION must not reuse deleted highest AUTO_INCREMENT ID")

				// 2. Delete all rows (empty table), then COALESCE PARTITION.
				_, err = conn.ExecContext(ctx, fmt.Sprintf("delete from %s", tbl))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("alter table %s coalesce partition 3", tbl))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (50)", tbl))
				require.NoError(t, err)
				var afterEmptyCoalesce int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select id from %s where v = 50", tbl)).Scan(&afterEmptyCoalesce))
				require.Greater(t, afterEmptyCoalesce, afterAdd, "COALESCE PARTITION on empty table must not reset AUTO_INCREMENT")

				// 3. Explicit transaction rollback must keep original partition count and allocator intact.
				_, err = conn.ExecContext(ctx, "begin")
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("alter table %s add partition partitions 2", tbl))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, "rollback")
				require.NoError(t, err)

				var parts int
				require.NoError(t, conn.QueryRowContext(ctx,
					"select count(*) from information_schema.partitions where table_schema = ? and table_name = ?",
					dbName, tbl,
				).Scan(&parts))
				require.Equal(t, 3, parts)

				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (60)", tbl))
				require.NoError(t, err)
				var afterRollback int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select id from %s where v = 60", tbl)).Scan(&afterRollback))
				require.Greater(t, afterRollback, afterEmptyCoalesce, "ROLLBACK of resize must preserve source allocator continuity")

				// 4. Same-transaction INSERT + DELETE highest + ADD PARTITION + COMMIT.
				_, err = conn.ExecContext(ctx, "begin")
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (70)", tbl))
				require.NoError(t, err)
				var inTxnID int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select id from %s where v = 70", tbl)).Scan(&inTxnID))
				require.Greater(t, inTxnID, afterRollback)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("delete from %s where id = %d", tbl, inTxnID))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("alter table %s add partition partitions 1", tbl))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, "commit")
				require.NoError(t, err)

				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (80)", tbl))
				require.NoError(t, err)
				var afterTxnCommit int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select id from %s where v = 80", tbl)).Scan(&afterTxnCommit))
				require.Greater(t, afterTxnCommit, inTxnID)
			})
		}

		// 5. TINYINT AUTO_INCREMENT resize before first insert (with unchanged control)
		// and after deleting the highest issued ID must never exhaust the column.
		for _, tc := range []struct {
			name string
			part string
		}{
			{"tinyint_hash", "partition by hash(id) partitions 2"},
			{"tinyint_key", "partition by key(id) partitions 2"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				ctrl := "ctrl_" + tc.name
				resized := "res_" + tc.name
				_, err := conn.ExecContext(ctx, fmt.Sprintf(
					"create table %s (id tinyint auto_increment primary key, v int) %s",
					ctrl, tc.part,
				))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf(
					"create table %s (id tinyint auto_increment primary key, v int) %s",
					resized, tc.part,
				))
				require.NoError(t, err)

				// Resize BEFORE the first insert (twice: ADD then COALESCE).
				_, err = conn.ExecContext(ctx, fmt.Sprintf("alter table %s add partition partitions 2", resized))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("alter table %s coalesce partition 1", resized))
				require.NoError(t, err)

				// First inserts on both control and resized tables start at 1, 2, 3.
				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (10), (20), (30)", ctrl))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (10), (20), (30)", resized))
				require.NoError(t, err)

				var ctrlMax, resMax int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select max(id) from %s", ctrl)).Scan(&ctrlMax))
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select max(id) from %s", resized)).Scan(&resMax))
				require.EqualValues(t, 3, ctrlMax)
				require.EqualValues(t, 3, resMax)

				// Delete highest issued TINYINT ID (3), resize again, then insert: must allocate 4, not reuse 3 or overflow 127.
				_, err = conn.ExecContext(ctx, fmt.Sprintf("delete from %s where id = 3", resized))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("alter table %s add partition partitions 2", resized))
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("insert into %s (v) values (40)", resized))
				require.NoError(t, err)
				var nextTiny int64
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select id from %s where v = 40", resized)).Scan(&nextTiny))
				require.EqualValues(t, 4, nextTiny)
			})
		}

		ctx, stop := context.WithTimeout(t.Context(), timeout)
		defer stop()
		// 6. Initial AUTO_INCREMENT table option and explicit high-ID deletion.
		_, err = conn.ExecContext(ctx,
			"create table t_seed (id int auto_increment primary key, v int) auto_increment = 50 partition by hash(id) partitions 2")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "alter table t_seed add partition partitions 2")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "insert into t_seed (v) values (1)")
		require.NoError(t, err)
		var seeded int64
		require.NoError(t, conn.QueryRowContext(ctx, "select id from t_seed where v = 1").Scan(&seeded))
		require.EqualValues(t, 50, seeded)

		// Explicit high-ID insert followed by deletion must still advance the
		// replacement allocator beyond the deleted high-water mark.
		_, err = conn.ExecContext(ctx, "insert into t_seed (id, v) values (50000, 2)")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "delete from t_seed where id = 50000")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "alter table t_seed coalesce partition 2")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "insert into t_seed (v) values (3)")
		require.NoError(t, err)
		var raised int64
		require.NoError(t, conn.QueryRowContext(ctx, "select id from t_seed where v = 3").Scan(&raised))
		require.Greater(t, raised, int64(50000))
	})
}

func testHashKeyPartitionGrowthWarmTinyIntLimit(t *testing.T, cn ServiceOperator) {
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	const dbName = "hash_auto_incr_limit_test"
	_, err = conn.ExecContext(ctx, "create database "+dbName)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "use "+dbName)
	require.NoError(t, err)

	// The warm demand cache must certify a deleted, locally generated
	// type-limit value, and the replacement must retain that high-water mark.
	_, err = conn.ExecContext(ctx,
		"create table t_tiny_limit (id tinyint auto_increment primary key, v int) partition by hash(id) partitions 2")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "insert into t_tiny_limit (id, v) values (126, 1)")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "insert into t_tiny_limit (v) values (2)")
	require.NoError(t, err)
	var limitID int
	require.NoError(t, conn.QueryRowContext(ctx, "select id from t_tiny_limit where v = 2").Scan(&limitID))
	require.Equal(t, 127, limitID)
	_, err = conn.ExecContext(ctx, "delete from t_tiny_limit where id = 127")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "alter table t_tiny_limit add partition partitions 2")
	require.NoError(t, err)
	var parts, retained, rows int
	require.NoError(t, conn.QueryRowContext(ctx,
		"select count(*) from information_schema.partitions where table_schema = ? and table_name = 't_tiny_limit'",
		dbName).Scan(&parts))
	require.Equal(t, 4, parts)
	require.NoError(t, conn.QueryRowContext(ctx, "select count(*), max(id) from t_tiny_limit").Scan(&rows, &retained))
	require.Equal(t, 1, rows)
	require.Equal(t, 126, retained)
	_, err = conn.ExecContext(ctx, "insert into t_tiny_limit (v) values (3)")
	require.ErrorContains(t, err, "out of range")
}

func TestHashKeyPartitionGrowthCrossCNTinyIntReservation(t *testing.T) {
	cluster, err := startBasicCluster(t.Context(), WithCNCount(2), WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)

	openCN := func(index int) *sql.DB {
		cn, err := cluster.GetCNService(index)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	cnA, cnB := openCN(0), openCN(1)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	const dbName = "hash_key_cross_cn_tinyint_test"
	_, err = cnA.ExecContext(ctx, "create database "+dbName)
	require.NoError(t, err)

	waitTableVisible := func(db *sql.DB, tbl string) {
		t.Helper()
		require.Eventually(t, func() bool {
			var cnt int
			return db.QueryRowContext(ctx, "select count(*) from "+dbName+"."+tbl).Scan(&cnt) == nil
		}, 15*time.Second, 50*time.Millisecond, "table %s.%s not visible on peer CN", dbName, tbl)
	}
	showTableStatus := func(db *sql.DB, tbl string) {
		t.Helper()
		rows, err := db.QueryContext(ctx, fmt.Sprintf("show table status from %s like '%s'", dbName, tbl))
		require.NoError(t, err)
		defer rows.Close()
		require.True(t, rows.Next(), "SHOW TABLE STATUS did not return %s.%s", dbName, tbl)
		require.NoError(t, rows.Err())
	}

	const offsetSQL = "select offset from mo_catalog.mo_increment_columns where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?) and col_name='id'"
	const partitionCountSQL = "select count(*) from information_schema.partitions where table_schema = ? and table_name = ?"
	const tableIDSQL = "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?"
	requireOffset := func(db *sql.DB, table string, expected uint64) {
		t.Helper()
		var offset uint64
		require.NoError(t, db.QueryRowContext(ctx, offsetSQL, dbName, table).Scan(&offset))
		require.Equal(t, expected, offset, "durable offset for %s", table)
	}
	waitOffsetVisible := func(db *sql.DB, table string, expected uint64) {
		t.Helper()
		require.Eventually(t, func() bool {
			var offset uint64
			return db.QueryRowContext(ctx, offsetSQL, dbName, table).Scan(&offset) == nil && offset == expected
		}, 15*time.Second, 50*time.Millisecond, "durable offset %d for %s not visible on peer CN", expected, table)
	}
	requirePartitionCount := func(db *sql.DB, table string, expected int) {
		t.Helper()
		var parts int
		require.NoError(t, db.QueryRowContext(ctx, partitionCountSQL, dbName, table).Scan(&parts))
		require.Equal(t, expected, parts, "partition count for %s", table)
	}
	requireResized := func(table string) {
		t.Helper()
		requirePartitionCount(cnB, table, 4)
		// Observe the replacement on CN A before inserting through it.
		require.Eventually(t, func() bool {
			var parts int
			return cnA.QueryRowContext(ctx, partitionCountSQL, dbName, table).Scan(&parts) == nil && parts == 4
		}, 15*time.Second, 50*time.Millisecond, "resized table %s not visible on CN A", table)
	}

	// An empty on-demand TINYINT table has no speculative reservation.
	// Cross-CN growth keeps its first generated ID at 1.
	_, err = cnA.ExecContext(ctx,
		"create table "+dbName+".tiny_empty (id tinyint auto_increment primary key, v int) partition by hash(id) partitions 2")
	require.NoError(t, err)
	requireOffset(cnA, "tiny_empty", 0)
	waitTableVisible(cnB, "tiny_empty")
	requireOffset(cnB, "tiny_empty", 0)

	_, err = cnB.ExecContext(ctx, "alter table "+dbName+".tiny_empty add partition partitions 2")
	require.NoError(t, err)
	requireResized("tiny_empty")

	_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_empty (v) values (10)")
	require.NoError(t, err)
	var firstID int64
	require.NoError(t, cnA.QueryRowContext(ctx, "select id from "+dbName+".tiny_empty where v = 10").Scan(&firstID))
	require.EqualValues(t, 1, firstID)

	// SHOW TABLE STATUS warms CN B's cache without advancing the durable
	// offset or reserving speculative narrow IDs.
	_, err = cnA.ExecContext(ctx,
		"create table "+dbName+".tiny_show (id tinyint auto_increment primary key, v int) partition by hash(id) partitions 2")
	require.NoError(t, err)
	requireOffset(cnA, "tiny_show", 0)
	waitTableVisible(cnB, "tiny_show")
	showTableStatus(cnB, "tiny_show")
	requireOffset(cnB, "tiny_show", 0)
	requireOffset(cnA, "tiny_show", 0)
	_, err = cnB.ExecContext(ctx, "alter table "+dbName+".tiny_show add partition partitions 2")
	require.NoError(t, err)
	requireResized("tiny_show")
	_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_show (v) values (10)")
	require.NoError(t, err)
	require.NoError(t, cnA.QueryRowContext(ctx, "select id from "+dbName+".tiny_show where v = 10").Scan(&firstID))
	require.EqualValues(t, 1, firstID)

	// Deleting the highest issued TINYINT ID leaves durable offset 3.
	// Cross-CN growth must preserve that high-water mark.
	_, err = cnA.ExecContext(ctx,
		"create table "+dbName+".tiny_del (id tinyint auto_increment primary key, v int) partition by key(id) partitions 2")
	require.NoError(t, err)
	_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_del (v) values (10), (20), (30)")
	require.NoError(t, err)
	_, err = cnA.ExecContext(ctx, "delete from "+dbName+".tiny_del where id = 3")
	require.NoError(t, err)
	requireOffset(cnA, "tiny_del", 3)
	waitTableVisible(cnB, "tiny_del")
	waitOffsetVisible(cnB, "tiny_del", 3)
	showTableStatus(cnB, "tiny_del")
	requireOffset(cnB, "tiny_del", 3)
	requireOffset(cnA, "tiny_del", 3)

	_, err = cnB.ExecContext(ctx, "alter table "+dbName+".tiny_del add partition partitions 2")
	require.NoError(t, err)
	requireResized("tiny_del")

	_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_del (v) values (40)")
	require.NoError(t, err)
	var nextTiny int64
	require.NoError(t, cnA.QueryRowContext(ctx, "select id from "+dbName+".tiny_del where v = 40").Scan(&nextTiny))
	require.EqualValues(t, 4, nextTiny)

	// Simulate a legacy eager reservation that exceeds the TINYINT limit.
	// Growth must reject it before replacing the source table or its counter.
	_, err = cnA.ExecContext(ctx,
		"create table "+dbName+".tiny_legacy_inflated (id tinyint auto_increment primary key, v int) partition by hash(id) partitions 2")
	require.NoError(t, err)
	_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_legacy_inflated (id,v) values (7,70)")
	require.NoError(t, err)
	var legacyTableID uint64
	require.NoError(t, cnA.QueryRowContext(ctx, tableIDSQL, dbName, "tiny_legacy_inflated").Scan(&legacyTableID))
	// Inject the pre-upgrade catalog state through the embedded CN's
	// internal executor, the same boundary used for allocator writes.
	sourceCN, err := cluster.GetCNService(0)
	require.NoError(t, err)
	internal := sourceCN.RawService().(cnservice.Service).GetSQLExecutor()
	res, err := internal.Exec(
		defines.AttachAccountId(ctx, catalog.System_Account),
		fmt.Sprintf("update mo_catalog.mo_increment_columns set offset=10000 where table_id=%d and col_name='id'", legacyTableID),
		executor.Options{}.WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied(),
	)
	require.NoError(t, err)
	affected := res.AffectedRows
	res.Close()
	require.EqualValues(t, 1, affected)
	requireOffset(cnA, "tiny_legacy_inflated", 10000)
	waitTableVisible(cnB, "tiny_legacy_inflated")
	waitOffsetVisible(cnB, "tiny_legacy_inflated", 10000)

	_, err = cnB.ExecContext(ctx, "alter table "+dbName+".tiny_legacy_inflated add partition partitions 2")
	require.ErrorContains(t, err, "unresolved AUTO_INCREMENT reservation")
	for _, db := range []*sql.DB{cnA, cnB} {
		requirePartitionCount(db, "tiny_legacy_inflated", 2)
		var tableID uint64
		require.NoError(t, db.QueryRowContext(ctx, tableIDSQL, dbName, "tiny_legacy_inflated").Scan(&tableID))
		require.Equal(t, legacyTableID, tableID)
		requireOffset(db, "tiny_legacy_inflated", 10000)
		var count, id, value int64
		require.NoError(t, db.QueryRowContext(ctx, "select count(*), max(id), max(v) from "+dbName+".tiny_legacy_inflated").Scan(&count, &id, &value))
		require.EqualValues(t, 1, count)
		require.EqualValues(t, 7, id)
		require.EqualValues(t, 70, value)
	}

	// 3. Cross-CN INT deleted-highest control: unresolved reservation (10000)
	// does not exhaust INT, so CN B resize succeeds and preserves > 3 continuity.
	_, err = cnA.ExecContext(ctx,
		"create table "+dbName+".int_del (id int auto_increment primary key, v int) partition by hash(id) partitions 2")
	require.NoError(t, err)
	_, err = cnA.ExecContext(ctx, "insert into "+dbName+".int_del (v) values (10), (20), (30)")
	require.NoError(t, err)
	_, err = cnA.ExecContext(ctx, "delete from "+dbName+".int_del where id = 3")
	require.NoError(t, err)
	waitTableVisible(cnB, "int_del")
	showTableStatus(cnB, "int_del")

	_, err = cnB.ExecContext(ctx, "alter table "+dbName+".int_del add partition partitions 2")
	require.NoError(t, err)
	_, err = cnB.ExecContext(ctx, "insert into "+dbName+".int_del (v) values (40)")
	require.NoError(t, err)
	var nextInt int64
	require.NoError(t, cnB.QueryRowContext(ctx, "select id from "+dbName+".int_del where v = 40").Scan(&nextInt))
	require.Greater(t, nextInt, int64(3))
}
