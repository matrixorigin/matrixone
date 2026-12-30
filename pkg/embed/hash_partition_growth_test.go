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
)

func TestHashKeyPartitionGrowthWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		const schema = "hash_partition_growth_wire"
		_, err = conn.ExecContext(ctx, "create database "+schema)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := conn.ExecContext(cleanupCtx, "rollback")
			require.NoError(t, err)
			_, err = conn.ExecContext(cleanupCtx, "drop database "+schema)
			require.NoError(t, err)
		}()
		_, err = conn.ExecContext(ctx, "use "+schema)
		require.NoError(t, err)

		for _, tc := range []struct {
			name, method string
		}{
			{"t_hash", "hash(id)"},
			{"t_linear_hash", "linear hash(id)"},
			{"t_key", "key(id)"},
			{"t_linear_key", "linear key(id)"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec := func(stmt string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, stmt)
					require.NoError(t, err, stmt)
				}
				count := func(stmt string) int {
					t.Helper()
					var n int
					require.NoError(t, conn.QueryRowContext(ctx, stmt).Scan(&n), stmt)
					return n
				}
				parts := func(want int) {
					t.Helper()
					rows, err := conn.QueryContext(ctx, "select partition_name from information_schema.partitions where table_schema = database() and table_name = ? order by partition_ordinal_position", tc.name)
					require.NoError(t, err)
					defer rows.Close()
					var names []string
					for rows.Next() {
						var name string
						require.NoError(t, rows.Scan(&name))
						names = append(names, name)
					}
					require.NoError(t, rows.Err())
					require.Len(t, names, want)
					for i, name := range names {
						require.Equal(t, fmt.Sprintf("p%d", i), name)
					}
					var table, ddl string
					require.NoError(t, conn.QueryRowContext(ctx, "show create table "+tc.name).Scan(&table, &ddl))
					require.Contains(t, ddl, fmt.Sprintf("partitions %d", want))
				}
				checkError := func(suffix string, code uint16) {
					t.Helper()
					_, err := conn.ExecContext(ctx, "alter table "+tc.name+" "+suffix)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, err, &mysqlErr)
					require.Equal(t, code, mysqlErr.Number)
					require.Equal(t, "HY000", string(mysqlErr.SQLState[:]))
				}
				exec("create table " + tc.name + " (id int primary key, v int) partition by " + tc.method + " partitions 3")
				exec("insert into " + tc.name + " values (-6, 1), (0, 2), (5, 3), (16, 4)")
				parts(3)
				exec("alter table " + tc.name + " add partition partitions 2")
				parts(5)
				require.Equal(t, 4, count("select count(*) from "+tc.name+" where id in (-6, 0, 5, 16)"))
				require.Equal(t, 1, count("select count(*) from "+tc.name+" where id = 16 and v = 4"))
				exec("update " + tc.name + " set id = 18, v = 8 where id = 5")
				require.Zero(t, count("select count(*) from "+tc.name+" where id = 5"))
				require.Equal(t, 1, count("select count(*) from "+tc.name+" where id = 18 and v = 8"))
				exec("delete from " + tc.name + " where id = -6")
				require.Equal(t, 3, count("select count(*) from "+tc.name))
				checkError("add partition partitions 0", 1514)
				checkError("coalesce partition 0", 1515)
				checkError("drop partition p0", 1512)
				checkError("coalesce partition 5", 1508)
				parts(5)
				exec("alter table " + tc.name + " coalesce partition 3")
				parts(2)
				require.Equal(t, 3, count("select count(*) from "+tc.name+" where id in (0, 16, 18)"))
				exec("begin")
				exec("alter table " + tc.name + " add partition partitions 1")
				exec("rollback")
				parts(2)
				require.Equal(t, 3, count("select count(*) from "+tc.name))
			})
		}
	})
}

func TestHashKeyPartitionGrowthAutoIncrementContinuity(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		defer db.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		const dbName = "hash_key_auto_incr_growth_test"
		_, err = db.ExecContext(ctx, "create database "+dbName)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := db.ExecContext(cleanupCtx, "drop database "+dbName)
			require.NoError(t, err)
		}()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := conn.ExecContext(cleanupCtx, "rollback")
			require.NoError(t, err)
		}()
		_, err = conn.ExecContext(ctx, "use "+dbName)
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

func TestHashPartitionGrowthCompoundWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		const schema = "hash_partition_compound_wire"
		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		exec("create database " + schema)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := conn.ExecContext(cleanupCtx, "rollback")
			require.NoError(t, err)
			_, err = conn.ExecContext(cleanupCtx, "drop database "+schema)
			require.NoError(t, err)
		}()
		exec("use " + schema)
		for _, tc := range []struct{ table, method string }{{"t_hash", "hash"}, {"t_linear_hash", "linear hash"}} {
			t.Run(tc.method, func(t *testing.T) {
				exec := func(stmt string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, stmt)
					require.NoError(t, err, stmt)
				}
				checkCount := func(stmt string, want int) {
					t.Helper()
					var count int
					require.NoError(t, conn.QueryRowContext(ctx, stmt).Scan(&count), stmt)
					require.Equal(t, want, count, stmt)
				}
				exec("create table " + tc.table + " (a bigint, x int, y int, z int, b bigint) partition by " + tc.method + "(abs(a)+abs(b)) partitions 3 cluster by(x)")
				exec("insert into " + tc.table + "(a,b,x) values (7,7,1), (9,9,2), (7,-2,3)")
				exec("alter table " + tc.table + " add partition partitions 1")
				checkCount("select count(*) from "+tc.table+" where a=7", 2)
				checkCount("select count(*) from "+tc.table+" where a=7 and b=-2", 1)
				exec("update " + tc.table + " set b=b+5 where a=9")
				checkCount("select count(*) from "+tc.table+" where a=9 and b=14", 1)
				exec("update " + tc.table + " set x=x+1 where a=7")
				checkCount("select count(*) from "+tc.table+" where a=7 and x in (2,4)", 2)
				exec("delete from " + tc.table + " where a=7")
				checkCount("select count(*) from "+tc.table, 1)
				exec("alter table " + tc.table + " coalesce partition 1")
				checkCount("select count(*) from "+tc.table+" where a=9 and b=14", 1)
				var name, ddl string
				require.NoError(t, conn.QueryRowContext(ctx, "show create table "+tc.table).Scan(&name, &ddl))
				require.Contains(t, ddl, "CLUSTER BY (`x`)")
				exec("drop table " + tc.table)
			})
		}
	})
}

func TestHashPartitionGrowthDefinitionWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		const schema = "hash_partition_definition_wire"
		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		exec("create database " + schema)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := conn.ExecContext(cleanupCtx, "rollback")
			require.NoError(t, err)
			_, err = conn.ExecContext(cleanupCtx, "drop database "+schema)
			require.NoError(t, err)
		}()
		exec("use " + schema)
		exec("create table t (id int primary key, amount int default 3, doubled int as (amount*2) stored, constraint ck_amount check(amount>0), key idx_amount(amount)) partition by hash(id) partitions 2")
		exec("insert into t(id, amount) values (1, 5), (2, 7)")
		exec("alter table t add partition partitions 2")
		var amount, doubled int
		require.NoError(t, conn.QueryRowContext(ctx, "select amount, doubled from t where id=2").Scan(&amount, &doubled))
		require.Equal(t, 7, amount)
		require.Equal(t, 14, doubled)
		exec("insert into t(id) values (3)")
		require.NoError(t, conn.QueryRowContext(ctx, "select amount, doubled from t where id=3").Scan(&amount, &doubled))
		require.Equal(t, 3, amount)
		require.Equal(t, 6, doubled)
		_, err = conn.ExecContext(ctx, "insert into t(id, amount) values (4, -1)")
		require.Error(t, err)
		exec("update t set id=6, amount=9 where id=2")
		var n int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t where amount=9 and doubled=18 and id=6").Scan(&n))
		require.Equal(t, 1, n)
		var table, ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "show create table t").Scan(&table, &ddl))
		require.Contains(t, ddl, "idx_amount")
		require.Contains(t, ddl, "ck_amount")
		exec("alter table t coalesce partition 2")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t where amount=9 and doubled=18 and id=6").Scan(&n))
		require.Equal(t, 1, n)
		exec("create table t_quoted (id int primary key, `select` int, g int as (coalesce(`select`,7)) stored) partition by hash(id) partitions 2")
		exec("insert into t_quoted(id, `select`) values (1, 10), (2, null)")
		exec("alter table t_quoted add partition partitions 1")
		require.NoError(t, conn.QueryRowContext(ctx, "select g from t_quoted where id=2").Scan(&n))
		require.Equal(t, 7, n)
	})
}

func TestHashKeyPartitionGrowthCrossCNTinyIntReservation(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		openCN := func(index int) *sql.DB {
			cn, err := cluster.GetCNService(index)
			require.NoError(t, err)
			db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			db.SetMaxIdleConns(0)

			return db
		}
		cnA, cnB := openCN(0), openCN(1)
		defer cnA.Close()
		defer cnB.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		const dbName = "hash_key_cross_cn_tinyint_test"
		_, err := cnA.ExecContext(ctx, "create database "+dbName)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := cnA.ExecContext(cleanupCtx, "drop database "+dbName)
			require.NoError(t, err)
		}()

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

		checkOffset := func(db *sql.DB, tbl string, want uint64) {
			t.Helper()
			var offset uint64
			require.NoError(t, db.QueryRowContext(ctx,
				"select offset from mo_catalog.mo_increment_columns where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = ?) and col_name = 'id'",
				dbName, tbl).Scan(&offset))
			require.Equal(t, want, offset)
		}
		checkParts := func(db *sql.DB, tbl string, want int) {
			t.Helper()
			var parts int
			require.NoError(t, db.QueryRowContext(ctx,
				"select count(*) from information_schema.partitions where table_schema = ? and table_name = ?",
				dbName, tbl).Scan(&parts))
			require.Equal(t, want, parts)
		}

		// Default narrow AUTO_INCREMENT reserves only issued IDs. An empty
		// table remains at offset zero even when SHOW TABLE STATUS warms CN B.
		for _, tbl := range []string{"tiny_empty", "tiny_show"} {
			_, err = cnA.ExecContext(ctx, "create table "+dbName+"."+tbl+" (id tinyint auto_increment primary key, v int) partition by hash(id) partitions 2")
			require.NoError(t, err)
			waitTableVisible(cnB, tbl)
			if tbl == "tiny_show" {
				showTableStatus(cnB, tbl)
			}
			checkOffset(cnB, tbl, 0)
			_, err = cnB.ExecContext(ctx, "alter table "+dbName+"."+tbl+" add partition partitions 2")
			require.NoError(t, err)
			checkParts(cnB, tbl, 4)
			checkOffset(cnB, tbl, 0)
			_, err = cnA.ExecContext(ctx, "insert into "+dbName+"."+tbl+" (v) values (10)")
			require.NoError(t, err)
			var firstID int64
			require.NoError(t, cnA.QueryRowContext(ctx, "select id from "+dbName+"."+tbl+" where v = 10").Scan(&firstID))
			require.EqualValues(t, 1, firstID)
		}

		// Deleting the highest issued ID must preserve its durable watermark.
		_, err = cnA.ExecContext(ctx,
			"create table "+dbName+".tiny_del (id tinyint auto_increment primary key, v int) partition by key(id) partitions 2")
		require.NoError(t, err)
		_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_del (v) values (10), (20), (30)")
		require.NoError(t, err)
		_, err = cnA.ExecContext(ctx, "delete from "+dbName+".tiny_del where id = 3")
		require.NoError(t, err)
		waitTableVisible(cnB, "tiny_del")
		showTableStatus(cnB, "tiny_del")
		checkOffset(cnB, "tiny_del", 3)
		_, err = cnB.ExecContext(ctx, "alter table "+dbName+".tiny_del add partition partitions 2")
		require.NoError(t, err)
		checkParts(cnB, "tiny_del", 4)
		checkOffset(cnB, "tiny_del", 3)
		_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_del (v) values (40)")
		require.NoError(t, err)
		var nextTiny int64
		require.NoError(t, cnA.QueryRowContext(ctx, "select id from "+dbName+".tiny_del where v = 40").Scan(&nextTiny))
		require.EqualValues(t, 4, nextTiny)

		// An explicit speculative cache still requires the fail-closed guard.
		_, err = cnA.ExecContext(ctx,
			"create table "+dbName+".tiny_cached (id tinyint auto_increment primary key, v int) auto_id_cache=1000 partition by hash(id) partitions 2")
		require.NoError(t, err)
		_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_cached (v) values (10)")
		require.NoError(t, err)
		waitTableVisible(cnB, "tiny_cached")
		checkOffset(cnB, "tiny_cached", 1000)
		_, err = cnB.ExecContext(ctx, "alter table "+dbName+".tiny_cached add partition partitions 2")
		require.Error(t, err)
		require.Contains(t, err.Error(), "unresolved AUTO_INCREMENT reservation")
		checkParts(cnB, "tiny_cached", 2)
		checkOffset(cnB, "tiny_cached", 1000)
		_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_cached (v) values (20)")
		require.NoError(t, err)
		require.NoError(t, cnA.QueryRowContext(ctx, "select id from "+dbName+".tiny_cached where v = 20").Scan(&nextTiny))
		require.EqualValues(t, 2, nextTiny)

		// An exhausted default narrow column has no unused reservation to
		// reclaim. Resize preserves exhaustion even if the highest row is gone.
		_, err = cnA.ExecContext(ctx,
			"create table "+dbName+".tiny_exhausted (id tinyint auto_increment primary key, v int) partition by hash(id) partitions 2")
		require.NoError(t, err)
		_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_exhausted (id, v) values (127, 10)")
		require.NoError(t, err)
		_, err = cnA.ExecContext(ctx, "delete from "+dbName+".tiny_exhausted where id = 127")
		require.NoError(t, err)
		waitTableVisible(cnB, "tiny_exhausted")
		checkOffset(cnB, "tiny_exhausted", 127)
		_, err = cnB.ExecContext(ctx, "alter table "+dbName+".tiny_exhausted add partition partitions 2")
		require.NoError(t, err)
		checkParts(cnB, "tiny_exhausted", 4)
		checkOffset(cnB, "tiny_exhausted", 127)
		_, err = cnA.ExecContext(ctx, "insert into "+dbName+".tiny_exhausted (v) values (20)")
		require.Error(t, err)
		require.Contains(t, err.Error(), "data out of range")
		checkOffset(cnA, "tiny_exhausted", 127)
		var count int
		require.NoError(t, cnB.QueryRowContext(ctx, "select count(*) from "+dbName+".tiny_exhausted").Scan(&count))
		require.Zero(t, count)

		// Cross-CN INT deleted-highest control: unresolved reservation (10000)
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
	})
}
