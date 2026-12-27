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
	"encoding/json"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR4Wire(t *testing.T) {
	runPartitionWireCases(t, "comment", "rename", "create_index", "committed_index", "second_index", "rollback_index", "legacy_key")
}

func TestPartitionDDLR5Wire(t *testing.T) {
	runPartitionWireCases(t, "swap_auto", "swap_create", "swap_two", "swap_unique", "swap_rollback")
}

func TestPartitionDDLR6Wire(t *testing.T) {
	runPartitionWireCases(t,
		"drop_index_comment_rollback",
		"drop_index_comment_commit",
		"drop_index_rename",
		"drop_index_create",
		"col_extrema_p1",
		"col_extrema_p2",
		"fk_partitioned",
	)
}

func TestPartitionDDLR7Wire(t *testing.T) {
	runPartitionWireCases(t,
		"invisible_copy",
		"add_index_copy",
		"drop_quoted_index",
		"mergeobjects_guard",
		"sub_col_extrema",
	)
}

// Only the reader's persisted object metadata may lag behind TN flush.
// Once it is visible, SQL errors and the first pair of extrema are final.
func checkFlushedPartitionExtrema(
	t testing.TB, ctx context.Context,
	persisted func(context.Context) (bool, error),
	read func(context.Context) (sql.NullString, sql.NullString, error),
	wantMin, wantMax sql.NullString,
) {
	t.Helper()
	visible, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for {
		ready, err := persisted(visible)
		require.NoError(t, err)
		if ready {
			break
		}
		select {
		case <-visible.Done():
			t.Fatalf("waiting for flushed partition objects: %v", visible.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	minValue, maxValue, err := read(ctx)
	require.NoError(t, err)
	require.Equal(t, wantMin, minValue)
	require.Equal(t, wantMax, maxValue)
}

func runPartitionWireCases(t *testing.T, scenarios ...string) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)
		for _, scenario := range scenarios {
			t.Run(scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
				defer cancel()
				a, err := db.Conn(ctx)
				require.NoError(t, err)
				defer a.Close()
				b, err := db.Conn(ctx)
				require.NoError(t, err)
				defer b.Close()
				name := "partition_r4_" + scenario
				exec := func(c *sql.Conn, qs ...string) {
					t.Helper()
					for _, q := range qs {
						_, err := c.ExecContext(ctx, q)
						require.NoError(t, err, q)
					}
				}
				rows := func(c *sql.Conn, q string, want ...int) {
					t.Helper()
					rs, err := c.QueryContext(ctx, q)
					require.NoError(t, err, q)
					defer rs.Close()
					var got []int
					for rs.Next() {
						var id int
						require.NoError(t, rs.Scan(&id))
						got = append(got, id)
					}
					require.NoError(t, rs.Err())
					require.Equal(t, want, got, q)
				}
				exec(a, "drop database if exists "+name, "create database "+name, "use "+name, "set session mo_mysql_ddl_compat=0")
				t.Cleanup(func() {
					clean, stop := context.WithTimeout(context.Background(), 30*time.Second)
					defer stop()
					_, err := db.ExecContext(clean, "drop database if exists "+name)
					require.NoError(t, err)
				})
				exec(b, "use "+name)
				const schema = "create table t(id int primary key,v int) partition by "
				const byHash = "hash(id) partitions 2"
				const add = "alter table t add index k(v)"
				const all = "select id from t order by id"
				indexName := func(key string) string {
					return `select distinct index_table_name from mo_catalog.mo_indexes where name=` + sqlquote.String(key) + ` and table_id in
 (select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase=database() and relname='t')`
				}
				hiddenRows := func(c *sql.Conn, key string, ids, values []int) {
					t.Helper()
					var hidden string
					require.NoError(t, c.QueryRowContext(ctx, indexName(key)).Scan(&hidden))
					from := " from " + sqlquote.Ident(hidden) + " order by __mo_index_pri_col"
					rows(c, "select __mo_index_pri_col"+from, ids...)
					if values != nil {
						rows(c, "select serial_extract(__mo_index_idx_col, 0 as int)"+from, values...)
						rows(c, "select serial_extract(__mo_index_idx_col, 1 as int)"+from, ids...)
					}
				}
				absent := func(c *sql.Conn, key string) {
					t.Helper()
					var hidden string
					require.ErrorIs(t, c.QueryRowContext(ctx, indexName(key)).Scan(&hidden), sql.ErrNoRows)
				}
				switch scenario {
				case "invisible_copy":
					indexMetaCount := func(c *sql.Conn, table, key string, onlyInvisible bool) int {
						t.Helper()
						var cnt int
						visClause := ""
						if onlyInvisible {
							visClause = " and is_visible=0"
						}
						q := fmt.Sprintf(`select count(distinct table_id) from mo_catalog.mo_indexes where name=%s%s and table_id in (
							select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase=database() and relname=%s
							union all
							select p.partition_id from mo_catalog.mo_partition_tables p
							join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
							where t.account_id=0 and t.reldatabase=database() and t.relname=%s
						)`, sqlquote.String(key), visClause, sqlquote.String(table), sqlquote.String(table))
						require.NoError(t, c.QueryRowContext(ctx, q).Scan(&cnt))
						return cnt
					}
					exec(a,
						"create table t(id int primary key,a int,key k0(a) invisible,key k1(a)) partition by "+byHash,
						"insert into t values(1,10),(2,20)",
					)
					require.Equal(t, 3, indexMetaCount(b, "t", "k0", true))
					require.Equal(t, 0, indexMetaCount(b, "t", "k1", true))
					// Plain ALTER COPY with surviving INVISIBLE index (no prior COMMENT).
					exec(a, "alter table t add column b int")
					require.Equal(t, 3, indexMetaCount(b, "t", "k0", true))
					require.Equal(t, 0, indexMetaCount(b, "t", "k1", true))
					require.Equal(t, 3, indexMetaCount(b, "t", "k1", false))
					rows(b, "select id from t order by id", 1, 2)
					rows(b, "select id from t force index(k0) where a=10 order by id", 1)
					// In-txn COMMENT + ALTER COPY rollback must leave schema and index visibility intact.
					exec(a, "begin", "alter table t comment='r7_rb'", "alter table t add column c int", "rollback")
					require.Equal(t, 3, indexMetaCount(b, "t", "k0", true))
					rows(b, "select id from t order by id", 1, 2)
					// In-txn COMMENT + ALTER COPY commit must preserve INVISIBLE on parent and all children.
					exec(a, "begin", "alter table t comment='r7_ok'", "alter table t add column c int", "commit")
					require.Equal(t, 3, indexMetaCount(b, "t", "k0", true))
					exec(b, "insert into t values(3,30,0,0)")
					rows(b, "select id from t force index(k0) where a=30 order by id", 3)
					// Second COPY (DROP COLUMN) with surviving INVISIBLE k0.
					exec(a, "alter table t drop column b")
					require.Equal(t, 3, indexMetaCount(b, "t", "k0", true))
					require.Equal(t, 0, indexMetaCount(b, "t", "k1", true))
					rows(b, "select id from t order by id", 1, 2, 3)
					rows(b, "select id from t partition(p0) union all select id from t partition(p1) order by id", 1, 2, 3)
				case "add_index_copy":
					exec(a,
						"create table t(id int primary key,a int) partition by "+byHash,
						"insert into t values(1,10),(2,20)",
						"alter table t add index k0(a)",
						"alter table t add column b int",
					)
					rows(b, "select id from t force index(k0) where a=10 order by id", 1)
					rows(b, "select id from t force index(k0) where a=20 order by id", 2)
					hiddenRows(b, "k0", []int{1, 2}, []int{10, 20})
					exec(b, "insert into t values(3,10,99)")
					rows(b, "select id from t force index(k0) where a=10 order by id", 1, 3)
					hiddenRows(b, "k0", []int{1, 2, 3}, []int{10, 20, 10})
					rows(b, "select id from t partition(p0) union all select id from t partition(p1) order by id", 1, 2, 3)
				case "drop_quoted_index":
					indexMetaCount := func(c *sql.Conn, table, key string, onlyInvisible bool) int {
						t.Helper()
						var cnt int
						visClause := ""
						if onlyInvisible {
							visClause = " and is_visible=0"
						}
						q := fmt.Sprintf(`select count(distinct table_id) from mo_catalog.mo_indexes where name=%s%s and table_id in (
							select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase=database() and relname=%s
							union all
							select p.partition_id from mo_catalog.mo_partition_tables p
							join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
							where t.account_id=0 and t.reldatabase=database() and t.relname=%s
						)`, sqlquote.String(key), visClause, sqlquote.String(table), sqlquote.String(table))
						require.NoError(t, c.QueryRowContext(ctx, q).Scan(&cnt))
						return cnt
					}
					exec(a,
						"create table `t-1`(id int primary key,a int,key `k-0`(a),key `k 0`(a),key `select`(a),key `k``0`(a)) partition by range(id) (partition p0 values less than (10),partition p1 values less than (20))",
						"insert into `t-1` values(1,10),(11,20)",
					)
					// Rollback leaves quoted index intact and usable.
					exec(a, "begin", "alter table `t-1` comment='x'", "drop index `k-0` on `t-1`", "rollback")
					require.Equal(t, 3, indexMetaCount(b, "t-1", "k-0", false))
					rows(b, "select id from `t-1` force index(`k-0`) where a=20 order by id", 11)
					// Commit standalone DROP INDEX / IF EXISTS / ALTER INDEX INVISIBLE / DROP KEY with special names.
					exec(a,
						"begin",
						"alter table `t-1` comment='y'",
						"drop index `k-0` on `t-1`",
						"drop index if exists `k 0` on `t-1`",
						"drop index `select` on `t-1`",
						"alter table `t-1` alter index `k``0` invisible",
						"commit",
					)
					require.Equal(t, 0, indexMetaCount(b, "t-1", "k-0", false))
					require.Equal(t, 0, indexMetaCount(b, "t-1", "k 0", false))
					require.Equal(t, 0, indexMetaCount(b, "t-1", "select", false))
					require.Equal(t, 3, indexMetaCount(b, "t-1", "k`0", true))
					// Missing IF EXISTS stays a clean no-op.
					exec(b, "drop index if exists `k-0` on `t-1`")
					exec(b, "alter table `t-1` drop key `k``0`")
					require.Equal(t, 0, indexMetaCount(b, "t-1", "k`0", false))
					exec(b, "insert into `t-1` values(12,30)")
					rows(b, "select id from `t-1` partition(p1) order by id", 11, 12)
				case "mergeobjects_guard":
					exec(a,
						"create table pt(id int primary key,v int) partition by range(id) (partition p0 values less than (10),partition p1 values less than (100))",
						"create table plain(id int primary key,v int)",
					)
					var parentID uint64
					require.NoError(t, a.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase=database() and relname='pt'").Scan(&parentID))
					// 1) Explicit BEGIN rejected before write.
					exec(a, "begin", "alter table pt comment='b'")
					_, err := a.ExecContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','t:%s.pt')", name))
					require.ErrorContains(t, err, "explicit transaction")
					exec(a, "rollback")
					// 2) autocommit=0 implicit txn after ALTER TABLE COMMENT must fail cleanly (no panic).
					exec(a, "set autocommit=0", "alter table pt comment='ac0'")
					_, err = a.ExecContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','t:%s.pt')", name))
					require.ErrorContains(t, err, "partitioned parent table")
					exec(a, "rollback", "set autocommit=1")
					// 3) Empty partitioned parent (by table name and by parent table ID) fails cleanly.
					_, err = a.ExecContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','t:%s.pt')", name))
					require.ErrorContains(t, err, "partitioned parent table")
					_, err = a.ExecContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','o:%d:018f27b6-c6e1-7bef-a1e8-0f639ddedeef_0')", parentID))
					require.ErrorContains(t, err, "partitioned parent table")
					// 4) Populated & flushed partitioned parent fails cleanly in autocommit=1 and autocommit=0.
					flushTable := func(tid uint64) {
						t.Helper()
						var resp string
						require.NoError(t, a.QueryRowContext(ctx, fmt.Sprintf("select mo_ctl('dn','flush','%d')", tid)).Scan(&resp))
					}
					var p0ID, p1ID, plainID uint64
					var p0Name string
					require.NoError(t, a.QueryRowContext(ctx, `select p.partition_id, p.partition_table_name from mo_catalog.mo_partition_tables p
						join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
						where t.account_id=0 and t.reldatabase=database() and t.relname='pt' and p.partition_name='p0'`).Scan(&p0ID, &p0Name))
					require.NoError(t, a.QueryRowContext(ctx, `select p.partition_id from mo_catalog.mo_partition_tables p
						join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
						where t.account_id=0 and t.reldatabase=database() and t.relname='pt' and p.partition_name='p1'`).Scan(&p1ID))
					require.NoError(t, a.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase=database() and relname='plain'").Scan(&plainID))
					exec(a, "insert into pt values(1,10),(11,20)", "insert into plain values(1,10)")
					flushTable(p0ID)
					flushTable(p1ID)
					flushTable(plainID)
					exec(a, "insert into pt values(2,30),(12,40)", "insert into plain values(2,30)")
					flushTable(p0ID)
					flushTable(p1ID)
					flushTable(plainID)
					_, err = a.ExecContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','t:%s.pt')", name))
					require.ErrorContains(t, err, "partitioned parent table")
					exec(a, "set autocommit=0", "alter table pt comment='ac0_pop'")
					_, err = a.ExecContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','t:%s.pt')", name))
					require.ErrorContains(t, err, "partitioned parent table")
					exec(a, "rollback", "set autocommit=1")
					// 5) Plain table and physical partition child remain valid merge targets.
					var plainResp, partResp string
					require.NoError(t, a.QueryRowContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','t:%s.plain')", name)).Scan(&plainResp))
					require.NoError(t, a.QueryRowContext(ctx, fmt.Sprintf("select mo_ctl('cn','mergeobjects','t:%s.%s')", name, p0Name)).Scan(&partResp))
					rows(b, "select id from pt order by id", 1, 2, 11, 12)
					rows(b, "select id from plain order by id", 1, 2)
				case "sub_col_extrema":
					extrema := func(c *sql.Conn, dbName, table, col string, wantMin, wantMax sql.NullString) {
						t.Helper()
						var gotMin, gotMax sql.NullString
						q := fmt.Sprintf("select mo_table_col_min(%s, %s, %s), mo_table_col_max(%s, %s, %s)",
							sqlquote.String(dbName), sqlquote.String(table), sqlquote.String(col),
							sqlquote.String(dbName), sqlquote.String(table), sqlquote.String(col))
						require.NoError(t, c.QueryRowContext(ctx, q).Scan(&gotMin, &gotMax), q)
						require.Equal(t, wantMin, gotMin, q)
						require.Equal(t, wantMax, gotMax, q)
					}
					const acc = "r7_extrema_reader"
					const pub = "r7_extrema_pub"
					exec(a, "create table pt(id int primary key,v int) partition by range(id) (partition p0 values less than (10),partition p1 values less than (100))")
					exec(a, "drop account if exists "+acc, "create account "+acc+" admin_name subadmin identified by '111'")
					t.Cleanup(func() {
						clean, stop := context.WithTimeout(context.Background(), 30*time.Second)
						defer stop()
						_, _ = db.ExecContext(clean, "drop publication if exists "+pub)
						_, _ = db.ExecContext(clean, "drop account if exists "+acc)
					})
					exec(a, "create publication "+pub+" database "+name+" account "+acc)
					subDB, err := sql.Open("mysql", fmt.Sprintf("%s#subadmin:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", acc, cn.GetServiceConfig().CN.Frontend.Port))
					require.NoError(t, err)
					defer subDB.Close()
					subDB.SetMaxIdleConns(0)
					reader, err := subDB.Conn(ctx)
					require.NoError(t, err)
					defer reader.Close()
					exec(reader, "create database sub from sys publication "+pub, "use sub")
					// Empty partitioned table returns NULL on both publisher and subscriber.
					extrema(a, name, "pt", "v", sql.NullString{}, sql.NullString{})
					extrema(reader, "sub", "pt", "v", sql.NullString{}, sql.NullString{})
					// Populate both partitions, flush every physical partition, and verify matching extrema.
					exec(a, "insert into pt values(1,10),(11,50)")
					var partIDs []uint64
					func() {
						rs, err := a.QueryContext(ctx, `select p.partition_id from mo_catalog.mo_partition_tables p
							join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
							where t.account_id=0 and t.reldatabase=database() and t.relname='pt' order by p.partition_id`)
						require.NoError(t, err)
						defer rs.Close()
						for rs.Next() {
							var pid uint64
							require.NoError(t, rs.Scan(&pid))
							partIDs = append(partIDs, pid)
						}
						require.NoError(t, rs.Err())
					}()
					require.Len(t, partIDs, 2)
					for _, pid := range partIDs {
						var resp string
						require.NoError(t, a.QueryRowContext(ctx, fmt.Sprintf("select mo_ctl('dn','flush','%d')", pid)).Scan(&resp))
					}
					wantMin := sql.NullString{String: "10", Valid: true}
					wantMax := sql.NullString{String: "50", Valid: true}
					extrema(a, name, "pt", "v", wantMin, wantMax)
					extrema(reader, "sub", "pt", "v", wantMin, wantMax)
				case "drop_index_comment_rollback", "drop_index_comment_commit", "drop_index_rename", "drop_index_create":
					indexCount := func(c *sql.Conn, table, key string) int {
						t.Helper()
						var cnt int
						q := fmt.Sprintf(`select count(distinct table_id) from mo_catalog.mo_indexes where name=%s and table_id in (
							select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase=database() and relname=%s
							union all
							select p.partition_id from mo_catalog.mo_partition_tables p
							join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
							where t.account_id=0 and t.reldatabase=database() and t.relname=%s
						)`, sqlquote.String(key), sqlquote.String(table), sqlquote.String(table))
						require.NoError(t, c.QueryRowContext(ctx, q).Scan(&cnt))
						return cnt
					}
					ddl := "create table t(id int primary key,a int,key k0(a)) partition by range(id) (partition p0 values less than (10),partition p1 values less than (20))"
					exec(a, "create table dst(id int primary key)")
					table := "t"
					switch scenario {
					case "drop_index_create":
						exec(a, "begin", ddl, "insert into t values(1,10),(11,20)")
					default:
						exec(a, ddl, "insert into t values(1,10),(11,20)", "begin")
						if scenario == "drop_index_rename" {
							exec(a, "alter table t rename to t2")
							table = "t2"
						} else {
							exec(a, "alter table t comment='changed'")
						}
					}
					exec(a, "drop index k0 on "+table)
					require.Equal(t, 0, indexCount(a, table, "k0"))
					// Preserve combined SELECT PARTITION and INSERT SELECT reads after standalone DROP INDEX.
					partQ := "select id from " + table + " partition(p1) order by id"
					rows(a, partQ, 11)
					exec(a, "insert into dst "+partQ)
					rows(a, "select id from dst order by id", 11)
					exec(a, "insert into "+table+" values(12,30)")
					rows(a, partQ, 11, 12)
					if scenario == "drop_index_comment_rollback" {
						exec(a, "rollback")
						require.Equal(t, 3, indexCount(b, "t", "k0"))
						rows(b, "select id from t order by id", 1, 11)
						rows(b, "select id from t force index(k0) where a=20 order by id", 11)
						rows(b, "select id from dst")
					} else {
						exec(a, "commit")
						exec(b, "drop index if exists k0 on "+table)
						require.Equal(t, 0, indexCount(b, table, "k0"))
						rows(b, "select id from "+table+" order by id", 1, 11, 12)
						rows(b, partQ, 11, 12)
						rows(b, "select id from dst order by id", 11)
						exec(b, "insert into "+table+" values(2,40)")
						rows(b, "select id from "+table+" partition(p0) order by id", 1, 2)
					}
				case "col_extrema_p1", "col_extrema_p2":
					readExtrema := func(ctx context.Context, c *sql.Conn, table, col string) (sql.NullString, sql.NullString, error) {
						var gotMin, gotMax sql.NullString
						q := fmt.Sprintf("select mo_table_col_min(database(), %s, %s), mo_table_col_max(database(), %s, %s)",
							sqlquote.String(table), sqlquote.String(col), sqlquote.String(table), sqlquote.String(col))
						err := c.QueryRowContext(ctx, q).Scan(&gotMin, &gotMax)
						return gotMin, gotMax, err
					}
					extrema := func(c *sql.Conn, table, col string, wantMin, wantMax sql.NullString) {
						t.Helper()
						gotMin, gotMax, err := readExtrema(ctx, c, table, col)
						require.NoError(t, err)
						require.Equal(t, wantMin, gotMin, "%s.%s", table, col)
						require.Equal(t, wantMax, gotMax, "%s.%s", table, col)
					}
					partSpec := "range(id) (partition p0 values less than (100))"
					if scenario == "col_extrema_p2" {
						partSpec = "range(id) (partition p0 values less than (10),partition p1 values less than (100))"
					}
					ddl := "create table t(id int primary key,a int) partition by " + partSpec
					// In-txn CREATE empty table must return NULL without panicking.
					exec(a, "begin", ddl)
					extrema(a, "t", "a", sql.NullString{}, sql.NullString{})
					exec(a, "commit")
					// Committed empty table + in-txn ALTER COMMENT/RENAME must return NULL.
					extrema(b, "t", "a", sql.NullString{}, sql.NullString{})
					exec(a, "begin", "alter table t comment='empty'")
					extrema(a, "t", "a", sql.NullString{}, sql.NullString{})
					exec(a, "alter table t rename to t2")
					extrema(a, "t2", "a", sql.NullString{}, sql.NullString{})
					exec(a, "rollback")
					// Populate across partitions, flush every physical partition, and verify min/max.
					exec(a, "create table dst(id int primary key)", "insert into t values(1,30),(2,10),(11,50),(12,20)")
					partCount := 1
					if scenario == "col_extrema_p2" {
						partCount = 2
					}
					type child struct {
						id   uint64
						name string
					}
					parts := make([]child, 0, partCount)
					func() {
						rs, err := a.QueryContext(ctx, `select p.partition_name, p.partition_id, p.partition_table_name
							from mo_catalog.mo_partition_tables p join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
							where t.account_id=0 and t.reldatabase=database() and t.relname='t' order by p.partition_name`)
						require.NoError(t, err)
						defer rs.Close()
						for rs.Next() {
							var part string
							var physical child
							require.NoError(t, rs.Scan(&part, &physical.id, &physical.name))
							require.Equal(t, fmt.Sprintf("p%d", len(parts)), part)
							require.NotEmpty(t, physical.name)
							require.NotZero(t, physical.id)
							parts = append(parts, physical)
						}
						require.NoError(t, rs.Err())
					}()
					require.Len(t, parts, partCount)
					if partCount == 2 {
						require.NotEqual(t, parts[0].id, parts[1].id)
						require.NotEqual(t, parts[0].name, parts[1].name)
					}
					for _, p := range parts {
						var resp string
						require.NoError(t, a.QueryRowContext(ctx, fmt.Sprintf("select mo_ctl('dn','flush','%d')", p.id)).Scan(&resp))
						var flush struct {
							Method string `json:"method"`
							Result []struct {
								ReturnStr string `json:"returnStr"`
							} `json:"result"`
						}
						require.NoError(t, json.Unmarshal([]byte(resp), &flush), "flush %s: %s", p.name, resp)
						require.Equal(t, "Flush", flush.Method, resp)
						require.NotEmpty(t, flush.Result, resp)
						for _, result := range flush.Result {
							require.Equal(t, "OK", result.ReturnStr, resp)
						}
					}
					wantMin := sql.NullString{String: "10", Valid: true}
					wantMax := sql.NullString{String: "50", Valid: true}
					// One column per child counts each persisted object exactly once.
					// A normal COUNT(*) would include rows that are still in memory.
					persisted := func(ctx context.Context) (bool, error) {
						ready := true
						for _, p := range parts {
							q := "select coalesce(sum(rows_cnt),0) from metadata_scan(" + sqlquote.String(name+"."+p.name) + ",'id') m"
							var n int
							if err := b.QueryRowContext(ctx, q).Scan(&n); err != nil {
								return false, err
							}
							want := 4 / partCount
							require.GreaterOrEqual(t, n, 0, p.name)
							require.LessOrEqual(t, n, want, p.name)
							ready = ready && n == want
						}
						return ready, nil
					}
					checkFlushedPartitionExtrema(t, ctx, persisted, func(ctx context.Context) (sql.NullString, sql.NullString, error) {
						return readExtrema(ctx, b, "t", "a")
					}, wantMin, wantMax)
					exec(a, "begin", "alter table t comment='populated'")
					extrema(a, "t", "a", wantMin, wantMax)
					exec(a, "alter table t rename to t2")
					extrema(a, "t2", "a", wantMin, wantMax)
					exec(a, "insert into dst select id from t2 partition(p0)")
					if scenario == "col_extrema_p1" {
						rows(a, "select id from dst order by id", 1, 2, 11, 12)
					} else {
						rows(a, "select id from dst order by id", 1, 2)
						rows(a, "select id from t2 partition(p1) order by id", 11, 12)
					}
					exec(a, "rollback")
					extrema(b, "t", "a", wantMin, wantMax)
					rows(b, "select id from dst")
				case "fk_partitioned":
					exec(a, "create table t(id int primary key,a int,key k0(a)) partition by "+byHash,
						"insert into t values(1,10),(2,20)")
					exec(a, "begin", "alter table t comment='fk'")
					_, err := a.ExecContext(ctx, "create table c(x int primary key,constraint fk foreign key(x) references t(id))")
					require.ErrorContains(t, err, "Foreign keys are not yet supported in conjunction with partitioning")
					var exists int
					require.NoError(t, a.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables where account_id=0 and reldatabase=database() and relname='c'").Scan(&exists))
					require.Equal(t, 0, exists)
					exec(a, "rollback")
					rows(b, "select id from t order by id", 1, 2)

					exec(a, "create table c(x int primary key)", "create table p(id int primary key)")
					_, err = a.ExecContext(ctx, "alter table c add constraint fk foreign key(x) references t(id)")
					require.ErrorContains(t, err, "Foreign keys are not yet supported in conjunction with partitioning")
					_, err = a.ExecContext(ctx, "alter table t add constraint fk foreign key(a) references p(id)")
					require.ErrorContains(t, err, "Foreign keys are not yet supported in conjunction with partitioning")

					exec(a, "set foreign_key_checks=0",
						"create table c2(x int primary key,constraint fk2 foreign key(x) references future_p(id))")
					_, err = a.ExecContext(ctx, "create table future_p(id int primary key) partition by "+byHash)
					require.ErrorContains(t, err, "Foreign keys are not yet supported in conjunction with partitioning")
					exec(a, "set foreign_key_checks=1")
				case "swap_auto", "swap_create", "swap_two", "swap_unique", "swap_rollback":
					extra, key, action := "", "k1", "add index k1(b)"
					switch scenario {
					case "swap_two":
						extra, key, action = ",key k1(a,b)", "k2", "add index k2(b)"
					case "swap_unique":
						action = "add unique key k1(b,id)"
					}
					ddl := "create table t(id int primary key,a int,b int,key k0(a)" + extra + ") partition by " + byHash
					switch scenario {
					case "swap_auto":
						exec(a, ddl, "insert into t values(1,10,20)")
					case "swap_create":
						exec(a, "begin", ddl, "insert into t values(1,10,20),(2,12,30)")
					default:
						exec(a, ddl, "insert into t values(1,10,20),(2,12,30)", "begin", "alter table t comment='swap'")
					}
					exec(a, "alter table t drop index k0, "+action)
					if scenario == "swap_auto" {
						hiddenRows(a, key, []int{1}, []int{20})
						exec(a, "insert into t values(2,12,30),(3,14,20)")
					} else {
						hiddenRows(a, key, []int{1, 2}, []int{20, 30})
						exec(a, "insert into t values(3,14,20)")
					}
					check := func(c *sql.Conn) {
						t.Helper()
						absent(c, "k0")
						rows(c, "select id from t force index("+key+") where b=20 order by id", 1, 3)
						hiddenRows(c, key, []int{1, 2, 3}, []int{20, 30, 20})
						if extra != "" {
							rows(c, "select id from t force index(k1) where a=12", 2)
							hiddenRows(c, "k1", []int{1, 2, 3}, nil)
						}
					}
					check(a)
					switch scenario {
					case "swap_rollback":
						exec(a, "rollback")
						absent(b, key)
						rows(b, all, 1, 2)
						hiddenRows(b, "k0", []int{1, 2}, []int{10, 12})
					case "swap_auto":
						check(b)
					default:
						exec(a, "commit")
						check(b)
					}
				case "comment", "rename":
					exec(a, "create table dst(id int primary key)", schema+"range(id) (partition p0 values less than (10),partition p1 values less than (20))", "insert into t values(1,1),(11,21)", "begin")
					table := "t"
					if scenario == "comment" {
						exec(a, "alter table t comment='changed'")
					} else {
						exec(a, "alter table t rename to t2")
						table = "t2"
					}
					q := "select id from " + table + " partition(p1)"
					res, err := a.ExecContext(ctx, "insert into dst "+q)
					require.NoError(t, err)
					n, err := res.RowsAffected()
					require.NoError(t, err)
					assert.EqualValues(t, 1, n)
					rows(a, q, 11)
					rows(a, "select id from dst", 11)
					exec(a, "rollback")
					rows(b, all, 1, 11)
					rows(b, "select id from dst")
				case "legacy_key":
					// Reproduce the pre-upgrade omitted-count catalog using only
					// this fixture's empty parent and verified physical child.
					exec(a, schema+"key(id) (partition p0)")
					var parent, child uint64
					const pair = `select t.rel_id, p.partition_id from mo_catalog.mo_tables t
join mo_catalog.mo_partition_tables p on p.primary_table_id=t.rel_id
join mo_catalog.mo_tables c on c.rel_id=p.partition_id
where t.account_id=0 and c.account_id=0 and t.reldatabase=database()
and c.reldatabase=t.reldatabase and t.relname='t' and c.relname='%!%p0%!%t' and p.partition_name='p0'`
					require.NoError(t, a.QueryRowContext(ctx, pair).Scan(&parent, &child))
					require.NotZero(t, parent)
					require.NotZero(t, child)
					require.NotEqual(t, parent, child)
					// Only the fixture uses the internal catalog executor. Reopen,
					// write rejection and DROP all run through the MySQL connection.
					internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
					require.NoError(t, internal.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
						tx.Use(name)
						for i, q := range []string{
							"drop table `%!%p0%!%t`",
							fmt.Sprintf("delete from mo_catalog.mo_partition_tables where primary_table_id=%d and partition_id=%d", parent, child),
							fmt.Sprintf("update mo_catalog.mo_partition_metadata set partition_count=0 where table_id=%d and partition_count=1", parent),
						} {
							result, err := tx.Exec(q, executor.StatementOption{})
							if err != nil {
								return err
							}
							affected := result.AffectedRows
							result.Close()
							if i > 0 && affected != 1 {
								return fmt.Errorf("expected one catalog row for %s, got %d", q, affected)
							}
						}
						return nil
					}, executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied()))
					const count = "select partition_count from mo_catalog.mo_partition_metadata where table_id=%d"
					rows(b, fmt.Sprintf(count, parent), 0)
					_, err := b.ExecContext(ctx, "insert into t values (11,21)")
					assert.ErrorContains(t, err, "no partition for value")
					exec(b, "drop table t")
					rows(a, fmt.Sprintf(count, parent))
					rows(a, fmt.Sprintf("select count(*) from mo_catalog.mo_partition_tables where primary_table_id=%d", parent), 0)
					rows(a, fmt.Sprintf("select count(*) from mo_catalog.mo_tables where account_id=0 and rel_id in (%d,%d)", parent, child), 0)
					return
				default:
					key := "k"
					switch scenario {
					case "create_index":
						exec(a, "begin", schema+byHash, add, "insert into t values (11,21)")
					case "second_index":
						exec(a, "create table t(id int primary key,v int, key k(v)) partition by "+byHash, "insert into t values (11,21)", "begin", "alter table t add unique key uk(v,id)")
						key = "uk"
					default:
						exec(a, schema+byHash, "insert into t values (11,21)", "begin", add)
					}
					byIndex := "select id from t force index(" + key + ") where v=21 order by id"
					rows(a, byIndex, 11)
					exec(a, "insert into t values(12,21),(13,31)")
					rows(a, byIndex, 11, 12)
					// Check the logical index itself so a table scan cannot mask missing children.
					hiddenRows(a, key, []int{11, 12, 13}, []int{21, 21, 31})
					if scenario == "rollback_index" {
						exec(a, "rollback")
						rows(b, all, 11)
						absent(b, key)
					} else {
						exec(a, "commit")
						rows(b, byIndex, 11, 12)
						hiddenRows(b, key, []int{11, 12, 13}, []int{21, 21, 31})
						rows(b, all, 11, 12, 13)
					}
				}
			})
		}
	})
}

func TestPartitionDDLR7MultiCNSelectPartition(t *testing.T) {
	cluster, err := startBasicCluster(t.Context(), WithCNCount(2), WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)

	openCN := func(index int) *sql.DB {
		cn, err := cluster.GetCNService(index)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	cnA, cnB := openCN(0), openCN(1)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	const dbName = "partition_r7_multicn"
	_, err = cnA.ExecContext(ctx, "create database "+dbName)
	require.NoError(t, err)
	_, err = cnA.ExecContext(ctx, "create table "+dbName+".pt(id int primary key,v int) partition by range(id) (partition p0 values less than (1000), partition p1 values less than (2000))")
	require.NoError(t, err)

	var partIDs []uint64
	func() {
		rs, err := cnA.QueryContext(ctx, `select p.partition_id from mo_catalog.mo_partition_tables p
			join mo_catalog.mo_tables t on t.rel_id=p.primary_table_id
			where t.account_id=0 and t.reldatabase=? and t.relname='pt' order by p.partition_id`, dbName)
		require.NoError(t, err)
		defer rs.Close()
		for rs.Next() {
			var pid uint64
			require.NoError(t, rs.Scan(&pid))
			partIDs = append(partIDs, pid)
		}
		require.NoError(t, rs.Err())
	}()
	require.Len(t, partIDs, 2)

	// Produce multiple persisted objects per partition so multi-CN range shuffling
	// assigns non-empty persisted blocks to the remote CN.
	for i := 1; i <= 4; i++ {
		_, err = cnA.ExecContext(ctx, fmt.Sprintf("insert into %s.pt values (%d,%d),(%d,%d)", dbName, i, i*10, 1000+i, (1000+i)*10))
		require.NoError(t, err)
		for _, pid := range partIDs {
			var resp string
			require.NoError(t, cnA.QueryRowContext(ctx, fmt.Sprintf("select mo_ctl('dn','flush','%d')", pid)).Scan(&resp))
		}
	}

	require.Eventually(t, func() bool {
		var cnt int
		return cnB.QueryRowContext(ctx, "select count(*) from "+dbName+".pt").Scan(&cnt) == nil && cnt == 8
	}, 15*time.Second, 50*time.Millisecond)

	oldForce := plan2.GetForceScanOnMultiCN()
	plan2.SetForceScanOnMultiCN(true)
	t.Cleanup(func() { plan2.SetForceScanOnMultiCN(oldForce) })

	queryIDs := func(t *testing.T, db *sql.DB, q string) []int {
		t.Helper()
		rs, err := db.QueryContext(ctx, q)
		require.NoError(t, err, q)
		defer rs.Close()
		var got []int
		for rs.Next() {
			var id int
			require.NoError(t, rs.Scan(&id))
			got = append(got, id)
		}
		require.NoError(t, rs.Err())
		return got
	}

	for name, db := range map[string]*sql.DB{"cn0": cnA, "cn1": cnB} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, []int{1001, 1002, 1003, 1004}, queryIDs(t, db, "select id from "+dbName+".pt partition(p1) order by id"))
			require.Equal(t, []int{1, 2, 3, 4}, queryIDs(t, db, "select id from "+dbName+".pt partition(p0) order by id"))
			require.Equal(t, []int{1, 2, 3, 4, 1001, 1002, 1003, 1004}, queryIDs(t, db, "select id from "+dbName+".pt order by id"))
		})
	}
}
