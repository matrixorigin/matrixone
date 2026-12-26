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
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// One cluster per test process, one session per scenario. The driver's prepared
// statements exercise the binary protocol across changes of physical table ID.
func TestPartitionDDLWire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)
		for _, method := range []string{"hash", "key", "range", "range columns", "list", "list columns", "truncate", "selection", "invalid"} {
			t.Run(method, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				name := "partition_ddl_" + strings.ReplaceAll(method, " ", "_")
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				defer conn.Close()
				exec := func(q string) { t.Helper(); _, err := conn.ExecContext(ctx, q); require.NoError(t, err, q) }
				reject := func(q string, code uint16) {
					t.Helper()
					_, err := conn.ExecContext(ctx, q)
					var e *mysql.MySQLError
					require.ErrorAs(t, err, &e, q)
					if code != 0 {
						require.Equal(t, code, e.Number, q)
					}
				}
				rows := func(q string) []int {
					t.Helper()
					r, err := conn.QueryContext(ctx, q)
					require.NoError(t, err, q)
					defer r.Close()
					var ids []int
					for r.Next() {
						var id int
						require.NoError(t, r.Scan(&id))
						ids = append(ids, id)
					}
					require.NoError(t, r.Err())
					return ids
				}
				show := func() string {
					t.Helper()
					var table, ddl string
					require.NoError(t, conn.QueryRowContext(ctx, "show create table t").Scan(&table, &ddl))
					return strings.ToLower(ddl)
				}
				count := func(n int) {
					t.Helper()
					require.Equal(t, []int{n}, rows("select count(*) from information_schema.partitions where table_schema=database() and table_name='t'"))
				}
				exec("drop database if exists " + name)
				exec("create database " + name)
				t.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
					defer stop()
					_, err := db.ExecContext(cleanup, "drop database if exists "+name)
					require.NoError(t, err)
				})
				exec("use " + name)
				const schema = "create table t (id int primary key, v int, unique key uk (id,v), key k (v), constraint positive check(v>0)) partition by "
				const ranges = "range(id) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than (30))"
				const all = "select id from t order by id"
				switch method {
				case "hash", "key":
					exec(schema + method + "(id) partitions 2")
					exec("insert into t values (1,11),(2,12),(3,13),(4,14),(5,15),(6,16),(7,17),(8,18)")
					stmt, err := conn.PrepareContext(ctx, "select id from t where v=?")
					require.NoError(t, err)
					defer stmt.Close()
					verify := func(n int) {
						t.Helper()
						count(n)
						require.Contains(t, show(), fmt.Sprintf("partitions %d", n))
						expected := []int{1, 2, 3, 4, 5, 6, 7, 8}
						require.Equal(t, expected, rows(all))
						for pos := 0; pos < n; pos++ {
							want := rows(fmt.Sprintf("select id from t where hash_partition(id) %% %d = %d order by id", n, pos))
							got := rows(fmt.Sprintf("select id from t partition (p%d) order by id", pos))
							require.Equal(t, want, got)
						}
						for _, i := range expected {
							require.Equal(t, []int{i}, rows(fmt.Sprintf("select id from t where id=%d", i)))
							require.Equal(t, []int{i}, rows(fmt.Sprintf("select id from t force index(k) where v=%d", i+10)))
							var got int
							require.NoError(t, stmt.QueryRowContext(ctx, i+10).Scan(&got))
							require.Equal(t, i, got)
						}
						reject("insert into t values (1,11)", 1062)
						reject("insert into t values (9,-1)", 0)
					}
					exec("begin")
					exec("alter table t add partition partitions 1")
					exec("rollback")
					verify(2)
					exec("alter table t add partition partitions 2")
					verify(4)
					exec("begin")
					exec("alter table t coalesce partition 2")
					exec("rollback")
					verify(4)
					exec("alter table t coalesce partition 3")
					reject("alter table t coalesce partition 0", 1515)
					reject("alter table t coalesce partition 1", 1508)
					reject("alter table t add partition partitions 0", 1514)
					reject("alter table t drop partition p0", 1512)
					verify(1)
				case "range", "range columns":
					exec(schema + method + "(id) (partition p0 values less than (10))")
					exec("alter table t add partition (partition p1 values less than (20))")
					exec("insert into t values (1,11),(11,21)")
					before := show()
					reject("alter table t add partition (partition p2 values less than (15))", 1493)
					reject("alter table t add partition (partition P1 values less than (30))", 1517)
					require.Equal(t, before, show())
					exec("alter table t add partition (partition p2 values less than (30),partition tail values less than (maxvalue))")
					reject("alter table t add partition (partition p3 values less than (40))", 1481)
					exec("insert into t values (21,31),(31,41)")
					count(4)
					exec("begin")
					exec("alter table t drop partition p0,p2")
					exec("rollback")
					require.Equal(t, []int{1, 11, 21, 31}, rows(all))
					exec("alter table t drop partition p0,p2")
					count(2)
					require.NotContains(t, show(), "p2")
					require.Equal(t, []int{11, 31}, rows(all))
					exec("insert into t values (1,11),(21,31)")
					require.Equal(t, []int{1, 11}, rows("select id from t partition(p1) order by id"))
					require.Equal(t, []int{21}, rows("select id from t partition(tail) where v=31"))
					reject("alter table t drop partition p1,tail", 1508)
					exec("alter table t drop partition p1")
					exec("insert into t values (2,12),(12,22)")
					require.Equal(t, []int{2, 12, 21, 31}, rows(all))
					exec("delete from t where id=12")
					require.Equal(t, []int{2, 21, 31}, rows(all))
				case "list", "list columns":
					exec(schema + method + "(id) (partition p0 values in (1,2))")
					exec("alter table t add partition (partition p1 values in (3,4))")
					exec("insert into t values (1,11),(3,13)")
					reject("alter table t add partition (partition p2 values in (4,5))", 1495)
					reject("alter table t add partition (partition p3 values in (6,6))", 1495)
					reject("alter table t add partition (partition P1 values in (5))", 1517)
					exec("begin")
					exec("alter table t add partition (partition p2 values in (5))")
					exec("rollback")
					count(2)
					exec("alter table t drop partition p0")
					exec("alter table t add partition (partition p2 values in (1,2))")
					exec("insert into t values (1,11)")
					require.Equal(t, []int{1, 3}, rows(all))
					require.Equal(t, []int{1}, rows("select id from t partition (p2) where v=11"))
				case "truncate":
					exec(schema + ranges)
					exec("insert into t values (1,11),(11,21),(21,31)")
					before := show()
					reject("alter table t truncate partition p0,missing", 1735)
					reject("alter table t drop partition p0,missing", 1507)
					exec("begin")
					exec("alter table t truncate partition p0,p2")
					exec("rollback")
					require.Equal(t, []int{1, 11, 21}, rows(all))
					exec("alter table t truncate partition P0,p2")
					require.Equal(t, []int{11}, rows(all))
					require.Equal(t, []int{11}, rows("select id from t force index(k) where v=21"))
					require.Empty(t, rows("select id from t force index(k) where v=11"))
					exec("insert into t values (1,11),(21,31)")
					exec("alter table t truncate partition all")
					require.Empty(t, rows(all))
					require.Equal(t, before, show())
					count(3)
				case "selection":
					exec(schema + ranges)
					exec("insert into t values (1,11),(11,21),(21,31)")
					require.Equal(t, []int{1, 21}, rows("select a.id from t partition (p2,P0,p0) as a order by a.id"))
					require.Equal(t, []int{1}, rows("select count(*) from t partition(p1)"))
					require.Empty(t, rows("select id from t partition(p1) where id=1"))
					require.Empty(t, rows("select id from t partition(p0) where v=21"))
					require.Equal(t, []int{1}, rows("select a.id from t partition(p0) a join t partition(p1) b on a.v=b.id"))
					reject("select * from t partition(p1,no_such)", 1735)
					exec("prepare s from 'select id from t partition(p1)'")
					require.Equal(t, []int{11}, rows("execute s"))
					exec("alter table t truncate partition p1")
					require.Empty(t, rows("execute s"))
					exec("alter table t drop partition p1")
					reject("execute s", 1735)
					exec("deallocate prepare s")
					exec("alter table t partition by hash(id) partitions 3")
					var union []int
					for i := 0; i < 3; i++ {
						union = append(union, rows(fmt.Sprintf("select id from t partition(p%d)", i))...)
					}
					sort.Ints(union)
					require.Equal(t, []int{1, 21}, union)
				case "invalid":
					exec("create table t (id int primary key)")
					reject("select * from t partition(p0)", 1747)
					reject("alter table t truncate partition all", 1505)
					reject("alter table t drop partition p0", 1505)
					exec("drop table t")
					exec(schema + ranges)
					reject("alter table t drop partition all", 1508)
					reject("alter table t add partition (partition bad values in (42))", 0)
					reject("alter table t add partition (partition bad values less than (id))", 0)
					reject("alter table t drop partition p1,p1", 1507)
					reject("alter table t truncate partition p0,p0", 0)
					count(3)
				}
			})
		}
	})
}
