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
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

// Both writers stay on pinned physical sessions. The observer only reads
// lock state, so it can make progress while the DDL on a is waiting.
func TestPartitionDDLR2Wire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)
		for _, scenario := range []string{"concurrent", "truncate_drop", "add", "drop", "truncate", "hash", "key", "case", "null", "limit", "snapshot", "publication", "prepare", "insert_select", "replace_select", "update_select", "delete_select", "update_join", "delete_join", "targets"} {
			t.Run(scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
				defer cancel()
				a, err := db.Conn(ctx)
				require.NoError(t, err)
				defer a.Close()
				b, err := db.Conn(ctx)
				require.NoError(t, err)
				defer b.Close()
				name := "partition_r2_" + scenario
				exec := func(c *sql.Conn, qq ...string) {
					t.Helper()
					for _, q := range qq {
						_, err := c.ExecContext(ctx, q)
						require.NoError(t, err, q)
					}
				}
				rows := func(c *sql.Conn, q string) []int {
					t.Helper()
					rs, err := c.QueryContext(ctx, q)
					require.NoError(t, err, q)
					defer rs.Close()
					var ids []int
					for rs.Next() {
						var id int
						require.NoError(t, rs.Scan(&id))
						ids = append(ids, id)
					}
					require.NoError(t, rs.Err())
					return ids
				}
				reject := func(q string, code uint16) {
					t.Helper()
					_, err := a.ExecContext(ctx, q)
					var me *mysql.MySQLError
					require.ErrorAs(t, err, &me, q)
					if code != 0 {
						require.Equal(t, code, me.Number, q)
					} else {
						// A fallback panic or an unrelated table error is not rejection.
						require.EqualValues(t, moerr.ErrNotSupported, me.Number, q)
						require.Contains(t, me.Message, "with explicit PARTITION selection", q)
					}
				}
				exec(a, "drop database if exists "+name, "create database "+name, "use "+name, "set session transaction isolation level read committed")
				exec(b, "use "+name)
				t.Cleanup(func() {
					clean, stop := context.WithTimeout(context.Background(), 30*time.Second)
					defer stop()
					_, err := db.ExecContext(clean, "drop database if exists "+name)
					require.NoError(t, err)
				})
				const schema = "create table t (id int primary key,v int,key k(v)) partition by "
				const base = schema + "range(id) (partition p0 values less than (10),partition p1 values less than (20))"
				const add = "alter table t add partition (partition p2 values less than (30))"
				const drop = "alter table t drop partition p1"
				const truncate = "alter table t truncate partition p0"
				const all = "select id from t order by id"
				const count = "select count(*) from information_schema.partitions where table_schema=database() and table_name='t'"
				const p0 = "select id from t partition(p0)"
				switch scenario {
				case "hash", "key":
					exec(a, "create table t (id int primary key) partition by "+scenario+"(id) partitions 2 (partition p1, partition p0)", "insert into t values (1),(2),(3),(4),(5),(6),(7),(8)")
					for i, n := range []int{2, 3, 2} {
						if i == 1 {
							exec(a, "alter table t add partition partitions 1")
						}
						if i == 2 {
							exec(a, "alter table t coalesce partition 1")
						}
						for pos, part := range []string{"P1", "p0", "p2"}[:n] {
							want := rows(a, fmt.Sprintf("select id from t where hash_partition(id) %% %d = %d order by id", n, pos))
							require.Equal(t, want, rows(a, "select id from t partition("+part+") order by id"))
						}
						var table, ddl string
						require.NoError(t, a.QueryRowContext(ctx, "show create table t").Scan(&table, &ddl))
						require.Contains(t, strings.ReplaceAll(strings.ToLower(ddl), "`", ""), "partition p1, partition p0")
					}
					exec(a, "alter table t truncate partition p1")
					require.Empty(t, rows(a, "select id from t where hash_partition(id) % 2 = 0"))
					exec(a, "drop table t", schema+scenario+"(id) partitions 2 (partition west, partition east)", "insert into t values(1,1),(2,2)")
					require.Equal(t, rows(a, "select id from t where hash_partition(id)%2=0 order by id"), rows(a, "select id from t partition (WEST) order by id"))
					return
				case "case":
					exec(a, schema+"range(id) (partition p0 values less than (case when 1=1 then 10 else 9 end), partition tail values less than (maxvalue))", "alter table t drop partition tail", add, "insert into t values (9,1),(10,2)")
					require.Equal(t, []int{9}, rows(a, p0))
					return
				case "null":
					reject("create table t(id int) partition by list(id) (partition p0 values in (null), partition p1 values in (null))", 1495)
					return
				}
				exec(a, base, "insert into t values (1,11),(11,21)")
				switch scenario {
				case "concurrent", "truncate_drop":
					exec(a, "begin")
					require.Equal(t, []int{1}, rows(a, p0))
					if scenario == "concurrent" {
						exec(b, "begin", add)
						done := make(chan error, 1)
						go func() { _, err := a.ExecContext(ctx, drop); done <- err }()
						// Observe the actual conflict before releasing the DDL holder.
						require.Eventually(t, func() bool {
							var waiting int
							err := db.QueryRowContext(ctx, `select count(*) from mo_transactions() tx where table_id in
 (select cast(rel_id as char) from mo_catalog.mo_tables where account_id=0 and ((reldatabase='mo_catalog' and relname in ('mo_tables','mo_partition_metadata')) or (reldatabase=? and relname='t')))`, name).Scan(&waiting)
							return err == nil && waiting > 0
						}, 20*time.Second, 50*time.Millisecond)
						exec(b, "commit")
						require.NoError(t, <-done)
						require.Equal(t, []int{2}, rows(a, count))
						exec(a, "insert into t values (15,25)")
						require.Equal(t, []int{15}, rows(a, "select id from t partition(p2)"))
					} else {
						exec(b, truncate)
						require.Empty(t, rows(b, p0))
						exec(a, "alter table t drop partition p0")
						require.Equal(t, []int{1}, rows(a, count))
					}
					exec(a, "commit")
					// Reopen the catalog in a fresh transaction and verify that every
					// remaining logical child still has its physical relation.
					require.Equal(t, rows(b, count), rows(b, `select count(*) from mo_catalog.mo_partition_tables p join mo_catalog.mo_tables t
      on p.partition_id=t.rel_id and p.partition_table_name=t.relname
      where t.reldatabase=database() and t.account_id=0`))
					if scenario == "concurrent" {
						require.Equal(t, []int{1, 15}, rows(b, all))
					} else {
						require.Equal(t, []int{11}, rows(b, "select id from t partition(p1)"))
					}
				case "add", "drop", "truncate":
					if scenario == "drop" {
						exec(a, add)
					}
					exec(a, "begin")
					require.Equal(t, []int{1}, rows(a, p0))
					switch scenario {
					case "add":
						exec(a, add)
						require.Empty(t, rows(a, "select id from t partition(p2)"))
						exec(a, "insert into t values (24,34)")
						require.Equal(t, []int{24}, rows(a, "select id from t partition(p2)"))
					case "drop":
						exec(a, drop, "insert into t values(15,25)")
						require.Equal(t, []int{15}, rows(a, "select id from t where id=15"))
						require.Equal(t, []int{15}, rows(a, "select id from t partition(p2) where id=15"))
					case "truncate":
						const index = "select id from t force index(k) where v="
						require.Equal(t, []int{1}, rows(a, index+"11"))
						exec(a, truncate, "insert into t values(2,12)")
						require.Equal(t, []int{2}, rows(a, index+"12"))
						require.Empty(t, rows(a, index+"11"))
					}
					exec(a, "rollback")
					require.Equal(t, []int{1, 11}, rows(b, all))
				case "limit":
					rs, err := a.QueryContext(ctx, "select * from t partition(p0) limit 0")
					require.NoError(t, err)
					defer rs.Close()
					cols, err := rs.Columns()
					require.NoError(t, err)
					require.Equal(t, []string{"id", "v"}, cols)
					require.False(t, rs.Next())
					require.NoError(t, rs.Err())
					require.Empty(t, rows(a, p0+" limit 0"))
					reject("select * from t partition(bad) limit 0", 1735)
					reject("select * from (select id from t partition(bad) where false) d", 1735)
				case "snapshot":
					exec(a, "create table u (id int)", "create snapshot partition_ddl_sp for database "+name)
					defer exec(a, "drop snapshot partition_ddl_sp")
					const historical = "select id from t {snapshot='partition_ddl_sp'} partition"
					reject(historical+"(missing) limit 0", 1735)
					reject("select exists(select ("+historical+"(missing)) from u)", 1735)
					exec(b, drop)
					require.Equal(t, []int{11}, rows(a, historical+"(p1)"))
				case "publication":
					exec(a, "create account partition_reader admin_name subadmin identified by '111'")
					defer exec(a, "drop account partition_reader")
					exec(a, "create publication partition_source database "+name+" account partition_reader")
					defer exec(a, "drop publication partition_source")
					sub, err := sql.Open("mysql", fmt.Sprintf("partition_reader#subadmin:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
					require.NoError(t, err)
					defer sub.Close()
					reader, err := sub.Conn(ctx)
					require.NoError(t, err)
					defer reader.Close()
					exec(reader, "create database subscribed from sys publication partition_source", "use subscribed")
					require.Equal(t, []int{1}, rows(reader, p0))
					require.Empty(t, rows(reader, p0+" limit 0"))
					_, err = reader.ExecContext(ctx, "select id from t partition(missing) limit 0")
					var me *mysql.MySQLError
					require.ErrorAs(t, err, &me)
					require.EqualValues(t, 1735, me.Number)
				case "prepare":
					exec(a, "create table u (id int)", "prepare p from 'select exists(select (select id from t partition(p1)) from u)'", "prepare z from 'select id from t partition(p1) limit 0'")
					require.Equal(t, []int{0}, rows(a, "execute p"))
					exec(b, drop)
					reject("execute p", 1735)
					reject("execute z", 1735)
					exec(b, "alter table t add partition (partition p1 values less than (50))")
					require.Equal(t, []int{0}, rows(a, "execute p"))
				default:
					exec(a, "create table u (id int primary key,v int)")
					switch scenario {
					case "insert_select", "replace_select":
						exec(a, strings.TrimSuffix(scenario, "_select")+" into u select * from t partition(p0)")
						require.Equal(t, []int{1}, rows(a, "select id from u"))
					case "update_select", "delete_select":
						exec(a, "insert into u values(1,0),(11,0)")
						if scenario == "update_select" {
							exec(a, "update u set v=1 where id in (select id from t partition(p0))")
							require.Equal(t, []int{1}, rows(a, "select id from u where v=1"))
						} else {
							exec(a, "delete from u where id in (select id from t partition(p0))")
							require.Equal(t, []int{11}, rows(a, "select id from u"))
						}
					case "update_join", "delete_join":
						exec(a, add, "insert into u values (1,1)")
						if scenario == "update_join" {
							reject("update t partition(p0) a join u b on a.id=b.id set a.id=25,b.v=99", 0)
						} else {
							reject("delete t,u from t partition(p0) join u on t.id=u.id", 0)
						}
						require.Equal(t, []int{1}, rows(a, "select v from u"))
					case "targets":
						for _, q := range []string{"delete from t partition(p0)", "update t partition(p0) set v=77", "insert into t partition(p0) values (3,4)", "replace into t partition(p0) values(3,4)", "merge into t partition(p0) using u on t.id=u.id when matched then delete"} {
							reject(q, 0)
						}
					}
					require.Equal(t, []int{1, 11}, rows(a, all))
				}
			})
		}
	})
}
