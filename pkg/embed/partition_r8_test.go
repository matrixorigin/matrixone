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

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR8Wire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)
		for _, scenario := range []string{"drop_regular", "transactional_drop", "dml_copy_rename", "repartition", "truncate", "standalone"} {
			t.Run(scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				a, err := db.Conn(ctx)
				require.NoError(t, err)
				defer a.Close()
				b, err := db.Conn(ctx)
				require.NoError(t, err)
				defer b.Close()
				writer, reader := renameIndexSession{ctx, a}, renameIndexSession{ctx, b}
				database := "partition_r8_" + scenario
				writer.exec(t, "create database "+database)
				defer func() {
					clean, stop := context.WithTimeout(context.Background(), 30*time.Second)
					defer stop()
					_, err := db.ExecContext(clean, "drop database "+database)
					require.NoError(t, err)
				}()
				writer.exec(t, "use "+database)
				reader.exec(t, "use "+database)
				writer.exec(t, "set session mo_mysql_ddl_compat=0")
				writer.exec(t, "create table t(id int primary key,a int not null,b int not null,key `k-0`(a)) partition by range(id) (partition p0 values less than (10),partition p1 values less than (20))")
				writer.exec(t, "alter table t add unique index uk(b,id)")
				writer.exec(t, "alter table t drop partition p1")
				writer.exec(t, "alter table t add partition (partition p2 values less than (15))")

				rows := func(q string, want ...int) {
					t.Helper()
					got := queryIntList(t, ctx, b, q)
					t.Logf("%s => %v", q, got)
					require.Equal(t, want, got, q)
				}
				partitionName := func(part string) string {
					t.Helper()
					return reader.value(t, "select partition_table_name from mo_catalog.mo_partition_tables where primary_table_id="+renameTableID("t")+" and partition_name="+sqlquote.String(part))
				}
				hidden := func(table, key string) string {
					t.Helper()
					return sqlquote.Ident(reader.value(t, "select distinct index_table_name from mo_catalog.mo_indexes where name="+sqlquote.String(key)+" and table_id="+renameTableID(table)))
				}
				keys := func(table, key string, ids, vals []int) {
					t.Helper()
					name := hidden(table, key)
					t.Logf("index %s.%s => %s", table, key, name)
					from := " from " + name + " order by __mo_index_pri_col"
					rows("select __mo_index_pri_col"+from, ids...)
					rows("select serial_extract(__mo_index_idx_col,0 as int)"+from, vals...)
					rows("select serial_extract(__mo_index_idx_col,1 as int)"+from, ids...)
				}
				checkOrder := func(want []string, parts ...string) {
					t.Helper()
					parent := reader.indexes(t, "t")
					require.Len(t, parent, len(want))
					for i, name := range want {
						require.Equal(t, name, parent[i].IndexName)
					}
					for _, part := range parts {
						child := reader.indexes(t, partitionName(part))
						require.Len(t, child, len(parent))
						for i := range parent {
							require.Equal(t, parent[i].IndexName, child[i].IndexName, part)
							require.Equal(t, parent[i].Unique, child[i].Unique, part)
							require.Equal(t, parent[i].Parts, child[i].Parts, part)
						}
					}
				}
				if scenario == "drop_regular" {
					writer.exec(t, "insert into t values(11,101,202)")
					writer.exec(t, "drop index `k-0` on t")
					rows("select b from t partition(p2) where id=11", 202)
					// Decode the physical uk first. A combined index read can
					// mask a write that made the same positional mistake.
					keys(partitionName("p2"), "uk", []int{11}, []int{202})
					keys("t", "uk", []int{11}, []int{202})
					rows("select id from t force index(uk) where b=202 and id=11", 11)
					_, err = a.ExecContext(ctx, "insert into t values(11,999,202)")
					requireMySQLCode(t, err, 1062, "duplicate (b,id) and primary key")
					writer.exec(t, "insert into t values(12,102,202)")
					rows("select id from t force index(uk) where b=202 order by id", 11, 12)
					keys("t", "uk", []int{11, 12}, []int{202, 202})
					return
				}

				writer.exec(t, "insert into t values(1,31,41),(11,101,202)")
				rows("select id from t partition(p2)", 11)
				if scenario == "transactional_drop" {
					writer.exec(t, "begin")
					writer.exec(t, "drop index uk on t")
					writer.exec(t, "rollback")
					keys(partitionName("p0"), "uk", []int{1}, []int{41})
					writer.exec(t, "begin")
					writer.exec(t, "alter table t comment='x'")
					writer.exec(t, "drop index `k-0` on t")
					writer.exec(t, "commit")
					keys("t", "uk", []int{1, 11}, []int{41, 202})
					return
				}
				checkOrder([]string{"k-0", "uk"}, "p0", "p2")
				keys(partitionName("p0"), "uk", []int{1}, []int{41})
				keys(partitionName("p2"), "uk", []int{11}, []int{202})
				keys(partitionName("p2"), "k-0", []int{11}, []int{101})
				if scenario == "repartition" {
					// 4.2 rejects REORGANIZE. The failed DDL must leave both
					// the existing layout and its backing data intact.
					p2 := partitionName("p2")
					_, err = a.ExecContext(ctx, "alter table t reorganize partition p2 into (partition p3 values less than (15))")
					requireMySQLCode(t, err, 1064, "unsupported REORGANIZE PARTITION")
					require.Equal(t, p2, partitionName("p2"))
					keys(p2, "uk", []int{11}, []int{202})
					writer.exec(t, "alter table t partition by range(id) (partition lo values less than (5),partition hi values less than (25))")
					checkOrder([]string{"k-0", "uk"}, "lo", "hi")
					rows("select id from t partition(hi)", 11)
					keys(partitionName("hi"), "uk", []int{11}, []int{202})
					keys("t", "k-0", []int{1, 11}, []int{31, 101})
					return
				}
				if scenario == "standalone" {
					writer.exec(t, "create index k_standalone on t(a)")
					checkOrder([]string{"k-0", "uk", "k_standalone"}, "p0", "p2")
					keys("t", "k_standalone", []int{1, 11}, []int{31, 101})
					writer.exec(t, "insert into t values(12,102,203)")
					keys("t", "k_standalone", []int{1, 11, 12}, []int{31, 101, 102})
					return
				}
				if scenario == "truncate" {
					writer.exec(t, "alter table t truncate partition p2")
					writer.exec(t, "insert into t values(13,103,203)")
					checkOrder([]string{"k-0", "uk"}, "p0", "p2")
					keys("t", "uk", []int{1, 13}, []int{41, 203})
					return
				}
				writer.exec(t, "update t set a=111,b=222 where id=11")
				keys("t", "uk", []int{1, 11}, []int{41, 222})
				keys(partitionName("p2"), "k-0", []int{11}, []int{111})
				writer.exec(t, "replace into t values(11,113,224),(12,114,225)")
				keys("t", "uk", []int{1, 11, 12}, []int{41, 224, 225})
				writer.exec(t, "delete from t where id=12")
				keys("t", "uk", []int{1, 11}, []int{41, 224})
				keys(partitionName("p2"), "k-0", []int{11}, []int{113})
				writer.exec(t, "alter table t rename index uk to MiXeD, add column c int, algorithm=copy")
				checkOrder([]string{"k-0", "MiXeD"}, "p0", "p2")
				keys(partitionName("p2"), "MiXeD", []int{11}, []int{224})
				writer.exec(t, "alter table t drop index `k-0`")
				rows("select id from t force index(mixed) where b=224 and id=11", 11)
				keys("t", "MiXeD", []int{1, 11}, []int{41, 224})
			})
		}
	})
}
