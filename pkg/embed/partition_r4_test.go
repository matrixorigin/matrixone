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
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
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
