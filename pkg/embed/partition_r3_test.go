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
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR3Wire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)
		for _, scenario := range []string{"create", "create_add", "insert_select", "indexes", "resize", "legacy", "approx", "join", "window", "ddl"} {
			t.Run(scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
				defer cancel()
				a, err := db.Conn(ctx)
				require.NoError(t, err)
				defer a.Close()
				b, err := db.Conn(ctx)
				require.NoError(t, err)
				defer b.Close()
				name := "partition_r3_" + scenario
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
				const schema = "create table t(id int primary key) partition by "
				const p0 = "range(id) (partition p0 values less than (10)"
				const p1 = "partition p1 values less than (20)"
				const base = schema + p0 + ", " + p1 + ")"
				const read = "select id from t partition(p1)"
				const drop = "alter table t drop partition p1"
				switch scenario {
				case "create", "create_add", "insert_select", "indexes":
					exec(a, "create table dst(id int primary key)", "begin")
					switch scenario {
					case "indexes":
						exec(a, "create table t(id int primary key,v int,key k(v),unique key uk(v,id)) partition by "+p0+", "+p1+")", "insert into t values(11,21)")
						rows(a, "select id from t force index(k) where v=21", 11)
						rows(a, "select id from t force index(uk) where v=21 and id=11", 11)
					case "create_add":
						exec(a, schema+p0+")", "alter table t add partition ("+p1+")", "insert into t values(11)")
					default:
						exec(a, base, "insert into t values(11)")
					}
					if scenario != "insert_select" {
						rows(a, read, 11)
					}
					rows(a, "select id from t partition(p0)")
					res, err := a.ExecContext(ctx, "insert into dst "+read)
					require.NoError(t, err)
					n, err := res.RowsAffected()
					require.NoError(t, err)
					require.EqualValues(t, 1, n)
					rows(a, "select id from dst", 11)
					if scenario == "create" || scenario == "insert_select" {
						exec(a, "rollback")
						rows(b, "select id from dst")
						rows(b, "select count(*) from information_schema.tables where table_schema=database() and table_name='t'", 0)
					} else {
						exec(a, "commit")
						rows(b, read, 11)
						rows(b, "select id from dst", 11)
					}
					return
				case "legacy":
					// Reproduce the pre-upgrade omitted-count catalog using only
					// this fixture's empty parent and verified physical child.
					exec(a, schema+"hash(id)")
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
					_, err := b.ExecContext(ctx, "insert into t values (11)")
					assert.ErrorContains(t, err, "no partition for value")
					exec(b, "drop table t")
					rows(a, fmt.Sprintf(count, parent))
					rows(a, fmt.Sprintf("select count(*) from mo_catalog.mo_partition_tables where primary_table_id=%d", parent), 0)
					rows(a, fmt.Sprintf("select count(*) from mo_catalog.mo_tables where account_id=0 and rel_id in (%d,%d)", parent, child), 0)
					return
				case "resize":
					exec(a, schema+"hash(id) partitions 2", "insert into t values (11)", "begin", "alter table t add partition partitions 1")
					const all = "select id from t partition(p0,p1,p2)"
					rows(a, all, 11)
					exec(a, "rollback")
					rows(b, "select id from t partition(p0,p1)", 11)
					return
				}
				exec(a, base, "insert into t values(1),(11),(12)")
				switch scenario {
				case "approx":
					rows(a, "select approx_count(*) from t partition(p0)", 1)
					rows(a, "select approx_count(*) from t partition(p1)", 2)
				case "join", "window":
					exec(a, "create table u(id int primary key)", "insert into u values(1)")
					q := "select u.id from u left join t partition(p1) on u.id=t.id"
					if scenario == "window" {
						q = "select 1 from u window unused_w as (order by (select id from t partition(p1) limit 1))"
					}
					exec(a, "prepare src from '"+q+"'")
					rows(a, "execute src", 1)
					rows(a, q, 1)
					exec(b, drop)
					for _, query := range []string{"execute src", q} {
						_, err := a.ExecContext(ctx, query)
						var me *mysql.MySQLError
						if assert.ErrorAs(t, err, &me, query) {
							assert.EqualValues(t, 1735, me.Number, query)
						}
					}
				case "ddl":
					exec(a, "prepare pr from '"+drop+"'")
					exec(b, "alter table t truncate partition p0", "alter table t add partition (partition p2 values less than (30))", "insert into t values(25)")
					exec(a, "execute pr")
					rows(b, "select id from t", 25)
					rows(a, "select id from t partition(p2)", 25)
				}
			})
		}
	})
}
