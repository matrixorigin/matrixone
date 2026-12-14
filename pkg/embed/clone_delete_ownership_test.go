// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloneRewriteKeepsPersistedDeletesAcrossCNs(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()

		var services [2]ServiceOperator
		var dbs [2]*sql.DB
		var conns [2]*sql.Conn
		for i := range services {
			cn, err := cluster.GetCNService(i)
			require.NoError(t, err)
			services[i] = cn
			dbs[i], err = sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			defer dbs[i].Close()
			conns[i], err = dbs[i].Conn(ctx)
			require.NoError(t, err)
			defer conns[i].Close()
		}
		require.NotEqual(t, services[0].ServiceID(), services[1].ServiceID())
		require.NotEqual(t, services[0].GetServiceConfig().CN.Frontend.Port, services[1].GetServiceConfig().CN.Frontend.Port)
		writer := conns[0]
		exec := func(statement string) {
			t.Helper()
			_, err := writer.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		checkRows := func(t *testing.T, conn *sql.Conn, table string, want [][2]int) {
			t.Helper()
			query := "select id, a from " + table + " order by id"
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			var got [][2]int
			for rows.Next() {
				var row [2]int
				require.NoError(t, rows.Scan(&row[0], &row[1]), query)
				got = append(got, row)
			}
			require.NoError(t, rows.Err(), query)
			require.Equal(t, want, got, query)
		}

		const dbName = "clone_persisted_delete_cross_cn"
		const source = dbName + ".src"
		const clone = dbName + ".copy_t"
		// Finish cleanup before the fixture releases its lock. Use a new
		// session for DROP so cleanup also works if the writer disconnected.
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := writer.ExecContext(cleanupCtx, "rollback")
			assert.NoError(t, err, "roll back the clone test session")
			_, err = dbs[0].ExecContext(cleanupCtx, "drop database if exists "+dbName)
			assert.NoError(t, err, "drop the clone test database")
		}()

		exec("create database " + dbName)
		exec("set session transaction_isolation='READ-COMMITTED'")
		exec("create table " + source + " (id int primary key, a int)")
		exec("insert into " + source + " values (1,11), (2,22), (3,33), (4,44)")
		flush := "select mo_ctl('dn','flush','" + source + "')"
		exec(flush)
		exec("delete from " + source + " where id=2")
		exec(flush)

		wantSource := [][2]int{{1, 11}, {3, 33}, {4, 44}}
		wantClone := [][2]int{{1, 11}, {4, 44}}
		checkRows(t, writer, source, wantSource)

		writerClient := services[0].RawService().(cnservice.Service).GetTxnClient()
		before := writerClient.GetLatestCommitTS()
		exec("begin")
		exec("create table " + clone + " clone " + source)
		checkRows(t, writer, clone, wantSource)
		exec("delete from " + clone + " where id=3")
		checkRows(t, writer, source, wantSource)
		checkRows(t, writer, clone, wantClone)
		exec("commit")
		cloneCommit := writerClient.GetLatestCommitTS()
		require.True(t, before.Less(cloneCommit), "clone commit must advance the writer's commit timestamp")

		// COPY ALTER also clones unchanged hidden indexes. Flushing just
		// the base table would exercise materialization, not object reuse.
		const indexed = dbName + ".indexed_src"
		exec("create table " + indexed + " (id int primary key, status int, a int, index idx_status(status,a), unique key uk_code(a,status))")
		exec("insert into " + indexed + " values (1,7,101),(2,7,102),(3,7,103),(4,7,104)")
		tables := []string{indexed}
		func() {
			rows, err := writer.QueryContext(ctx, `select distinct index_table_name from mo_catalog.mo_indexes
				where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='indexed_src')
				and name in ('idx_status','uk_code')`, dbName)
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				var name string
				require.NoError(t, rows.Scan(&name))
				tables = append(tables, dbName+"."+name)
			}
			require.NoError(t, rows.Err())
			require.Len(t, tables, 3)
		}()
		flushAll := func() {
			for _, name := range tables {
				exec("select mo_ctl('dn','flush','" + name + "')")
			}
		}
		flushAll()
		exec("delete from " + indexed + " where id=2")
		flushAll()
		before = writerClient.GetLatestCommitTS()
		exec("begin")
		exec("alter table " + indexed + " add column work_id int default 12, algorithm=copy")
		exec("delete from " + indexed + " where id=3")
		exec("commit")

		// Fence the SQL reads on each CN's applied logtail before opening
		// new snapshots. A reader may still be behind when COMMIT returns.
		committed := writerClient.GetLatestCommitTS()
		require.True(t, before.Less(committed), "COPY ALTER commit must advance the writer's commit timestamp")
		for i, conn := range conns {
			t.Run(fmt.Sprintf("CN%d", i), func(t *testing.T) {
				svc := services[i].RawService().(cnservice.Service)
				applied, err := svc.GetTxnClient().WaitLogTailAppliedAt(ctx, committed)
				require.NoError(t, err)
				require.True(t, committed.Less(applied), "read snapshot must include both commits")
				checkRows(t, conn, source, wantSource)
				checkRows(t, conn, clone, wantClone)
				checkRows(t, conn, indexed+" ignore index(idx_status,uk_code)", [][2]int{{1, 101}, {4, 104}})
				for _, hint := range []string{"force index(idx_status)", "force index(uk_code)"} {
					for _, code := range []int{101, 102, 103, 104} {
						var want []int
						if code == 101 || code == 104 {
							want = []int{code - 100}
						}
						func() {
							query := "select id from " + indexed + " " + hint + " where status=7 and a=? order by id"
							rows, err := conn.QueryContext(ctx, query, code)
							require.NoError(t, err)
							defer rows.Close()
							var got []int
							for rows.Next() {
								var id int
								require.NoError(t, rows.Scan(&id))
								got = append(got, id)
							}
							require.NoError(t, rows.Err())
							require.Equal(t, want, got, "%s code=%d", hint, code)
						}()
					}
				}
			})
		}
	})
}
