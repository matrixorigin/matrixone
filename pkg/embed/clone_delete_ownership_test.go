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
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloneRewriteKeepsPersistedDeletesAcrossCNs(t *testing.T) {
	testCloneRewriteKeepsInheritedDeletesAcrossCNs(t, cloneDeleteTestOptions{flushDelete: true})
}

func TestCloneRewriteKeepsUnflushedDeletesAcrossCNs(t *testing.T) {
	testCloneRewriteKeepsInheritedDeletesAcrossCNs(t, cloneDeleteTestOptions{})
}

func TestCloneRewriteKeepsUnflushedDeletesInUnchangedObjects(t *testing.T) {
	testCloneRewriteKeepsInheritedDeletesAcrossCNs(t, cloneDeleteTestOptions{secondObject: true})
}

func TestCloneRewriteKeepsUnflushedIndexedDeletesAcrossCNs(t *testing.T) {
	testCloneRewriteKeepsInheritedDeletesAcrossCNs(t, cloneDeleteTestOptions{indexed: true})
}

func TestCloneRewriteRollsBackUnflushedIndexedDeletesAcrossCNs(t *testing.T) {
	testCloneRewriteKeepsInheritedDeletesAcrossCNs(t, cloneDeleteTestOptions{indexed: true, rollback: true})
}

func TestDataBranchRewriteKeepsUnflushedDeletesAcrossCNs(t *testing.T) {
	testCloneRewriteKeepsInheritedDeletesAcrossCNs(t, cloneDeleteTestOptions{databaseBranch: true})
}

type cloneDeleteTestOptions struct {
	flushDelete    bool
	secondObject   bool
	indexed        bool
	rollback       bool
	databaseBranch bool
}

func testCloneRewriteKeepsInheritedDeletesAcrossCNs(t *testing.T, opts cloneDeleteTestOptions) {
	t.Helper()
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
		checkQuery := func(t *testing.T, conn *sql.Conn, query string, want [][2]int) {
			t.Helper()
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
		checkRows := func(t *testing.T, conn *sql.Conn, table string, want [][2]int) {
			t.Helper()
			checkQuery(t, conn, "select id, a from "+table+" order by id", want)
			if !opts.indexed {
				return
			}
			// Probe the values of both deleted rows as well as every surviving row.
			query := "select id, a from " + table + " force index(idx_a) where a between 11 and 88 order by id"
			plan, err := conn.QueryContext(ctx, "explain "+query)
			require.NoError(t, err, query)
			defer plan.Close()
			var usesIndex bool
			for plan.Next() {
				var line string
				require.NoError(t, plan.Scan(&line), query)
				usesIndex = usesIndex || strings.Contains(line, "Index Table Scan") && strings.Contains(line, ".idx_a")
			}
			require.NoError(t, plan.Err(), query)
			require.True(t, usesIndex, "expected idx_a scan: %s", query)
			checkQuery(t, conn, query, want)
		}

		const dbName = "clone_persisted_delete_cross_cn"
		const source = dbName + ".src"
		const branchDB = dbName + "_branch"
		clone := dbName + ".copy_t"
		if opts.databaseBranch {
			clone = branchDB + ".src"
		}
		const sibling = dbName + ".sibling"
		// Finish cleanup before the fixture releases its lock. Use a new
		// session for DROP so cleanup also works if the writer disconnected.
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := writer.ExecContext(cleanupCtx, "rollback")
			assert.NoError(t, err, "roll back the clone test session")
			if opts.databaseBranch {
				_, err = dbs[0].ExecContext(cleanupCtx, "drop database if exists "+branchDB)
				assert.NoError(t, err, "drop the branched database")
			}
			_, err = dbs[0].ExecContext(cleanupCtx, "drop database if exists "+dbName)
			assert.NoError(t, err, "drop the clone test database")
		}()

		exec("create database " + dbName)
		exec("set session transaction_isolation='READ-COMMITTED'")
		columns := "id int primary key, a int"
		if opts.indexed {
			columns += ", key idx_a(a)"
		}
		exec("create table " + source + " (" + columns + ")")
		exec("insert into " + source + " values (1,11), (2,22), (3,33), (4,44)")
		flush := "select mo_ctl('dn','flush','" + source + "')"
		exec(flush)
		if opts.secondObject {
			// Keep an inherited delete in an object that this transaction
			// will not rewrite. It must retain its original RowID at commit.
			exec("insert into " + source + " values (5,55), (6,66), (7,77), (8,88)")
			exec(flush)
			exec("delete from " + source + " where id=6")
		}
		exec("delete from " + source + " where id=2")
		if opts.flushDelete {
			exec(flush)
		}

		wantSource := [][2]int{{1, 11}, {3, 33}, {4, 44}}
		wantClone := [][2]int{{1, 11}, {4, 44}}
		if opts.secondObject {
			wantSource = append(wantSource, [2]int{5, 55}, [2]int{7, 77}, [2]int{8, 88})
			wantClone = append(wantClone, [2]int{5, 55}, [2]int{7, 77}, [2]int{8, 88})
		}
		checkRows(t, writer, source, wantSource)
		exec("create table " + sibling + " clone " + source)

		writerClient := services[0].RawService().(cnservice.Service).GetTxnClient()
		before := writerClient.GetLatestCommitTS()
		exec("begin")
		if opts.databaseBranch {
			exec("data branch create database " + branchDB + " from " + dbName)
		} else {
			exec("create table " + clone + " clone " + source)
		}
		checkRows(t, writer, clone, wantSource)
		exec("delete from " + clone + " where id=3")
		checkRows(t, writer, source, wantSource)
		checkRows(t, writer, sibling, wantSource)
		checkRows(t, writer, clone, wantClone)
		if opts.databaseBranch {
			checkRows(t, writer, branchDB+".sibling", wantSource)
		}
		visibleAt := before
		if opts.rollback {
			exec("rollback")
		} else {
			exec("commit")
			visibleAt = writerClient.GetLatestCommitTS()
			require.True(t, before.Less(visibleAt), "clone commit must advance the writer's commit timestamp")
		}

		// Fence the SQL reads on each CN's applied logtail before opening
		// new snapshots. After ROLLBACK, fence on the sibling's creation;
		// there is no clone commit to wait for.
		for i, conn := range conns {
			t.Run(fmt.Sprintf("CN%d", i), func(t *testing.T) {
				svc := services[i].RawService().(cnservice.Service)
				applied, err := svc.GetTxnClient().WaitLogTailAppliedAt(ctx, visibleAt)
				require.NoError(t, err)
				require.True(t, visibleAt.Less(applied), "read snapshot must include the last checked commit")
				checkRows(t, conn, source, wantSource)
				checkRows(t, conn, sibling, wantSource)
				if opts.rollback {
					var count int
					require.NoError(t, conn.QueryRowContext(ctx,
						"select count(*) from mo_catalog.mo_tables where reldatabase=? and relname='copy_t'", dbName).Scan(&count))
					require.Zero(t, count, "rolled-back clone must not appear in the catalog")
					return
				}
				checkRows(t, conn, clone, wantClone)
				if opts.databaseBranch {
					checkRows(t, conn, branchDB+".sibling", wantSource)
				}
			})
		}
	})
}
