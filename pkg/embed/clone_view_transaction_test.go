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

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Reuse the RC fixture. Ordering dependent views must see exactly the source
// workspace used to copy their tables, including transaction-local schemas.
func TestCloneDatabaseKeepsTransactionLocalViews(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		var services [2]cnservice.Service
		var dbs [2]*sql.DB
		for i := range dbs {
			cn, err := cluster.GetCNService(i)
			require.NoError(t, err)
			services[i] = cn.RawService().(cnservice.Service)
			dbs[i], err = sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			defer dbs[i].Close()
		}
		for _, branch := range []bool{false, true} {
			for _, mode := range []string{"begin", "autocommit_disabled"} {
				for _, rollback := range []bool{false, true} {
					t.Run(fmt.Sprintf("branch=%t/%s/rollback=%t", branch, mode, rollback), func(t *testing.T) {
						testCloneTransactionLocalViews(t, services, dbs, cloneViewTxnCase{branch: branch, mode: mode, rollback: rollback})
					})
				}
			}
			t.Run(fmt.Sprintf("branch=%t/explicit_snapshot", branch), func(t *testing.T) {
				testCloneTransactionLocalViews(t, services, dbs, cloneViewTxnCase{branch: branch, mode: "begin", rollback: true, historical: true})
			})
		}
		t.Run("existing_database/transaction_local_table_and_views", func(t *testing.T) {
			testCloneTransactionLocalViews(t, services, dbs, cloneViewTxnCase{mode: "begin", rollback: true, existingDatabase: true})
		})
	})
}

type cloneViewTxnCase struct {
	branch, rollback, historical, existingDatabase bool
	mode                                           string
}

func testCloneTransactionLocalViews(t *testing.T, services [2]cnservice.Service, dbs [2]*sql.DB, scenario cloneViewTxnCase) {
	t.Helper()
	branch, mode := scenario.branch, scenario.mode
	rollback, historical := scenario.rollback, scenario.historical
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	writer, err := dbs[0].Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	const source, target, snapshot = "clone_view_txn_src", "clone_view_txn_dst", "clone_view_txn_snapshot"
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		for _, statement := range []string{"rollback", "set autocommit=1", "drop snapshot if exists " + snapshot, "drop database if exists " + target, "drop database if exists " + source} {
			_, err := writer.ExecContext(cleanup, statement)
			assert.NoError(t, err, statement)
		}
	}()
	exec := func(statement string) {
		t.Helper()
		_, err := writer.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	checkView := func(client interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}, database string) {
		t.Helper()
		var id, value int
		err := client.QueryRowContext(ctx, "select id,v from "+database+".v_chain").Scan(&id, &value)
		require.NoError(t, err)
		require.Equal(t, 7, id)
		require.Equal(t, 70, value)
	}
	checkAbsent := func(client interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}, databases string) {
		t.Helper()
		rows, err := client.QueryContext(ctx, "select datname from mo_catalog.mo_database where datname in ("+databases+") order by datname")
		require.NoError(t, err)
		defer rows.Close()
		require.False(t, rows.Next(), "uncommitted or rolled-back clone must not be published")
		require.NoError(t, rows.Err())
	}
	createSource := func() {
		if !scenario.existingDatabase {
			exec("create database " + source)
		}
		exec("create table " + source + ".t(id int primary key,v int)")
		exec("insert into " + source + ".t values(7,70)")
		exec("create view " + source + ".v as select id,v from " + source + ".t")
		exec("create view " + source + ".v_chain as select id,v from " + source + ".v")
	}
	exec("set session transaction_isolation='READ-COMMITTED'")
	if scenario.existingDatabase {
		exec("create database " + source)
	}
	if historical {
		createSource()
		exec("create snapshot " + snapshot + " for database " + source)
	}
	if mode == "begin" {
		exec("begin")
	} else {
		exec("set autocommit=0")
	}
	if historical {
		exec("update " + source + ".t set v=99 where id=7")
		exec("create table " + source + ".late(id int)")
		exec("create view " + source + ".late_view as select id from " + source + ".late")
	} else {
		createSource()
		checkView(writer, source)
	}
	statement := "create database " + target + " clone " + source
	if branch {
		statement = "data branch create database " + target + " from " + source
	}
	if historical {
		statement += " {snapshot = '" + snapshot + "'}"
	}
	exec(statement)
	checkView(writer, target)
	if historical {
		rows, err := writer.QueryContext(ctx, "select relname from mo_catalog.mo_tables where reldatabase='"+target+"' order by relname")
		require.NoError(t, err)
		func() {
			defer rows.Close()
			var names []string
			for rows.Next() {
				var name string
				require.NoError(t, rows.Scan(&name))
				names = append(names, name)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"t", "v", "v_chain"}, names)
		}()
	}
	checkAbsent(dbs[1], "'"+target+"'")
	if rollback {
		exec("rollback")
	} else {
		exec("commit")
		_, err = services[1].GetTxnClient().WaitLogTailAppliedAt(ctx, services[0].GetTxnClient().GetLatestCommitTS())
		require.NoError(t, err)
	}
	exec("set autocommit=1")
	for _, client := range dbs {
		if rollback {
			absent := "'" + target + "'"
			if !historical && !scenario.existingDatabase {
				absent += ",'" + source + "'"
			}
			checkAbsent(client, absent)
			if scenario.existingDatabase {
				var database string
				require.NoError(t, client.QueryRowContext(ctx, "select datname from mo_catalog.mo_database where datname='"+source+"'").Scan(&database))
				require.Equal(t, source, database)
				rows, err := client.QueryContext(ctx, "select relname from mo_catalog.mo_tables where reldatabase='"+source+"'")
				require.NoError(t, err)
				func() {
					defer rows.Close()
					require.False(t, rows.Next(), "rollback must remove the transaction-local table and dependent views")
					require.NoError(t, rows.Err())
				}()
			}
		} else {
			checkView(client, source)
			checkView(client, target)
		}
	}
}
