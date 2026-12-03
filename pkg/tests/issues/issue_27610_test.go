// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIssue27610PreExecutionRollback(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		schema := fmt.Sprintf("issue27610_%d", time.Now().UnixNano())
		_, err = conn.ExecContext(ctx, "create database "+schema)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			// An early assertion may leave an explicit transaction open.
			_, err := conn.ExecContext(cleanupCtx, "rollback")
			assert.NoError(t, err)
			_, err = conn.ExecContext(cleanupCtx, "drop database "+schema)
			assert.NoError(t, err)
		}()
		for _, mode := range []int{0, 1} {
			for _, kind := range []string{"syntax", "prepare", "close"} {
				t.Run(fmt.Sprintf("%s_mode%d", kind, mode), func(t *testing.T) {
					table := fmt.Sprintf("%s.%s_%d", schema, kind, mode)
					exec := func(query string) {
						t.Helper()
						_, err := conn.ExecContext(ctx, query)
						require.NoError(t, err)
					}
					exec("create table " + table + " (id int primary key)")
					exec(fmt.Sprintf("set mo_rollback_txn_on_error=%d", mode))
					var stmt *sql.Stmt
					if kind == "close" {
						stmt, err = conn.PrepareContext(ctx, "select 1")
						require.NoError(t, err)
						defer stmt.Close()
					}
					exec("begin")
					exec("insert into " + table + " values (1)")
					exec("insert into " + table + " values (2)")
					switch kind {
					case "syntax":
						_, err = conn.ExecContext(ctx, "selec 1")
					case "prepare":
						rejected, prepareErr := conn.PrepareContext(ctx, "/*+ {invalid} */ select 1")
						if rejected != nil {
							defer rejected.Close()
						}
						err = prepareErr
					case "close":
						require.NoError(t, stmt.Close())
					}
					if kind != "close" {
						var serverError *mysql.MySQLError
						require.ErrorAs(t, err, &serverError)
					}
					// The next write is visible before COMMIT only if the
					// request ended the explicit transaction.
					exec("insert into " + table + " values (3)")
					var visible int
					require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+table+" where id=3").Scan(&visible))
					exec("commit")
					rows, err := db.QueryContext(ctx, "select id from "+table+" order by id")
					require.NoError(t, err)
					defer rows.Close()
					var ids []int
					for rows.Next() {
						var id int
						require.NoError(t, rows.Scan(&id))
						ids = append(ids, id)
					}
					require.NoError(t, rows.Err())
					t.Logf("observer marker=%d committed ids=%v", visible, ids)
					if mode == 1 && kind != "close" {
						require.Equal(t, 1, visible)
						require.Equal(t, []int{3}, ids)
					} else {
						require.Zero(t, visible)
						require.Equal(t, []int{1, 2, 3}, ids)
					}
				})
			}
		}
		t.Run("retired_temporary_table", func(t *testing.T) {
			temp := schema + ".retired"
			exec := func(query string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, query)
				require.NoError(t, err)
			}
			exec("set mo_rollback_txn_on_error=1")
			exec("create table " + schema + ".guard (id int)")
			exec("create temporary table " + temp + " (id int)")
			var physical string
			require.NoError(t, conn.QueryRowContext(ctx,
				"select relname from mo_catalog.mo_tables where reldatabase=? and relkind='temporary_table'", schema).Scan(&physical))
			service := cn.RawService().(cnservice.Service)
			lookupCtx := defines.AttachAccountId(ctx, 0)
			physicalExists := func() bool {
				t.Helper()
				var exists bool
				err := service.GetSQLExecutor().ExecTxn(lookupCtx, func(txn executor.TxnExecutor) error {
					database, err := service.GetEngine().Database(lookupCtx, schema, txn.Txn())
					if err != nil {
						return err
					}
					exists, err = database.RelationExists(lookupCtx, physical, nil)
					return err
				}, executor.Options{}.WithAccountID(0))
				require.NoError(t, err)
				return exists
			}
			require.True(t, physicalExists())
			exec("begin")
			exec("insert into " + schema + ".guard values (4)")
			exec("drop temporary table " + temp)
			require.True(t, physicalExists())
			_, err := conn.ExecContext(ctx, "selec 1")
			require.Error(t, err)
			require.False(t, physicalExists())
			exec("create temporary table " + temp + " (id int)")
			exec("drop temporary table " + temp)
		})

	})
}
