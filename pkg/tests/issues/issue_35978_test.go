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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestIssue35978StaleFullTextPlan(t *testing.T) {
	withIssue289Faults(t)
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		reader, ddl := issue289OpenCNs(t, cluster)
		defer reader.Close()
		defer ddl.Close()
		ddl.SetMaxOpenConns(1)
		database := testutils.GetDatabaseName(t)
		quotedName := strings.ToLower(database) + " west"
		quoted := "`" + quotedName + "`"
		execSQLRequire(t, ctx, ddl, "create database "+database)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			execSQLMaybe(t, cleanup, ddl, "drop database if exists "+database)
		}()
		// The MySQL frontend rejects spaces in CREATE/DROP DATABASE. Seed the
		// catalog through the internal executor and use real client sessions
		// for all table operations, including the concurrent index creation.
		cn, err := cluster.GetCNService(1)
		require.NoError(t, err)
		testutils.ExecSQL(t, "mo_catalog", cn, "create database "+quoted)
		defer func() {
			// The internal DROP DATABASE planner does not implement IsPublishing.
			cleanup, stop := context.WithTimeout(defines.AttachAccountId(context.Background(), 0), 30*time.Second)
			defer stop()
			syncAuthenticatedClusterCommit(t, cleanup, cluster)
			var remaining int
			require.NoError(t, reader.QueryRowContext(cleanup,
				"select count(*) from mo_catalog.mo_tables where reldatabase = ?", quotedName).Scan(&remaining))
			require.Zero(t, remaining, "table drops must be visible before database cleanup")
			svc := cn.RawService().(cnservice.Service)
			require.NoError(t, svc.GetSQLExecutor().ExecTxn(cleanup, func(tx executor.TxnExecutor) error {
				return svc.GetEngine().Delete(cleanup, quotedName, tx.Txn())
			}, executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied()))
			syncAuthenticatedClusterCommit(t, cleanup, cluster)
			require.NoError(t, reader.QueryRowContext(cleanup,
				"select count(*) from mo_catalog.mo_database where datname = ?", quotedName).Scan(&remaining))
			require.Zero(t, remaining, "quoted database must be removed")
		}()
		execSQLRequire(t, ctx, ddl, "set experimental_fulltext2_index=1")
		for _, tc := range []struct{ name, db, clause string }{
			{"quoted", quoted, " where match(body) against('needle')"},
			{"filter", database, " where match(body) against('needle')"},
			{"ordering", database, " order by match(body) against('needle') desc, id"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := tc.db + ".docs_" + tc.name
				execSQLRequire(t, ctx, ddl, "create table "+table+" (id bigint primary key, body text)")
				execSQLRequire(t, ctx, ddl, "insert into "+table+" values (1,'haystack'), (2,'needle')")
				defer execSQLRequire(t, ctx, ddl, "drop table "+table)
				issue289WaitForTable(t, ctx, reader, table, 2)
				query := "select id from " + table + tc.clause
				var id int
				err := reader.QueryRowContext(ctx, query).Scan(&id)
				issue289RequireMySQLError(t, err, moerr.ErrNotSupported)
				require.ErrorContains(t, err, "MATCH() AGAINST() function cannot be replaced by FULLTEXT INDEX")

				// Let this same statement compile without an index. Only resume it
				// after the other CN has committed the new table definition.
				wait, release := issue289InstallPlanBarrier(t, ctx, "unresolved-fulltext-plan-compiled", 1)
				probe, stop := context.WithCancel(ctx)
				defer stop()
				defer release()
				done := make(chan error, 1)
				go func() { done <- reader.QueryRowContext(probe, query).Scan(&id) }()
				wait()
				execSQLRequire(t, ctx, ddl, "create fulltext2 index ft on "+table+"(body)")
				release()
				select {
				case err := <-done:
					require.NoError(t, err)
					require.Equal(t, 2, id)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			})
		}
	})
}
