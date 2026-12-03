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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestPublicationWaitsForSchemaEvolutionAdmission(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		connect := func(cn embed.ServiceOperator) *sql.DB {
			db, err := sql.Open("mysql", fmt.Sprintf("sys#root#moadmin:111@tcp(127.0.0.1:%d)/",
				cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			return db
		}
		writer, publisher := connect(cn0), connect(cn1)
		execSQLRequire(t, ctx, writer, "create account evo_admit_sub admin_name 'admin' identified by '111'")
		execSQLRequire(t, ctx, writer, "create database evo_admit_db")
		execSQLRequire(t, ctx, writer, "create table evo_admit_db.src (id int primary key)")
		t.Cleanup(func() {
			clean, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			execSQLMaybe(t, clean, writer, "drop publication if exists evo_admit_pub")
			execSQLMaybe(t, clean, writer, "drop database if exists evo_admit_db")
			execSQLMaybe(t, clean, writer, "drop account if exists evo_admit_sub")
		})

		for _, step := range []struct {
			name, statement, tables string
		}{
			{"create", "create publication evo_admit_pub database evo_admit_db account evo_admit_sub", "*"},
			{"alter", "alter publication evo_admit_pub table src", "src"},
		} {
			t.Run(step.name, func(t *testing.T) {
				holder, err := writer.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer holder.Rollback()
				var relID uint64
				require.NoError(t, holder.QueryRowContext(ctx, catalog.SchemaEvolutionAdmissionSQL+" for update").Scan(&relID))

				queryCtx, stop := context.WithTimeout(ctx, 30*time.Second)
				defer stop()
				done := make(chan error, 1)
				go func() {
					_, err := publisher.ExecContext(queryCtx, step.statement)
					done <- err
				}()
				require.Eventually(t, func() bool {
					return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
				}, 15*time.Second, 10*time.Millisecond)
				require.NoError(t, holder.Commit())
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-queryCtx.Done():
					t.Fatal("publication did not finish after the exclusive admission lock released")
				}

				var tables string
				require.NoError(t, publisher.QueryRowContext(ctx,
					"select table_list from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'evo_admit_pub'").Scan(&tables))
				require.Equal(t, step.tables, tables)
			})
		}
	})
}
