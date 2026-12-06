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

package upgrade

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_7"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/require"
)

// A catalog created before the SQL/PGQ information schema views has none of
// them. The tenant upgrade creates all ten for the system account and for a
// tenant, a second run changes nothing, and the views then describe a graph.
func TestV407UpgradePropertyGraphViews(t *testing.T) {
	embed.RunSingleCNBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		sysDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer sysDB.Close()
		const account = "pgq_views_upgrade"
		_, err = sysDB.ExecContext(ctx, "create account "+account+" admin_name 'root' identified by '111'")
		require.NoError(t, err)
		defer func() {
			cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
			defer done()
			_, err := sysDB.ExecContext(cleanup, "drop account "+account)
			require.NoError(t, err)
		}()
		var tenant uint32
		require.NoError(t, sysDB.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='"+account+"'").Scan(&tenant))
		internal := testutils.GetSQLExecutor(cn)
		upgrade := func(ctx context.Context, id uint32) error {
			return internal.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
				return v4_0_7.Handler.HandleTenantUpgrade(ctx, int32(id), tx)
			}, executor.Options{}.WithAccountID(catalog.System_Account).WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied())
		}
		for _, tc := range []struct {
			name, user string
			id         uint32
		}{
			{"system", "dump", 0}, {"tenant", account + "#root#accountadmin", tenant},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", tc.user, port))
				require.NoError(t, err)
				defer db.Close()
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				defer conn.Close()
				exec := func(s string) { t.Helper(); _, err := conn.ExecContext(ctx, s); require.NoError(t, err, s) }
				const views = "select count(*) from mo_catalog.mo_tables where reldatabase = 'information_schema' and relkind = 'v'" +
					" and account_id = current_account_id() and (lower(relname) like 'pg\\_%' or lower(relname) = 'property_graphs')"
				count := func() (n int) {
					t.Helper()
					require.NoError(t, conn.QueryRowContext(ctx, views).Scan(&n))
					return n
				}
				exec("create database pgq_upgrade_db")
				defer func() {
					cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
					defer done()
					// Leave the shared cluster with the views in place.
					require.NoError(t, upgrade(cleanup, tc.id))
					_, err := conn.ExecContext(cleanup, "drop database pgq_upgrade_db")
					require.NoError(t, err)
				}()
				exec("create table pgq_upgrade_db.employee (id bigint primary key, name varchar(32), manager_id bigint)")
				exec("create property graph pgq_upgrade_db.org_graph vertex tables (employee as people key (id) label person properties (name))" +
					" edge tables (employee as reports key (id) source key (id) references people (id)" +
					" destination key (manager_id) references people (id) label reports_to no properties)")
				require.Equal(t, len(sysview.PropertyGraphViews), count())

				// Restore the catalog of a release without the views.
				require.NoError(t, internal.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
					for _, view := range sysview.PropertyGraphViews {
						r, err := tx.Exec("drop view information_schema.`"+view.Name+"`", versions.UpgradeStatementOption(tc.id))
						if err != nil {
							return err
						}
						r.Close()
					}
					return nil
				}, executor.Options{}.WithAccountID(tc.id).WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied()))
				require.Zero(t, count())
				_, err = conn.ExecContext(ctx, "select * from information_schema.property_graphs")
				require.Error(t, err)
				// The graph itself needs no catalog change.
				var name, status string
				require.NoError(t, conn.QueryRowContext(ctx, "show property graphs from pgq_upgrade_db").Scan(&name, &status))
				require.Equal(t, "org_graph|VALID", name+"|"+status)

				for i := 0; i < 2; i++ {
					require.NoError(t, upgrade(ctx, tc.id))
					require.Equal(t, len(sysview.PropertyGraphViews), count(), "run %d", i)
					for view, want := range map[string]int{
						"property_graphs": 1, "pg_element_tables": 2, "pg_element_table_key_columns": 2,
						"pg_edge_table_components": 2, "pg_element_table_labels": 2, "pg_labels": 2,
						"pg_element_table_properties": 1, "pg_label_properties": 1, "pg_property_data_types": 1,
						"pg_property_graph_privileges": 0,
					} {
						var rows int
						query := "select count(*) from information_schema." + view + " where property_graph_schema = 'pgq_upgrade_db'"
						require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&rows), query)
						require.Equal(t, want, rows, "%s, run %d", view, i)
					}
					var dataType string
					require.NoError(t, conn.QueryRowContext(ctx,
						"select data_type from information_schema.pg_property_data_types where property_graph_schema = 'pgq_upgrade_db' and property_name = 'name'").Scan(&dataType))
					require.Equal(t, "varchar", dataType)
					require.NoError(t, conn.QueryRowContext(ctx,
						"select status from information_schema.property_graphs where property_graph_schema = 'pgq_upgrade_db'").Scan(&status))
					require.Equal(t, "VALID", status)
				}
			})
		}
	})
}
