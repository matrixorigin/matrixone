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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_7"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_9"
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
	testUpgradePropertyGraphViews(t, v4_0_7.Handler.HandleTenantUpgrade, false)
}

func TestV409UpgradePropertyGraphViewsAndQueryPublicationMetadata(t *testing.T) {
	testUpgradePropertyGraphViews(t, v4_0_9.Handler.HandleTenantUpgrade, true)
}

func testUpgradePropertyGraphViews(t *testing.T, handleTenant func(context.Context, int32, executor.TxnExecutor) error, repairQueryViews bool) {
	t.Helper()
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
		if repairQueryViews {
			_, err = sysDB.ExecContext(ctx, "create database pgq_upgrade_publisher")
			require.NoError(t, err)
			defer func() {
				cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
				defer done()
				_, err := sysDB.ExecContext(cleanup, "drop database pgq_upgrade_publisher")
				require.NoError(t, err)
			}()
			_, err = sysDB.ExecContext(ctx, "create table pgq_upgrade_publisher.t (id int primary key)")
			require.NoError(t, err)
			_, err = sysDB.ExecContext(ctx, "create publication pgq_upgrade_export database pgq_upgrade_publisher query (select id as export_id from t) account "+account)
			require.NoError(t, err)
			defer func() {
				cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
				defer done()
				_, err := sysDB.ExecContext(cleanup, "drop publication pgq_upgrade_export")
				require.NoError(t, err)
			}()
		}
		internal := testutils.GetSQLExecutor(cn)
		systemOpts := executor.Options{}.WithAccountID(catalog.System_Account).WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied()
		upgrade := func(ctx context.Context, id uint32, fault viewUpgradeFault) error {
			return internal.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
				if fault.err != nil {
					tx = failedPropertyGraphUpgradeTxn{TxnExecutor: tx, fault: fault}
				}
				if err := handleTenant(ctx, int32(id), tx); err != nil || !repairQueryViews {
					return err
				}
				current, err := versions.GetTenantCreateVersionForUpdate(int32(id), tx)
				if err != nil || current == "4.0.9" {
					return err
				}
				return versions.UpgradeTenantVersion(int32(id), "4.0.9", tx)
			}, systemOpts)
		}
		for _, tc := range []struct {
			name, user, createVersion string
			id                        uint32
		}{
			{"system", "dump", "4.0.7", 0}, {"tenant", account + "#root#accountadmin", "4.0.8", tenant},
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
				queryMetadata := func() (tables, columns int) {
					t.Helper()
					require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.tables where table_schema = 'pgq_upgrade_sub' and table_name = 'pgq_upgrade_export' and table_type = 'VIEW'").Scan(&tables))
					require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.columns where table_schema = 'pgq_upgrade_sub' and table_name = 'pgq_upgrade_export' and column_name = 'export_id' and privileges = 'select'").Scan(&columns))
					return
				}
				assertVersion := func(want string) {
					t.Helper()
					require.NoError(t, internal.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
						version, err := versions.GetTenantVersion(int32(tc.id), tx)
						require.NoError(t, err)
						require.Equal(t, want, version)
						return nil
					}, systemOpts))
				}
				checkQueryMetadata := repairQueryViews && tc.id != catalog.System_Account
				if checkQueryMetadata {
					exec("create database pgq_upgrade_sub from sys publication pgq_upgrade_export")
					defer func() {
						cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
						defer done()
						_, err := conn.ExecContext(cleanup, "drop database pgq_upgrade_sub")
						require.NoError(t, err)
					}()
				}
				exec("create database pgq_upgrade_db")
				defer func() {
					cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
					defer done()
					// Leave the shared cluster with the views in place.
					require.NoError(t, upgrade(cleanup, tc.id, viewUpgradeFault{}))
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
					if !repairQueryViews {
						return nil
					}
					for _, legacyDDL := range []string{sysview.InformationSchemaColumnsPreQueryPublicationDDL, sysview.InformationSchemaTablesPreQueryPublicationDDL} {
						ddl := strings.Replace(legacyDDL, "CREATE VIEW ", "CREATE OR REPLACE VIEW ", 1)
						r, err := tx.Exec(ddl, versions.UpgradeStatementOption(tc.id))
						if err != nil {
							return err
						}
						r.Close()
					}
					return versions.UpgradeTenantVersion(int32(tc.id), tc.createVersion, tx)
				}, systemOpts))
				require.Zero(t, count())
				_, err = conn.ExecContext(ctx, "select * from information_schema.property_graphs")
				require.Error(t, err)
				// The graph itself needs no catalog change.
				var name, status string
				require.NoError(t, conn.QueryRowContext(ctx, "show property graphs from pgq_upgrade_db").Scan(&name, &status))
				require.Equal(t, "org_graph|VALID", name+"|"+status)

				if repairQueryViews {
					assertVersion(tc.createVersion)
					failure := errors.New("injected property graph view upgrade failure")
					failLastView := viewUpgradeFault{
						ddlPrefix: "CREATE OR REPLACE VIEW information_schema.`PG_PROPERTY_GRAPH_PRIVILEGES` ",
						err:       failure,
					}
					require.ErrorIs(t, upgrade(ctx, tc.id, failLastView), failure)
					require.Zero(t, count())
					assertVersion(tc.createVersion)
					if checkQueryMetadata {
						tables, columns := queryMetadata()
						require.Zero(t, tables)
						require.Zero(t, columns)
					}
				}
				for i := 0; i < 2; i++ {
					var fault viewUpgradeFault
					if repairQueryViews && i == 1 {
						fault = viewUpgradeFault{ddlPrefix: "CREATE OR REPLACE VIEW ", err: errors.New("idempotent upgrade executed view DDL")}
					}
					require.NoError(t, upgrade(ctx, tc.id, fault))
					if repairQueryViews {
						assertVersion("4.0.9")
					}
					if checkQueryMetadata {
						tables, columns := queryMetadata()
						require.Equal(t, 1, tables)
						require.Equal(t, 1, columns)
					}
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

type viewUpgradeFault struct {
	ddlPrefix string
	err       error
}

// Fail after the actual replacement so the transaction must roll back the
// current view and all preceding view writes.
type failedPropertyGraphUpgradeTxn struct {
	executor.TxnExecutor
	fault viewUpgradeFault
}

func (tx failedPropertyGraphUpgradeTxn) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	result, err := tx.TxnExecutor.Exec(sql, opts)
	if err == nil && strings.HasPrefix(sql, tx.fault.ddlPrefix) {
		result.Close()
		return executor.Result{}, tx.fault.err
	}
	return result, err
}
