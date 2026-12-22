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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_6"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/require"
)

func TestInformationSchemaColumnsUpgrade(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		t.Run("existing_and_new_tenants", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			cn, err := cluster.GetCNService(0)
			require.NoError(t, err)
			port := cn.GetServiceConfig().CN.Frontend.Port
			sys, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sys.Close()) })
			internal := cn.RawService().(cnservice.Service).GetSQLExecutor()

			exec := func(db *sql.DB, statement string) {
				t.Helper()
				_, err := db.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
			cleanupSQL := func(db *sql.DB, statement string) {
				t.Helper()
				t.Cleanup(func() {
					cleanupCtx, stop := context.WithTimeout(context.Background(), time.Minute)
					defer stop()
					_, err := db.ExecContext(cleanupCtx, statement)
					require.NoError(t, err, statement)
				})
			}
			const oldAccount = "columns_upgrade_old"
			const newAccount = "columns_upgrade_new"
			const probe = "create table type_db.type_probe (u bigint unsigned, b bool, e set(''), m set('', 'a'))"
			const query = "select column_name, data_type, column_type from information_schema.columns " +
				"where table_schema = 'type_db' and table_name = 'type_probe' and column_name not like '__mo%' order by ordinal_position"

			createTenant := func(name string) (*sql.DB, uint32) {
				t.Helper()
				exec(sys, "create account "+name+" admin_name 'admin' identified by '111'")
				cleanupSQL(sys, "drop account "+name)
				var accountID uint32
				require.NoError(t, sys.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name = ?", name).Scan(&accountID))
				db, err := sql.Open("mysql", fmt.Sprintf("%s#admin#accountadmin:111@tcp(127.0.0.1:%d)/", name, port))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				exec(db, "create database type_db")
				exec(db, probe)
				return db, accountID
			}
			read := func(db *sql.DB, statement string) [][3]string {
				t.Helper()
				rows, err := db.QueryContext(ctx, statement)
				require.NoError(t, err)
				defer rows.Close()
				var result [][3]string
				for rows.Next() {
					var row [3]string
					require.NoError(t, rows.Scan(&row[0], &row[1], &row[2]))
					result = append(result, row)
				}
				require.NoError(t, rows.Err())
				return result
			}
			checkDefinition := func(accountID uint32, want string) {
				t.Helper()
				var exists bool
				var definition string
				require.NoError(t, internal.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
					var err error
					exists, definition, err = versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "columns")
					return err
				}, executor.Options{}))
				require.True(t, exists)
				require.Equal(t, want, definition)
			}

			old, oldID := createTenant(oldAccount)
			// Install the exact frozen v4.2.9 DDL into a real existing tenant's
			// catalog. Run the same tenant handler used by bootstrap upgrades.
			opts := executor.Options{}.WithWaitCommittedLogApplied()
			require.NoError(t, internal.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
				tenant := executor.StatementOption{}.WithAccountID(oldID).WithUserID(2).WithRoleID(2)
				for _, ddl := range []string{"DROP VIEW IF EXISTS information_schema.COLUMNS;", sysview.InformationSchemaColumnsDDL} {
					result, err := txn.Exec(ddl, tenant)
					if err != nil {
						return err
					}
					result.Close()
				}
				return nil
			}, opts))
			checkDefinition(oldID, sysview.InformationSchemaColumnsDDL)
			before := read(old, query)
			require.Len(t, before, 4)
			require.Equal(t, [][2]string{{"u", "BIGINT UNSIGNED"}, {"b", "BOOL"}, {"e", "BIGINT UNSIGNED"}, {"m", "SET"}}, [][2]string{
				{before[0][0], before[0][1]}, {before[1][0], before[1][1]}, {before[2][0], before[2][1]}, {before[3][0], before[3][1]},
			})

			require.NoError(t, internal.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
				txn.Use("mo_catalog")
				return v4_0_6.Handler.HandleTenantUpgrade(ctx, int32(oldID), txn)
			}, opts))
			checkDefinition(oldID, sysview.InformationSchemaColumnsDataTypeDDL())
			want := before
			for i, typ := range []string{"bigint", "tinyint", "set", "set"} {
				want[i][1] = typ
			}
			require.Equal(t, want, read(old, query))

			// A newly created tenant must get exactly the same view via bootstrap.
			fresh, freshID := createTenant(newAccount)
			checkDefinition(freshID, sysview.InformationSchemaColumnsDataTypeDDL())
			require.Equal(t, want, read(fresh, query))

			// Exercise the other COLUMNS producer through a real query publication.
			exec(old, "create publication columns_type_pub database type_db query (select u, b, e, m from type_probe) account "+newAccount)
			cleanupSQL(old, "drop publication columns_type_pub")
			exec(fresh, "create database type_sub from "+oldAccount+" publication columns_type_pub")
			cleanupSQL(fresh, "drop database type_sub")
			require.Equal(t, [][3]string{
				{"u", "bigint", "BIGINT UNSIGNED(64)"},
				{"b", "tinyint", "BOOL(0)"},
				{"e", "set", "SET('')"},
				{"m", "set", "SET('','a')"},
			}, read(fresh, "select column_name, data_type, column_type from information_schema.columns "+
				"where table_schema = 'type_sub' and table_name = 'columns_type_pub' order by ordinal_position"))
		})
	})
}
