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

package v4_0_6

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/prashantv/gostub"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/require"
)

func TestUpgradeEntries(t *testing.T) {
	require.Len(t, tenantUpgEntries, 10)
	require.Len(t, clusterUpgEntries, 1)
	require.Equal(t, retireKafkaSinkDaemonTasks.UpgSql, clusterUpgEntries[0].UpgSql)
	require.Equal(t, mongodb.TableConnections, tenantUpgEntries[0].TableName)
	require.Equal(t, mongodb.TableMappings, tenantUpgEntries[1].TableName)
	for _, entry := range tenantUpgEntries[:2] {
		require.Equal(t, versions.CREATE_NEW_TABLE, entry.UpgType)
		require.Contains(t, strings.ToLower(entry.UpgSql), "create table mo_catalog.")
	}
	characterSetsTable := tenantUpgEntries[2]
	require.Equal(t, sysview.InformationDBConst, characterSetsTable.Schema)
	require.Equal(t, "CHARACTER_SETS", characterSetsTable.TableName)
	require.Equal(t, versions.CREATE_NEW_TABLE, characterSetsTable.UpgType)
	require.Equal(t, sysview.InformationSchemaCharacterSetsDDL, characterSetsTable.UpgSql)
	characterSets := tenantUpgEntries[3]
	require.Equal(t, sysview.InformationDBConst, characterSets.Schema)
	require.Equal(t, "CHARACTER_SETS", characterSets.TableName)
	require.Equal(t, versions.MODIFY_METADATA, characterSets.UpgType)
	require.Equal(t, sysview.InformationSchemaCharacterSetsData, characterSets.UpgSql)
	require.Contains(t, strings.ToLower(characterSets.PreSql), "delete from information_schema.character_sets")

	columnCharset := tenantUpgEntries[4]
	require.Equal(t, sysview.InformationDBConst, columnCharset.Schema)
	require.Equal(t, "COLUMNS", columnCharset.TableName)
	require.Equal(t, versions.MODIFY_VIEW, columnCharset.UpgType)
	require.Equal(t, sysview.InformationSchemaColumnsUTF8MB4DDL(), columnCharset.UpgSql)

	statistics := tenantUpgEntries[5]
	require.Equal(t, sysview.InformationDBConst, statistics.Schema)
	require.Equal(t, "STATISTICS", statistics.TableName)
	require.Equal(t, versions.MODIFY_VIEW, statistics.UpgType)
	require.Equal(t, sysview.InformationSchemaStatisticsDDL, statistics.UpgSql)

	processlist := tenantUpgEntries[6]
	require.Equal(t, sysview.InformationDBConst, processlist.Schema)
	require.Equal(t, "PROCESSLIST", processlist.TableName)
	require.Equal(t, versions.MODIFY_VIEW, processlist.UpgType)
	require.Equal(t, sysview.InformationSchemaProcesslistWithIDDDL, processlist.UpgSql)
	require.NotContains(t, sysview.InformationSchemaProcesslistDDL, "conn_id AS ID")

	declaredCols := tenantUpgEntries[7]
	require.Equal(t, sysview.InformationDBConst, declaredCols.Schema)
	require.Equal(t, "COLUMNS", declaredCols.TableName)
	require.Equal(t, versions.MODIFY_VIEW, declaredCols.UpgType)
	require.Equal(t, sysview.InformationSchemaColumnsDeclaredMetadataDDL(), declaredCols.UpgSql)

	subPartStats := tenantUpgEntries[8]
	require.Equal(t, sysview.InformationDBConst, subPartStats.Schema)
	require.Equal(t, "STATISTICS", subPartStats.TableName)
	require.Equal(t, versions.MODIFY_VIEW, subPartStats.UpgType)
	require.Equal(t, sysview.InformationSchemaStatisticsPrefixSubPartDDL, subPartStats.UpgSql)

	meta := Handler.Metadata()
	require.Equal(t, "4.0.6", meta.Version)
	require.Equal(t, "4.0.5", meta.MinUpgradeVersion)
	require.Equal(t, versions.Yes, meta.UpgradeTenant)
	require.Equal(t, uint32(10), meta.VersionOffset)
}

func TestUpgradeColumnCharsetViewIsIdempotent(t *testing.T) {
	entry := upgradeColumnCharsetView()
	definition := sysview.InformationSchemaColumnsDDL
	var ddl []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "tbl.relname = 'columns'"):
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{definition})
			return res.GetResult(), nil
		case sql == entry.PreSql:
			ddl = append(ddl, sql)
		case sql == entry.UpgSql:
			ddl = append(ddl, sql)
			definition = sql
		default:
			t.Fatalf("unexpected upgrade SQL %s", sql)
		}
		return executor.Result{}, nil
	}, nil)

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Equal(t, []string{entry.PreSql, entry.UpgSql}, ddl)

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Len(t, ddl, 2, "the current definition must survive a retry without being recreated")
}

func TestUpgradeStatisticsViewReplacesFrozenDefinitionOnce(t *testing.T) {
	entry := upgradeStatisticsCollationView()
	definition := versions.HistoricalStatisticsDDL
	var ddl []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "tbl.relname = 'statistics'"):
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{definition})
			return res.GetResult(), nil
		case sql == entry.PreSql:
			ddl = append(ddl, sql)
		case sql == entry.UpgSql:
			ddl = append(ddl, sql)
			definition = sql
		default:
			t.Fatalf("unexpected upgrade SQL %s", sql)
		}
		return executor.Result{}, nil
	}, nil)

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Equal(t, []string{entry.PreSql, sysview.InformationSchemaStatisticsDDL}, ddl)
	require.Contains(t, definition, sysview.IndexCollationExpr+" AS `COLLATION`")

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Len(t, ddl, 2, "the current definition must survive a retry without being recreated")
}

func TestEnsureInformationSchemaCharacterSetsTableIsIdempotent(t *testing.T) {
	entry := ensureInformationSchemaCharacterSetsTable()
	exists := false
	stub := gostub.Stub(&versions.CheckTableDefinition, func(_ executor.TxnExecutor, accountID uint32, schema, table string) (bool, error) {
		require.Equal(t, uint32(42), accountID)
		require.Equal(t, sysview.InformationDBConst, schema)
		require.Equal(t, "character_sets", table)
		return exists, nil
	})
	defer stub.Reset()

	var executed []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		executed = append(executed, sql)
		if sql == entry.UpgSql {
			exists = true
		}
		return executor.Result{}, nil
	}, nil)

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Equal(t, []string{sysview.InformationSchemaCharacterSetsDDL}, executed)

	executed = nil
	require.NoError(t, entry.Upgrade(txn, 42))
	require.Empty(t, executed)
}

func TestUpgradeCheckConstraintsViewFromOffset8(t *testing.T) {
	// Offset 8 already installed the latest COLUMNS and STATISTICS views.
	entry := tenantUpgEntries[len(tenantUpgEntries)-1]
	require.Equal(t, "TABLE_CONSTRAINTS", entry.TableName)
	require.Equal(t, versions.MODIFY_VIEW, entry.UpgType)
	definition := sysview.InformationSchemaTableConstraintsDDL
	require.Contains(t, sysview.InitInformationSchemaSysTables, entry.UpgSql)
	require.Contains(t, entry.UpgSql, "'CHECK'")
	require.Contains(t, entry.UpgSql, "AS ENFORCED")
	require.Contains(t, entry.UpgSql, "WHERE tbl.account_id = current_account_id() and ")
	require.Contains(t, entry.UpgSql, "mo_show_visible_bin(tbl.extra_info, 8)")
	require.NotContains(t, definition, "mo_show_visible_bin(tbl.extra_info, 8)")
	var ddl []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "tbl.relname = 'table_constraints'"):
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{definition})
			return res.GetResult(), nil
		case sql == entry.PreSql:
			ddl = append(ddl, sql)
		case sql == entry.UpgSql:
			ddl = append(ddl, sql)
			definition = sql
		default:
			t.Fatalf("unexpected upgrade SQL %s", sql)
		}
		return executor.Result{}, nil
	}, nil)

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Equal(t, []string{entry.PreSql, entry.UpgSql}, ddl)

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Len(t, ddl, 2, "the current definition must survive a retry without being recreated")
}

func TestPopulateInformationSchemaCharacterSetsIsIdempotent(t *testing.T) {
	entry := populateInformationSchemaCharacterSets()
	populated := false
	var executed []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		executed = append(executed, sql)
		switch {
		case strings.HasPrefix(sql, "SELECT 1 FROM information_schema.CHARACTER_SETS"):
			if populated {
				result := executor.NewMemResult(nil, nil)
				result.NewBatchWithRowCount(1)
				return result.GetResult(), nil
			}
		case sql == entry.UpgSql:
			populated = true
		}
		return executor.Result{}, nil
	}, nil)

	require.NoError(t, entry.Upgrade(txn, 42))
	require.Len(t, executed, 3)
	require.True(t, strings.HasPrefix(executed[0], "SELECT 1 FROM information_schema.CHARACTER_SETS"))
	require.Equal(t, entry.PreSql, executed[1])
	require.Equal(t, entry.UpgSql, executed[2])

	executed = nil
	require.NoError(t, entry.Upgrade(txn, 42))
	require.Len(t, executed, 1)
	require.True(t, strings.HasPrefix(executed[0], "SELECT 1 FROM information_schema.CHARACTER_SETS"))
}

func TestRetireKafkaSinkDaemonTasks(t *testing.T) {
	const filter = "task_metadata_executor = 4 and task_status in (0, 1, 3, 6, 7, 9)"
	require.Equal(t, filter, activeKafkaSinkTaskFilter())
	require.Equal(t, catalog.MOTaskDB, retireKafkaSinkDaemonTasks.Schema)
	require.Equal(t, catalog.MOSysDaemonTask, retireKafkaSinkDaemonTasks.TableName)
	require.Equal(t, versions.MODIFY_METADATA, retireKafkaSinkDaemonTasks.UpgType)
	require.Equal(t,
		"update mo_task.sys_daemon_task set task_status = 8, update_at = current_timestamp() where "+filter,
		retireKafkaSinkDaemonTasks.UpgSql,
	)

	checkSQL := "select 1 from mo_task.sys_daemon_task where " + filter + " limit 1"
	hasActiveTask := true
	var executed []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		executed = append(executed, sql)
		switch sql {
		case checkSQL:
			if hasActiveTask {
				result := executor.NewMemResult(nil, nil)
				result.NewBatchWithRowCount(1)
				return result.GetResult(), nil
			}
		case retireKafkaSinkDaemonTasks.UpgSql:
			hasActiveTask = false
		}
		return executor.Result{}, nil
	}, nil)

	require.NoError(t, retireKafkaSinkDaemonTasks.Upgrade(txn, catalog.System_Account))
	require.Equal(t, []string{checkSQL, retireKafkaSinkDaemonTasks.UpgSql}, executed)

	executed = nil
	require.NoError(t, retireKafkaSinkDaemonTasks.Upgrade(txn, catalog.System_Account))
	require.Equal(t, []string{checkSQL}, executed,
		"an already-retired cluster must not execute the update again")
}

func TestUpgradeV406ViewEntriesReplayIdempotently(t *testing.T) {
	views := map[string]string{
		"columns":           sysview.InformationSchemaColumnsUTF8MB4DDL(),
		"statistics":        sysview.InformationSchemaStatisticsDDL,
		"processlist":       sysview.InformationSchemaProcesslistWithIDDDL,
		"table_constraints": sysview.InformationSchemaTableConstraintsDDL,
	}
	var executedDDL []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "tbl.relname = 'columns'"):
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{views["columns"]})
			return res.GetResult(), nil
		case strings.Contains(sql, "tbl.relname = 'statistics'"):
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{views["statistics"]})
			return res.GetResult(), nil
		case strings.Contains(sql, "tbl.relname = 'processlist'"):
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{views["processlist"]})
			return res.GetResult(), nil
		case strings.Contains(sql, "tbl.relname = 'table_constraints'"):
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{views["table_constraints"]})
			return res.GetResult(), nil
		case strings.HasPrefix(sql, "DROP VIEW IF EXISTS"):
			executedDDL = append(executedDDL, sql)
		case sql == sysview.InformationSchemaColumnsDeclaredMetadataDDL():
			executedDDL = append(executedDDL, sql)
			views["columns"] = sql
		case sql == sysview.InformationSchemaStatisticsPrefixSubPartDDL:
			executedDDL = append(executedDDL, sql)
			views["statistics"] = sql
		case sql == sysview.InformationSchemaTableConstraintsWithChecksDDL():
			executedDDL = append(executedDDL, sql)
			views["table_constraints"] = sql
		default:
			t.Fatalf("unexpected upgrade SQL %s", sql)
		}
		return executor.Result{}, nil
	}, nil)

	viewEntries := tenantUpgEntries[4:]
	// First run upgrades from offset 7 to 10 in view order.
	for _, entry := range viewEntries {
		require.NoError(t, entry.Upgrade(txn, 42))
	}
	require.Equal(t, sysview.InformationSchemaColumnsDeclaredMetadataDDL(), views["columns"])
	require.Equal(t, sysview.InformationSchemaStatisticsPrefixSubPartDDL, views["statistics"])
	require.Equal(t, sysview.InformationSchemaTableConstraintsWithChecksDDL(), views["table_constraints"])
	require.Equal(t, []string{
		"DROP VIEW IF EXISTS information_schema.COLUMNS;",
		sysview.InformationSchemaColumnsDeclaredMetadataDDL(),
		"DROP VIEW IF EXISTS information_schema.STATISTICS;",
		sysview.InformationSchemaStatisticsPrefixSubPartDDL,
		"DROP VIEW IF EXISTS information_schema.TABLE_CONSTRAINTS;",
		sysview.InformationSchemaTableConstraintsWithChecksDDL(),
	}, executedDDL)

	// Second full replay is a complete no-op (no historical downgrade or re-creation).
	executedDDL = nil
	for _, entry := range viewEntries {
		require.NoError(t, entry.Upgrade(txn, 42))
	}
	require.Empty(t, executedDDL)
}

type generatedDecimalExec struct {
	executor.TxnExecutor
	exec func(string, executor.StatementOption) (executor.Result, error)
}

func (txn generatedDecimalExec) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	return txn.exec(sql, opts)
}

func TestUpgradeV406ToOffset10IsIdempotent(t *testing.T) {
	const accountID = uint32(42)
	require.Equal(t, uint32(10), Handler.Metadata().VersionOffset)
	data, err := os.ReadFile("../../../sql/plan/testdata/legacy_decimal_catalog_bf93e48cd3.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	var stored pbplan.TableDef
	require.NoError(t, stored.Unmarshal(fixtures["old_greatest"]))
	legacy, err := stored.Cols[3].GeneratedCol.Marshal()
	require.NoError(t, err)
	require.NoError(t, sqlplan.MigrateLegacyCatalogTableDef(t.Context(), &stored))
	repaired, err := stored.Cols[3].GeneratedCol.Marshal()
	require.NoError(t, err)
	require.NotEqual(t, legacy, repaired)

	latestColumns := sysview.InformationSchemaColumnsDeclaredMetadataDDL()
	latestStats := sysview.InformationSchemaStatisticsPrefixSubPartDDL
	latestChecks := sysview.InformationSchemaTableConstraintsWithChecksDDL()
	tableConstraints := upgradeCheckConstraintsView()
	for _, tc := range []struct {
		name, columns, statistics, processlist string
		hasChecks, repaired                    bool
	}{
		{name: "4.0.6/5", columns: sysview.InformationSchemaColumnsDDL, statistics: versions.HistoricalStatisticsDDL, processlist: sysview.InformationSchemaProcesslistDDL},
		{name: "4.0.6/8", columns: latestColumns, statistics: latestStats},
		{name: "4.0.6/9 with CHECK metadata", columns: latestColumns, statistics: latestStats, hasChecks: true},
		{name: "4.0.6/9 with generated repair", columns: latestColumns, statistics: latestStats, repaired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op, closeTxn := client.NewTestTxnOperator(t.Context())
			t.Cleanup(closeTxn)
			views := map[string]string{
				"columns":           tc.columns,
				"statistics":        tc.statistics,
				"processlist":       sysview.InformationSchemaProcesslistWithIDDDL,
				"table_constraints": sysview.InformationSchemaTableConstraintsDDL,
			}
			if tc.processlist != "" {
				views["processlist"] = tc.processlist
			}
			if tc.hasChecks {
				views["table_constraints"] = latestChecks
			}
			value := legacy
			if tc.repaired {
				value = repaired
			}
			stubs := gostub.Stub(&versions.CheckViewDefinition, func(_ executor.TxnExecutor, account uint32, schema, name string) (bool, string, error) {
				require.Equal(t, accountID, account)
				require.Equal(t, sysview.InformationDBConst, schema)
				def, exists := views[name]
				return exists, def, nil
			})
			stubs.Stub(&versions.CheckTableDefinition, func(_ executor.TxnExecutor, account uint32, _, _ string) (bool, error) {
				require.Equal(t, accountID, account)
				return true, nil
			})
			t.Cleanup(stubs.Reset)

			var checkDDL, repairs, scans int
			var writes []string
			txn := generatedDecimalExec{TxnExecutor: executor.NewMemTxnExecutor(nil, op)}
			txn.exec = func(sql string, opts executor.StatementOption) (executor.Result, error) {
				require.True(t, opts.HasAccountID())
				require.Equal(t, accountID, opts.AccountID())
				switch {
				case strings.HasPrefix(sql, "SELECT 1 FROM information_schema.CHARACTER_SETS"):
					result := executor.NewMemResult(nil, nil)
					result.NewBatchWithRowCount(1)
					return result.GetResult(), nil
				case strings.HasPrefix(sql, "select c.att_database, c.att_relname, c.attname, c.attr_generated"):
					scans++
					textType := types.T_varchar.ToType()
					result := executor.NewMemResult([]types.Type{textType, textType, textType, textType}, mpool.MustNewZero())
					result.NewBatchWithRowCount(1)
					for i, cell := range []string{"Shop", "Orders", "g", string(value)} {
						require.NoError(t, executor.AppendStringRows(result, i, []string{cell}))
					}
					return result.GetResult(), nil
				case sql == "ALTER TABLE `Shop`.`Orders` ALGORITHM=COPY":
					require.Equal(t, []string{"g"}, opts.GeneratedDecimalReconcile())
					require.Equal(t, latestChecks, views["table_constraints"])
					repairs++
					value = repaired
				case strings.HasPrefix(sql, "DROP VIEW IF EXISTS information_schema."):
					writes = append(writes, sql)
				case sql == tableConstraints.UpgSql:
					checkDDL++
					views["table_constraints"] = sql
				case sql == sysview.InformationSchemaColumnsUTF8MB4DDL() || sql == latestColumns:
					writes = append(writes, sql)
					views["columns"] = sql
				case sql == sysview.InformationSchemaProcesslistWithIDDDL:
					writes = append(writes, sql)
					views["processlist"] = sql
				case sql == latestStats || sql == sysview.InformationSchemaStatisticsDDL:
					writes = append(writes, sql)
					views["statistics"] = sql
				default:
					t.Fatalf("unexpected upgrade SQL %s", sql)
				}
				return executor.Result{}, nil
			}

			require.NoError(t, Handler.HandleTenantUpgrade(t.Context(), int32(accountID), txn))
			require.Equal(t, latestColumns, views["columns"])
			require.Equal(t, latestStats, views["statistics"])
			require.Equal(t, sysview.InformationSchemaProcesslistWithIDDDL, views["processlist"])
			require.Equal(t, latestChecks, views["table_constraints"])
			if tc.hasChecks {
				require.Zero(t, checkDDL)
			} else {
				require.Equal(t, 1, checkDDL)
			}
			if tc.repaired {
				require.Zero(t, repairs)
			} else {
				require.Equal(t, 1, repairs)
			}
			require.Equal(t, 1, scans)

			writes = nil
			previousCheckDDL, previousRepairs := checkDDL, repairs
			require.NoError(t, Handler.HandleTenantUpgrade(t.Context(), int32(accountID), txn))
			require.Equal(t, 2, scans)
			require.Empty(t, writes)
			require.Equal(t, previousCheckDDL, checkDDL)
			require.Equal(t, previousRepairs, repairs)
		})
	}
}

func TestReconcileGeneratedDecimals(t *testing.T) {
	data, err := os.ReadFile("../../../sql/plan/testdata/legacy_decimal_catalog_bf93e48cd3.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	var stored pbplan.TableDef
	require.NoError(t, stored.Unmarshal(fixtures["old_greatest"]))
	generated := stored.Cols[3].GeneratedCol
	// This display spelling is ambiguous and cannot be used as executable SQL.
	generated.OriginString = "greatest(a-z,key)"
	raw, err := generated.Marshal()
	require.NoError(t, err)
	generated.IsStored = false
	virtual, err := generated.Marshal()
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		err  error
	}{
		// This mock covers catalog selection and hand-off. COPY's runtime
		// decides whether the table ID and indexed keys need to change.
		{name: "repair delegated"},
		{name: "assignment range error", err: moerr.NewInvalidInput(t.Context(), "generated assignment overflows")},
		{name: "duplicate key", err: moerr.NewDuplicateEntry(t.Context(), "184467440737095516.00", "uk_g")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op, closeTxn := client.NewTestTxnOperator(t.Context())
			t.Cleanup(closeTxn)
			txn := generatedDecimalExec{TxnExecutor: executor.NewMemTxnExecutor(nil, op)}
			calls := 0
			txn.exec = func(sql string, opts executor.StatementOption) (executor.Result, error) {
				calls++
				require.True(t, opts.HasAccountID())
				require.Equal(t, uint32(42), opts.AccountID())
				if calls == 1 {
					require.Contains(t, sql, "c.account_id = 42")
					result := executor.NewMemResult([]types.Type{
						types.T_varchar.ToType(), types.T_varchar.ToType(),
						types.T_varchar.ToType(), types.T_varchar.ToType(),
					}, mpool.MustNewZero())
					result.NewBatchWithRowCount(2)
					require.NoError(t, executor.AppendStringRows(result, 0, []string{"Shop", "Shop"}))
					require.NoError(t, executor.AppendStringRows(result, 1, []string{"Orders", "Orders"}))
					require.NoError(t, executor.AppendStringRows(result, 2, []string{"a-z", "key"}))
					require.NoError(t, executor.AppendStringRows(result, 3, []string{string(raw), string(virtual)}))
					return result.GetResult(), nil
				}
				require.Equal(t, "ALTER TABLE `Shop`.`Orders` ALGORITHM=COPY", sql)
				require.Equal(t, []string{"a-z", "key"}, opts.GeneratedDecimalReconcile())
				require.NotNil(t, opts.LowerCaseTableNames())
				require.Zero(t, *opts.LowerCaseTableNames())
				return executor.Result{}, tc.err
			}
			require.ErrorIs(t, reconcileGeneratedDecimals(t.Context(), txn, 42), tc.err)
			require.Equal(t, 2, calls)
		})
	}
}
