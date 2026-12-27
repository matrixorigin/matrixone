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
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/require"
)

func TestUpgradeEntries(t *testing.T) {
	require.Len(t, tenantUpgEntries, 21)
	require.Len(t, clusterUpgEntries, 3)
	require.Equal(t, retireKafkaSinkDaemonTasks.UpgSql, clusterUpgEntries[0].UpgSql)
	require.Equal(t, catalog.MO_BRANCH_ORIGIN, clusterUpgEntries[1].TableName)
	require.Equal(t, versions.CREATE_NEW_TABLE, clusterUpgEntries[1].UpgType)
	require.Equal(t, catalog.MOAutoIncrGC, clusterUpgEntries[2].TableName)
	require.Equal(t, versions.CREATE_NEW_TABLE, clusterUpgEntries[2].UpgType)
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

	require.Equal(t, sysview.InformationSchemaCheckConstraintsDDL, tenantUpgEntries[9].UpgSql)
	require.Equal(t, sysview.InformationSchemaTableConstraintsDDL, tenantUpgEntries[10].UpgSql)
	require.Equal(t, sysview.InformationSchemaReferentialConstraintsDDL, tenantUpgEntries[11].UpgSql)
	require.Equal(t, sysview.InformationSchemaCollationsData, tenantUpgEntries[12].UpgSql)
	require.Equal(t, sysview.InformationSchemaCollationCharacterSetApplicabilityDDL, tenantUpgEntries[13].UpgSql)
	require.Equal(t, sysview.InformationSchemaColumnStatisticsDDL, tenantUpgEntries[14].UpgSql)
	columnsDataType := tenantUpgEntries[15]
	require.Equal(t, sysview.InformationDBConst, columnsDataType.Schema)
	require.Equal(t, "COLUMNS", columnsDataType.TableName)
	require.Equal(t, versions.MODIFY_VIEW, columnsDataType.UpgType)
	require.Equal(t, sysview.InformationSchemaColumnsDataTypeDDL(), columnsDataType.UpgSql)
	require.Equal(t, sysview.InformationSchemaTablesDDL, tenantUpgEntries[16].UpgSql)
	keyColumnUsage := tenantUpgEntries[17]
	require.Equal(t, sysview.InformationDBConst, keyColumnUsage.Schema)
	require.Equal(t, "key_column_usage", keyColumnUsage.TableName)
	require.Equal(t, versions.MODIFY_VIEW, keyColumnUsage.UpgType)
	require.Equal(t, expectedKeyColumnUsageReplacement(t), keyColumnUsage.UpgSql)
	require.Equal(t, sysview.InformationSchemaViewsDDL, tenantUpgEntries[18].UpgSql)
	require.Equal(t, sysview.InformationSchemaPartitionsDDL, tenantUpgEntries[19].UpgSql)
	require.Equal(t, "schemata", tenantUpgEntries[20].TableName)
	require.Equal(t, versions.MODIFY_VIEW, tenantUpgEntries[20].UpgType)
	require.Equal(t, sysview.InformationSchemaSchemataDDL, tenantUpgEntries[20].UpgSql)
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

func TestUpgradeColumnsDeclaredMetadataViewIsIdempotent(t *testing.T) {
	entry := upgradeColumnsDeclaredMetadataView()
	definition := sysview.InformationSchemaColumnsUTF8MB4DDL()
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

func TestUpgradeColumnsDataTypeViewIsIdempotent(t *testing.T) {
	entry := upgradeColumnsDataTypeView()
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
	require.Equal(t, sysview.InformationSchemaColumnsDataTypeDDL(), definition)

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

const keyColumnUsageViewName = "information_schema.KEY_COLUMN_USAGE"

func expectedKeyColumnUsageReplacement(t *testing.T) string {
	t.Helper()
	query, ok := strings.CutPrefix(sysview.InformationSchemaKeyColumnUsageDDL, "CREATE VIEW "+keyColumnUsageViewName)
	require.True(t, ok, "fresh bootstrap must use CREATE VIEW")
	return "CREATE OR REPLACE VIEW " + keyColumnUsageViewName + query
}

func TestUpgradeV406ViewEntriesReplayIdempotently(t *testing.T) {
	keyColumnUsageReplacement := expectedKeyColumnUsageReplacement(t)
	const keyColumnUsageDropTable = "DROP TABLE IF EXISTS information_schema.key_column_usage"
	// An existing tenant may have current metadata views except for SCHEMATA.
	const previousSchemata = "CREATE VIEW information_schema.SCHEMATA AS SELECT " +
		"'def' AS CATALOG_NAME," +
		"datname AS SCHEMA_NAME," +
		"'utf8mb4' AS DEFAULT_CHARACTER_SET_NAME," +
		"'utf8mb4_0900_ai_ci' AS DEFAULT_COLLATION_NAME," +
		"if(true, NULL, '') AS SQL_PATH," +
		"cast('NO' as varchar(3)) AS DEFAULT_ENCRYPTION " +
		"FROM mo_catalog.mo_database where account_id = current_account_id() or (account_id = 0 and datname in ('mo_catalog'))"
	views := map[string]string{
		"columns":     sysview.InformationSchemaColumnsUTF8MB4DDL(),
		"statistics":  sysview.InformationSchemaStatisticsDDL,
		"processlist": sysview.InformationSchemaProcesslistWithIDDDL,
	}
	collationsPopulated := false
	var mutations []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		for _, entry := range tenantUpgEntries[4:] {
			if entry.UpgType == versions.MODIFY_METADATA {
				continue
			}
			name := strings.ToLower(entry.TableName)
			if sql == entry.UpgSql {
				mutations = append(mutations, sql)
				views[name] = sql
				return executor.Result{}, nil
			}
			if !strings.Contains(sql, "tbl.relname = '"+name+"'") {
				continue
			}
			ddl, exists := views[name]
			if !exists {
				return executor.Result{}, nil
			}
			res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			res.NewBatch()
			executor.AppendStringRows(res, 0, []string{ddl})
			return res.GetResult(), nil
		}
		switch {
		case sql == informationSchemaCollationsCheckSQL():
			if collationsPopulated {
				res := executor.NewMemResult(nil, nil)
				res.NewBatchWithRowCount(1)
				return res.GetResult(), nil
			}
		case sql == "DELETE FROM information_schema.COLLATIONS":
			mutations = append(mutations, sql)
			collationsPopulated = false
		case sql == sysview.InformationSchemaCollationsData:
			mutations = append(mutations, sql)
			collationsPopulated = true
		case strings.HasPrefix(sql, "SELECT 1 FROM mo_catalog.mo_tables WHERE reldatabase = 'information_schema'"):
			return executor.Result{}, nil
		case strings.HasPrefix(sql, "DROP VIEW IF EXISTS"), sql == keyColumnUsageDropTable:
			mutations = append(mutations, sql)
		default:
			t.Fatalf("unexpected upgrade SQL %s", sql)
		}
		return executor.Result{}, nil
	}, nil)

	entries := tenantUpgEntries[4:]
	// Start with the previous view definitions and empty collation metadata.
	for _, entry := range entries {
		require.NoError(t, entry.Upgrade(txn, 42))
	}
	require.Equal(t, sysview.InformationSchemaColumnsDataTypeDDL(), views["columns"])
	require.Equal(t, sysview.InformationSchemaStatisticsPrefixSubPartDDL, views["statistics"])
	require.Equal(t, []string{
		"DROP VIEW IF EXISTS information_schema.COLUMNS;",
		sysview.InformationSchemaColumnsDeclaredMetadataDDL(),
		"DROP VIEW IF EXISTS information_schema.STATISTICS;",
		sysview.InformationSchemaStatisticsPrefixSubPartDDL,
		"DROP VIEW IF EXISTS information_schema.check_constraints",
		sysview.InformationSchemaCheckConstraintsDDL,
		"DROP VIEW IF EXISTS information_schema.table_constraints",
		sysview.InformationSchemaTableConstraintsDDL,
		"DROP VIEW IF EXISTS information_schema.referential_constraints",
		sysview.InformationSchemaReferentialConstraintsDDL,
		"DELETE FROM information_schema.COLLATIONS",
		sysview.InformationSchemaCollationsData,
		"DROP VIEW IF EXISTS information_schema.COLLATION_CHARACTER_SET_APPLICABILITY;",
		sysview.InformationSchemaCollationCharacterSetApplicabilityDDL,
		"DROP VIEW IF EXISTS information_schema.COLUMN_STATISTICS;",
		sysview.InformationSchemaColumnStatisticsDDL,
		"DROP VIEW IF EXISTS information_schema.COLUMNS;",
		sysview.InformationSchemaColumnsDataTypeDDL(),
		"DROP VIEW IF EXISTS information_schema.tables", sysview.InformationSchemaTablesDDL,
		keyColumnUsageDropTable, keyColumnUsageReplacement,
		"DROP VIEW IF EXISTS information_schema.views",
		sysview.InformationSchemaViewsDDL,
		"DROP VIEW IF EXISTS information_schema.partitions",
		sysview.InformationSchemaPartitionsDDL,
		"DROP VIEW IF EXISTS information_schema.schemata",
		sysview.InformationSchemaSchemataDDL,
	}, mutations)

	// Replay with all prior tenant entries up to date except the old view.
	views["schemata"] = previousSchemata
	mutations = nil
	for _, entry := range entries {
		require.NoError(t, entry.Upgrade(txn, 42))
	}
	require.Equal(t, []string{"DROP VIEW IF EXISTS information_schema.schemata", sysview.InformationSchemaSchemataDDL}, mutations)
	require.Equal(t, sysview.InformationSchemaSchemataDDL, views["schemata"])

	// Refresh an existing foreign-key-only view while retaining the same upgrade entry.
	views["key_column_usage"] = "CREATE VIEW information_schema.KEY_COLUMN_USAGE AS SELECT 1"
	mutations = nil
	for _, entry := range entries {
		require.NoError(t, entry.Upgrade(txn, 42))
	}
	require.Equal(t, []string{keyColumnUsageDropTable, keyColumnUsageReplacement}, mutations)
	require.Equal(t, keyColumnUsageReplacement, views["key_column_usage"])

	// Second full replay is a complete no-op (no historical downgrade or re-creation).
	mutations = nil
	for _, entry := range entries {
		require.NoError(t, entry.Upgrade(txn, 42))
	}
	require.Empty(t, mutations)
}

type generatedDecimalExec struct {
	executor.TxnExecutor
	exec func(string, executor.StatementOption) (executor.Result, error)
}

func (txn generatedDecimalExec) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	return txn.exec(sql, opts)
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

func TestRepairTenantInformationSchema(t *testing.T) {
	pool := mpool.MustNewZero()
	defer func() { require.Zero(t, pool.CurrNB()) }()
	op, closeTxn := client.NewTestTxnOperator(t.Context())
	defer closeTxn()
	var repaired []uint32
	// Count tenant visits without replaying all the view definitions tested above.
	stub := gostub.Stub(&tenantUpgEntries, []versions.UpgradeEntry{
		{Schema: catalog.MO_CATALOG},
		{Schema: sysview.InformationDBConst, CheckFunc: func(_ executor.TxnExecutor, id uint32) (bool, error) {
			repaired = append(repaired, id)
			return true, nil
		}},
	})
	defer stub.Reset()
	calls := 0
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		calls++
		switch calls {
		case 1:
			require.Contains(t, sql, "a.account_id > -1")
			res := executor.NewMemResult([]types.Type{types.T_int32.ToType()}, pool)
			for _, start := range []int32{0, 8} {
				res.NewBatchWithRowCount(8)
				ids := make([]int32, 8)
				for i := range ids {
					ids[i] = start + int32(i)
				}
				require.NoError(t, executor.AppendFixedRows(res, 0, ids))
			}
			return res.GetResult(), nil
		case 2:
			require.Contains(t, sql, "a.account_id > 15")
			return executor.Result{}, nil
		default:
			return executor.Result{}, moerr.NewInternalErrorNoCtx("discovery failed")
		}
	}, op)
	ids, more, err := IncompleteTenantSchemas(txn, -1)
	require.NoError(t, err)
	require.True(t, more)
	require.Len(t, ids, 16)
	for _, id := range ids {
		require.NoError(t, RepairTenantInformationSchema(txn, uint32(id)))
	}
	require.Len(t, repaired, 16)
	for i, id := range repaired {
		require.EqualValues(t, i, id)
	}
	rest, more, err := IncompleteTenantSchemas(txn, ids[len(ids)-1])
	require.NoError(t, err)
	require.False(t, more)
	require.Empty(t, rest)
	_, _, err = IncompleteTenantSchemas(txn, -1)
	require.ErrorContains(t, err, "discovery failed")
}
