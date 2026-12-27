// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package v4_0_6

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

var tenantUpgEntries = []versions.UpgradeEntry{
	newMongoDBCatalogTable(mongodb.TableConnections, mongodb.ConnectionsDDL),
	newMongoDBCatalogTable(mongodb.TableMappings, mongodb.MappingsDDL),
	ensureInformationSchemaCharacterSetsTable(),
	populateInformationSchemaCharacterSets(),
	upgradeColumnCharsetView(),
	upgradeStatisticsCollationView(),
	upgradeProcesslistView(),
	upgradeColumnsDeclaredMetadataView(),
	upgradeStatisticsPrefixSubPartView(),
	constraintView("check_constraints", sysview.InformationSchemaCheckConstraintsDDL),
	constraintView("table_constraints", sysview.InformationSchemaTableConstraintsDDL),
	constraintView("referential_constraints", sysview.InformationSchemaReferentialConstraintsDDL),
	populateInformationSchemaCollations(),
	informationSchemaView("COLLATION_CHARACTER_SET_APPLICABILITY", sysview.InformationSchemaCollationCharacterSetApplicabilityDDL),
	informationSchemaView("COLUMN_STATISTICS", sysview.InformationSchemaColumnStatisticsDDL),
	upgradeColumnsDataTypeView(),
	constraintView("tables", sysview.InformationSchemaTablesDDL),
	upgradeKeyColumnUsage(),
	constraintView("views", sysview.InformationSchemaViewsDDL),
	constraintView("partitions", sysview.InformationSchemaPartitionsDDL),
	constraintView("schemata", sysview.InformationSchemaSchemataDDL),
}

// Previous versions installed KEY_COLUMN_USAGE as an empty catalog table.
// The catalog owns this placeholder. Never replace a populated relation.
func upgradeKeyColumnUsage() versions.UpgradeEntry {
	ddl := sysview.InformationSchemaKeyColumnUsageDDL
	replaceDDL := strings.Replace(ddl, "CREATE VIEW", "CREATE OR REPLACE VIEW", 1)
	entry := constraintView("key_column_usage", replaceDDL)
	entry.PreSql = "DROP TABLE IF EXISTS information_schema.key_column_usage"
	entry.CheckFunc = func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
		exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "key_column_usage")
		if err != nil || exists {
			return exists && (definition == ddl || definition == replaceDDL), err
		}
		present, err := versions.CheckTableDataExist(txn, accountID, "SELECT 1 FROM mo_catalog.mo_tables WHERE reldatabase = 'information_schema' AND relname = 'key_column_usage' AND relkind = 'r' LIMIT 1")
		if err != nil || !present {
			return false, err
		}
		return versions.CheckTableDataExist(txn, accountID, "SELECT 1 FROM information_schema.key_column_usage LIMIT 1")
	}
	return entry
}

// Refresh COLUMNS for tenants that already completed the previous v4.0.6 offset.
func upgradeColumnsDataTypeView() versions.UpgradeEntry {
	ddl := sysview.InformationSchemaColumnsDataTypeDDL()
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "COLUMNS",
		UpgType:   versions.MODIFY_VIEW,
		PreSql:    "DROP VIEW IF EXISTS information_schema.COLUMNS;",
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "columns")
			return exists && definition == ddl, err
		},
	}
}

func upgradeStatisticsPrefixSubPartView() versions.UpgradeEntry {
	ddl := sysview.InformationSchemaStatisticsPrefixSubPartDDL
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "STATISTICS",
		UpgType:   versions.MODIFY_VIEW,
		PreSql:    "DROP VIEW IF EXISTS information_schema.STATISTICS;",
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "statistics")
			return exists && definition == ddl, err
		},
	}
}

func upgradeColumnsDeclaredMetadataView() versions.UpgradeEntry {
	ddl := sysview.InformationSchemaColumnsDeclaredMetadataDDL()
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "COLUMNS",
		UpgType:   versions.MODIFY_VIEW,
		PreSql:    "DROP VIEW IF EXISTS information_schema.COLUMNS;",
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "columns")
			return exists && (definition == ddl || definition == sysview.InformationSchemaColumnsDataTypeDDL()), err
		},
	}
}

func upgradeProcesslistView() versions.UpgradeEntry {
	ddl := sysview.InformationSchemaProcesslistWithIDDDL
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "PROCESSLIST",
		UpgType:   versions.MODIFY_VIEW,
		PreSql:    "DROP VIEW IF EXISTS information_schema.PROCESSLIST;",
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "processlist")
			return exists && definition == ddl, err
		},
	}
}

func upgradeStatisticsCollationView() versions.UpgradeEntry {
	ddl := sysview.InformationSchemaStatisticsDDL
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "STATISTICS",
		UpgType:   versions.MODIFY_VIEW,
		PreSql:    "DROP VIEW IF EXISTS information_schema.STATISTICS;",
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "statistics")
			return exists && (definition == ddl || definition == sysview.InformationSchemaStatisticsPrefixSubPartDDL), err
		},
	}
}

func upgradeColumnCharsetView() versions.UpgradeEntry {
	ddl := sysview.InformationSchemaColumnsUTF8MB4DDL()
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "COLUMNS",
		UpgType:   versions.MODIFY_VIEW,
		PreSql:    "DROP VIEW IF EXISTS information_schema.COLUMNS;",
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			// The catalog stores the lowercase name of the system view.
			exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, "columns")
			return exists && (definition == ddl || definition == sysview.InformationSchemaColumnsDeclaredMetadataDDL() || definition == sysview.InformationSchemaColumnsDataTypeDDL()), err
		},
	}
}

func ensureInformationSchemaCharacterSetsTable() versions.UpgradeEntry {
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "CHARACTER_SETS",
		UpgType:   versions.CREATE_NEW_TABLE,
		UpgSql:    sysview.InformationSchemaCharacterSetsDDL,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			return versions.CheckTableDefinition(txn, accountID, sysview.InformationDBConst, "character_sets")
		},
	}
}

func populateInformationSchemaCharacterSets() versions.UpgradeEntry {
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "CHARACTER_SETS",
		UpgType:   versions.MODIFY_METADATA,
		PreSql: "DELETE FROM information_schema.CHARACTER_SETS " +
			"WHERE lower(CHARACTER_SET_NAME) IN ('binary','utf8','utf8mb4')",
		UpgSql: sysview.InformationSchemaCharacterSetsData,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			return versions.CheckTableDataExist(txn, accountID,
				"SELECT 1 FROM information_schema.CHARACTER_SETS "+
					"WHERE CHARACTER_SET_NAME = 'binary' AND DEFAULT_COLLATE_NAME = 'binary' AND MAXLEN = 1 "+
					"AND EXISTS (SELECT 1 FROM information_schema.CHARACTER_SETS "+
					"WHERE CHARACTER_SET_NAME = 'utf8' AND DEFAULT_COLLATE_NAME = 'utf8_bin' AND MAXLEN = 4) "+
					"AND EXISTS (SELECT 1 FROM information_schema.CHARACTER_SETS "+
					"WHERE CHARACTER_SET_NAME = 'utf8mb4' AND DEFAULT_COLLATE_NAME = 'utf8mb4_0900_ai_ci' AND MAXLEN = 4) "+
					"LIMIT 1")
		},
	}
}

func newMongoDBCatalogTable(name, ddl string) versions.UpgradeEntry {
	return versions.UpgradeEntry{
		Schema:    catalog.MO_CATALOG,
		TableName: name,
		UpgType:   versions.CREATE_NEW_TABLE,
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			return versions.CheckTableDefinition(txn, accountID, catalog.MO_CATALOG, name)
		},
	}
}

func populateInformationSchemaCollations() versions.UpgradeEntry {
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: "COLLATIONS",
		UpgType:   versions.MODIFY_METADATA,
		UpgSql:    sysview.InformationSchemaCollationsData,
		PreSql:    "DELETE FROM information_schema.COLLATIONS",
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			return versions.CheckTableDataExist(txn, accountID, informationSchemaCollationsCheckSQL())
		},
	}
}

func informationSchemaCollationsCheckSQL() string {
	if len(sysview.SupportedCollationDefinitions) == 0 {
		return "SELECT 1 WHERE FALSE"
	}

	conditions := make([]string, 0, len(sysview.SupportedCollationDefinitions))
	for _, collation := range sysview.SupportedCollationDefinitions {
		conditions = append(conditions, fmt.Sprintf(
			"COLLATION_NAME = '%s' AND CHARACTER_SET_NAME = '%s' AND ID = %d AND IS_DEFAULT = '%s' AND IS_COMPILED = '%s' AND SORTLEN = %d AND PAD_ATTRIBUTE = '%s'",
			collation.Name,
			collation.Charset,
			collation.ID,
			collation.IsDefault,
			collation.IsCompiled,
			collation.SortLen,
			collation.PadAttribute,
		))
	}

	checks := make([]string, 0, len(conditions))
	checks = append(checks, conditions[0])
	for _, condition := range conditions[1:] {
		checks = append(checks, fmt.Sprintf(
			"EXISTS (SELECT 1 FROM information_schema.COLLATIONS WHERE %s)", condition,
		))
	}
	return fmt.Sprintf("SELECT 1 FROM information_schema.COLLATIONS WHERE (SELECT COUNT(*) FROM information_schema.COLLATIONS) = %d AND %s LIMIT 1", len(sysview.SupportedCollationDefinitions), strings.Join(checks, " AND "))
}

func informationSchemaView(name, ddl string) versions.UpgradeEntry {
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: name,
		UpgType:   versions.CREATE_VIEW,
		UpgSql:    ddl,
		PreSql:    fmt.Sprintf("DROP VIEW IF EXISTS %s.%s;", sysview.InformationDBConst, name),
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			exists, definition, err := versions.CheckViewDefinition(txn, accountID,
				sysview.InformationDBConst, strings.ToLower(name))
			return exists && definition == ddl, err
		},
	}
}

func constraintView(name, ddl string) versions.UpgradeEntry {
	return versions.UpgradeEntry{
		Schema:    sysview.InformationDBConst,
		TableName: name,
		UpgType:   versions.MODIFY_VIEW,
		PreSql:    "DROP VIEW IF EXISTS information_schema." + name,
		UpgSql:    ddl,
		CheckFunc: func(txn executor.TxnExecutor, accountID uint32) (bool, error) {
			exists, definition, err := versions.CheckViewDefinition(txn, accountID, sysview.InformationDBConst, name)
			return exists && definition == ddl, err
		},
	}
}

// IncompleteTenantSchemas finds accounts created by an older CN after
// the cluster upgrade finished. create_version does not record the offset.
// The three views are absent from 4.2.9. Use one catalog query for healthy
// tenants and replay only idempotent information_schema entries for gaps.
func IncompleteTenantSchemas(txn executor.TxnExecutor, after int32) ([]int32, bool, error) {
	const batchSize = 16
	res, err := txn.Exec(fmt.Sprintf(`select a.account_id from mo_catalog.mo_account a
 left join mo_catalog.mo_tables t on t.account_id = a.account_id
 and t.reldatabase = 'information_schema' and t.relkind = 'v'
 and lower(t.relname) in ('check_constraints','collation_character_set_applicability','column_statistics')
 where a.account_id > %d
 group by a.account_id having count(distinct lower(t.relname)) < 3
 order by a.account_id limit %d`, after, batchSize), executor.StatementOption{})
	if err != nil {
		return nil, false, err
	}
	var ids []int32
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			ids = append(ids, vector.GetFixedAtWithTypeCheck[int32](cols[0], i))
		}
		return true
	})
	res.Close()
	return ids, len(ids) == batchSize, nil
}

// RepairTenantInformationSchema excludes unrelated migrations such as rebuilding
// generated user columns. Existing upgrade checks own each view and data set.
func RepairTenantInformationSchema(txn executor.TxnExecutor, id uint32) error {
	for _, entry := range tenantUpgEntries {
		if entry.Schema == sysview.InformationDBConst {
			if err := entry.Upgrade(txn, id); err != nil {
				return err
			}
		}
	}
	return nil
}
