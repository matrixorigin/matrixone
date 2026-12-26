// Copyright 2021 - 2022 Matrix Origin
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

package plan

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

const MO_CATALOG_DB_NAME = "mo_catalog"
const MO_DEFUALT_HOSTNAME = "localhost"
const INFORMATION_SCHEMA = "information_schema"
const SYSMOCATALOGPITR = "sys_mo_catalog_pitr"

func buildShowCreateDatabase(stmt *tree.ShowCreateDatabase,
	ctx CompilerContext) (*Plan, error) {

	var err error
	var snapshot *Snapshot
	var snapshotSpec string
	if stmt.AtTsExpr != nil {
		if snapshot, err = getTimeStampByTsHint(ctx, stmt.AtTsExpr); err != nil {
			return nil, err
		}
		snapshotSpec = showSnapshotSpec(stmt.AtTsExpr, snapshot)
	}

	name, err := databaseIsValid(getSuitableDBName("", stmt.Name), ctx, snapshot)
	if err != nil {
		return nil, err
	}
	if snapshot != nil && snapshot.ExtraInfo != nil {
		databaseID, err := ctx.GetDatabaseId(name, snapshot)
		if err != nil {
			return nil, err
		}
		if err = ValidateSnapshotDatabaseScope(snapshot, name, databaseID); err != nil {
			return nil, err
		}
	}

	if sub, err := ctx.GetSubscriptionMeta(name, snapshot); err != nil {
		return nil, err
	} else if sub != nil {
		accountId, err := ctx.GetAccountId()
		if err != nil {
			return nil, err
		}
		// get data from schema
		//sql := fmt.Sprintf("SELECT md.datname as `Database` FROM %s.mo_database md WHERE md.datname = '%s'", MO_CATALOG_DB_NAME, stmt.Name)
		sql := fmt.Sprintf("SELECT md.datname as `Database`,dat_createsql as `Create Database` FROM %s.mo_database %s md WHERE md.datname = '%s' and account_id=%d", MO_CATALOG_DB_NAME, snapshotSpec, stmt.Name, accountId)
		return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_CREATEDATABASE)
	}

	if DatabaseDefaultsEnabled(ctx.GetProcess().GetService()) && !DatabaseDefaultsSystemDatabase(name) {
		accountID, err := ctx.GetAccountId()
		if err != nil {
			return nil, err
		}
		if snapshot != nil && snapshot.Tenant != nil {
			accountID = snapshot.Tenant.TenantID
		}
		defaults, err := GetDatabaseDefaults(ctx, name, snapshot)
		if err != nil {
			return nil, err
		}
		if defaults == nil || defaults.Version == 0 {
			fallback, err := databaseServerCollation(ctx)
			if err != nil {
				return nil, err
			}
			defaults, err = NormalizeDatabaseDefaults(ctx.GetContext(), nil, fallback)
			if err != nil {
				return nil, err
			}
		}
		createSQL := "CREATE DATABASE " + sqlquote.Ident(name) + " CHARACTER SET " + defaults.CharacterSet + " COLLATE " + defaults.Collation
		sql := fmt.Sprintf("SELECT md.datname AS `Database`, %s AS `Create Database` FROM mo_catalog.mo_database %s md WHERE md.account_id = %d AND md.datname = %s",
			sqlquote.String(createSQL), snapshotSpec, accountID, sqlquote.String(name))
		return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_CREATEDATABASE)
	}

	sqlStr := "SELECT \"%s\" AS `Database`, \"%s\" AS `Create Database`"
	createSql := fmt.Sprintf("CREATE DATABASE `%s`", name)
	sqlStr = fmt.Sprintf(sqlStr, name, createSql)

	return returnByRewriteSQL(ctx, sqlStr, plan.DataDefinition_SHOW_CREATEDATABASE)
}

// mysqldump emits ordinary INSERTs for sequence storage rows, which cannot
// restore allocation state. It requests SHOW FIELDS even with --no-create-info.
func checkSequenceDump(ctx CompilerContext, def *TableDef) error {
	if def.TableType == catalog.SystemSequenceRel {
		if client, ok := ctx.(interface{ ClientProgramName() string }); ok && client.ClientProgramName() == "mysqldump" {
			return moerr.NewNotSupported(ctx.GetContext(), "mysqldump cannot preserve sequence state; use mo-dump instead")
		}
	}
	return nil
}

func buildShowCreateTable(stmt *tree.ShowCreateTable, ctx CompilerContext) (*Plan, error) {
	var err error
	tblName := stmt.Name.GetTableName()
	dbName := stmt.Name.GetDBName()

	var snapshot *Snapshot
	if stmt.AtTsExpr != nil {
		if snapshot, err = getTimeStampByTsHint(ctx, stmt.AtTsExpr); err != nil {
			return nil, err
		}
	}

	dbName, err = databaseIsValid(getSuitableDBName(dbName, ""), ctx, snapshot)
	if err != nil {
		return nil, err
	}

	// check if the database is a subscription
	sub, err := ctx.GetSubscriptionMeta(dbName, snapshot)
	if err != nil {
		return nil, err
	}
	if sub != nil {
		if sub.QueryDefinition != "" {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "SHOW CREATE TABLE for a query publication")
		}
		if !pubsub.InSubMetaTables(sub, tblName) {
			return nil, moerr.NewInternalErrorNoCtxf("table %s not found in publication %s", tblName, sub.Name)
		}

		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	obj, tableDef, err := ctx.Resolve(dbName, tblName, snapshot, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}
	if err = ValidateSnapshotScope(snapshot, dbName, tblName, tableDef.DbId, SnapshotTableID(tableDef)); err != nil {
		return nil, err
	}
	if err = checkShowRewriteMetadata(ctx, stmt.RewriteOption, dbName, tblName, tableDef,
		snapshot == nil && sub == nil && obj.GetPubInfo() == nil); err != nil {
		return nil, err
	}
	if err = checkSequenceDump(ctx, tableDef); err != nil {
		return nil, err
	}
	if IsPropertyGraph(tableDef) {
		// Like a view, a graph answers SHOW CREATE TABLE with its own statement.
		name := tree.NewTableName(tree.Identifier(tblName), tree.ObjectNamePrefix{SchemaName: tree.Identifier(dbName), ExplicitSchema: true}, nil)
		return buildShowCreatePropertyGraph(&tree.ShowCreatePropertyGraph{Name: name}, snapshot, ctx)
	}
	if tableDef.TableType == catalog.SystemViewRel {
		var newStmt *tree.ShowCreateView
		if stmt.Name.NumParts == 1 {
			newStmt = tree.NewShowCreateView(tree.NewUnresolvedObjectName(tblName))
		} else if stmt.Name.NumParts == 2 {
			newStmt = tree.NewShowCreateView(tree.NewUnresolvedObjectName(dbName, tblName))
		}
		if stmt.AtTsExpr != nil {
			newStmt.AtTsExpr = stmt.AtTsExpr
		}

		return buildShowCreateView(newStmt, ctx)
	}

	if tableDef.IsTemporary {
		// If it is a temporary table, we need to show the original table name.
		// We copy the tableDef to avoid modifying the cache.
		newTableDef := *tableDef
		newTableDef.Name = tblName
		tableDef = &newTableDef
	}
	if sub == nil && tableDef.TblId != 0 {
		// SHOW CREATE owns the local source table, its snapshot, and the compiler
		// catalog context. Normalize legacy visibility before formatting while
		// leaving subscription definitions to their publisher-provided metadata.
		tableDef = DeepCopyTableDef(tableDef, true)
		if err = reconcileIndexVisibility(ctx, tableDef.TblId, tableDef, snapshot); err != nil {
			return nil, err
		}
	}

	// The render itself observes every foreign-key parent it renders
	// (review 6098082745): rendering through the dependency-observant entry
	// captures those identities from the same successful catalog lookups
	// that supplied the REFERENCES clauses, so the captured set can never
	// diverge from the rendered spellings and no second resolution runs.
	var ddlStr string
	var fkParentRefs []*ObjectRef
	var dbDefaultRef *ObjectRef
	if tableDef.TableType == catalog.SystemSequenceRel {
		if tableDef.Createsql == "" {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "sequence %s.%s has no create statement", dbName, tblName)
		}
		ddlStr = tableDef.Createsql
	} else {
		ddlStr, _, fkParentRefs, dbDefaultRef, err = ConstructCreateTableSQLWithDependencies(ctx, tableDef, snapshot)
		if err != nil {
			return nil, err
		}
	}

	sql := "SELECT %s AS `Table`, %s AS `Create Table`"
	sql = fmt.Sprintf(sql, formatStrLit(tblName), formatStrLit(ddlStr))

	result, err := returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_CREATETABLE)
	if err != nil {
		return nil, err
	}
	// The literal rewrite never scans t, so PREPARE would otherwise capture no
	// dependency and a cross-session alteration or snapshot loss could not
	// invalidate a warmed handle (#33353). The snapshot-qualified ref keeps the
	// historical identity immutable while the plan still revalidates the named
	// snapshot itself. The foreign-key parents observed by the render join the
	// capture set here (review 6098082745): appendPrepareSchemas deduplicates
	// repeated parents and keeps subscription parents carrying the
	// revalidation resolver's subscription identity.
	setShowMetadataDependencies(result.GetQuery(), obj, tableDef, fkParentRefs, false, snapshot)
	if dbDefaultRef != nil {
		// The rendered table-level charset spelling read this database's
		// defaults row: keep prepared reuse coupled to that exact catalog
		// input (review 6099442104).
		result.GetQuery().CatalogDependencies = appendPrepareSchemas(result.GetQuery().CatalogDependencies, dbDefaultRef)
	}
	return result, nil
}

// buildShowCreateView
func buildShowCreateView(stmt *tree.ShowCreateView, ctx CompilerContext) (*Plan, error) {
	var err error
	tblName := stmt.Name.GetTableName()
	dbName := stmt.Name.GetDBName()

	var snapshot *Snapshot
	if stmt.AtTsExpr != nil {
		if snapshot, err = getTimeStampByTsHint(ctx, stmt.AtTsExpr); err != nil {
			return nil, err
		}
	}

	dbName, err = databaseIsValid(getSuitableDBName(dbName, ""), ctx, snapshot)
	if err != nil {
		return nil, err
	}

	if sub, err := ctx.GetSubscriptionMeta(dbName, snapshot); err == nil && sub != nil && sub.QueryDefinition != "" {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "SHOW CREATE VIEW for a query publication")
	}

	obj, tableDef, err := ctx.Resolve(dbName, tblName, snapshot, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil || tableDef.TableType != catalog.SystemViewRel {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "show view '%s' is not a valid view", tblName)
	}
	if err = ValidateSnapshotScope(snapshot, dbName, tblName, tableDef.DbId, SnapshotTableID(tableDef)); err != nil {
		return nil, err
	}
	var viewStr string
	if tableDef.TableType == catalog.SystemViewRel {
		viewStr = tableDef.ViewSql.View
	}

	var viewData ViewData
	err = json.Unmarshal([]byte(viewStr), &viewData)
	if err != nil {
		return nil, err
	}

	sqlStr := showCreateViewSQL(tblName, viewData.Stmt)

	// logutil.Info(sqlStr)

	result, err := returnByRewriteSQL(ctx, sqlStr, plan.DataDefinition_SHOW_CREATETABLE)
	if err != nil {
		return nil, err
	}
	// The stored definition is materialized as a literal, so the plan itself
	// cannot recover the view identity. Capture the resolved target for
	// EXECUTE-time invalidation, exactly as SHOW COLUMNS does (#33353).
	setShowMetadataDependencies(result.GetQuery(), obj, tableDef, nil, false, snapshot)
	return result, nil
}

// showCreateViewSQL returns the rewrite query for SHOW CREATE VIEW. The view
// name and its stored definition are quoted as SQL string literals so that
// the result is the stored text byte for byte, backslashes included.
func showCreateViewSQL(viewName, viewStmt string) string {
	return fmt.Sprintf(
		"select %s as `View`, %s as `Create View`, 'utf8mb4' as `character_set_client`, 'utf8mb4_general_ci' as `collation_connection`",
		formatStrLit(viewName), formatStrLit(viewStmt))
}

func buildShowDatabases(stmt *tree.ShowDatabases, ctx CompilerContext) (*Plan, error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	ddlType := plan.DataDefinition_SHOW_DATABASES

	var sql string
	snapshotSpec := ""

	var snapshot *Snapshot
	if stmt.AtTsExpr != nil {
		if snapshot, err = getTimeStampByTsHint(ctx, stmt.AtTsExpr); err != nil {
			return nil, err
		}
		if stmt.AtTsExpr.Type == tree.ATTIMESTAMPSNAPSHOT {
			accountId = snapshot.Tenant.TenantID
		}
		snapshotSpec = showSnapshotSpec(stmt.AtTsExpr, snapshot)
		if snapshot.ExtraInfo != nil {
			switch snapshot.ExtraInfo.Level {
			case tree.SNAPSHOTLEVELDATABASE.String():
				snapshotSpec = fmt.Sprintf("{MO_TS = %d}", snapshot.TS.PhysicalTime)
			case tree.SNAPSHOTLEVELTABLE.String():
				return nil, moerr.NewInternalErrorf(ctx.GetContext(), "table-level snapshot(%s) cannot list databases", snapshot.ExtraInfo.Name)
			}
		}

	}

	// Any account should show database MO_CATALOG_DB_NAME
	accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and datname = '%s')", accountId, MO_CATALOG_DB_NAME)
	sql = fmt.Sprintf("SELECT datname `Database` FROM %s.mo_database %s WHERE (%s)", MO_CATALOG_DB_NAME, snapshotSpec, accountClause)
	if snapshot != nil && snapshot.ExtraInfo != nil && snapshot.ExtraInfo.Level == tree.SNAPSHOTLEVELDATABASE.String() {
		sql += fmt.Sprintf(" and dat_id = %d", snapshot.ExtraInfo.ObjId)
	}
	sql += fmt.Sprintf(" ORDER BY %s", catalog.SystemDBAttr_Name)

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	if stmt.Like != nil {
		// append filter [AND datname like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("datname")
		return returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowSequences(stmt *tree.ShowSequences, ctx CompilerContext) (*Plan, error) {
	// snapshot to fix
	dbName, err := databaseIsValid(stmt.DBName, ctx, nil)
	if err != nil {
		return nil, err
	}

	ddlType := plan.DataDefinition_SHOW_SEQUENCES

	sql := fmt.Sprintf("SELECT %s.mo_tables.relname AS `Names`, mo_show_visible_bin(%s.mo_columns.atttyp, 2) AS 'Data Type' FROM %s.mo_tables LEFT JOIN %s.mo_columns ON %s.mo_tables.rel_id = %s.mo_columns.att_relname_id WHERE %s.mo_tables.relkind = '%s' AND %s.mo_tables.reldatabase = '%s' AND %s.mo_columns.attname = '%s'", MO_CATALOG_DB_NAME,
		MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, catalog.SystemSequenceRel, MO_CATALOG_DB_NAME, dbName, MO_CATALOG_DB_NAME, Sequence_cols_name[0])

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowTables(stmt *tree.ShowTables, ctx CompilerContext) (*Plan, error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	if stmt.Open {
		return nil, moerr.NewNYIf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
	}

	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	var snapshot *Snapshot
	snapshotSpec := ""
	if stmt.AtTsExpr != nil {
		if snapshot, err = getTimeStampByTsHint(ctx, stmt.AtTsExpr); err != nil {
			return nil, err
		}
		if stmt.AtTsExpr.Type == tree.ATTIMESTAMPSNAPSHOT {
			accountId = snapshot.Tenant.TenantID
		}
		snapshotSpec = showSnapshotSpec(stmt.AtTsExpr, snapshot)

	}

	dbName, err := databaseIsValid(stmt.DBName, ctx, snapshot)
	if err != nil {
		return nil, err
	}
	if snapshot != nil && snapshot.ExtraInfo != nil {
		databaseID, err := ctx.GetDatabaseId(dbName, snapshot)
		if err != nil {
			return nil, err
		}
		if err = ValidateSnapshotDatabaseScope(snapshot, dbName, databaseID); err != nil {
			return nil, err
		}
	}

	var tableType string
	if stmt.Full {
		tableType = fmt.Sprintf(", case relkind when 'v' then 'VIEW' when '%s' then 'CLUSTER TABLE' else 'BASE TABLE' end as Table_type", catalog.SystemClusterRel)
	}

	subName := dbName
	sub, err := ctx.GetSubscriptionMeta(dbName, snapshot)
	if err != nil {
		return nil, err
	}
	if sub != nil {
		if sub.QueryDefinition != "" {
			return buildShowQueryPublicationTables(stmt, ctx, sub)
		}
		accountId = uint32(sub.AccountId)
		dbName = sub.DbName
		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	var sql string
	mustShowTable := "relname = 'mo_database' or relname = 'mo_tables' or relname = 'mo_columns'"
	clusterTable := fmt.Sprintf(" or relkind = '%s'", catalog.SystemClusterRel)
	accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and (%s))", accountId, mustShowTable+clusterTable)
	sql = fmt.Sprintf("SELECT relname as `Tables_in_%s` %s FROM %s.mo_tables %s WHERE reldatabase = '%s' and relname != '%s' and not startswith(relname, '%s') and %s and %s and relname != '%s' and relkind != '%s' and (%s)",
		subName, tableType, MO_CATALOG_DB_NAME, snapshotSpec, dbName, catalog.MOAutoIncrTable, catalog.IndexTableNamePrefix, catalog.NonIndexRelationSQLPredicate(""), catalog.NonTemporaryTableSQLPredicate(""), catalog.MO_ACCOUNT_LOCK, catalog.SystemPartitionRel, accountClause)

	// Historical rows cannot be matched against current object grants. A
	// subscription is admitted by subscriber-local broad authorization and keeps
	// the publication allowlist below instead of using publisher role/object IDs.
	// Trusted internal discovery also runs during bootstrap, before the role and
	// privilege catalogs exist. It already bypasses frontend authorization.
	// Below protocol 41 the frontend keeps the existing database-level gate.
	// Do not narrow its full inherited-role authorization with legacy role SQL.
	if stmt.AtTsExpr == nil && sub == nil && !defines.IsInternalExecutor(ctx.GetContext()) &&
		requireCurrentRolesProtocol(ctx.GetContext(), ctx.GetProcess()) == nil {
		sql = sysview.MetadataVisibilityCTE(defines.MORPCVersion41) + sql
		sql += fmt.Sprintf(" and (EXISTS (SELECT 1 FROM __mo_visible_tables visible WHERE visible.account_id = mo_tables.account_id AND visible.rel_id = mo_tables.rel_id) or (account_id = 0 and (%s)))", mustShowTable+clusterTable)
	}

	sql += showSubscriptionTablePredicate(sub)
	if sub != nil {
		// mo-dump treats every SHOW TABLES row in a subscription as an ordinary table.
		sql += fmt.Sprintf(" and relkind != '%s'", catalog.SystemSequenceRel)
	}

	// Order by relname
	sql += fmt.Sprintf(" ORDER BY %s", catalog.SystemRelAttr_Name)

	ddlType := plan.DataDefinition_SHOW_TABLES

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	if stmt.Like != nil {
		// append filter [AND relname like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("relname")
		return returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowTableNumber(stmt *tree.ShowTableNumber, ctx CompilerContext) (*Plan, error) {
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	// snapshot to fix
	var snapshot *Snapshot
	dbName, err := databaseIsValid(stmt.DbName, ctx, snapshot)
	if err != nil {
		return nil, err
	}

	subName := dbName
	sub, err := ctx.GetSubscriptionMeta(dbName, snapshot)
	if err != nil {
		return nil, err
	}
	if sub != nil {
		if sub.QueryDefinition != "" {
			return buildShowQueryPublicationTableNumber(ctx, sub)
		}
		accountId = uint32(sub.AccountId)
		dbName = sub.DbName
		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	mustShowTable := "relname = 'mo_database' or relname = 'mo_tables' or relname = 'mo_columns'"
	clusterTable := fmt.Sprintf(" or relkind = '%s'", catalog.SystemClusterRel)
	accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and (%s))", accountId, mustShowTable+clusterTable)
	sql := fmt.Sprintf("SELECT count(relname) `Number of tables in %s` FROM %s.mo_tables WHERE reldatabase = '%s' and relname != '%s' and not startswith(relname, '%s') and %s and %s and relname != '%s' and (%s)",
		subName, MO_CATALOG_DB_NAME, dbName, catalog.MOAutoIncrTable, catalog.IndexTableNamePrefix, catalog.NonIndexRelationSQLPredicate(""), catalog.NonTemporaryTableSQLPredicate(""), catalog.MO_ACCOUNT_LOCK, accountClause)

	sql += showSubscriptionTablePredicate(sub)

	ddlType := plan.DataDefinition_SHOW_TABLES
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func showSubscriptionTablePredicate(sub *SubscriptionMeta) string {
	if sub == nil {
		return ""
	}
	if sub.Tables == pubsub.TableAll {
		// Keep the database-level presentation unchanged.
		return fmt.Sprintf(" and relkind != '%s'", catalog.SystemViewRel)
	}
	return fmt.Sprintf(" and relname in (%s)", pubsub.AddSingleQuotesJoin(strings.Split(sub.Tables, pubsub.Sep)))
}

func buildShowColumnNumber(stmt *tree.ShowColumnNumber, ctx CompilerContext) (*Plan, error) {
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	// snapshot to fix
	dbName, err := databaseIsValid(getSuitableDBName(stmt.Table.GetDBName(), stmt.DbName), ctx, nil)
	if err != nil {
		return nil, err
	}

	tblName := string(stmt.Table.ToTableName().ObjectName)
	if sub, err := ctx.GetSubscriptionMeta(dbName, nil); err == nil && sub != nil && sub.QueryDefinition != "" {
		return buildShowQueryPublicationColumnNumber(ctx, sub, tblName)
	}
	obj, tableDef, err := ctx.Resolve(dbName, tblName, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}

	ddlType := plan.DataDefinition_SHOW_COLUMNS
	var sql string

	var sub *SubscriptionMeta
	if obj.PubInfo != nil {
		accountId = uint32(obj.PubInfo.GetTenantId())
		dbName = obj.SchemaName
		sub = &SubscriptionMeta{
			AccountId: obj.PubInfo.GetTenantId(),
		}
		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	var dependencies []*ObjectRef
	var dependsOnUdf bool
	if isUserViewMetadata(dbName, tableDef) {
		var columns []*ColDef
		columns, dependencies, dependsOnUdf, err = describeViewForMetadata(ctx, tableDef, obj, accountId)
		if err != nil {
			return nil, err
		}
		count := 0
		for _, column := range columns {
			if !column.Hidden {
				count++
			}
		}
		sql = fmt.Sprintf("SELECT CAST(%d AS BIGINT) AS %s", count, sqlquote.Ident("Number of columns in "+tblName))
	} else if accountId == catalog.System_Account {
		mustShowTable := "att_relname = 'mo_database' or att_relname = 'mo_tables' or att_relname = 'mo_columns'"
		clusterTable := ""
		if util.TableIsClusterTable(tableDef.GetTableType()) {
			clusterTable = fmt.Sprintf(" or att_relname = '%s'", tblName)
		}
		accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and (%s))", accountId, mustShowTable+clusterTable)
		sql = "SELECT count(attname) `Number of columns in %s` FROM %s.mo_columns WHERE att_database = '%s' AND att_relname = '%s' AND (%s) AND att_is_hidden = 0"
		sql = fmt.Sprintf(sql, tblName, MO_CATALOG_DB_NAME, dbName, tblName, accountClause)
	} else {
		sql = "SELECT count(attname) `Number of columns in %s` FROM %s.mo_columns WHERE att_database = '%s' AND att_relname = '%s'AND att_is_hidden = 0"
		sql = fmt.Sprintf(sql, tblName, MO_CATALOG_DB_NAME, dbName, tblName)
	}

	result, err := returnByRewriteSQL(ctx, sql, ddlType)
	if err != nil {
		return nil, err
	}
	setShowMetadataDependencies(result.GetQuery(), obj, tableDef, dependencies, dependsOnUdf, nil)
	return result, nil
}

func buildShowTableValues(stmt *tree.ShowTableValues, ctx CompilerContext) (*Plan, error) {
	dbName, err := databaseIsValid(getSuitableDBName(stmt.Table.GetDBName(), stmt.DbName), ctx, nil)
	if err != nil {
		return nil, err
	}

	tblName := string(stmt.Table.ToTableName().ObjectName)
	obj, tableDef, err := ctx.Resolve(dbName, tblName, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}

	if obj.PubInfo != nil {
		sub := &SubscriptionMeta{
			AccountId: obj.PubInfo.GetTenantId(),
		}
		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	columns := tableDef.Cols
	var dependencies []*ObjectRef
	var dependsOnUdf bool
	if isUserViewMetadata(dbName, tableDef) {
		accountID, accountErr := ctx.GetAccountId()
		if accountErr != nil {
			return nil, accountErr
		}
		if obj.PubInfo != nil {
			accountID = uint32(obj.PubInfo.TenantId)
		}
		columns, dependencies, dependsOnUdf, err = describeViewForMetadata(ctx, tableDef, obj, accountID)
		if err != nil {
			return nil, err
		}
	}

	projections := make([]string, 0, 2*len(columns))
	isAllNull := true
	for _, col := range columns {
		if col.Hidden {
			continue
		}
		for _, aggregate := range []string{"max", "min"} {
			expr := aggregate + "(" + sqlquote.Ident(col.Name) + ")"
			if types.T(col.GetTyp().Id) == types.T_json {
				expr = "null"
			} else {
				isAllNull = false
			}
			projections = append(projections, expr+" AS "+sqlquote.Ident(aggregate+"("+col.Name+")"))
		}
	}
	sql := "SELECT " + strings.Join(projections, ", ") + " FROM " + sqlquote.Ident(dbName) + "." + sqlquote.Ident(tblName)
	if isAllNull {
		sql += " LIMIT 1"
	}
	result, err := returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_TARGET)
	if err != nil {
		return nil, err
	}
	setShowMetadataDependencies(result.GetQuery(), obj, tableDef, dependencies, dependsOnUdf, nil)
	return result, nil
}

func isUserViewMetadata(database string, def *TableDef) bool {
	return def.ViewSql != nil && def.ViewSql.View != "" &&
		!slices.Contains(catalog.SystemDatabases, strings.ToLower(database))
}

// setShowMetadataDependencies records the resolved target of a rewritten SHOW
// plan so PREPARE captures its identity for EXECUTE-time invalidation. The
// rewritten SELECT (a literal for SHOW CREATE, catalog scans for SHOW COLUMNS
// and SHOW INDEX) does not scan the target itself, so dependency collection has
// no scan to recover the object. snapshot is the qualifier the builder resolved
// the target under: a snapshot-qualified ref is immutable history, while an
// ordinary ref must revalidate the live table.
func setShowMetadataDependencies(query *Query, obj *ObjectRef, def *TableDef, dependencies []*ObjectRef, dependsOnUdf bool, snapshot *Snapshot) {
	query.CatalogDependencies = appendPrepareSchemas(query.CatalogDependencies, dependencies...)
	// Include ordinary targets too: replacing a table with a View changes the
	// metadata row source, not just the values stored in the catalog.
	query.CatalogDependencies = appendPrepareSchemas(query.CatalogDependencies, prepareSchemaRefWithSnapshot(obj, def, snapshot))
	query.ViewMetadataDependsOnUdf = query.ViewMetadataDependsOnUdf || dependsOnUdf
}

// descColumnLikeInstaller installs the DESCRIBE <table> <col> shortcut's
// derived LIKE predicate for the current build and returns the undo function.
// The derived comparison never survives the build: the frontend reuses the
// saved prepared AST (computation_wrapper.go, mysql_cmd_executor.go), and a
// persisted derived LIKE would keep the first build's stored spelling and
// skip re-derivation on replan. Restoring the authored statement makes every
// plan regenerate the predicate from the current column spelling.
func descColumnLikeInstaller(stmt *tree.ShowColumns, pattern string) func() {
	savedLike := stmt.Like
	stmt.Like = tree.NewComparisonExpr(tree.LIKE, nil, tree.NewNumVal(pattern, pattern, false, tree.P_char))
	return func() {
		stmt.Like = savedLike
	}
}

func buildShowColumns(stmt *tree.ShowColumns, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	dbName, err := databaseIsValid(getSuitableDBName(stmt.Table.GetDBName(), stmt.DBName), ctx, nil)
	if err != nil {
		return nil, err
	}

	tblName := string(stmt.Table.ToTableName().ObjectName)
	if sub, err := ctx.GetSubscriptionMeta(dbName, nil); err == nil && sub != nil && sub.QueryDefinition != "" {
		return buildShowQueryPublicationColumns(stmt, ctx, sub, tblName, isPrepareStmt)
	}
	obj, tableDef, err := ctx.Resolve(dbName, tblName, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}
	if err = checkShowRewriteMetadata(ctx, stmt.RewriteOption, dbName, tblName, tableDef, obj.GetPubInfo() == nil); err != nil {
		return nil, err
	}
	if err = checkSequenceDump(ctx, tableDef); err != nil {
		return nil, err
	}
	catalogTblName := tblName
	if tableDef.IsTemporary {
		catalogTblName = tableDef.Name
	}

	colIdToOriginName := make(map[uint64]string)
	colNameToOriginName := make(map[string]string)
	for _, col := range tableDef.Cols {
		if col.Hidden {
			continue
		}
		colNameOrigin := col.GetOriginCaseName()
		colIdToOriginName[col.ColId] = colNameOrigin
		colNameToOriginName[col.Name] = colNameOrigin
	}

	// DESCRIBE tbl col_name is MySQL's shortcut for SHOW COLUMNS FROM tbl
	// LIKE 'col_name': reuse the LIKE filter returnByLikeAndSQL composes.
	// An exact column keeps its stored case via the origin-name map, so
	// `desc tbl mixcase` still finds `MixCase`; anything else preserves the
	// argument's original spelling so %/_ patterns match exactly like the
	// equivalent public SHOW COLUMNS ... LIKE, and a missing name yields
	// the empty set. The literal is the parser's own value-level string
	// literal (NumVal/P_char), never spliced SQL text.
	// DESCRIBE tbl col_name keeps the physical catalog map as the authority
	// for ordinary targets. User views are excluded here: their rows come
	// from the live logical description resolved (and subscription-bound)
	// further below, which must also own the filter's exact-name spelling
	// even when the physical map still hits with a stale stored origin
	// (#32197 review F1/F2).
	if stmt.ColName != nil && stmt.Like == nil && stmt.Where == nil &&
		!isUserViewMetadata(dbName, tableDef) {
		pattern := stmt.ColName.ColNameOrigin()
		if origin, ok := colNameToOriginName[stmt.ColName.ColName()]; ok {
			pattern = origin
		} else if origin, ok := colNameToOriginName[pattern]; ok {
			pattern = origin
		}
		defer descColumnLikeInstaller(stmt, pattern)()
	}

	var sub *SubscriptionMeta
	if obj.PubInfo != nil {
		dbName = obj.SchemaName
		accountId = uint32(obj.PubInfo.GetTenantId())
		sub = &SubscriptionMeta{
			AccountId: obj.PubInfo.GetTenantId(),
		}
		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	var keyStr string
	if tableDef.Pkey != nil || len(tableDef.Fkeys) != 0 || len(tableDef.Indexes) != 0 {
		keyStr += "case"
		if tableDef.Pkey != nil {
			for _, name := range tableDef.Pkey.Names {
				name = colNameToOriginName[name]
				keyStr += " when col.attname = "
				keyStr += sqlquote.String(name)
				keyStr += " then 'PRI'"
			}
		}
		if len(tableDef.Fkeys) != 0 {

			for _, fk := range tableDef.Fkeys {
				for _, colId := range fk.Cols {
					keyStr += " when col.attname = "
					keyStr += sqlquote.String(colIdToOriginName[colId])
					keyStr += " then 'MUL'"
				}
			}
		}
		if tableDef.Indexes != nil {
			for _, indexDef := range tableDef.Indexes {
				if indexDef == nil {
					continue
				}
				name := colNameToOriginName[indexDef.Parts[0]]
				if indexDef.Unique {
					if isPrimaryKey(tableDef, indexDef.Parts) {
						for _, name = range indexDef.Parts {
							name = colNameToOriginName[name]
							keyStr += " when col.attname = "
							keyStr += sqlquote.String(name)
							keyStr += " then 'PRI'"
						}
					} else if isMultiplePriKey(indexDef) {
						keyStr += " when col.attname = "
						keyStr += sqlquote.String(name)
						keyStr += " then 'MUL'"
					} else {
						keyStr += " when col.attname = "
						keyStr += sqlquote.String(name)
						keyStr += " then 'UNI'"
					}
				} else {
					keyStr += " when col.attname = "
					keyStr += sqlquote.String(name)
					keyStr += " then 'MUL'"
				}
			}
		}
		keyStr += " else '' END as `Key`"
	} else {
		keyStr = "'' as `Key`"
	}

	ddlType := plan.DataDefinition_SHOW_COLUMNS
	showColumnsCollation := "case internal_column_character_set(col.atttyp) " +
		"WHEN 0 then 'utf8_general_ci' " +
		"WHEN 1 then 'utf8mb4_bin' " +
		"WHEN 3 then 'utf8mb4_general_ci' " +
		"WHEN 4 then 'utf8_unicode_ci' " +
		"WHEN 5 then 'utf8mb4_unicode_ci' " +
		"else NULL end"
	if DatabaseDefaultsEnabled(ctx.GetProcess().GetService()) {
		showColumnsCollation = sysview.ShowColumnCollationSQL("col.atttyp")
	}

	var sql string
	if accountId == catalog.System_Account {
		mustShowTable := "col.att_relname = 'mo_database' or col.att_relname = 'mo_tables' or col.att_relname = 'mo_columns'"
		clusterTable := ""
		if util.TableIsClusterTable(tableDef.GetTableType()) {
			clusterTable = fmt.Sprintf(" or col.att_relname = %s", sqlquote.String(catalogTblName))
		}
		accountClause := fmt.Sprintf("col.account_id = %v or (col.account_id = 0 and (%s))", accountId, mustShowTable+clusterTable)
		sql = "SELECT col.attname `Field`, CASE WHEN LENGTH(col.attr_enum) > 0 THEN mo_show_visible_bin_enum(col.atttyp, col.attr_enum) ELSE mo_show_visible_bin(col.atttyp, 3) END AS `Type`, iff(col.attnotnull = 0, 'YES', 'NO') `Null`, %s, mo_show_visible_bin(col.att_default, 4) `Default`, CASE WHEN tbl.relkind = 'r' and col.att_is_auto_increment = 1 THEN 'auto_increment' WHEN col.attr_has_generated = 1 THEN mo_show_visible_bin(col.attr_generated, 6) WHEN length(mo_show_visible_bin(col.att_default, 7)) > 0 THEN 'DEFAULT_GENERATED' ELSE '' END AS `Extra`,  col.att_comment `Comment` FROM %s.mo_columns col left join %s.mo_tables tbl ON col.att_relname_id = tbl.rel_id WHERE col.att_database = %s AND col.att_relname = %s AND (%s) AND col.att_is_hidden = 0 ORDER BY col.attnum"
		if stmt.Full {
			sql = "SELECT col.attname `Field`, CASE WHEN LENGTH(col.attr_enum) > 0 THEN mo_show_visible_bin_enum(col.atttyp, col.attr_enum) ELSE mo_show_visible_bin(col.atttyp, 3) END AS `Type`, " + showColumnsCollation + " `Collation`, iff(col.attnotnull = 0, 'YES', 'NO') `Null`, %s, mo_show_visible_bin(col.att_default, 4) `Default`, CASE WHEN tbl.relkind = 'r' and col.att_is_auto_increment = 1 THEN 'auto_increment' WHEN col.attr_has_generated = 1 THEN mo_show_visible_bin(col.attr_generated, 6) WHEN length(mo_show_visible_bin(col.att_default, 7)) > 0 THEN 'DEFAULT_GENERATED' ELSE '' END AS `Extra`,'select,insert,update,references' `Privileges`, col.att_comment `Comment` FROM %s.mo_columns col left join %s.mo_tables tbl ON col.att_relname_id = tbl.rel_id WHERE col.att_database = %s AND col.att_relname = %s AND (%s) AND col.att_is_hidden = 0 ORDER BY col.attnum"
		}
		sql = fmt.Sprintf(sql, keyStr, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, sqlquote.String(dbName), sqlquote.String(catalogTblName), accountClause)
	} else {
		sql = "SELECT col.attname `Field`, CASE WHEN LENGTH(col.attr_enum) > 0 THEN mo_show_visible_bin_enum(col.atttyp, col.attr_enum) ELSE mo_show_visible_bin(col.atttyp, 3) END AS `Type`, iff(col.attnotnull = 0, 'YES', 'NO') `Null`, %s, mo_show_visible_bin(col.att_default, 4) `Default`, CASE WHEN col.att_is_auto_increment = 1 THEN 'auto_increment' WHEN col.attr_has_generated = 1 THEN mo_show_visible_bin(col.attr_generated, 6) WHEN length(mo_show_visible_bin(col.att_default, 7)) > 0 THEN 'DEFAULT_GENERATED' ELSE '' END AS `Extra`,  col.att_comment `Comment` FROM %s.mo_columns col left join %s.mo_tables tbl ON col.att_relname_id = tbl.rel_id WHERE col.att_database = %s AND col.att_relname = %s AND col.att_is_hidden = 0 ORDER BY col.attnum"
		if stmt.Full {
			sql = "SELECT col.attname `Field`, CASE WHEN LENGTH(col.attr_enum) > 0 THEN mo_show_visible_bin_enum(col.atttyp, col.attr_enum) ELSE mo_show_visible_bin(col.atttyp, 3) END AS `Type`, " + showColumnsCollation + " `Collation`, iff(col.attnotnull = 0, 'YES', 'NO') `Null`, %s, mo_show_visible_bin(col.att_default, 4) `Default`, CASE WHEN col.att_is_auto_increment = 1 THEN 'auto_increment' WHEN col.attr_has_generated = 1 THEN mo_show_visible_bin(col.attr_generated, 6) WHEN length(mo_show_visible_bin(col.att_default, 7)) > 0 THEN 'DEFAULT_GENERATED' ELSE '' END AS `Extra`,'select,insert,update,references' `Privileges`, col.att_comment `Comment` FROM %s.mo_columns col left join %s.mo_tables tbl ON col.att_relname_id = tbl.rel_id WHERE col.att_database = %s AND col.att_relname = %s AND col.att_is_hidden = 0 ORDER BY col.attnum"
		}
		sql = fmt.Sprintf(sql, keyStr, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, sqlquote.String(dbName), sqlquote.String(catalogTblName))
	}

	var viewDependencies []*ObjectRef
	var viewMetadataDependsOnUdf bool
	if isUserViewMetadata(dbName, tableDef) {
		columns, liveCols, dependencies, dependsOnUdf, err := viewDescriptionRelation(ctx, tableDef, obj, accountId, dbName, tblName)
		if err != nil {
			return nil, err
		}
		// F1: this live description owns the DESCRIBE filter's exact-name
		// spelling even when the physical column map hits with a stale stored
		// origin. F2: it is the same resolved, subscription-bound description
		// instance that produced the row source, so a published view derives
		// from the publisher-side binding exactly like its rows; a live miss
		// keeps the authored spelling (unknown-name semantics unchanged).
		if stmt.ColName != nil && stmt.Like == nil && stmt.Where == nil {
			descPattern := stmt.ColName.ColNameOrigin()
			for _, col := range liveCols {
				if col.Hidden {
					continue
				}
				if strings.EqualFold(col.Name, stmt.ColName.ColName()) ||
					strings.EqualFold(col.GetOriginCaseName(), descPattern) {
					descPattern = col.GetOriginCaseName()
					break
				}
			}
			defer descColumnLikeInstaller(stmt, descPattern)()
		}
		sql = strings.Replace(sql, "FROM "+MO_CATALOG_DB_NAME+".mo_columns col", "FROM "+columns+" col", 1)
		viewDependencies = dependencies
		viewMetadataDependsOnUdf = dependsOnUdf
	}
	var result *Plan
	if stmt.Where != nil {
		result, err = buildShowWhereSelect(ctx, sql, stmt.Where, isPrepareStmt, stmt.RewriteOption)
	} else if stmt.Like != nil {
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("attname")
		result, err = returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	} else {
		result, err = returnByRewriteSQL(ctx, sql, ddlType)
	}
	if err != nil {
		return nil, err
	}
	setShowMetadataDependencies(result.GetQuery(), obj, tableDef, viewDependencies, viewMetadataDependsOnUdf, nil)
	return result, nil
}

func buildShowTableStatus(stmt *tree.ShowTableStatus, ctx CompilerContext) (*Plan, error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	dbName, err := databaseIsValid(stmt.DbName, ctx, nil)
	if err != nil {
		return nil, err
	}

	stmt.DbName = dbName

	ddlType := plan.DataDefinition_SHOW_TABLE_STATUS
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	sub, err := ctx.GetSubscriptionMeta(dbName, nil)
	if err != nil {
		return nil, err
	}
	if sub != nil {
		accountId = uint32(sub.AccountId)
		dbName = sub.DbName
		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	mustShowTable := "relname = 'mo_database' or relname = 'mo_tables' or relname = 'mo_columns'"
	accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and (%s))", accountId, mustShowTable)
	// Subscription DB: skip internal_auto_increment and other heavy lookups, use 0 for Auto_increment and stats.
	autoIncrExpr := "if(relkind = 'v', NULL, coalesce(internal_auto_increment(reldatabase, relname), 0))"
	if sub != nil {
		autoIncrExpr = "0"
	}
	sql := `select
				relname as 'Name',
				'Tae' as 'Engine',
				'Dynamic' as 'Row_format',
				0 as 'Rows',
				0 as 'Avg_row_length',
				0 as 'Data_length',
				0 as 'Max_data_length',
				0 as 'Index_length',
				'NULL' as 'Data_free',
				%s as 'Auto_increment',
				created_time as 'Create_time',
				'NULL' as 'Update_time',
				'NULL' as 'Check_time',
				'utf8mb4_bin' as 'Collation',
				'NULL' as 'Checksum',
				'' as 'Create_options',
				rel_comment as 'Comment',
				owner as 'Role_id',
				'-' as 'Role_name'
			from
				%s.mo_tables
			where
				reldatabase = '%s'
				and relkind != '%s'
				and relname != '%s'
				and not startswith(relname, '%s')
				and %s
				and relname != '%s'
				and (%s)
				and %s`
	sql = fmt.Sprintf(sql, autoIncrExpr, MO_CATALOG_DB_NAME, dbName, catalog.SystemPartitionRel, catalog.MOAutoIncrTable, catalog.IndexTableNamePrefix, catalog.NonIndexRelationSQLPredicate(""), catalog.MO_ACCOUNT_LOCK, accountClause, catalog.NonTemporaryTableSQLPredicate(""))
	if DatabaseDefaultsEnabled(ctx.GetProcess().GetService()) {
		sql = strings.Replace(sql, "'utf8mb4_bin' as 'Collation'", "internal_table_collation(extra_info) as 'Collation'", 1)
	}

	// Do not show views in sub-db
	if sub != nil {
		sql += fmt.Sprintf(" and relkind != '%s'", catalog.SystemViewRel)
		if sub.Tables != pubsub.TableAll {
			sql += fmt.Sprintf(" and relname in (%s)", pubsub.AddSingleQuotesJoin(strings.Split(sub.Tables, pubsub.Sep)))
		}
	}

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	if stmt.Like != nil {
		// append filter [AND ma.relname like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("relname")
		return returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

// TODO: Implement show target
func buildShowTarget(stmt *tree.ShowTarget, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := ""
	switch stmt.Type {
	case tree.ShowCharset:
		// CHARACTER_SETS is populated from the shared collation capability owner.
		// Do not maintain another charset registry or return the old empty stub.
		sql = "SELECT CHARACTER_SET_NAME AS `Charset`, DESCRIPTION AS `Description`, " +
			"DEFAULT_COLLATE_NAME AS `Default collation`, MAXLEN AS `Maxlen` " +
			"FROM information_schema.character_sets ORDER BY CHARACTER_SET_NAME"
		if stmt.Like != nil && stmt.Where != nil {
			return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
		}
		if stmt.Where != nil {
			return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
		}
		if stmt.Like != nil {
			stmt.Like.Left = tree.NewUnresolvedColName("CHARACTER_SET_NAME")
			return returnByLikeAndSQL(ctx, sql, stmt.Like, ddlType)
		}
	case tree.ShowTriggers:
		return buildShowTriggers(stmt, ctx)
	case tree.ShowPlugins:
		// MySQL's five SHOW PLUGINS columns (#34280). MatrixOne has no
		// loadable plugins; it reports the storage engine name it actually uses in
		// DDL and the authentication method its handshake implements.
		return buildShowPlugins(stmt, ctx, isPrepareStmt)
	case tree.ShowEvents:
		// Reuse the catalog types even while the event scheduler is unsupported.
		sql = "select EVENT_SCHEMA as `Db`, EVENT_NAME as `Name`, `DEFINER` as `Definer`, " +
			"TIME_ZONE as `Time zone`, EVENT_TYPE as `Type`, EXECUTE_AT as `Execute at`, " +
			"INTERVAL_VALUE as `Interval value`, INTERVAL_FIELD as `Interval field`, " +
			"STARTS as `Starts`, ENDS as `Ends`, STATUS as `Status`, ORIGINATOR as `Originator`, " +
			"CHARACTER_SET_CLIENT as `character_set_client`, COLLATION_CONNECTION as `collation_connection`, " +
			"DATABASE_COLLATION as `Database Collation` from information_schema.events where 0"
	default:
		sql = "select 1 where 0"
	}
	return returnByRewriteSQL(ctx, sql, ddlType)
}

// buildShowPlugins plans SHOW PLUGINS [LIKE | WHERE]. The authored filter is
// bound in the statement's own prepare mode so a native prepare can bind a `?`
// in it, and the result is exempt from the session's sql_select_limit: the
// rows are capability metadata that clients probe (the storage engine row), not user
// data that the row cap is meant to bound.
func buildShowPlugins(stmt *tree.ShowTarget, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}
	newStmt, err := getRewriteSQLStmt(ctx, showPluginsSQL)
	if err != nil {
		return nil, err
	}
	defer newStmt.Free()
	selectClause := newStmt.(*tree.Select).Select.(*tree.SelectClause)
	if stmt.Where != nil {
		selectClause.Where = stmt.Where
	} else if stmt.Like != nil {
		stmt.Like.Left = tree.NewUnresolvedColName("Name")
		selectClause.Where = &tree.Where{Type: "where", Expr: stmt.Like}
	}
	queryPlan, err := BuildPlan(ctx, newStmt, isPrepareStmt, nil)
	if err != nil {
		return nil, err
	}
	if query := queryPlan.GetQuery(); query != nil {
		query.ApplySqlSelectLimit = false
	}
	return queryPlan, nil
}

const showPluginsSQL = "SELECT `Name`, `Status`, `Type`, `Library`, `License` FROM (" +
	"SELECT 'Tae' AS `Name`, 'ACTIVE' AS `Status`, 'STORAGE ENGINE' AS `Type`, " +
	"CAST(NULL AS VARCHAR(64)) AS `Library`, 'Apache 2.0' AS `License` " +
	"UNION ALL SELECT 'mysql_native_password', 'ACTIVE', 'AUTHENTICATION', " +
	"CAST(NULL AS VARCHAR(64)), 'GPL') AS `plugins`"

func buildShowLocks(stmt *tree.ShowLocks, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := "select 1 where 0"
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowNodeList(stmt *tree.ShowNodeList, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := "select 1 where 0"
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowFunctionOrProcedureStatus(stmt *tree.ShowFunctionOrProcedureStatus, ctx CompilerContext) (*Plan, error) {
	var sql string

	ddlType := plan.DataDefinition_SHOW_TARGET
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	if stmt.IsFunction {
		sql = fmt.Sprintf("SELECT db as `Db`, name as `Name`, type as `Type`, definer as `Definer`, modified_time as `Modified`, created_time as `Created`, security_type as `Security_type`, comment as `Comment`, character_set_client, collation_connection, database_collation as `Database Collation` FROM %s.mo_user_defined_function", MO_CATALOG_DB_NAME)
	} else {
		sql = fmt.Sprintf("SELECT db as `Db`, name as `Name`, type as `Type`, definer as `Definer`, modified_time as `Modified`, created_time as `Created`, security_type as `Security_type`, comment as `Comment`, character_set_client, collation_connection, database_collation as `Database Collation` FROM %s.mo_stored_procedure", MO_CATALOG_DB_NAME)
	}

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	if stmt.Like != nil {
		// append filter [AND ma.attname like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("name")
		return returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowTriggers(stmt *tree.ShowTarget, ctx CompilerContext) (*Plan, error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	dbName, err := databaseIsValid(stmt.DbName, ctx, nil)
	if err != nil {
		return nil, err
	}
	stmt.DbName = dbName

	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := fmt.Sprintf("SELECT trigger_name as `Trigger`, event_manipulation as `Event`, event_object_table as `Table`, action_statement as `Statement`, action_timing as `Timing`, created as `Created`, sql_mode, definer as `Definer`, character_set_client, collation_connection, database_collation as `Database Collation` FROM %s.TRIGGERS ", INFORMATION_SCHEMA)

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	if stmt.Like != nil {
		// append filter [AND ma.attname like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("event_object_table")
		return returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowIndex(stmt *tree.ShowIndex, ctx CompilerContext) (*Plan, error) {
	var snapshot *Snapshot
	tmpDbName := getSuitableDBName(stmt.TableName.GetDBName(), stmt.DbName)
	dbName, err := databaseIsValid(tmpDbName, ctx, snapshot)
	if err != nil {
		return nil, err
	}

	subscription, err := ctx.GetSubscriptionMeta(dbName, snapshot)
	if err != nil {
		return nil, err
	}

	tblName := stmt.TableName.GetTableName()
	obj, tableDef, err := ctx.Resolve(dbName, tblName, snapshot, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}

	if err = checkShowRewriteMetadata(ctx, stmt.RewriteOption, dbName, tblName, tableDef,
		subscription == nil && obj.GetPubInfo() == nil); err != nil {
		return nil, err
	}
	ddlType := plan.DataDefinition_SHOW_INDEX

	if obj.PubInfo != nil {
		if subscription == nil {
			subscription = &SubscriptionMeta{
				AccountId: obj.PubInfo.GetTenantId(),
				DbName:    obj.SchemaName,
				SubName:   dbName,
			}
		}
		dbName = obj.SchemaName
		ctx.SetQueryingSubscription(subscription)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	// Older mo_indexes rows leave algo empty for ordinary, unique, and primary
	// indexes. SHOW INDEX follows MySQL and exposes those rows as BTREE rather
	// than leaking the internal empty metadata representation.
	sql := "select " +
		"%s as `Table`, " +
		"if(`idx`.`type` IN ('PRIMARY', 'UNIQUE'), 0, 1) as `Non_unique`, " +
		"`idx`.`name` as `Key_name`, " +
		"`idx`.`ordinal_position` as `Seq_in_index`, " +
		"if(`tcl`.`att_is_hidden` = 1 and `tcl`.`attr_has_generated` = 1, NULL, `idx`.`column_name`) as `Column_name`, " +
		sysview.IndexCollationExpr + " as `Collation`, 0 as `Cardinality`, " +
		// Retained prefix lengths come from the canonical index metadata:
		// the number of indexed characters when the part carries a prefix,
		// actual SQL NULL for whole-column index parts (#30935).
		"mo_index_sub_part(`idx`.`algo_params`, `idx`.`column_name`) as `Sub_part`, " +
		"'NULL' as `Packed`, " +
		"if(`tcl`.`attnotnull` = 0, 'YES', '') as `Null`, " +
		"coalesce(nullif(`idx`.`algo`, ''), 'BTREE') as 'Index_type', " +
		"'' as `Comment`, " +
		"`idx`.`comment` as `Index_comment`, " +
		"`idx`.`algo_params` as `Index_params`, " +
		"if(`idx`.`is_visible` = 1, 'YES', 'NO') as `Visible`, " +
		"if(`tcl`.`att_is_hidden` = 1 and `tcl`.`attr_has_generated` = 1, mo_show_visible_bin(`tcl`.`attr_generated`, 5), NULL) as `Expression` " +
		"from `%s`.`mo_indexes` `idx` left join `%s`.`mo_columns` `tcl` " +
		"on (`idx`.`table_id` = `tcl`.`att_relname_id` and `idx`.`column_name` = `tcl`.`attname`) " +
		"where `tcl`.`att_database` = %s AND " +
		"`tcl`.`att_relname` = %s AND " +
		// Match catalog.IsAlias: underscores are literal bytes, not LIKE wildcards.
		"not startswith(`idx`.`column_name`, %s) " +
		// Below `GROUP BY` is used instead of DISTINCT(`idx`.`name`) to handle IVF-FLAT or multi table indexes scenarios.
		// NOTE: We need to add all the table column names to the GROUP BY clause
		//
		// Without `GROUP BY`, we will printing the same index multiple times for IVFFLAT index.
		// (there are multiple entries in mo_indexes for the same index, with differing algo_table_type and index_table_name).
		// mysql> show index from tbl;
		//+-------+------------+----------+--------------+-------------+-----------+-------------+----------+--------+------+------------+---------+---------------+-----------------------------------------+---------+------------+
		//| Table | Non_unique | Key_name | Seq_in_index | Column_name | Collation | Cardinality | Sub_part | Packed | Null | Index_type | Comment | Index_comment | Index_params                            | Visible | Expression |
		//+-------+------------+----------+--------------+-------------+-----------+-------------+----------+--------+------+------------+---------+---------------+-----------------------------------------+---------+------------+
		//| tbl   |          1 | idx1     |            1 | embedding   | A         |           0 | NULL     | NULL   | YES  | ivfflat    |         |               | {"lists":"2","op_type":"vector_l2_ops"} | YES     | NULL       |
		//| tbl   |          1 | idx1     |            1 | embedding   | A         |           0 | NULL     | NULL   | YES  | ivfflat    |         |               | {"lists":"2","op_type":"vector_l2_ops"} | YES     | NULL       |
		//| tbl   |          1 | idx1     |            1 | embedding   | A         |           0 | NULL     | NULL   | YES  | ivfflat    |         |               | {"lists":"2","op_type":"vector_l2_ops"} | YES     | NULL       |
		//| tbl   |          0 | PRIMARY  |            1 | id          | A         |           0 | NULL     | NULL   |      |            |         |               |                                         | YES     | NULL       |
		//+-------+------------+----------+--------------+-------------+-----------+-------------+----------+--------+------+------------+---------+---------------+-----------------------------------------+---------+------------+
		//
		// With `GROUP BY`, we print
		// mysql> show index from tbl;
		//+-------+------------+----------+--------------+-------------+-----------+-------------+----------+--------+------+------------+---------+---------------+-----------------------------------------+---------+------------+
		//| Table | Non_unique | Key_name | Seq_in_index | Column_name | Collation | Cardinality | Sub_part | Packed | Null | Index_type | Comment | Index_comment | Index_params                            | Visible | Expression |
		//+-------+------------+----------+--------------+-------------+-----------+-------------+----------+--------+------+------------+---------+---------------+-----------------------------------------+---------+------------+
		//| tbl   |          0 | PRIMARY  |            1 | id          | A         |           0 | NULL     | NULL   |      |            |         |               |                                         | YES     | NULL       |
		//| tbl   |          1 | idx1     |            1 | embedding   | A         |           0 | NULL     | NULL   | YES  | ivfflat    |         |               | {"lists":"2","op_type":"vector_l2_ops"} | YES     | NULL       |
		//+-------+------------+----------+--------------+-------------+-----------+-------------+----------+--------+------+------------+---------+---------------+-----------------------------------------+---------+------------+
		"GROUP BY `tcl`.`att_relname`, `idx`.`type`, `idx`.`name`, `idx`.`ordinal_position`, " +
		"`idx`.`column_name`, `tcl`.`attnotnull`, `idx`.`algo`, `idx`.`comment`, " +
		"`idx`.`algo_params`, `idx`.`is_visible`, `tcl`.`att_is_hidden`, `tcl`.`attr_has_generated`, `tcl`.`attr_generated` " +
		// Match MySQL's index classes, then preserve catalog creation order within each class.
		// MIN(id) supplies one stable key without defeating the GROUP BY deduplication above.
		"ORDER BY CASE `idx`.`type` WHEN 'PRIMARY' THEN 0 WHEN 'UNIQUE' THEN 1 ELSE 2 END, " +
		"MIN(`idx`.`id`), `idx`.`ordinal_position`"

	displayTblName := tblName
	if tableDef.IsTemporary {
		tblName = tableDef.Name
	}
	showIndexSql := fmt.Sprintf(sql, sqlquote.String(displayTblName), MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, sqlquote.String(dbName), sqlquote.String(tblName), sqlquote.String(catalog.AliasPrefix))

	var result *Plan
	if stmt.Where != nil {
		result, err = buildShowWhereSelect(ctx, showIndexSql, stmt.Where, false, stmt.RewriteOption)
	} else {
		result, err = returnByRewriteSQL(ctx, showIndexSql, ddlType)
	}
	if err != nil {
		return nil, err
	}
	// The rewritten query scans the catalog rather than the target, so a
	// dropped or rebuilt table would otherwise keep serving warmed handles
	// from its old plan (#33367). Capture the resolved object so EXECUTE
	// revalidates the target's identity and version, and a missing table
	// rebuilds into the same error a direct or fresh statement reports.
	setShowMetadataDependencies(result.GetQuery(), obj, tableDef, nil, false, snapshot)
	return result, nil
}

// buildShowGrants rewrites SHOW GRANTS into a single query over
// mo_role_privs. The stored privilege_level is only the level token
// written at grant time (`d`, `t`, `d.*`, `d.t`, `*`, `*.*`); the durable
// object identity of a grant lives in obj_id (the relation's logical id
// for table/view grants, the database id for db-bound grants). The query
// joins the granted id back to the live catalog of the same account so the
// output names the real db/table a grant applies to, still identifying the
// same object after rename or physical table rewrites. A grant whose
// object no longer exists keeps the historical token instead of inventing
// a name.
func buildShowGrants(stmt *tree.ShowGrants, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if stmt.ShowGrantType == tree.GrantForRole {
		role_name := stmt.Roles[0].UserName
		return returnByRewriteSQL(ctx, buildShowGrantsRoleSQL(accountId, role_name), ddlType)
	}
	if stmt.Hostname == "" {
		stmt.Hostname = MO_DEFUALT_HOSTNAME
	}
	if stmt.Username == "" {
		identity, ok := ctx.(interface{ GetCurrentUserID() (uint32, error) })
		if !ok {
			// The internal SQL executor uses its compiler username.
			return returnByRewriteSQL(ctx, buildShowGrantsUserSQL(accountId, ctx.GetUserName(), stmt.Hostname), ddlType)
		}
		id, err := identity.GetCurrentUserID()
		if err != nil {
			return nil, err
		}
		currentUser, ok := ctx.(interface{ GetCurrentUserName() (string, error) })
		if !ok {
			return nil, moerr.NewInternalError(ctx.GetContext(), "current user identity is unavailable")
		}
		userName, err := currentUser.GetCurrentUserName()
		if err != nil {
			return nil, err
		}
		return returnByRewriteSQL(ctx, buildShowGrantsCurrentUserSQL(accountId, id, userName), ddlType)
	}
	return returnByRewriteSQL(ctx, buildShowGrantsUserSQL(accountId, stmt.Username, stmt.Hostname), ddlType)
}

// showGrantsObjectScope replaces the stored privilege_level token of a
// mo_role_privs row with the real scope of its granted object: the exact
// database.table (or table) for table/view grants, the database for
// database grants, and db.* for db-bound wildcards (`d.*` and the
// current-db `*`). Identifiers are backtick-quoted with existing backticks
// doubled. Everything else keeps the stored token: account grants have no
// scope at all, and global levels (`*.*`, database `*`) never join.
const showGrantsObjectScope = "case" +
	" when rt.relname is not null then concat('`', replace(rt.reldatabase, '`', '``'), '`.`', replace(rt.relname, '`', '``'), '`')" +
	" when dbt.datname is not null and p.obj_type = 'database' then concat('`', replace(dbt.datname, '`', '``'), '`')" +
	" when dbt.datname is not null then concat('`', replace(dbt.datname, '`', '``'), '`.*')" +
	" else p.privilege_level" +
	" end"

// showGrantsObjectScopeJoins resolves the granted object identity within
// the current account only. The object-type and privilege-level gates keep
// the two id domains (logical relation id, database id) separate so a
// granted id can never resolve across its domain, tenant, or catalog rows.
func showGrantsObjectScopeJoins(accountId uint32) string {
	return fmt.Sprintf(
		"left join %s.mo_tables as rt on rt.account_id = %d and rt.rel_logical_id = p.obj_id and p.obj_type in ('table','view') and p.privilege_level in ('d.t','t') "+
			"left join %s.mo_database as dbt on dbt.account_id = %d and dbt.dat_id = p.obj_id and ((p.obj_type in ('table','view') and p.privilege_level in ('d.*','*')) or (p.obj_type = 'database' and p.privilege_level = 'd'))",
		MO_CATALOG_DB_NAME, accountId, MO_CATALOG_DB_NAME, accountId)
}

// buildShowGrantsRoleSQL renders the rewritten query of SHOW GRANTS FOR
// ROLE: one bounded query resolving every scope by join. The statement
// argument is rendered only through quoted contexts: creation routes
// reject quote/backtick/space role names (getSqlForRoleIdOfRole ->
// inputNameIsInvalid), but SHOW GRANTS itself applies no name admission, so
// display, alias and equality all use the canonical sqlquote helpers.
func buildShowGrantsRoleSQL(accountId uint32, roleName string) string {
	sql := "select concat(\"GRANT \", p.privilege_name, ' ON ', p.obj_type, ' ', case p.obj_type when 'account' then '' else " +
		showGrantsObjectScope + " end,   %s)  as %s from  %s.mo_role_privs as p %s where p.role_name = %s order by p.role_id, p.privilege_id, p.obj_type, p.obj_id, p.privilege_level;"
	return fmt.Sprintf(sql, sqlquote.String(" `"+roleName+"`"), sqlquote.Ident("Grants for "+roleName),
		MO_CATALOG_DB_NAME, showGrantsObjectScopeJoins(accountId), sqlquote.String(roleName))
}

// buildShowGrantsUserSQL renders the rewritten query of SHOW GRANTS FOR a
// user, restricted to that user's roles and expanded with the same object
// scope resolution. User names of existing rows passed creation admission
// (quote/backtick/space are rejected by getSqlForPasswordOfUser ->
// inputNameIsInvalid), but the SHOW statement argument itself and stored
// hostnames carry no name admission, so every interpolation uses the
// canonical sqlquote helpers.
func buildShowGrantsUserSQL(accountId uint32, username, hostname string) string {
	sql := "select concat(\"GRANT \", p.privilege_name, ' ON ', p.obj_type, ' ', case p.obj_type when 'account' then '' else " +
		showGrantsObjectScope + " end,   %s, '@', %s)  as %s from %s.mo_user as u join %s.mo_user_grant as g on g.user_id = u.user_id join %s.mo_role_privs as p on p.role_id = g.role_id %s where u.user_name = %s and u.user_host = %s order by p.role_id, p.privilege_id, p.obj_type, p.obj_id, p.privilege_level;"
	return fmt.Sprintf(sql, sqlquote.String(" `"+username+"`"), sqlquote.String("`"+hostname+"`"),
		sqlquote.Ident("Grants for "+username+"@localhost"), MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME,
		showGrantsObjectScopeJoins(accountId), sqlquote.String(username), sqlquote.String(hostname))
}

// buildShowGrantsCurrentUserSQL preserves the session's stable user identity
// while resolving each grant's current object scope from the catalog.
func buildShowGrantsCurrentUserSQL(accountId, userId uint32, userName string) string {
	sql := "select concat('GRANT ', p.privilege_name, ' ON ', p.obj_type, ' ', case p.obj_type when 'account' then '' else " +
		showGrantsObjectScope + " end, ' `', u.user_name, '`@`', u.user_host, '`') as %s from %s.mo_user as u join %s.mo_user_grant as g on g.user_id = u.user_id join %s.mo_role_privs as p on p.role_id = g.role_id %s where u.user_id = %d order by p.role_id, p.privilege_id, p.obj_type, p.obj_id, p.privilege_level;"
	return fmt.Sprintf(sql, currentUserShowGrantsColumnName(userName), MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME,
		showGrantsObjectScopeJoins(accountId), userId)
}

func currentUserShowGrantsColumnName(userName string) string {
	return sqlquote.Ident(fmt.Sprintf("Grants for %s@localhost", userName))
}

func buildShowRoles(stmt *tree.ShowRolesStmt, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := fmt.Sprintf("SELECT role_name as `ROLE_NAME`, creator as `CREATOR`, created_time as `CREATED_TIME`, comments as `COMMENTS` FROM %s.mo_role;", MO_CATALOG_DB_NAME)

	if stmt.Like != nil {
		// append filter [AND mo_role.role_name like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("role_name")
		return returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowStages(stmt *tree.ShowStages, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := fmt.Sprintf("SELECT stage_name as `STAGE_NAME`, url as `URL`, stage_status as `STATUS`,  comment as `COMMENT` FROM %s.mo_stages;", MO_CATALOG_DB_NAME)

	if stmt.Like != nil {
		// append filter [AND mo_stages.stage_name like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("stage_name")
		return returnByLikeAndSQL(ctx, sql, likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowSnapShots(stmt *tree.ShowSnapShots, ctx CompilerContext) (*Plan, error) {
	accountID, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	// The two physical catalogs share this filter. Branch protection and
	// CCPR snapshots are internal even when they cover the current account.
	from := fmt.Sprintf(" FROM %s.mo_snapshots WHERE sname NOT LIKE 'ccpr_%%' AND kind != '%s'",
		MO_CATALOG_DB_NAME, databranchutils.BranchSnapshotKind)
	const projection = "SELECT sname as `SNAPSHOT_NAME`, CAST_NANO_TO_TIMESTAMP(ts) as `TIMESTAMP`, level as `SNAPSHOT_LEVEL`, account_name as `ACCOUNT_NAME`, database_name as `DATABASE_NAME`, table_name as `TABLE_NAME`"
	if accountID == catalog.System_Account {
		sql := projection + from + " ORDER BY ts DESC"
		if stmt.Where != nil {
			return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, plan.DataDefinition_SHOW_TARGET)
		}
		return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_TARGET)
	}

	// ACCOUNT_NAME identifies the target, while the physical catalog
	// identifies the creator. Keep both even when snapshot names match.
	const columns = "SELECT sname, ts, level, account_name, database_name, table_name, "
	account := sqlquote.String(ctx.GetAccountName())
	local := columns + account + " AS creator_account" + from
	managed := columns + "'sys' AS creator_account" + from
	// A recreated account cannot inherit a previous incarnation's snapshots.
	managed += fmt.Sprintf(" AND level = 'account' AND obj_id = %d AND account_name = %s", accountID, account)
	sysRows, err := getRewriteSQLStmt(ctx, managed)
	if err != nil {
		return nil, err
	}
	defer sysRows.Free()
	localRows, err := getRewriteSQLStmt(ctx, local)
	if err != nil {
		return nil, err
	}
	defer localRows.Free()
	outer, err := getRewriteSQLStmt(ctx, projection+", creator_account AS `CREATOR_ACCOUNT` ORDER BY ts DESC")
	if err != nil {
		return nil, err
	}
	defer outer.Free()
	rows := tree.NewSelect(tree.NewUnionClause(tree.UNION, localRows.(*tree.Select).Select, sysRows.(*tree.Select).Select, true), nil, nil)
	outer.(*tree.Select).Select.(*tree.SelectClause).From = tree.NewFrom(tree.TableExprs{tree.NewAliasedTableExpr(rows, "snaps", nil)})
	return buildProtectionShow(ctx, outer.(*tree.Select), sysRows.(*tree.Select), catalog.MO_SNAPSHOTS, stmt.Where)
}

func buildShowPitr(stmt *tree.ShowPitr, ctx CompilerContext) (*Plan, error) {
	curAccountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	visible := fmt.Sprintf("create_account = %d", curAccountId)
	creator := ""
	if curAccountId != catalog.System_Account {
		account := sqlquote.String(ctx.GetAccountName())
		creator = fmt.Sprintf(", IF(create_account = %d, 'sys', %s) AS `CREATOR_ACCOUNT`", catalog.System_Account, account)
		visible += fmt.Sprintf(" OR (create_account = %d AND level = 'account' AND account_id = %d AND obj_id = %d AND account_name = %s)",
			catalog.System_Account, curAccountId, curAccountId, account)
	}
	sql := fmt.Sprintf(
		"SELECT "+
			"		pitr_name as `PITR_NAME`, "+
			"		FROM_UNIXTIME(FLOOR(`create_time` / 1000000000))  as `CREATED_TIME`, "+
			"		FROM_UNIXTIME(FLOOR(`modified_time` / 1000000000)) as MODIFIED_TIME, "+
			"		level as `PITR_LEVEL`, "+
			"		IF(account_name = '', '*', account_name)  as `ACCOUNT_NAME`, "+
			"		IF(database_name = '', '*', database_name) as `DATABASE_NAME`, "+
			"		IF(table_name = '', '*', table_name) as `TABLE_NAME`, "+
			"		pitr_length as `PITR_LENGTH`, "+
			"		pitr_unit  as `PITR_UNIT`%s FROM %s.mo_pitr "+
			"where "+
			"	(%s) and pitr_name != '%s' "+
			"ORDER BY "+
			"	create_time DESC",
		creator, MO_CATALOG_DB_NAME, visible, SYSMOCATALOGPITR)

	if curAccountId == catalog.System_Account {
		if stmt.Where != nil {
			return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, plan.DataDefinition_SHOW_TARGET)
		}
		return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_TARGET)
	}
	rows, err := getRewriteSQLStmt(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Free()
	return buildProtectionShow(ctx, rows.(*tree.Select), rows.(*tree.Select), catalog.MO_PITR, stmt.Where)
}

// Only the generated system catalog source gets the sys identity. In
// particular, neither local snapshots nor user WHERE subqueries inherit it.
func buildProtectionShow(ctx CompilerContext, rows, sysRows *tree.Select, table string, where *tree.Where) (*Plan, error) {
	previous := ctx.GetContext()
	parent := &ObjectRef{SchemaName: catalog.MO_CATALOG, PubInfo: &plan.PubInfo{TenantId: int32(catalog.System_Account)}}
	sources, err := collectShowIndexGeneratedSources(previous, sysRows, catalog.MO_CATALOG, map[string]struct{}{table: {}}, parent)
	if err != nil {
		return nil, err
	}
	if where != nil {
		rows = tree.NewSelect(&tree.SelectClause{
			Exprs: tree.SelectExprs{{Expr: tree.StarExpr()}},
			From:  tree.NewFrom(tree.TableExprs{tree.NewAliasedTableExpr(rows, "tbl", nil)}),
			Where: where,
		}, nil, nil)
	}
	ctx.SetContext(context.WithValue(previous, showIndexGeneratedSourcesKey{}, sources))
	defer ctx.SetContext(previous)
	return getReturnDdlBySelectStmt(ctx, rows, plan.DataDefinition_SHOW_TARGET)
}

func buildShowAccountUpgrade(stmt *tree.ShowAccountUpgrade, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_UPGRADE
	sql := fmt.Sprintf("select account_name as `account_name`, create_version as `current_version` from %s.mo_account order by account_id;", MO_CATALOG_DB_NAME)
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowVariables(stmt *tree.ShowVariables, ctx CompilerContext) (*Plan, error) {
	showVariables := &plan.ShowVariables{
		Global: stmt.Global,
	}

	// we deal with 'show vriables' statement in frontend now.
	// so just return an empty plan in building plan for prepare statment is ok.

	// if stmt.Like != nil && stmt.Where != nil {
	// 	return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	// }

	// builder := NewQueryBuilder(plan.Query_SELECT, ctx)
	// binder := NewWhereBinder(builder, &BindContext{})

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_SHOW_VARIABLES,
				Definition: &plan.DataDefinition_ShowVariables{
					ShowVariables: showVariables,
				},
			},
		},
	}, nil
}

// we deal with 'show collation' statement in frontend now.
// so just return an empty plan in building plan for prepare statment is ok.
func buildShowCollation(stmt *tree.ShowCollation, ctx CompilerContext) (*Plan, error) {
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_SHOW_COLLATION,
			},
		},
	}, nil
}

func buildShowStatus(stmt *tree.ShowStatus, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_STATUS
	sql := "select '' as `Variable_name`, '' as `Value` where 0"
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowProcessList(ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_PROCESSLIST
	// "show processlist" is implemented by table function processlist().
	sql := "select * from processlist() a"
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowCreatePublications(stmt *tree.ShowCreatePublications, ctx CompilerContext) (*Plan, error) {
	if provider, ok := ctx.(queryPublicationCreateProvider); ok {
		sql, err := provider.QueryPublicationCreateSQL(stmt.Name)
		if err != nil {
			return nil, err
		}
		if sql != "" {
			return markQueryPublicationMetadata(buildShowQueryPublicationCreate(ctx, stmt.Name, sql))
		}
	}
	ddlType := plan.DataDefinition_SHOW_TARGET
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf("SELECT pub_name AS Publication, concat('CREATE PUBLICATION ', pub_name, ' DATABASE ', database_name, CASE table_list WHEN '*' THEN '' ELSE concat(' TABLE ', table_list) END, ' ACCOUNT ', account_list) AS 'Create Publication' FROM mo_catalog.mo_pubs WHERE account_id = %d AND pub_name=%s;", accountId, sqlquote.String(stmt.Name))
	ctx.SetContext(defines.AttachAccountId(ctx.GetContext(), catalog.System_Account))
	// A missing or table-scoped publication can become query-scoped before EXECUTE.
	return markQueryPublicationMetadata(returnByRewriteSQL(ctx, sql, ddlType))
}

func buildShowPublicationCoverage(stmt *tree.ShowPublicationCoverage, ctx CompilerContext) (*Plan, error) {
	// This will be handled in frontend, return a placeholder plan
	// The actual implementation will be in doShowPublicationCoverage
	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := fmt.Sprintf("SELECT database_name as `Database`, table_name as `Table` FROM mo_catalog.mo_pubs WHERE pub_name = '%s' LIMIT 0", stmt.Name)
	ctx.SetContext(defines.AttachAccountId(ctx.GetContext(), catalog.System_Account))
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func returnByRewriteSQL(ctx CompilerContext, sql string,
	ddlType plan.DataDefinition_DdlType) (*Plan, error) {
	newStmt, err := getRewriteSQLStmt(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer newStmt.Free()
	return getReturnDdlBySelectStmt(ctx, newStmt, ddlType)
}

func showSnapshotSpec(atTsExpr *tree.AtTimeStamp, snapshot *Snapshot) string {
	if atTsExpr.Type == tree.ATTIMESTAMPSNAPSHOT &&
		(snapshot.ExtraInfo == nil || snapshot.ExtraInfo.Level != tree.SNAPSHOTLEVELDATABASE.String()) {
		return fmt.Sprintf("{snapshot = '%s'}", atTsExpr.SnapshotName)
	}
	return fmt.Sprintf("{MO_TS = %d}", snapshot.TS.PhysicalTime)
}

func returnByWhereAndBaseSQL(ctx CompilerContext, baseSQL string,
	where *tree.Where, ddlType plan.DataDefinition_DdlType) (*Plan, error) {
	return buildShowWhereSelect(ctx, baseSQL, where, false, nil)
}

func buildShowWhereSelect(ctx CompilerContext, baseSQL string, where *tree.Where,
	isPrepareStmt bool, rewrite *tree.RewriteOption) (*Plan, error) {
	sql := fmt.Sprintf("SELECT * FROM (%s) tbl", baseSQL)
	newStmt, err := getRewriteSQLStmt(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer newStmt.Free()
	// The predicate belongs to the authored SHOW. Preserve its prepare mode
	// when binding it as part of the rewritten SELECT.
	selectStmt := newStmt.(*tree.Select)
	selectStmt.Select.(*tree.SelectClause).Where = where
	selectStmt.RewriteOption = rewrite
	return BuildPlan(ctx, selectStmt, isPrepareStmt, nil)
}

func returnByLikeAndSQL(ctx CompilerContext, sql string, like *tree.ComparisonExpr,
	ddlType plan.DataDefinition_DdlType) (*Plan, error) {
	newStmt, err := getRewriteSQLStmt(ctx, sql)
	defer newStmt.Free()
	if err != nil {
		return nil, err
	}
	var whereExpr *tree.Where

	if newStmt.(*tree.Select).Select.(*tree.SelectClause).Where == nil {
		whereExpr = &tree.Where{
			Type: "where",
			Expr: like,
		}
	} else {
		whereExpr = &tree.Where{
			Type: "where",
			Expr: &tree.AndExpr{
				Left:  newStmt.(*tree.Select).Select.(*tree.SelectClause).Where.Expr,
				Right: like,
			},
		}
	}
	// set show statement's like clause to new statement
	newStmt.(*tree.Select).Select.(*tree.SelectClause).Where = whereExpr
	// logutil.Info(tree.String(newStmt, dialect.MYSQL))
	return getReturnDdlBySelectStmt(ctx, newStmt, ddlType)
}

func getRewriteSQLStmt(ctx CompilerContext, sql string) (tree.Statement, error) {
	return getRewriteSQLStmtWithSQLMode(ctx, sql, "")
}

func getRewriteSQLStmtWithSQLMode(ctx CompilerContext, sql, sqlMode string) (tree.Statement, error) {
	newStmts, err := parsers.ParseWithSQLMode(ctx.GetContext(), dialect.MYSQL, sql, 0, sqlMode)
	if err != nil {
		return nil, err
	}
	if len(newStmts) != 1 {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "rewrite can only contain one statement, %d provided", len(newStmts))
	}
	return newStmts[0], nil
}

func getReturnDdlBySelectStmt(ctx CompilerContext, stmt tree.Statement,
	ddlType plan.DataDefinition_DdlType) (*Plan, error) {
	queryPlan, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		return nil, err
	}
	return queryPlan, nil
}
