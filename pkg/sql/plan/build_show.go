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
	"encoding/json"
	"fmt"
	"maps"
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
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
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

		if stmt.AtTsExpr.Type == tree.ATTIMESTAMPSNAPSHOT {
			snapshotSpec = fmt.Sprintf("{snapshot = '%s'}", stmt.AtTsExpr.SnapshotName)
		} else {
			snapshotSpec = fmt.Sprintf("{MO_TS = %d}", snapshot.TS.PhysicalTime)
		}
	}

	name, err := databaseIsValid(getSuitableDBName("", stmt.Name), ctx, snapshot)
	if err != nil {
		return nil, err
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

	createSql := "CREATE DATABASE " + sqlquote.Ident(name)
	if getter, ok := ctx.(databaseCreateSQLGetter); ok {
		if rawCreateSQL, err := getter.GetDatabaseCreateSql(name, snapshot); err == nil && rawCreateSQL != "" {
			if charset, collation, ok := sysview.ExtractDeclaredDatabaseCharsetCollation(ctx.GetContext(), rawCreateSQL); ok {
				createSql = fmt.Sprintf("%s /*!40100 DEFAULT CHARACTER SET %s COLLATE %s */", createSql, charset, collation)
			}
		}
	}
	sqlStr := fmt.Sprintf("SELECT %s AS `Database`, %s AS `Create Database`",
		sqlquote.String(name), sqlquote.String(createSql))

	return returnByRewriteSQL(ctx, sqlStr, plan.DataDefinition_SHOW_CREATEDATABASE)
}

type databaseCreateSQLGetter interface {
	GetDatabaseCreateSql(dbName string, snapshot *Snapshot) (string, error)
}

type restoreTableMetadataKey struct{}

// WithRestoreTableMetadata requests a CREATE skeleton for dependency
// discovery. The ensuing CLONE consumes the complete bound definition.
func WithRestoreTableMetadata(ctx context.Context) context.Context {
	return context.WithValue(ctx, restoreTableMetadataKey{}, true)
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
	isSubscription := false
	if sub, err := ctx.GetSubscriptionMeta(dbName, snapshot); err != nil {
		return nil, err
	} else if sub != nil {
		isSubscription = true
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

	ref, tableDef, err := ctx.Resolve(dbName, tblName, snapshot)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}
	if tableDef.TableType == catalog.SystemViewRel {
		if isSubscription {
			return nil, moerr.NewInvalidInputf(ctx.GetContext(), "cannot show view definition from subscription database %s", dbName)
		}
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

	invisibleIndexes, err := invisibleIndexesForReplay(ctx, ref, tableDef, snapshot)
	if err != nil {
		return nil, err
	}
	ddlStr, _, err := constructShowCreateTableSQL(ctx, tableDef, snapshot, invisibleIndexes...)
	if err != nil {
		return nil, err
	}

	// The rewrite SELECT is always parsed in ordinary mode. Quote the
	// rendered DDL as data so this parse cannot consume its SQL escapes.
	sql := fmt.Sprintf("SELECT %s AS `Table`, %s AS `Create Table`",
		formatStrLit(tblName), formatStrLit(ddlStr))
	// Read the counter at execution time without changing the DDL used for replay.
	// The default CN-local range is not a stable table option.
	if tableDef.AutoIncrOffset > 0 && stmt.AtTsExpr == nil && !isSubscription && !tableDef.IsTemporary && declaredAutoIncrement(ctx.GetContext(), tableDef.Createsql) {
		for _, col := range tableDef.Cols {
			if col.Typ.AutoIncr && !col.Hidden {
				// Zero denotes an unavailable counter. MySQL omits the
				// table option when the next ID is the default (1).
				suffix := fmt.Sprintf("concat(' AUTO_INCREMENT=', cast(internal_auto_increment(%s,%s,%s) as varchar(20)))",
					formatStrLit(dbName), formatStrLit(tblName), formatStrLit(col.Name))
				// Place table options before any PARTITION BY or CLUSTER BY.
				start := findTopLevelByte(ddlStr, '(')
				if start < 0 {
					break
				}
				end := findMatchingParen(ddlStr, start)
				if end <= start {
					break
				}
				sql = fmt.Sprintf("SELECT %s AS `Table`, concat(%s, coalesce(nullif(nullif(%s, ' AUTO_INCREMENT=0'), ' AUTO_INCREMENT=1'), ''),%s) AS `Create Table`",
					formatStrLit(tblName), formatStrLit(ddlStr[:end+1]), suffix, formatStrLit(ddlStr[end+1:]))
				break
			}
		}
	}

	return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_CREATETABLE)
}

// Restores and clones may seed the allocator from a reserved high-water
// mark. Only a table option in the original DDL declares a starting value.
func declaredAutoIncrement(ctx context.Context, ddl string) bool {
	if ddl == "" {
		return false
	}
	stmt := parsers.ParseCatalogDDL(ctx, ddl)
	if stmt == nil {
		return false
	}
	defer stmt.Free()
	if ct, ok := stmt.(*tree.CreateTable); ok {
		for _, o := range ct.Options {
			if ai, ok := o.(*tree.TableOptionAutoIncrement); ok && ai.Value > 1 {
				return true
			}
		}
	}
	return false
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

	// Subscriber privileges do not authorize disclosure of publisher view SQL.
	if sub, err := ctx.GetSubscriptionMeta(dbName, snapshot); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "cannot show view definition from subscription database %s", dbName)
	}

	_, tableDef, err := ctx.Resolve(dbName, tblName, snapshot)
	if err != nil {
		return nil, err
	}
	if tableDef == nil || tableDef.TableType != catalog.SystemViewRel {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "show view '%s' is not a valid view", tblName)
	}
	sqlStr := "select \"%s\" as `View`, \"%s\" as `Create View`, 'utf8mb4' as `character_set_client`, 'utf8mb4_general_ci' as `collation_connection`"
	var viewStr string
	if tableDef.TableType == catalog.SystemViewRel {
		viewStr = tableDef.ViewSql.View
	}

	var viewData ViewData
	err = json.Unmarshal([]byte(viewStr), &viewData)
	if err != nil {
		return nil, err
	}

	// FixMe  We need a better escape function
	stmtStr := strings.ReplaceAll(viewData.Stmt, "\"", "\\\"")
	sqlStr = fmt.Sprintf(sqlStr, tblName, fmt.Sprint(stmtStr))

	// logutil.Info(sqlStr)

	return returnByRewriteSQL(ctx, sqlStr, plan.DataDefinition_SHOW_CREATETABLE)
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
			snapshotSpec = fmt.Sprintf("{snapshot = '%s'}", stmt.AtTsExpr.SnapshotName)
		} else {
			snapshotSpec = fmt.Sprintf("{MO_TS = %d}", snapshot.TS.PhysicalTime)
		}

	}

	// Any account should show database MO_CATALOG_DB_NAME
	accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and datname = '%s')", accountId, MO_CATALOG_DB_NAME)
	sql = fmt.Sprintf("SELECT datname `Database` FROM %s.mo_database %s WHERE (%s) ORDER BY %s", MO_CATALOG_DB_NAME, snapshotSpec, accountClause, catalog.SystemDBAttr_Name)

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
	// Object-only admission must never fall back to an unfiltered legacy plan.
	if stmt.Admission == tree.ShowTablesObjectAdmitted {
		if err := requireCurrentRolesProtocol(ctx.GetContext(), ctx.GetProcess()); err != nil {
			return nil, err
		}
	}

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
			snapshotSpec = fmt.Sprintf("{snapshot = '%s'}", stmt.AtTsExpr.SnapshotName)
		} else {
			snapshotSpec = fmt.Sprintf("{MO_TS = %d}", snapshot.TS.PhysicalTime)
		}

	}

	dbName, err := databaseIsValid(stmt.DBName, ctx, snapshot)
	if err != nil {
		return nil, err
	}

	var tableType string
	if stmt.Full {
		tableType = fmt.Sprintf(", case tbl.relkind when 'v' then 'VIEW' when '%s' then 'CLUSTER TABLE' else 'BASE TABLE' end as Table_type", catalog.SystemClusterRel)
	}

	subName := dbName
	sub, sourceID, _, err := subscriptionShowMetadata(ctx, dbName, snapshot, false)
	if err != nil {
		return nil, err
	}
	if sub != nil {
		if sub.QueryDefinition != "" {
			return buildShowQueryPublicationTables(stmt, ctx, sub)
		}
		accountId = uint32(sub.AccountId)
		dbName = sub.DbName
	}

	mustShowTable := "tbl.relname = 'mo_database' or tbl.relname = 'mo_tables' or tbl.relname = 'mo_columns'"
	clusterTable := fmt.Sprintf(" or tbl.relkind = '%s'", catalog.SystemClusterRel)
	accountClause := fmt.Sprintf("tbl.account_id = %v or (tbl.account_id = 0 and (%s))", accountId, mustShowTable+clusterTable)
	from := fmt.Sprintf("%s.mo_tables %s tbl", MO_CATALOG_DB_NAME, snapshotSpec)
	visibility := ""
	if stmt.Admission != tree.ShowTablesDatabaseAdmitted && stmt.AtTsExpr == nil && sub == nil && !defines.IsInternalExecutor(ctx.GetContext()) &&
		(stmt.Admission == tree.ShowTablesObjectAdmitted || requireCurrentRolesProtocol(ctx.GetContext(), ctx.GetProcess()) == nil) {
		visibility = sysview.MetadataVisibilityCTE(defines.MORPCVersion12, dbName)
		from += " LEFT JOIN (SELECT account_id, rel_id FROM __mo_visible_tables) visible ON visible.account_id = tbl.account_id AND visible.rel_id = tbl.rel_id"
		accountClause = "(" + accountClause + ") AND (visible.rel_id IS NOT NULL OR (tbl.account_id = 0 AND (" + mustShowTable + clusterTable + ")))"
	}
	sql := visibility + fmt.Sprintf("SELECT tbl.relname as %s %s FROM %s WHERE tbl.reldatabase = %s and tbl.relname != '%s' and tbl.relname not like '%s' and %s and tbl.relname != '%s' and tbl.relkind != '%s' and (%s)",
		sqlquote.Ident("Tables_in_"+subName), tableType, from, sqlquote.String(dbName), catalog.MOAutoIncrTable, catalog.IndexTableNamePrefix+"%", catalog.NonTemporaryTableSQLPredicate("tbl"), catalog.MO_ACCOUNT_LOCK, catalog.SystemPartitionRel, accountClause)

	sql += showSubscriptionObjects(sub, sourceID, "tbl.")

	// Do not show sequences.
	sql += fmt.Sprintf(" and tbl.relkind != '%s'", catalog.SystemSequenceRel)

	// Order by relname
	sql += fmt.Sprintf(" ORDER BY tbl.%s", catalog.SystemRelAttr_Name)

	return buildShowMetadataQuery(ctx, sql, sub, stmt.Where, stmt.Like, "Tables_in_"+subName, true)
}

// subscriptionShowMetadata keeps the source database ID out of the wire
// metadata. Contexts that cannot prove the source retain legacy visibility.
func subscriptionShowMetadata(ctx CompilerContext, db string, snapshot *Snapshot, withOwners bool) (*SubscriptionMeta, uint64, map[uint32]string, error) {
	if c, ok := ctx.(interface {
		GetSubscriptionShowMetadata(string, *Snapshot, bool) (*SubscriptionMeta, uint64, map[uint32]string, error)
	}); ok {
		return c.GetSubscriptionShowMetadata(db, snapshot, withOwners)
	}
	sub, err := ctx.GetSubscriptionMeta(db, snapshot)
	return sub, 0, nil, err
}

// Named publications expose their own listed views, not their definitions or
// dependencies. Wildcard subscriptions retain their legacy visibility.
func showSubscriptionObjects(sub *SubscriptionMeta, sourceID uint64, prefix string) string {
	if sub == nil {
		return ""
	}
	if sub.Tables == pubsub.TableAll {
		return fmt.Sprintf(" and %srelkind != '%s'", prefix, catalog.SystemViewRel)
	}
	return fmt.Sprintf(" and %srelname in (%s) and (%srelkind != '%s' or (%s))",
		prefix, publicationShowNames(sub), prefix, catalog.SystemViewRel, publishedViewSourcePredicate(sub, sourceID, prefix))
}

func publicationShowNames(sub *SubscriptionMeta) string {
	names := strings.Split(sub.Tables, pubsub.Sep)
	for i, name := range names {
		names[i] = quoteSQLStringLiteral(name)
	}
	return strings.Join(names, ",")
}

func publishedViewSourcePredicate(sub *SubscriptionMeta, sourceID uint64, prefix string) string {
	if sourceID == 0 {
		return "false"
	}
	return fmt.Sprintf("%saccount_id = %d and %sreldatabase_id = %d", prefix, sub.AccountId, prefix, sourceID)
}

// PublishedViewOwnersSQL runs only in the publisher's metadata context. Keep
// the role catalog out of the SELECT that contains the user's WHERE.
func PublishedViewOwnersSQL(sub *SubscriptionMeta, sourceID uint64) string {
	return fmt.Sprintf(`select distinct tbl.owner, r.role_name
		from mo_catalog.mo_tables tbl join mo_catalog.mo_role r on tbl.owner = r.role_id
		where tbl.relkind = '%s' and tbl.reldatabase = %s and %s and tbl.relname in (%s)`,
		catalog.SystemViewRel, quoteSQLStringLiteral(sub.DbName), publishedViewSourcePredicate(sub, sourceID, "tbl."), publicationShowNames(sub))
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
	sub, sourceID, _, err := subscriptionShowMetadata(ctx, dbName, snapshot, false)
	if err != nil {
		return nil, err
	}
	if sub != nil {
		if sub.QueryDefinition != "" {
			return markQueryPublicationMetadata(returnByRewriteSQL(ctx, "SELECT CAST(1 AS BIGINT) AS "+sqlquote.Ident("Number of tables in "+dbName), plan.DataDefinition_SHOW_TABLES))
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
	sql := fmt.Sprintf("SELECT count(relname) `Number of tables in %s` FROM %s.mo_tables WHERE reldatabase = '%s' and relname != '%s' and relname not like '%s' and %s and relname != '%s' and (%s)",
		subName, MO_CATALOG_DB_NAME, dbName, catalog.MOAutoIncrTable, catalog.IndexTableNamePrefix+"%", catalog.NonTemporaryTableSQLPredicate(""), catalog.MO_ACCOUNT_LOCK, accountClause)

	sql += showSubscriptionObjects(sub, sourceID, "")

	ddlType := plan.DataDefinition_SHOW_TABLES
	return returnByRewriteSQL(ctx, sql, ddlType)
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
		if !queryPublicationExportMatches(sub.Name, tblName, ctx.GetLowerCaseTableNames()) {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
		}
		definition, err := pubsub.DecodeQueryPublication(sub.QueryDefinition)
		if err != nil {
			return nil, err
		}
		return markQueryPublicationMetadata(returnByRewriteSQL(ctx, fmt.Sprintf("SELECT CAST(%d AS BIGINT) AS %s", len(definition.Columns), sqlquote.Ident("Number of columns in "+tblName)), plan.DataDefinition_SHOW_COLUMNS))
	}
	obj, tableDef, err := ctx.Resolve(dbName, tblName, nil)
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

	if accountId == catalog.System_Account {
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

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowTableValues(stmt *tree.ShowTableValues, ctx CompilerContext) (*Plan, error) {
	dbName, err := databaseIsValid(getSuitableDBName(stmt.Table.GetDBName(), stmt.DbName), ctx, nil)
	if err != nil {
		return nil, err
	}

	tblName := string(stmt.Table.ToTableName().ObjectName)
	obj, tableDef, err := ctx.Resolve(dbName, tblName, nil)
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

	ddlType := plan.DataDefinition_SHOW_TARGET

	sql := "SELECT"
	isAllNull := true
	for _, col := range tableDef.Cols {
		if col.Hidden {
			continue
		}
		colName := col.Name
		if types.T(col.GetTyp().Id) == types.T_json {
			sql += " null as `max(%s)`, null as `min(%s)`,"
			sql = fmt.Sprintf(sql, colName, colName)
		} else {
			sql += " max(%s), min(%s),"
			sql = fmt.Sprintf(sql, colName, colName)
			isAllNull = false
		}
	}
	sql = sql[:len(sql)-1]
	sql += " FROM %s"

	if isAllNull {
		sql += " LIMIT 1"
	}
	sql = fmt.Sprintf(sql, tblName)

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowColumns(stmt *tree.ShowColumns, ctx CompilerContext) (*Plan, error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	dbName, err := databaseIsValid(stmt.TargetDatabase(), ctx, nil)
	if err != nil {
		return nil, err
	}

	tblName := string(stmt.Table.ToTableName().ObjectName)
	if sub, err := ctx.GetSubscriptionMeta(dbName, nil); err == nil && sub != nil && sub.QueryDefinition != "" {
		return buildShowQueryPublicationColumns(stmt, ctx, sub, tblName)
	}

	obj, tableDef, err := ctx.Resolve(dbName, tblName, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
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
	// System catalogs have an existing MO-specific introspection contract.
	mysqlColumns := true
	switch strings.ToLower(dbName) {
	case MO_CATALOG_DB_NAME, INFORMATION_SCHEMA, "mysql", "system", "system_metrics", "mo_task", "performance_schema":
		mysqlColumns = false
	}
	columnType := "mo_show_visible_bin(col.atttyp, 3)"
	if mysqlColumns && !tableDef.IsTemporary {
		const base = "lower(mo_show_visible_bin(col.atttyp, 2))"
		columnType = "case when " + base + " in ('tinyint','smallint','mediumint','int','bigint','tinyint unsigned','smallint unsigned','mediumint unsigned','int unsigned','bigint unsigned','blob','text','date') then " + base + " else lower(" + columnType + ") end"
	}
	if tableDef.IsTemporary {
		// Temporary column metadata uses MySQL type names. ENUM labels are
		// formatted by the separate branch.
		var floatTypes strings.Builder
		for _, col := range tableDef.Cols {
			if col.Hidden || !types.T(col.Typ.Id).IsFloat() {
				continue
			}
			rendered, err := FormatColType(col.Typ)
			if err != nil {
				return nil, err
			}
			fmt.Fprintf(&floatTypes, " when col.attname = %s then %s",
				sqlquote.String(col.GetOriginCaseName()), sqlquote.String(strings.ToLower(rendered)))
		}
		const baseType = "lower(mo_show_visible_bin(col.atttyp, 2))"
		fullType := "lower(" + columnType + ")"
		columnType = "case" + floatTypes.String() + " when " + baseType +
			" in ('tinyint','smallint','mediumint','int','bigint'," +
			"'tinyint unsigned','smallint unsigned','mediumint unsigned','int unsigned','bigint unsigned'," +
			"'blob','text','date') then " + baseType +
			" when " + fullType + " in ('datetime(0)','timestamp(0)','time(0)') then " + baseType +
			" else " + fullType + " end"
	}

	var sql strings.Builder
	fmt.Fprintf(&sql, "SELECT col.attname `Field`, CASE WHEN LENGTH(col.attr_enum) > 0 THEN mo_show_visible_bin_enum(col.atttyp, col.attr_enum) ELSE %s END AS `Type`, ", columnType)
	if stmt.Full {
		fmt.Fprintf(&sql, "%s `Collation`, ", showColumnCollationSQL(ctx.GetContext(), tableDef))
	}
	fmt.Fprintf(&sql, "iff(col.attnotnull = 0, 'YES', 'NO') `Null`, %s, mo_show_visible_bin(col.att_default, 4) `Default`, CASE WHEN ", keyStr)
	if accountId == catalog.System_Account {
		sql.WriteString("tbl.relkind = 'r' and ")
	}
	sql.WriteString("col.att_is_auto_increment = 1 THEN 'auto_increment' WHEN col.attr_has_generated = 1 THEN mo_show_visible_bin(col.attr_generated, 6) ELSE '' END AS `Extra`")
	if stmt.Full {
		sql.WriteString(", 'select,insert,update,references' `Privileges`")
	}
	if stmt.Full || !mysqlColumns {
		sql.WriteString(", col.att_comment `Comment`")
	}
	fmt.Fprintf(&sql, " FROM %s.mo_columns col left join %s.mo_tables tbl ON col.att_relname_id = tbl.rel_id WHERE col.att_database = %s AND col.att_relname = %s AND ",
		MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, sqlquote.String(dbName), sqlquote.String(catalogTblName))
	// The catalog binder scopes tenant scans, including shared account-0 rows.
	if accountId == catalog.System_Account {
		fmt.Fprintf(&sql, "(col.account_id = %d", accountId)
		sql.WriteString(" or (col.account_id = 0 and (col.att_relname = 'mo_database' or col.att_relname = 'mo_tables' or col.att_relname = 'mo_columns'")
		if util.TableIsClusterTable(tableDef.GetTableType()) {
			fmt.Fprintf(&sql, " or col.att_relname = %s", sqlquote.String(catalogTblName))
		}
		sql.WriteString("))) AND ")
	}
	sql.WriteString("col.att_is_hidden = 0 ORDER BY col.attnum")

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql.String(), stmt.Where, ddlType)
	}

	if stmt.Like != nil {
		// append filter [AND ma.attname like stmt.Like] to WHERE clause
		likeExpr := stmt.Like
		likeExpr.Left = tree.NewUnresolvedColName("attname")
		return returnByLikeAndSQL(ctx, sql.String(), likeExpr, ddlType)
	}

	return returnByRewriteSQL(ctx, sql.String(), ddlType)
}

func showColumnCollationSQL(ctx context.Context, table *TableDef) string {
	declared, tableDefault := declaredColumnCollations(ctx, table)
	collation := effectiveTextDefault(table, tableDefault)
	if collation == "utf8_general_ci" {
		collation = "utf8mb4_general_ci"
	}
	var expr strings.Builder
	for _, col := range table.Cols {
		if col.Hidden || (!supportsColumnCharset(&col.Typ) && !isEnumOrSetPlanType(&col.Typ)) {
			continue
		}
		var name string
		if isEnumOrSetPlanType(&col.Typ) {
			name = types.EnumCollationName(col.Typ.EnumCollation)
		}
		if name == "" {
			if declaredName, explicit := declared[col.Name]; explicit {
				name = declaredName
				if name == "" && hasExplicitUTF8MB4Bin(&col.Typ) {
					name = "utf8mb4_bin"
				}
			}
		}
		if name == "" {
			name = collation
		}
		if name == "" && hasExplicitUTF8MB4Bin(&col.Typ) {
			name = "utf8mb4_bin"
		}
		if name == "" {
			name = "utf8_bin"
		}
		if expr.Len() == 0 {
			expr.WriteString("case col.attname")
		}
		fmt.Fprintf(&expr, " when %s then %s", sqlquote.String(col.GetOriginCaseName()), sqlquote.String(name))
	}
	if expr.Len() == 0 {
		return "cast(null as varchar)"
	}
	expr.WriteString(" else null end")
	return expr.String()
}

func buildShowTableStatus(stmt *tree.ShowTableStatus, ctx CompilerContext) (p *Plan, err error) {
	if stmt.Like != nil && stmt.Where != nil {
		return nil, moerr.NewSyntaxError(ctx.GetContext(), "like clause and where clause cannot exist at the same time")
	}

	dbName, err := databaseIsValid(stmt.DbName, ctx, nil)
	if err != nil {
		return nil, err
	}

	stmt.DbName = dbName

	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	sub, sourceID, owners, err := subscriptionShowMetadata(ctx, dbName, nil, true)
	if err != nil {
		return nil, err
	}
	logical := sub.GetQueryDefinition() != ""
	if logical {
		defer func() { p, err = markQueryPublicationMetadata(p, err) }()
	}

	if sub != nil && !logical {
		accountId = uint32(sub.AccountId)
		dbName = sub.DbName
	}

	mustShowTable := "relname = 'mo_database' or relname = 'mo_tables' or relname = 'mo_columns'"
	accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and (%s))", accountId, mustShowTable)
	// Subscription DB: skip internal_auto_increment and other heavy lookups, use 0 for Auto_increment and stats.
	autoIncrExpr := "if(relkind = 'v', NULL, coalesce(internal_auto_increment(reldatabase, relname), 0))"
	if sub != nil {
		autoIncrExpr = "0"
	}
	projection := showTableStatusProjection(autoIncrExpr, !logical && sub != nil && sub.Tables != pubsub.TableAll && sourceID != 0, owners)
	sql := fmt.Sprintf(`select %s from %s.mo_tables
		where reldatabase = %s and relkind != '%s' and relname != '%s'
		and relname not like '%s' and relname != '%s' and (%s)`,
		projection, MO_CATALOG_DB_NAME, sqlquote.String(dbName), catalog.SystemPartitionRel, catalog.MOAutoIncrTable, catalog.IndexTableNamePrefix+"%", catalog.MO_ACCOUNT_LOCK, accountClause)

	if logical {
		sql += " and 1=0"
		sub = nil
	} else {
		sql += showSubscriptionObjects(sub, sourceID, "")
	}
	return buildShowMetadataQuery(ctx, sql, sub, stmt.Where, stmt.Like, "Name", false)
}

// showMetadataRewrite marks a SELECT generated for SHOW. Only SHOW TABLES
// and SHOW TABLE STATUS identify a base whose scans need special visibility.
// User predicates belong to the outer SELECT, never to that base.
type showMetadataRewrite struct {
	base              *tree.Select
	source            *tree.AliasedTableExpr
	sub               *SubscriptionMeta
	processListFormat query.ProcessListFormat
}

const showMetadataScanOption = "show-metadata-scan"

// IsShowMetadataScan identifies catalog scans generated by the SHOW rewriter.
func IsShowMetadataScan(n *Node) bool {
	return n.GetNodeType() == plan.Node_TABLE_SCAN && n.GetExtraOptions() == showMetadataScanOption
}

func buildShowMetadataQuery(ctx CompilerContext, sql string, sub *SubscriptionMeta, where *tree.Where, like *tree.ComparisonExpr, name string, ordered bool) (*Plan, error) {
	filtered := where != nil || like != nil
	if filtered {
		sql = fmt.Sprintf("SELECT * FROM (%s) tbl", sql)
		if ordered {
			sql += " ORDER BY " + sqlquote.Ident(name)
		}
	}
	rewrite, err := getRewriteSQLStmt(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rewrite.Free()
	stmt := rewrite.(*tree.Select)
	base := stmt
	if filtered {
		outer := stmt.Select.(*tree.SelectClause)
		base = nil
		if relation := showMetadataSingleTable(outer.From); relation != nil {
			base = numericProjectionTableSelect(relation.Expr)
		}
		if base == nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "SHOW metadata rewrite missing derived SELECT")
		}
		if like != nil {
			predicate := *like
			predicate.Left = tree.NewUnresolvedColName(name)
			where = &tree.Where{Type: "where", Expr: &predicate}
		}
		outer.Where = where
		defer func() { outer.Where = nil }() // The original SHOW owns its predicate.
	}
	scope := &showMetadataRewrite{base: base, sub: sub}
	if sub != nil {
		// Subscription rewrites have exactly one direct catalog relation.
		scope.source = showMetadataSingleTable(base.Select.(*tree.SelectClause).From)
		if scope.source == nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "SHOW metadata rewrite missing source scan")
		}
	}
	return scope.build(ctx, stmt)
}

func (scope *showMetadataRewrite) build(ctx CompilerContext, stmt *tree.Select) (*Plan, error) {
	return buildSelectWithMetadata(plan.Query_SELECT, ctx, stmt, false, false, true, false, nil, nil, scope)
}

// The parser wraps a sole FROM relation in a join with no right child.
func showMetadataSingleTable(from *tree.From) *tree.AliasedTableExpr {
	if from == nil || len(from.Tables) != 1 {
		return nil
	}
	relation := from.Tables[0]
	if join, ok := relation.(*tree.JoinTableExpr); ok && join.Right == nil {
		relation = join.Left
	}
	table, _ := relation.(*tree.AliasedTableExpr)
	return table
}

// The SHOW predicate binds against this projection. For published views the
// values must already match the values sent to the client, including NULLs.
func showTableStatusProjection(autoIncr string, publishedViews bool, owners map[uint32]string) string {
	fields := [...]struct{ name, expr string }{
		{"Name", "relname"}, {"Engine", "'Tae'"}, {"Row_format", "'Dynamic'"},
		{"Rows", "0"}, {"Avg_row_length", "0"}, {"Data_length", "0"},
		{"Max_data_length", "0"}, {"Index_length", "0"}, {"Data_free", "'NULL'"},
		{"Auto_increment", autoIncr}, {"Create_time", "created_time"},
		{"Update_time", "'NULL'"}, {"Check_time", "'NULL'"}, {"Collation", "'utf8mb4_bin'"},
		{"Checksum", "'NULL'"}, {"Create_options", "''"}, {"Comment", "rel_comment"},
		{"Role_id", "owner"}, {"Role_name", "'-'"},
	}
	view := "relkind = '" + catalog.SystemViewRel + "'"
	var sql strings.Builder
	for i, f := range fields {
		if i != 0 {
			sql.WriteString(", ")
		}
		if publishedViews {
			switch f.name {
			case "Name", "Create_time", "Role_id":
			case "Comment":
				f.expr = fmt.Sprintf("if(%s, 'VIEW', %s)", view, f.expr)
			case "Role_name":
				name := "NULL"
				if len(owners) != 0 {
					var cases strings.Builder
					cases.WriteString("case owner")
					for _, id := range slices.Sorted(maps.Keys(owners)) {
						fmt.Fprintf(&cases, " when %d then %s", id, quoteSQLStringLiteral(owners[id]))
					}
					cases.WriteString(" end")
					name = cases.String()
				}
				f.expr = fmt.Sprintf("if(%s, %s, %s)", view, name, f.expr)
			default:
				f.expr = fmt.Sprintf("if(%s, NULL, %s)", view, f.expr)
			}
		}
		fmt.Fprintf(&sql, "%s as %s", f.expr, sqlquote.Ident(f.name))
	}
	return sql.String()
}

// Native prepares need a plan even though text SHOW COLLATION is handled by the frontend.
func buildShowCollation(stmt *tree.ShowCollation, ctx CompilerContext) (*Plan, error) {
	const sql = "SELECT COLLATION_NAME AS `Collation`, CHARACTER_SET_NAME AS `Charset`, ID AS `Id`, " +
		"CASE WHEN COLLATION_NAME = 'utf8mb4_0900_ai_ci' AND IS_DEFAULT = 'YES' THEN 'Yes' ELSE IS_DEFAULT END AS `Default`, " +
		"IS_COMPILED AS `Compiled`, SORTLEN AS `Sortlen`, PAD_ATTRIBUTE AS `Pad_attribute` FROM information_schema.COLLATIONS"
	return buildFilteredShow(ctx, sql, "collation", stmt.Like, stmt.Where)
}

// Apply LIKE and WHERE to the public column aliases of the SHOW result.
// A prepared statement may reuse the syntax tree, so leave the filter intact.
func buildFilteredShow(ctx CompilerContext, sql, column string, filter *tree.ComparisonExpr, where *tree.Where) (*Plan, error) {
	const typ = plan.DataDefinition_SHOW_TARGET
	if filter != nil {
		like := *filter
		like.Left = tree.NewUnresolvedColName(column)
		var expr tree.Expr = &like
		if where != nil {
			expr = &tree.AndExpr{Left: expr, Right: where.Expr}
		}
		where = &tree.Where{Type: "where", Expr: expr}
	}
	if where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, where, typ)
	}
	return returnByRewriteSQL(ctx, sql, typ)
}

// Match MySQL 8.0 SHOW ENGINES widths. InnoDB is the compatibility
// name for the default TAE engine.
const showEnginesSQL = "SELECT CAST(column_0 AS VARCHAR(64)) AS `Engine`, " +
	"CAST(column_1 AS VARCHAR(8)) AS `Support`, CAST(column_2 AS VARCHAR(80)) AS `Comment`, " +
	"CAST(column_3 AS VARCHAR(3)) AS `Transactions`, CAST(column_4 AS VARCHAR(3)) AS `XA`, " +
	"CAST(column_5 AS VARCHAR(3)) AS `Savepoints` FROM (VALUES " +
	"ROW('InnoDB', 'DEFAULT', 'MySQL compatibility name for MatrixOne TAE', 'YES', 'NO', 'YES'), " +
	"ROW('TAE', 'YES', 'MatrixOne transactional storage engine', 'YES', 'NO', 'YES')" +
	") AS v ORDER BY column_0"

// SHOW PRIVILEGES describes privilege names, independent of the caller's
// grants. Distinguish the MySQL vocabulary from MatrixOne's grant syntax.
// Keep the VALUES scan wide enough for names and contexts that exceed
// MySQL's display widths (10 and 15). The frontend sets wire metadata.
const showPrivilegesSQL = "SELECT CAST(column_0 AS VARCHAR(64)) AS `Privilege`, " +
	"CAST(column_1 AS VARCHAR(64)) AS `Context`, CAST(column_2 AS VARCHAR(128)) AS `Comment` " +
	`FROM (VALUES
	ROW('All', 'Accounts,Databases,Tables', 'All privileges at the specified scope'),
	ROW('Alter', 'Tables', 'Use ALTER TABLE or ALTER VIEW in MatrixOne'),
	ROW('Alter account', 'Server Admin', 'Change account settings'),
	ROW('Alter role', 'Accounts', 'Change roles'),
	ROW('Alter table', 'Databases', 'Change table structure'),
	ROW('Alter user', 'Accounts', 'Change users'),
	ROW('Alter view', 'Databases', 'Change views'),
	ROW('Connect', 'Accounts', 'Connect to the account'),
	ROW('Create', 'Databases,Tables,Indexes', 'Use CREATE DATABASE, CREATE TABLE or INDEX in MatrixOne'),
	ROW('Create account', 'Server Admin', 'Create accounts'),
	ROW('Create database', 'Accounts', 'Create databases'),
	ROW('Create role', 'Accounts', 'Create roles'),
	ROW('Create table', 'Databases', 'Create tables'),
	ROW('Create user', 'Accounts', 'Create users'),
	ROW('Create view', 'Databases', 'Create views'),
	ROW('Delete', 'Tables', 'Delete existing rows'),
	ROW('Drop', 'Databases,Tables', 'Use DROP DATABASE, DROP TABLE or DROP VIEW in MatrixOne'),
	ROW('Drop account', 'Server Admin', 'Drop accounts'),
	ROW('Drop database', 'Accounts', 'Drop databases'),
	ROW('Drop role', 'Accounts', 'Drop roles'),
	ROW('Drop table', 'Databases', 'Drop tables'),
	ROW('Drop user', 'Accounts', 'Drop users'),
	ROW('Drop view', 'Databases', 'Drop views'),
	ROW('Execute', 'Functions', 'CALL uses database privileges in MatrixOne'),
	ROW('File', 'File access on server', 'MySQL compatibility name only'),
	ROW('Grant option', 'Databases,Tables,Functions,Procedures', 'Use WITH GRANT OPTION to delegate privileges'),
	ROW('Index', 'Tables', 'Create or drop indexes'),
	ROW('Insert', 'Tables', 'Insert new rows'),
	ROW('Manage grants', 'Accounts', 'Manage grants'),
	ROW('Ownership', 'Databases,Tables', 'Own a database or table'),
	ROW('Process', 'Server Admin', 'MySQL compatibility name only'),
	ROW('Reference', 'Tables', 'Create foreign keys'),
	ROW('References', 'Tables', 'Use REFERENCE in MatrixOne'),
	ROW('Reload', 'Server Admin', 'MySQL compatibility name only'),
	ROW('Select', 'Tables', 'Retrieve rows from table'),
	ROW('Show databases', 'Accounts', 'List databases'),
	ROW('Show tables', 'Databases', 'List tables'),
	ROW('Show view', 'Views', 'MySQL compatibility name only'),
	ROW('Super', 'Server Admin', 'MySQL compatibility name only'),
	ROW('Truncate', 'Tables', 'Truncate tables'),
	ROW('Update', 'Tables', 'Update existing rows'),
	ROW('Upgrade account', 'Server Admin', 'Upgrade accounts')
	) AS v ORDER BY column_0`

func buildShowTarget(stmt *tree.ShowTarget, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	sql := ""
	switch stmt.Type {
	case tree.ShowEngines:
		sql = showEnginesSQL
	case tree.ShowPrivileges:
		sql = showPrivilegesSQL
	case tree.ShowPlugins:
		// Expose the protocol schema without advertising uninstalled MySQL plugins.
		sql = "select '' as `Name`, '' as `Status`, '' as `Type`, cast(null as varchar(64)) as `Library`, '' as `License` where 0"
	case tree.ShowCharset:
		sql = "SELECT CHARACTER_SET_NAME AS `Charset`, DESCRIPTION AS `Description`, " +
			"DEFAULT_COLLATE_NAME AS `Default collation`, MAXLEN AS `Maxlen` " +
			"FROM information_schema.CHARACTER_SETS ORDER BY CHARACTER_SET_NAME"
		return buildFilteredShow(ctx, sql, "charset", stmt.Like, stmt.Where)
	case tree.ShowTriggers:
		return buildShowTriggers(stmt, ctx)
	case tree.ShowEvents:
		// The event scheduler is unsupported, but clients still expect the result schema.
		sql = "select " +
			"'' as `Db`, '' as `Name`, '' as `Definer`, '' as `Time zone`, '' as `Type`, " +
			"cast(null as datetime) as `Execute at`, '' as `Interval value`, '' as `Interval field`, " +
			"cast(null as datetime) as `Starts`, cast(null as datetime) as `Ends`, " +
			"'' as `Status`, cast(0 as unsigned) as `Originator`, " +
			"'' as `character_set_client`, '' as `collation_connection`, '' as `Database Collation` where 0"
	default:
		sql = "select 1 where 0"
	}
	return returnByRewriteSQL(ctx, sql, ddlType)
}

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

	tblName := stmt.TableName.GetTableName()
	obj, tableDef, err := ctx.Resolve(dbName, tblName, snapshot)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}

	ddlType := plan.DataDefinition_SHOW_INDEX

	if obj.PubInfo != nil {
		sub := &SubscriptionMeta{
			AccountId: obj.PubInfo.GetTenantId(),
		}
		dbName = obj.SchemaName
		ctx.SetQueryingSubscription(sub)
		defer func() {
			ctx.SetQueryingSubscription(nil)
		}()
	}

	sql := "select " +
		"%s as `Table`, " +
		"if(`idx`.`type` IN ('PRIMARY', 'UNIQUE'), 0, 1) as `Non_unique`, " +
		"`idx`.`name` as `Key_name`, " +
		"`idx`.`ordinal_position` as `Seq_in_index`, " +
		"`idx`.`column_name` as `Column_name`, " +
		sysview.IndexCollationExpr + " as `Collation`, 0 as `Cardinality`, " +
		// Retained prefix lengths come from the canonical index metadata:
		// the number of indexed characters when the part carries a prefix,
		// actual SQL NULL for whole-column index parts (#30935).
		"mo_index_sub_part(`idx`.`algo_params`, `idx`.`column_name`) as `Sub_part`, " +
		"'NULL' as `Packed`, " +
		"if(`tcl`.`attnotnull` = 0, 'YES', '') as `Null`, " +
		"`idx`.`algo` as 'Index_type', " +
		"'' as `Comment`, " +
		"`idx`.`comment` as `Index_comment`, " +
		"`idx`.`algo_params` as `Index_params`, " +
		"if(`idx`.`is_visible` = 1, 'YES', 'NO') as `Visible`, " +
		"cast(NULL as varchar(256)) as `Expression` " +
		"from `%s`.`mo_indexes` `idx` left join `%s`.`mo_columns` `tcl` " +
		"on (`idx`.`table_id` = `tcl`.`att_relname_id` and `idx`.`column_name` = `tcl`.`attname`) " +
		"where `tcl`.`att_database` = %s AND " +
		"`tcl`.`att_relname` = %s AND " +
		"`idx`.`column_name` NOT LIKE %s " +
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
		"`idx`.`algo_params`, `idx`.`is_visible`"

	displayTblName := tblName
	if tableDef.IsTemporary {
		tblName = tableDef.Name
	}
	showIndexSql := fmt.Sprintf(sql, sqlquote.String(displayTblName), MO_CATALOG_DB_NAME, MO_CATALOG_DB_NAME, sqlquote.String(dbName), sqlquote.String(tblName), sqlquote.String(catalog.AliasPrefix+"%"))

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, showIndexSql, stmt.Where, ddlType)
	}
	return returnByRewriteSQL(ctx, showIndexSql, ddlType)
}

func buildShowGrants(stmt *tree.ShowGrants, ctx CompilerContext) (*Plan, error) {
	// The user-grants rewrite expands every granted role. Reject USING until
	// we can validate membership and restrict the expansion to the requested roles.
	if stmt.ShowGrantType == tree.GrantForUser && len(stmt.Roles) > 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "SHOW GRANTS ... USING")
	}

	const grant = "select concat('GRANT ', p.privilege_name, ' ON ', p.obj_type, ' ', " +
		"case p.obj_type when 'account' then '' else p.privilege_level end, "
	if stmt.ShowGrantType == tree.GrantForRole {
		name := stmt.Roles[0].UserName
		sql := grant + sqlquote.String(" "+sqlquote.Ident(name)) + ") as " + sqlquote.Ident("Grants for "+name) +
			" from mo_catalog.mo_role_privs as p where p.role_id >= 0 and p.role_name = " + sqlquote.String(name)
		return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_TARGET)
	}

	username, host := stmt.Username, stmt.Hostname
	if username == "" {
		username = ctx.GetUserName()
	}
	if host == "" || host == "%" {
		host = MO_DEFUALT_HOSTNAME
	}
	// Direct grants have no mo_user_grant membership. Project the signed
	// principal key used by frontend.userPrivilegeID alongside each granted
	// role. UNION ALL preserves distinct records with the same display text.
	target := " " + sqlquote.Ident(username) + "@" + sqlquote.Ident(host)
	sql := grant + sqlquote.String(target) + ") as " + sqlquote.Ident("Grants for "+username+"@"+host) +
		" from mo_catalog.mo_user as u join (" +
		"select user_id, role_id from mo_catalog.mo_user_grant " +
		"union all select user_id, -1 - cast(user_id as bigint) as role_id from mo_catalog.mo_user" +
		") as g on g.user_id = u.user_id join mo_catalog.mo_role_privs as p on g.role_id = p.role_id" +
		" where u.user_name = " + sqlquote.String(username) + " and u.user_host = " + sqlquote.String(host)
	return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_TARGET)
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
	ddlType := plan.DataDefinition_SHOW_TARGET
	// Filter out ccpr snapshots (snapshots with names starting with 'ccpr_')
	// and branch-managed snapshots (mo_snapshots.kind = 'branch', inserted
	// by `DATA BRANCH CREATE` to protect LCA-side history — they are an
	// implementation detail and must stay invisible to users; see
	// docs/design/data_branch_protect_snapshot.md §7.1).
	sql := fmt.Sprintf(
		"SELECT sname as `SNAPSHOT_NAME`, CAST_NANO_TO_TIMESTAMP(ts) as `TIMESTAMP`,  level as `SNAPSHOT_LEVEL`, account_name as `ACCOUNT_NAME`, database_name as `DATABASE_NAME`, table_name as `TABLE_NAME` FROM %s.mo_snapshots WHERE sname NOT LIKE 'ccpr_%%' AND kind != '%s' ORDER BY ts DESC",
		MO_CATALOG_DB_NAME, databranchutils.BranchSnapshotKind,
	)

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowPitr(stmt *tree.ShowPitr, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_TARGET
	curAccountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}

	//offset := getOffsetFromUTC()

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
			"		pitr_unit  as `PITR_UNIT` FROM %s.mo_pitr "+
			"where "+
			"	create_account = %d and pitr_name != '%s' "+
			"ORDER BY "+
			"	create_time DESC",
		MO_CATALOG_DB_NAME, curAccountId, SYSMOCATALOGPITR)

	newCtx := ctx.GetContext()
	if curAccountId != catalog.System_Account {
		newCtx = context.WithValue(newCtx, defines.TenantIDKey{}, catalog.System_Account)
	}
	ctx.SetContext(newCtx)

	if stmt.Where != nil {
		return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
	}

	return returnByRewriteSQL(ctx, sql, ddlType)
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

	// if stmt.Like != nil {
	//  // here will error because stmt.Like.Left is nil, you need add left expr like : stmt.Like.Left = tree.SetUnresolvedName("column_name")
	//  // but we have no column name, because Variables is save in a hashmap in frontend, not a table.
	// 	expr, err := binder.bindComparisonExpr(stmt.Like, 0, false)
	// 	if err != nil {
	// 		return nil, err
	// 	}
	// 	showVariables.Where = append(showVariables.Where, expr)
	// }
	// if stmt.Where != nil {
	// 	exprs, err := splitAndBindCondition(stmt.Where.Expr, &BindContext{})
	// 	if err != nil {
	// 		return nil, err
	// 	}
	// 	showVariables.Where = append(showVariables.Where, exprs...)
	// }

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

func buildShowStatus(stmt *tree.ShowStatus, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_SHOW_STATUS
	sql := "select '' as `Variable_name`, '' as `Value` where 0"
	if source, ok := ctx.(interface{ SessionShowFields() uint64 }); ok && !stmt.Global {
		sql = fmt.Sprintf("select 'Com_show_fields' as `Variable_name`, '%d' as `Value`", source.SessionShowFields())
		if stmt.Where != nil {
			return returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType)
		}
		if stmt.Like != nil {
			pattern := *stmt.Like
			pattern.Left = tree.NewUnresolvedColName("Variable_name")
			pattern.Op = tree.ILIKE
			return returnByLikeAndSQL(ctx, "select * from ("+sql+") as counters", &pattern, ddlType)
		}
	}
	return returnByRewriteSQL(ctx, sql, ddlType)
}

func buildShowProcessList(stmt *tree.ShowProcessList, ctx CompilerContext) (*Plan, error) {
	format := query.ProcessListFormat_MySQLProcessList
	if stmt.Full {
		format = query.ProcessListFormat_MySQLFullProcessList
	}
	sql := "select id as `Id`, user as `User`, host as `Host`, db, command as `Command`, " +
		"`time` as `Time`, state as `State`, info as `Info` from processlist() a"
	rewrite, err := getRewriteSQLStmt(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rewrite.Free()
	return (&showMetadataRewrite{processListFormat: format}).build(ctx, rewrite.(*tree.Select))
}

func buildShowCreatePublications(stmt *tree.ShowCreatePublications, ctx CompilerContext) (*Plan, error) {
	if provider, ok := ctx.(queryPublicationCreateProvider); ok {
		definition, err := provider.QueryPublicationCreate(stmt.Name)
		if err != nil {
			return nil, err
		}
		if definition != nil {
			return buildShowQueryPublicationCreate(ctx, stmt.Name, definition)
		}
	}
	ddlType := plan.DataDefinition_SHOW_TARGET
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf("SELECT pub_name AS Publication, concat('CREATE PUBLICATION ', pub_name, ' DATABASE ', database_name, CASE table_list WHEN '*' THEN '' ELSE concat(' TABLE ', table_list) END, ' ACCOUNT ', account_list) AS 'Create Publication' FROM mo_catalog.mo_pubs WHERE account_id = %d AND pub_name=%s;", accountId, sqlquote.String(stmt.Name))
	ctx.SetContext(defines.AttachAccountId(ctx.GetContext(), catalog.System_Account))
	// A missing or TABLE publication can become a QUERY publication with a different result schema.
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

func returnByWhereAndBaseSQL(ctx CompilerContext, baseSQL string,
	where *tree.Where, ddlType plan.DataDefinition_DdlType) (*Plan, error) {
	sql := fmt.Sprintf("SELECT * FROM (%s) tbl", baseSQL)
	// logutil.Info(sql)
	newStmt, err := getRewriteSQLStmt(ctx, sql)
	defer newStmt.Free()
	if err != nil {
		return nil, err
	}
	// set show statement's where clause to new statement
	newStmt.(*tree.Select).Select.(*tree.SelectClause).Where = where
	return getReturnDdlBySelectStmt(ctx, newStmt, ddlType)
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
	newStmts, err := parsers.Parse(ctx.GetContext(), dialect.MYSQL, sql, 0)
	if err != nil {
		return nil, err
	}
	if len(newStmts) != 1 {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "rewrite can only contain one statement, %d provided", len(newStmts))
	}
	return newStmts[0], nil
}

func getReturnDdlBySelectStmt(ctx CompilerContext, stmt tree.Statement,
	_ plan.DataDefinition_DdlType) (*Plan, error) {
	sel, ok := stmt.(*tree.Select)
	if !ok {
		return nil, moerr.NewInternalError(ctx.GetContext(), "SHOW rewrite requires a SELECT")
	}
	return (&showMetadataRewrite{}).build(ctx, sel)
}
