// Copyright 2021 Matrix Origin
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

package frontend

import (
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// IsAdministrativeStatement checks the statement is the administrative statement.
func IsAdministrativeStatement(stmt tree.Statement) bool {
	switch st := stmt.(type) {
	case *tree.CreateAccount, *tree.DropAccount, *tree.AlterAccount,
		*tree.CreateUser, *tree.DropUser, *tree.AlterUser, *tree.RenameUser,
		*tree.CreateRole, *tree.DropRole,
		*tree.Revoke, *tree.Grant,
		*tree.SetDefaultRole, *tree.SetRole, *tree.SetPassword:
		return true
	case *tree.Use:
		return st.IsUseRole()
	}
	return false
}

// IsParameterModificationStatement checks the statement is the statement of parameter modification statement.
func IsParameterModificationStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.SetVar:
		return true
	}
	return false
}

// IsPrepareStatement checks the statement is the Prepare statement.
func IsPrepareStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.PrepareStmt, *tree.PrepareString, *tree.PrepareVar:
		return true
	}
	return false
}

// IsDDL checks the statement is the DDL statement.
func IsDDL(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.CreateTable, *tree.DropTable,
		*tree.CreateView, *tree.DropView, *tree.AlterView, *tree.AlterTable, *tree.RenameTable,
		*tree.CreatePropertyGraph, *tree.DropPropertyGraph,
		*tree.CreateDatabase, *tree.AlterDatabase, *tree.DropDatabase, *tree.CreateSequence, *tree.AlterSequence, *tree.DropSequence,
		*tree.CreateIndex, *tree.DropIndex, *tree.TruncateTable,
		*tree.CreateHiveCatalog, *tree.DropHiveCatalog, *tree.CreateIcebergCatalog, *tree.AlterIcebergCatalog, *tree.DropIcebergCatalog:
		return true
	}
	return false
}

// changesSessionCatalog reports statements whose successful execution can
// invalidate a prepared plan before their catalog changes reach CatalogCache.
func changesSessionCatalog(stmt tree.Statement, queryPlan *plan.Plan) bool {
	if planChangesCatalog(queryPlan) {
		return true
	}
	switch stmt.(type) {
	case *tree.CloneTable,
		*tree.CloneDatabase,
		*tree.RestoreSnapShot,
		*tree.RestorePitr,
		*tree.DataBranchCreateTable,
		*tree.DataBranchCreateDatabase,
		*tree.DataBranchDeleteTable,
		*tree.DataBranchDeleteDatabase,
		*tree.DataBranchMerge,
		*tree.DataBranchPick:
		return true
	}
	return false
}

func isDataBranchStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.DataBranchCreateTable, *tree.DataBranchCreateDatabase,
		*tree.DataBranchDiff, *tree.DataBranchMerge, *tree.DataBranchPick,
		*tree.DataBranchDeleteTable, *tree.DataBranchDeleteDatabase:
		return true
	default:
		return false
	}
}

func planChangesCatalog(queryPlan *plan.Plan) bool {
	ddl := queryPlan.GetDdl()
	if ddl == nil {
		return false
	}
	switch ddl.GetDdlType() {
	case plan.DataDefinition_SHOW_CREATEDATABASE,
		plan.DataDefinition_SHOW_CREATETABLE,
		plan.DataDefinition_SHOW_DATABASES,
		plan.DataDefinition_SHOW_TABLES,
		plan.DataDefinition_SHOW_COLUMNS,
		plan.DataDefinition_SHOW_INDEX,
		plan.DataDefinition_SHOW_VARIABLES,
		plan.DataDefinition_SHOW_WARNINGS,
		plan.DataDefinition_SHOW_ERRORS,
		plan.DataDefinition_SHOW_STATUS,
		plan.DataDefinition_SHOW_PROCESSLIST,
		plan.DataDefinition_SHOW_TABLE_STATUS,
		plan.DataDefinition_SHOW_TARGET,
		plan.DataDefinition_SHOW_COLLATION,
		plan.DataDefinition_LOCK_TABLES,
		plan.DataDefinition_UNLOCK_TABLES,
		plan.DataDefinition_SHOW_SEQUENCES,
		plan.DataDefinition_SHOW_UPGRADE:
		return false
	default:
		return true
	}
}

// IsDropStatement checks the statement is the drop statement.
func IsDropStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.DropDatabase, *tree.DropTable, *tree.DropView, *tree.DropPropertyGraph, *tree.DropIndex, *tree.DropSequence, *tree.DropHiveCatalog, *tree.DropIcebergCatalog:
		return true
	}
	return false
}

func IsCreateDropDatabase(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.CreateDatabase, *tree.DropDatabase:
		return true
	}
	return false
}

func IsCreateDropSequence(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.CreateSequence, *tree.DropSequence:
		return true
	}
	return false
}

/*
NeedToBeCommittedInActiveTransaction checks statements whose execution must commit
an already active transaction. Ordinary SET statements are intentionally excluded;
their session state changes must not commit a user's explicit transaction. The
SET autocommit OFF -> ON transition commits through TxnHandler.SetAutocommit.
*/
func NeedToBeCommittedInActiveTransaction(stmt tree.Statement) bool {
	if stmt == nil {
		return false
	}
	return IsCreateDropSequence(stmt) || IsAdministrativeStatement(stmt) || isLockTableStatement(stmt)
}

// isImplicitCommitStatement identifies statements whose MySQL-compatible
// transaction boundary is handled by the statement executor. TRUNCATE and
// RENAME TABLE are deliberately kept separate from IsDDL: MatrixOne supports
// transactional execution for several other DDL statements. These must commit the
// preceding transaction before it is attempted and commit its own transaction
// after it succeeds.
func isImplicitCommitStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.TruncateTable, *tree.RenameTable:
		return true
	default:
		return false
	}
}

func isLockTableStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.LockTableStmt:
		return true
	}
	return false
}

/*
StatementCanBeExecutedInUncommittedTransaction checks the statement can be executed in an active transaction.

Cases    | set Autocommit = 1/0 | BEGIN statement |
---------------------------------------------------
Case1      1                       Yes
Case2      1                       No
Case3      0                       Yes
Case4      0                       No
---------------------------------------------------

If it is Case1,Case3, Then

	Create/Drop database reports error

If it is Case2, Then

	Create/Drop database as other statement.

If it is Case4, Then

	Create/Drop database commits current txn. a new txn for the next statement if needed.
*/
func statementCanBeExecutedInUncommittedTransaction(
	ctx context.Context,
	ses FeSession,
	stmt tree.Statement,
) (bool, error) {

	switch st := stmt.(type) {
	//ddl statement
	case *tree.CreateTable, *tree.CreateIndex, *tree.CreateView, *tree.CreatePropertyGraph, *tree.AlterView,
		*tree.CreateHiveCatalog, *tree.DropHiveCatalog, *tree.CreateIcebergCatalog, *tree.AlterIcebergCatalog, *tree.DropIcebergCatalog:
		// CTAS is allowed in explicit transactions now because its internal
		// INSERT ... SELECT is executed in the same txn as CREATE TABLE.
		//if createTblStmt, ok := stmt.(*tree.CreateTable); ok && createTblStmt.IsAsSelect {
		//	return false, nil
		//}
		return true, nil
	case *tree.AlterTable:
		sequenceRename, err := isSequenceAlterTableRename(ctx, ses, st)
		if err != nil {
			return false, err
		}
		if sequenceRename {
			return false, moerr.NewNotSupported(ctx, "ALTER TABLE RENAME in an active transaction")
		}
		return true, nil
	case *tree.CreateDatabase, *tree.AlterDatabase, *tree.DropDatabase:
		return true, nil
	case *tree.AlterSequence:
		// Reject at the inner statement so EXECUTE reports the same DDL error.
		return false, moerr.NewNotSupported(ctx, "ALTER SEQUENCE in an active transaction")
	case *tree.CreateSequence: //Case1, Case3 above
		return ses.IsBackgroundSession() || !ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), nil
		//dml statement
	case *tree.Insert, *tree.MultiInsert, *tree.Update, *tree.Delete, *tree.Select, *tree.Load, *tree.MoDump, *tree.DumpTable, *tree.LoadTable, *tree.ValuesStatement, *tree.Replace:
		return true, nil
		//transaction
	case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction, *tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint:
		return true, nil
		//show
	case *tree.ShowCreateTable,
		*tree.ShowCreateView,
		*tree.ShowCreatePropertyGraph, *tree.ShowPropertyGraphs,
		*tree.ShowCreateDatabase,
		*tree.ShowColumns,
		*tree.ShowDatabases,
		*tree.ShowTarget,
		*tree.ShowTableStatus,
		*tree.ShowGrants,
		*tree.ShowTables,
		*tree.ShowSequences,
		*tree.ShowProcessList,
		*tree.ShowErrors,
		*tree.ShowWarnings,
		*tree.ShowCollation,
		*tree.ShowVariables,
		*tree.ShowStatus,
		*tree.ShowIndex,
		*tree.ShowIndexIgnored,
		*tree.ShowIndexStatus,
		*tree.ShowFunctionOrProcedureStatus,
		*tree.ShowCreateRoutine,
		*tree.ShowNodeList,
		*tree.ShowLocks,
		*tree.ShowTableNumber,
		*tree.ShowColumnNumber,
		*tree.ShowTableValues,
		*tree.ShowAccounts,
		*tree.ShowPublications,
		*tree.ShowSubscriptions,
		*tree.ShowCcprSubscriptions,
		*tree.ShowCreatePublications,
		*tree.ShowPublicationCoverage,
		*tree.ShowBackendServers,
		*tree.ShowAccountUpgrade,
		*tree.ShowHiveMetadata, *tree.ShowIcebergCatalogs,
		*tree.ShowIcebergNamespaces,
		*tree.ShowIcebergTables,
		*tree.ShowLogserviceReplicas,
		*tree.ShowLogserviceStores,
		*tree.ShowLogserviceSettings,
		*tree.SetLogserviceSettings:
		return true, nil
		//others
	case *tree.EmptyStmt, *tree.FlushPrivileges, *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainFor, *tree.ExplainPhyPlan, *InternalCmdFieldList, *InternalCmdGetSnapshotTs, *InternalCmdGetDatabases, *InternalCmdGetMoIndexes, *InternalCmdGetDdl, *InternalCmdGetObject, *InternalCmdObjectList, *InternalCmdCheckSnapshotFlushed:
		return true, nil
	case *tree.PrepareStmt:
		if err := plan2.CheckPrepareStatement(ctx, st.Stmt); err != nil {
			return false, err
		}
		if isDataBranchStatement(st.Stmt) {
			// PREPARE only records the frontend statement; it does not perform
			// the data-branch operation or enter its transaction policy. EXECUTE
			// rechecks the stored statement below.
			return true, nil
		}
		return statementCanBeExecutedInUncommittedTransaction(ctx, ses, st.Stmt)
	case *tree.PrepareString:
		return preparedSQLCanBeExecutedInUncommittedTransaction(ctx, ses, st.Sql)
	case *tree.PrepareVar:
		prepareSQL, err := prepareSQLFromUserVar(ses, st.Var)
		if err != nil {
			return false, err
		}
		return preparedSQLCanBeExecutedInUncommittedTransaction(ctx, ses, prepareSQL)
	case *tree.Execute:
		preName := string(st.Name)
		preStmt, err := ses.GetPrepareStmt(ctx, preName)
		if err != nil {
			return false, err
		}
		return statementCanBeExecutedInUncommittedTransaction(ctx, ses, preStmt.PrepareStmt)
	case *tree.Deallocate, *tree.Reset:
		return true, nil
	case *tree.LockTableStmt, *tree.UnLockTableStmt:
		return true, nil
	case *tree.Use:
		/*
			These statements can not be executed in an uncommitted transaction:
				USE SECONDARY ROLE { ALL | NONE }
				USE ROLE role;
		*/
		return !st.IsUseRole(), nil
	case *tree.DropTable, *tree.DropIndex, *tree.DropView, *tree.DropPropertyGraph, *tree.TruncateTable, *tree.RenameTable:
		return true, nil
	case *tree.DropSequence: //Case1, Case3 above
		//background transaction can execute the DROPxxx in one transaction
		return ses.IsBackgroundSession() || !ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), nil
	case *tree.SetVar, *tree.SetTransaction:
		return true, nil
	case *tree.CloneTable,
		*tree.CloneDatabase,
		*tree.DataBranchCreateTable,
		*tree.DataBranchCreateDatabase,
		*tree.DataBranchDeleteTable,
		*tree.DataBranchDeleteDatabase,
		*tree.DataBranchDiff:
		return true, nil
	case *tree.DataBranchMerge:
		// MERGE reuses an explicit BEGIN transaction, but cannot run inside an
		// implicit autocommit=0 transaction because that path would manage and
		// commit a separate background transaction.
		return ses.IsBackgroundSession() || ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), nil
	case *tree.DataBranchPick:
		// PICK manages its own transaction and cannot follow an outer user
		// transaction. Background sessions reuse the caller's shared transaction.
		return ses.IsBackgroundSession(), nil
	case *tree.CallStmt:
		// Call procedure can be executed in an uncommitted transaction, usually used in
		// nested procedure call.
		return true, nil
	case *tree.AnalyzeStmt:
		// ANALYZE TABLE rewrites to a derived SELECT, so it follows the same
		// transaction policy as SELECT.
		return true, nil
	case *tree.CheckTableStmt, *tree.ShowProfileStmt, *tree.CreateExtension, *tree.LoadExtension:
		// These are not supported, but we let them reach the NotSupported handler
		// instead of the generic unclassified-transaction error.
		return true, nil
	}

	return false, nil
}

func isAlterTableRename(stmt *tree.AlterTable) bool {
	if stmt == nil {
		return false
	}
	for _, option := range stmt.Options {
		if _, ok := option.(*tree.AlterOptionTableName); ok {
			return true
		}
	}
	return false
}

func isSequenceAlterTableRename(ctx context.Context, ses FeSession, stmt *tree.AlterTable) (bool, error) {
	if ses == nil || !isAlterTableRename(stmt) || stmt.Table == nil {
		return false, nil
	}

	database := string(stmt.Table.Schema())
	if database == "" {
		if tcc := ses.GetTxnCompileCtx(); tcc != nil {
			database = tcc.DefaultDatabase()
		} else {
			database = ses.GetDatabaseName()
		}
	}
	if database == "" {
		return false, nil
	}

	if handler := ses.GetTxnHandler(); handler != nil && handler.GetTxn() != nil {
		tcc := ses.GetTxnCompileCtx()
		if tcc == nil {
			return false, moerr.NewInternalError(ctx, "missing compiler context for sequence rename admission")
		}
		_, tableDef, err := tcc.Resolve(database, string(stmt.Table.Name()), nil, nil)
		if err != nil {
			return false, err
		}
		return tableDef != nil && tableDef.TableType == catalog.SystemSequenceRel, nil
	}

	// The first statement with autocommit disabled has no transaction operator
	// yet. Resolve the existing relation through a read-only background executor
	// instead of asking the transaction compiler context to use a nil operator.
	bh := ses.GetBackgroundExec(ctx)
	if bh == nil {
		return false, moerr.NewInternalError(ctx, "missing background executor for sequence rename admission")
	}
	defer bh.Close()
	bh.ClearExecResultSet()
	query := fmt.Sprintf(
		"SELECT relkind FROM mo_catalog.mo_tables WHERE reldatabase = '%s' AND relname = '%s' LIMIT 1",
		strings.ReplaceAll(database, "'", "''"),
		strings.ReplaceAll(string(stmt.Table.Name()), "'", "''"),
	)
	if err := bh.Exec(ctx, query); err != nil {
		return false, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	if len(results) == 0 || results[0].GetRowCount() == 0 {
		return false, nil
	}
	relKind, err := results[0].GetString(ctx, 0, 0)
	if err != nil {
		return false, err
	}
	return relKind == catalog.SystemSequenceRel, nil
}

func preparedSQLCanBeExecutedInUncommittedTransaction(
	ctx context.Context,
	ses FeSession,
	sql string,
) (bool, error) {
	parserSes := ses
	if ses.IsBackgroundSession() {
		owner, err := preparedStatementOwner(ctx, ses)
		if err != nil {
			return false, err
		}
		parserSes = owner
	}
	v, err := parserSes.GetSessionSysVar("lower_case_table_names")
	if err != nil {
		v = int64(1)
	}
	preStmt, err := mysql.ParseOneWithSQLMode(ctx, sql, v.(int64), sessionSQLModeForParser(parserSes))
	if err != nil {
		// Transaction admission parses PREPARE text before the normal prepare
		// path. Preserve its ER_PARSE_ERROR contract at this earlier boundary.
		return false, normalizeStatementParseError(ctx, err)
	}
	defer preStmt.Free()
	if err = plan2.CheckPrepareStatement(ctx, preStmt); err != nil {
		return false, err
	}
	if isDataBranchStatement(preStmt) {
		return true, nil
	}
	return statementCanBeExecutedInUncommittedTransaction(ctx, ses, preStmt)
}
