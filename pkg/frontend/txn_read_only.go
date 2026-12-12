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

package frontend

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// checkReadOnlyTransaction is called before statement admission, so a rejected
// write cannot commit, replace, or roll back the active transaction. Internal
// SQL on the same session is not a client statement and remains exempt.
func checkReadOnlyTransaction(ses *Session, execCtx *ExecCtx, input *UserInput, stmt tree.Statement) error {
	if ses == nil || execCtx == nil || input == nil || stmt == nil ||
		ses.GetIsInternal() || input.isInternal() || input.internalSQLSource || execCtx.inMigration {
		return nil
	}

	// Binary execution carries the original AST in input.stmt; SQL EXECUTE
	// carries an envelope that must be resolved at execution, not PREPARE.
	var prepared *PrepareStmt
	if execute, ok := stmt.(*tree.Execute); ok {
		prepared, _ = ses.GetPrepareStmt(execCtx.reqCtx, string(execute.Name))
		if prepared == nil || prepared.PrepareStmt == nil {
			return nil // The ordinary EXECUTE path reports its own lookup error.
		}
		stmt = prepared.PrepareStmt
	} else if input.isBinaryProtExecute {
		prepared, _ = ses.GetPrepareStmt(execCtx.reqCtx, input.stmtName)
	}
	if set, ok := stmt.(*tree.PrepareStmt); ok {
		if inner, ok := set.Stmt.(*tree.SetTransaction); ok {
			if err := unsupportedReadOnlyTransactionSetting(execCtx, inner); err != nil {
				return err
			}
		}
	}
	if set, ok := stmt.(*tree.SetTransaction); ok {
		if err := unsupportedReadOnlyTransactionSetting(execCtx, set); err != nil {
			return err
		}
	}
	// Reject unsupported completion modes before finishTxnFunc can end the
	// current transaction. Otherwise the next statement silently autocommits.
	switch st := stmt.(type) {
	case *tree.CommitTransaction:
		if st.Type == tree.COMPLETION_TYPE_CHAIN {
			return moerr.NewNotSupported(execCtx.reqCtx, "COMMIT AND CHAIN")
		}
	case *tree.RollbackTransaction:
		if st.Type == tree.COMPLETION_TYPE_CHAIN {
			return moerr.NewNotSupported(execCtx.reqCtx, "ROLLBACK AND CHAIN")
		}
	}
	handler := ses.GetTxnHandler()
	if !handler.isReadOnlyAccessMode() {
		// A top-level CALL currently owns a separate transaction. Do not let
		// its changes escape the caller's rollback, even with autocommit off.
		if _, ok := stmt.(*tree.CallStmt); ok && handler.InMultiStmtTransactionMode() {
			return moerr.NewNotSupported(execCtx.reqCtx, "CALL in a multi-statement transaction")
		}
		return nil
	}
	db := ses.GetDatabaseName()
	if prepared != nil && prepared.defaultDatabase != "" {
		db = prepared.defaultDatabase
	}
	if mapped, ok := execCtx.remapDb[db]; ok {
		db = mapped
	}
	if readOnlyStatementWrites(ses, stmt, db) {
		return moerr.NewCantExecuteInReadOnlyTransaction(execCtx.reqCtx)
	}
	return nil
}

// SET TRANSACTION is otherwise a no-op on 4.2. Do not acknowledge READ ONLY
// and leave the client believing its subsequent writes are protected.
func unsupportedReadOnlyTransactionSetting(execCtx *ExecCtx, stmt *tree.SetTransaction) error {
	for _, characteristic := range stmt.CharacterList {
		if characteristic != nil && !characteristic.IsLevel && characteristic.Access == tree.ACCESS_MODE_READ_ONLY {
			return moerr.NewNotSupported(execCtx.reqCtx, "SET TRANSACTION READ ONLY; use START TRANSACTION READ ONLY")
		}
	}
	return nil
}

// normalizeReadOnlyVariableBoolean distinguishes a true expression from the
// DEFAULT sentinel before doSetVar applies the system variable's default.
// Other variables, user assignments and internal SQL keep their old behavior.
func normalizeReadOnlyVariableBoolean(ses *Session, execCtx *ExecCtx, assign *tree.VarAssignmentExpr, value any) any {
	boolean, ok := value.(bool)
	if !ok || !assign.System || !clientReadOnlyVariable(ses, execCtx, assign.Name) {
		return value
	}
	if _, isDefault := assign.Value.(*tree.DefaultVal); isDefault {
		return value
	}
	if boolean {
		return int64(1)
	}
	return int64(0)
}

func clientReadOnlyVariable(ses *Session, execCtx *ExecCtx, name string) bool {
	return (strings.EqualFold(name, "transaction_read_only") || strings.EqualFold(name, "tx_read_only")) &&
		!ses.GetIsInternal() && execCtx != nil && execCtx.input != nil && !execCtx.input.isInternal() &&
		!execCtx.input.internalSQLSource && !execCtx.inMigration
}

// System-variable assignment is a separate path from SET TRANSACTION. Reject
// enabled values after the registered conversion, but leave initialization,
// internal SQL, zero/default values and invalid-value errors unchanged.
func unsupportedReadOnlyVariableSetting(ses *Session, execCtx *ExecCtx, name string, value interface{}) error {
	if !clientReadOnlyVariable(ses, execCtx, name) {
		return nil
	}
	name = strings.ToLower(name)
	converted, err := gSysVarsDefs[name].GetType().Convert(value)
	if err != nil {
		return err
	}
	if converted.(int64) != 0 {
		return moerr.NewNotSupportedf(execCtx.reqCtx, "%s=1; use START TRANSACTION READ ONLY", name)
	}
	return nil
}

// readOnlyStatementWrites classifies writes visible to other transactions.
// A temporary table is an exemption only when every possible written target
// can be shown to resolve to a session-local table. Mixed join sources are
// conservatively treated as persistent writes when ownership is ambiguous.
func readOnlyStatementWrites(ses *Session, stmt tree.Statement, db string) bool {
	switch st := stmt.(type) {
	case *tree.PrepareStmt:
		return st.Stmt != nil && readOnlyStatementWrites(ses, st.Stmt, db)
	case *tree.CallStmt:
		return true
	case *tree.Select:
		// The parser also propagates locking reads inside nested query blocks.
		return st.HasLockingRead || st.SelectLockInfo != nil && st.SelectLockInfo.LockType != tree.SelectLockNone
	case *tree.Insert:
		return !allReadOnlyTargetsTemporary(ses, db, tree.TableExprs{st.Table})
	case *tree.Replace:
		return !allReadOnlyTargetsTemporary(ses, db, tree.TableExprs{st.Table})
	case *tree.Update:
		return !allReadOnlyTargetsTemporary(ses, db, st.Tables)
	case *tree.Delete:
		if len(st.TableRefs) != 0 {
			// Multi-table DELETE target names are aliases into TableRefs.
			return !allReadOnlyTargetsTemporary(ses, db, st.TableRefs)
		}
		return !allReadOnlyTargetsTemporary(ses, db, st.Tables)
	case *tree.Merge:
		return !allReadOnlyTargetsTemporary(ses, db, tree.TableExprs{st.Target})
	case *tree.Load:
		return !readOnlyTargetTemporary(ses, db, st.Table)
	case *tree.LoadTable:
		return !readOnlyTargetTemporary(ses, db, st.Table)
	case *tree.ExplainAnalyze:
		return readOnlyStatementWrites(ses, st.Statement, db)
	case *tree.ExplainPhyPlan:
		return readOnlyStatementWrites(ses, st.Statement, db)
	case *tree.CloneTable, *tree.CloneDatabase,
		*tree.DataBranchCreateTable, *tree.DataBranchCreateDatabase,
		*tree.DataBranchDeleteTable, *tree.DataBranchDeleteDatabase,
		*tree.DataBranchMerge, *tree.DataBranchPick:
		return true
	}
	// 4.2 can execute DDL within the current transaction. Reject it here
	// rather than allow a write through the declared READ ONLY mode. MySQL
	// implicitly commits for some DDL; that difference remains separate.
	return stmt.GetQueryType() == tree.QueryTypeDDL
}

func readOnlyTargetTemporary(ses *Session, defaultDB string, name *tree.TableName) bool {
	if name == nil {
		return false
	}
	db := string(name.SchemaName)
	if db == "" {
		db = defaultDB
	}
	_, ok := ses.GetTempTable(db, string(name.ObjectName))
	return ok
}

func allReadOnlyTargetsTemporary(ses *Session, db string, exprs tree.TableExprs) bool {
	if len(exprs) == 0 {
		return false
	}
	for _, expr := range exprs {
		if !readOnlyTableExprTemporary(ses, db, expr) {
			return false
		}
	}
	return true
}

func readOnlyTableExprTemporary(ses *Session, db string, expr tree.TableExpr) bool {
	switch t := expr.(type) {
	case *tree.TableName:
		return readOnlyTargetTemporary(ses, db, t)
	case *tree.AliasedTableExpr:
		return readOnlyTableExprTemporary(ses, db, t.Expr)
	case *tree.ParenTableExpr:
		return readOnlyTableExprTemporary(ses, db, t.Expr)
	case *tree.JoinTableExpr:
		return readOnlyTableExprTemporary(ses, db, t.Left) && readOnlyTableExprTemporary(ses, db, t.Right)
	default:
		return false
	}
}
