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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func resolveTxnReadOnlyAccessMode(ses FeSession, stmt tree.Statement) bool {
	if begin, ok := stmt.(*tree.BeginTransaction); ok {
		switch begin.Modes.RwMode {
		case tree.READ_WRITE_MODE_READ_ONLY:
			return true
		case tree.READ_WRITE_MODE_READ_WRITE:
			return false
		}
	}
	// Only a client session inherits the session variable. Internal SQL
	// runs without a session variable map during bootstrap.
	client, ok := ses.(*Session)
	if !ok || client == nil {
		return false
	}
	v, _ := client.GetSessionSysVar("transaction_read_only")
	return v == int64(1)
}

func (th *TxnHandler) readOnlyMode() (active, readOnly bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.inActiveTxnUnsafe(), th.txnReadOnly
}

func enforceReadOnlyTxnAccessMode(ses *Session, execCtx *ExecCtx, input *UserInput, stmt tree.Statement) error {
	if execCtx.inMigration || ses.GetIsInternal() || input.isInternal() {
		return nil
	}
	active, readOnly := ses.GetTxnHandler().readOnlyMode()
	if !active {
		readOnly = resolveTxnReadOnlyAccessMode(ses, stmt)
	}
	if !readOnly {
		return nil
	}

	// Text EXECUTE carries the name. Binary EXECUTE already borrows the
	// prepared AST. Both must use the database captured at PREPARE time.
	db := ses.GetDatabaseName()
	if execute, ok := stmt.(*tree.Execute); ok || input.isBinaryProtExecute {
		name := input.stmtName
		if ok {
			name = string(execute.Name)
		}
		prepared, err := ses.GetPrepareStmt(execCtx.reqCtx, name)
		if err != nil {
			return err
		}
		stmt, db = prepared.PrepareStmt, prepared.defaultDatabase
	}
	if dst, ok := execCtx.remapDb[db]; ok {
		db = dst
	}
	if statementRequiresPersistentWriteAccess(ses, stmt, db) {
		return moerr.NewCantExecuteInReadOnlyTransaction(execCtx.reqCtx)
	}
	return nil
}

// Temporary aliases are session-local. Resolve base tables, never an UPDATE
// or DELETE alias that might shadow a persistent target.
func temporaryWriteTarget(ses *Session, expr tree.TableExpr, db string) bool {
	switch t := expr.(type) {
	case *tree.TableName:
		if t == nil {
			return false
		}
		if t.SchemaName != "" {
			db = string(t.SchemaName)
		}
		_, ok := ses.GetTempTable(db, string(t.ObjectName))
		return ok
	case *tree.AliasedTableExpr:
		return temporaryWriteTarget(ses, t.Expr, db)
	case *tree.ParenTableExpr:
		return temporaryWriteTarget(ses, t.Expr, db)
	case *tree.JoinTableExpr:
		return temporaryWriteTarget(ses, t.Left, db) && (t.Right == nil || temporaryWriteTarget(ses, t.Right, db))
	}
	return false
}

func statementRequiresPersistentWriteAccess(ses *Session, stmt tree.Statement, db string) bool {
	allTemporary := func(tables tree.TableExprs) bool {
		for _, target := range tables {
			if !temporaryWriteTarget(ses, target, db) {
				return false
			}
		}
		return len(tables) > 0
	}
	switch st := stmt.(type) {
	case *tree.Insert:
		return !temporaryWriteTarget(ses, st.Table, db)
	case *tree.Replace:
		return !temporaryWriteTarget(ses, st.Table, db)
	case *tree.Update:
		return !allTemporary(st.Tables)
	case *tree.Delete:
		if len(st.TableRefs) > 0 {
			return !allTemporary(st.TableRefs)
		}
		return !allTemporary(st.Tables)
	case *tree.Merge:
		return !temporaryWriteTarget(ses, st.Target, db)
	case *tree.Load:
		return !temporaryWriteTarget(ses, st.Table, db)
	case *tree.LoadTable:
		return !temporaryWriteTarget(ses, st.Table, db)
	case *tree.CreateTable:
		return !st.Temporary
	case *tree.DropTable:
		if !st.Temporary {
			for _, name := range st.Names {
				if !temporaryWriteTarget(ses, name, db) {
					return true
				}
			}
		}
		return false
	case *tree.TruncateTable:
		return !temporaryWriteTarget(ses, st.Name, db)
	case *tree.AlterTable:
		return !temporaryWriteTarget(ses, st.Table, db)
	case *tree.ExplainAnalyze:
		return statementRequiresPersistentWriteAccess(ses, st.Statement, db)
	case *tree.ExplainPhyPlan:
		return statementRequiresPersistentWriteAccess(ses, st.Statement, db)
	}
	return stmt.GetQueryType() == tree.QueryTypeDDL || changesSessionCatalog(stmt, nil)
}
