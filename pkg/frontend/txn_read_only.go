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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func setTransactionAccessMode(ses *Session, ec *ExecCtx, st *tree.SetTransaction) error {
	for _, c := range st.CharacterList {
		if c.IsLevel || c.Access == tree.ACCESS_MODE_NONE || st.Global {
			continue
		}
		if st.Session {
			var value int64
			if c.Access == tree.ACCESS_MODE_READ_ONLY {
				value = 1
			}
			if err := ses.SetSessionSysVar(ec.reqCtx, "transaction_read_only", value); err != nil {
				return err
			}
			th := ses.GetTxnHandler()
			th.mu.Lock()
			if !th.inActiveTxnUnsafe() {
				th.nextAccessMode = tree.ACCESS_MODE_NONE
			}
			th.mu.Unlock()
			return nil
		}
		th := ses.GetTxnHandler()
		if err := th.checkNextTransactionAccessMode(ec.reqCtx); err != nil {
			return err
		}
		th.setNextTransactionAccessMode(c.Access)
		return nil
	}
	return nil
}

func (th *TxnHandler) checkNextTransactionAccessMode(ctx context.Context) error {
	if th.InActiveTxn() {
		return moerr.NewCantChangeTxCharacteristics(ctx)
	}
	return nil
}

func (th *TxnHandler) setNextTransactionAccessMode(mode tree.AccessModeType) {
	th.mu.Lock()
	th.nextAccessMode = mode
	th.mu.Unlock()
}

// The binary protocol already provides the underlying SET AST. Text EXECUTE
// needs its target before Create can consume any pending transaction mode.
func setsNextTransactionReadOnly(ses *Session, ec *ExecCtx) (bool, error) {
	stmt := ec.stmt
	if execute, ok := stmt.(*tree.Execute); ok {
		prepared, err := getSQLExecutePreparedStmt(ec.reqCtx, ses, string(execute.Name))
		if err != nil {
			return false, err
		}
		stmt = prepared.PrepareStmt
	}
	if set, ok := stmt.(*tree.SetVar); ok {
		for _, a := range set.Assignments {
			if a.SetsNextTransactionReadOnly() {
				return true, nil
			}
		}
	}
	return false, nil
}

func nextTransactionReadOnlyMode(ctx context.Context, name string, value any) (tree.AccessModeType, error) {
	if s, ok := value.(string); ok {
		switch strings.ToLower(s) {
		case "on", "true":
			value = int64(1)
		case "off", "false":
			value = int64(0)
		}
	}
	converted, err := gSysVarsDefs["transaction_read_only"].Type.Convert(value)
	if err != nil {
		return tree.ACCESS_MODE_NONE, moerr.NewWrongValueForVar(ctx, name, fmt.Sprint(value))
	}
	if converted == int64(1) {
		return tree.ACCESS_MODE_READ_ONLY, nil
	}
	return tree.ACCESS_MODE_READ_WRITE, nil
}

// The migration protocol can replay session variables, but not a pending
// one-shot transaction characteristic. Leave that connection on its CN.
func (ses *Session) hasPendingTxnAccessMode() bool {
	th := ses.GetTxnHandler()
	if th == nil {
		return false
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.nextAccessMode != tree.ACCESS_MODE_NONE
}

func resolveTxnReadOnlyAccessMode(ses FeSession, stmt tree.Statement) bool {
	th := ses.GetTxnHandler()
	th.mu.Lock()
	next := th.nextAccessMode
	th.mu.Unlock()
	return txnAccessMode(ses, stmt, next)
}

func txnAccessMode(ses FeSession, stmt tree.Statement, next tree.AccessModeType) bool {
	if begin, ok := stmt.(*tree.BeginTransaction); ok {
		switch begin.Modes.RwMode {
		case tree.READ_WRITE_MODE_READ_ONLY:
			return true
		case tree.READ_WRITE_MODE_READ_WRITE:
			return false
		}
	}
	if next != tree.ACCESS_MODE_NONE {
		return next == tree.ACCESS_MODE_READ_ONLY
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
	// A multi-statement request reuses ExecCtx across transaction boundaries.
	execCtx.readOnlyLockCheck, execCtx.readOnlyUpdateTargetCheck = false, false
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

	err := checkReadOnlyStatement(ses, execCtx, input, stmt)
	if !active && moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction) {
		// Admission precedes Create. A rejected implicit write is itself
		// the next transaction, even though it never opens a workspace.
		th := ses.GetTxnHandler()
		th.mu.Lock()
		th.nextAccessMode = tree.ACCESS_MODE_NONE
		th.mu.Unlock()
	}
	return err
}

// Procedure EXECUTE and client EXECUTE share the session's prepared statements.
// Resolve the target before compilation, while the original name is available.
func checkReadOnlyStatement(ses FeSession, execCtx *ExecCtx, input *UserInput, stmt tree.Statement) error {
	// Text EXECUTE carries the name. Binary EXECUTE already borrows the
	// prepared AST. Both must use the database captured at PREPARE time.
	db, remap := ses.GetDatabaseName(), execCtx.remapDb
	if execute, ok := stmt.(*tree.Execute); ok || (input != nil && input.isBinaryProtExecute) {
		var name string
		if ok {
			name = string(execute.Name)
		} else {
			name = input.stmtName
		}
		prepared, err := ses.GetPrepareStmt(execCtx.reqCtx, name)
		if err != nil {
			return err
		}
		stmt, db, remap = prepared.PrepareStmt, prepared.defaultDatabase, prepared.remapDb
	}
	if dst, ok := remap[db]; ok {
		db = dst
	}
	// Plain EXPLAIN only describes a plan. Executing EXPLAIN variants
	// return the inner query directly, including its lock nodes.
	_, describeOnly := stmt.(*tree.ExplainStmt)
	execCtx.readOnlyLockCheck = !describeOnly
	execCtx.readOnlyUpdateTargetCheck = false
	if statementRequiresPersistentWriteAccess(ses, stmt, db, execCtx) {
		return moerr.NewCantExecuteInReadOnlyTransaction(execCtx.reqCtx)
	}
	return nil
}

// Temporary aliases are session-local. Resolve base tables, never an UPDATE
// or DELETE alias that might shadow a persistent target.
func temporaryWriteTarget(ses FeSession, expr tree.TableExpr, db string) bool {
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

// Resolve qualified DML targets against the FROM bindings. Never treat a
// persistent table aliased to a temporary table's name as temporary.
func temporaryBindings(ses FeSession, tables tree.TableExprs, db string) map[string]bool {
	bindings := make(map[string]bool)
	var visit func(tree.TableExpr, string)
	visit = func(expr tree.TableExpr, alias string) {
		switch t := expr.(type) {
		case *tree.JoinTableExpr:
			visit(t.Left, "")
			visit(t.Right, "")
		case *tree.ParenTableExpr:
			visit(t.Expr, alias)
		case *tree.AliasedTableExpr:
			if t.As.Alias != "" {
				alias = string(t.As.Alias)
			}
			visit(t.Expr, alias)
		case *tree.TableName:
			if alias == "" {
				alias = string(t.ObjectName)
			}
			tmp := temporaryWriteTarget(ses, t, db)
			if prev, ok := bindings[alias]; ok {
				tmp = prev && tmp
			}
			bindings[alias] = tmp
		}
	}
	for _, t := range tables {
		visit(t, "")
	}
	return bindings
}

func statementRequiresPersistentWriteAccess(ses FeSession, stmt tree.Statement, db string, ec *ExecCtx) bool {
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
		if allTemporary(st.Tables) {
			return false
		}
		bindings := temporaryBindings(ses, st.Tables, db)
		if !hasTemporaryBinding(bindings) {
			return true
		}
		for _, assignment := range st.Exprs {
			for _, col := range assignment.Names {
				if col.TblName() == "" {
					// Only the binder knows which input owns this column.
					ec.readOnlyUpdateTargetCheck = true
					continue
				}
				if !bindings[col.TblName()] {
					return true
				}
			}
		}
		return len(st.Exprs) == 0
	case *tree.Delete:
		if len(st.TableRefs) > 0 {
			bindings := temporaryBindings(ses, st.TableRefs, db)
			for _, target := range st.Tables {
				name, ok := target.(*tree.TableName)
				if !ok || !bindings[string(name.ObjectName)] {
					return true
				}
			}
			return len(st.Tables) == 0
		}
		return !allTemporary(st.Tables)
	case *tree.Merge:
		return !temporaryWriteTarget(ses, st.Target, db)
	case *tree.Load:
		return !temporaryWriteTarget(ses, st.Table, db)
	case *tree.LoadTable:
		return !temporaryWriteTarget(ses, st.Table, db)
	case *tree.Select:
		if st.SelectLockInfo != nil {
			switch st.SelectLockInfo.LockType {
			case tree.SelectLockForUpdate, tree.SelectLockForUpdateNoWait, tree.SelectLockForUpdateWaitN, tree.SelectLockForUpdateSkipLocked:
				if clause, ok := st.Select.(*tree.SelectClause); ok && clause.From != nil {
					for _, table := range clause.From.Tables {
						if namedPermanentTable(ses, table, db, st.With) {
							return true
						}
					}
				}
			}
		}
		return false
	case *tree.ExplainAnalyze:
		return statementRequiresPersistentWriteAccess(ses, st.Statement, db, ec)
	case *tree.ExplainPhyPlan:
		return statementRequiresPersistentWriteAccess(ses, st.Statement, db, ec)
	}
	return stmt.GetQueryType() == tree.QueryTypeDDL || changesSessionCatalog(stmt, nil)
}

// Leave derived tables and CTE references to the binder. A qualified
// table name cannot refer to a CTE.
func namedPermanentTable(ses FeSession, expr tree.TableExpr, db string, with *tree.With) bool {
	switch t := expr.(type) {
	case *tree.TableName:
		if t.SchemaName == "" && with != nil {
			for _, cte := range with.CTEs {
				if cte.Name.Alias == t.ObjectName {
					return false
				}
			}
		}
		return !temporaryWriteTarget(ses, t, db)
	case *tree.AliasedTableExpr:
		return namedPermanentTable(ses, t.Expr, db, with)
	case *tree.ParenTableExpr:
		return namedPermanentTable(ses, t.Expr, db, with)
	case *tree.JoinTableExpr:
		return namedPermanentTable(ses, t.Left, db, with) || namedPermanentTable(ses, t.Right, db, with)
	}
	return false
}

func hasTemporaryBinding(bindings map[string]bool) bool {
	for _, temporary := range bindings {
		if temporary {
			return true
		}
	}
	return false
}

// Check the selected execution plan, including a prepared plan after rebind.
// Scans are inputs. Only assignment targets and exclusive locks require writes.
func (execCtx *ExecCtx) checkReadOnlyPlan(p *plan.Plan) error {
	if !execCtx.readOnlyLockCheck {
		return nil
	}
	q := p.GetQuery()
	if execCtx.readOnlyUpdateTargetCheck && (q.GetStmtType() != plan.Query_UPDATE || !onlyTemporaryUpdateTargets(q)) {
		return moerr.NewCantExecuteInReadOnlyTransaction(execCtx.reqCtx)
	}
	for _, n := range q.GetNodes() {
		for _, target := range n.GetLockTargets() {
			if target.GetMode() == lock.LockMode_Exclusive && !temporaryLockTarget(q, target.TableId) {
				return moerr.NewCantExecuteInReadOnlyTransaction(execCtx.reqCtx)
			}
		}
	}
	return nil
}

func onlyTemporaryUpdateTargets(q *plan.Query) bool {
	found := false
	check := func(def *plan.TableDef) bool {
		if def.GetIsTemporary() {
			found = true
			return true
		}
		// A hidden writer must belong to a temporary base table. A name
		// prefix alone cannot establish that relationship.
		if !isIndexTable(def.GetName()) {
			return false
		}
		for _, node := range q.Nodes {
			base := node.GetTableDef()
			if !base.GetIsTemporary() || base.DbName != def.DbName {
				continue
			}
			for _, idx := range base.Indexes {
				if idx.GetIndexTableName() == def.Name {
					return true
				}
			}
		}
		return false
	}
	for _, n := range q.Nodes {
		switch n.GetNodeType() {
		case plan.Node_MULTI_UPDATE:
			for _, target := range n.UpdateCtxList {
				if !check(target.GetTableDef()) {
					return false
				}
			}
		// The legacy planner splits multi-target updates into delete/insert pairs.
		case plan.Node_DELETE:
			if !check(n.DeleteCtx.GetTableDef()) {
				return false
			}
		case plan.Node_INSERT:
			if !check(n.InsertCtx.GetTableDef()) {
				return false
			}
		}
	}
	return found
}

func temporaryLockTarget(q *plan.Query, id uint64) bool {
	for _, n := range q.Nodes {
		if def := n.GetTableDef(); def.GetIsTemporary() && def.TblId == id {
			return true
		}
	}
	return false
}
