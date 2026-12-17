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
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func setTransactionAccessMode(ses *Session, ec *ExecCtx, st *tree.SetTransaction) error {
	for _, c := range st.CharacterList {
		if c.IsLevel || c.Access == tree.ACCESS_MODE_NONE {
			continue
		}
		if st.Session || st.Global {
			var value int64
			if c.Access == tree.ACCESS_MODE_READ_ONLY {
				value = 1
			}
			if err := setSystemVariable(ses, ec, "transaction_read_only", value, st.Global); err != nil {
				return err
			}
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

func (th *TxnHandler) clearNextAccessModeForSessionSet(sessionWorkspace bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	if sessionWorkspace || !th.inActiveTxnUnsafe() {
		th.nextAccessMode = tree.ACCESS_MODE_NONE
	}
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

// Both forms of EXECUTE use the transaction semantics of the prepared SQL.
func transactionStatement(ses *Session, ec *ExecCtx) (tree.Statement, error) {
	if execute, ok := ec.stmt.(*tree.Execute); ok {
		prepared, err := getSQLExecutePreparedStmt(ec.reqCtx, ses, string(execute.Name))
		if err != nil {
			return nil, err
		}
		return prepared.PrepareStmt, nil
	}
	return ec.stmt, nil
}

func setsNextTransactionReadOnly(stmt tree.Statement) bool {
	if set, ok := stmt.(*tree.SetVar); ok {
		for _, a := range set.Assignments {
			if a.SetsNextTransactionReadOnly() {
				return true
			}
		}
	}
	return false
}

func statementContainsTransactionCharacteristic(stmt tree.Statement) bool {
	switch st := stmt.(type) {
	case *tree.SetTransaction:
		return true
	case *tree.SetVar:
		for _, a := range st.Assignments {
			if a != nil && a.System && canonicalSystemVariableName(a.Name) == "transaction_read_only" {
				return true
			}
		}
	}
	return false
}

// These statements may use a workspace to evaluate an expression or compile SQL,
// while leaving the next application transaction pending.
func usesSessionWorkspace(stmt tree.Statement) bool {
	switch st := stmt.(type) {
	case *tree.SetVar, *tree.SetTransaction, *tree.PrepareStmt, *tree.PrepareString,
		*tree.PrepareVar, *tree.Deallocate, *tree.Reset, *tree.Use,
		*tree.ShowVariables, *tree.ShowWarnings, *tree.ShowErrors, *tree.ShowStatus:
		return true
	case *tree.Do:
		for _, item := range st.Exprs {
			if item.Target != nil || !sessionScalarExpr(item.Expr) {
				return false
			}
		}
		return true
	case *tree.Select:
		return sessionOnlySelect(st)
	default:
		return false
	}
}

func sessionOnlySelect(stmt *tree.Select) bool {
	if stmt.IsPerform || stmt.With != nil || stmt.SelectLockInfo != nil || stmt.HasLockingRead ||
		stmt.HasExecutionEffectCall || stmt.Ep != nil || stmt.TimeWindow != nil || stmt.RankOption != nil {
		return false
	}
	for _, order := range stmt.OrderBy {
		if !sessionScalarExpr(order.Expr) {
			return false
		}
	}
	if limit := stmt.Limit; limit != nil && (!sessionScalarExpr(limit.Count) || !sessionScalarExpr(limit.Offset)) {
		return false
	}
	return sessionOnlySelectBody(stmt.Select)
}

func sessionOnlySelectBody(stmt tree.SelectStatement) bool {
	switch stmt := stmt.(type) {
	case *tree.Select:
		return sessionOnlySelect(stmt)
	case *tree.ParenSelect:
		return sessionOnlySelect(stmt.Select)
	case *tree.UnionClause:
		return sessionOnlySelectBody(stmt.Left) && sessionOnlySelectBody(stmt.Right)
	case *tree.SelectClause:
		return sessionOnlySelectClause(stmt)
	default:
		return false
	}
}

func sessionOnlySelectClause(clause *tree.SelectClause) bool {
	if clause.GroupBy != nil || clause.InternalIndexBackfillSourceID != 0 ||
		(clause.Where != nil && !sessionScalarExpr(clause.Where.Expr)) ||
		(clause.Having != nil && !sessionScalarExpr(clause.Having.Expr)) {
		return false
	}
	if clause.From != nil && len(clause.From.Tables) != 0 {
		if len(clause.From.Tables) != 1 {
			return false
		}
		from, ok := clause.From.Tables[0].(*tree.AliasedTableExpr)
		if !ok {
			return false
		}
		name, ok := from.Expr.(*tree.TableName)
		if !ok || name.ExplicitSchema || name.ExplicitCatalog || name.AtTsExpr != nil ||
			name.IcebergRef != nil || (name.ObjectName != "" && !strings.EqualFold(string(name.ObjectName), "dual")) {
			return false
		}
	}
	for _, item := range clause.Exprs {
		if !sessionScalarExpr(item.Expr) {
			return false
		}
	}
	return true
}

func sessionScalarExpr(expr tree.Expr) bool {
	switch e := expr.(type) {
	case nil, *tree.NumVal, *tree.StrVal, *tree.ParamExpr, *tree.UnresolvedName:
		return true
	case *tree.VarExpr:
		return e.Expr == nil
	case *tree.DefaultVal:
		return sessionScalarExpr(e.Expr)
	case *tree.ParenExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.UnaryExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.BinaryExpr:
		return sessionScalarExpr(e.Left) && sessionScalarExpr(e.Right)
	case *tree.ComparisonExpr:
		return sessionScalarExpr(e.Left) && sessionScalarExpr(e.Right) && sessionScalarExpr(e.Escape)
	case *tree.RangeCond:
		return sessionScalarExpr(e.Left) && sessionScalarExpr(e.From) && sessionScalarExpr(e.To)
	case *tree.AndExpr:
		return sessionScalarExpr(e.Left) && sessionScalarExpr(e.Right)
	case *tree.OrExpr:
		return sessionScalarExpr(e.Left) && sessionScalarExpr(e.Right)
	case *tree.XorExpr:
		return sessionScalarExpr(e.Left) && sessionScalarExpr(e.Right)
	case *tree.NotExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsNullExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsNotNullExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsTrueExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsNotTrueExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsFalseExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsNotFalseExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsUnknownExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IsNotUnknownExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.CastExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.BitCastExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.IntervalExpr:
		return sessionScalarExpr(e.Expr)
	case *tree.SerialExtractExpr:
		return sessionScalarExpr(e.SerialExpr) && sessionScalarExpr(e.IndexExpr)
	case *tree.Subquery:
		return sessionOnlySelectBody(e.Select)
	case *tree.CaseExpr:
		for _, when := range e.Whens {
			if !sessionScalarExpr(when.Cond) || !sessionScalarExpr(when.Val) {
				return false
			}
		}
		return sessionScalarExpr(e.Expr) && sessionScalarExpr(e.Else)
	case *tree.FuncExpr:
		ref, ok := e.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok || ref.NumParts != 1 || ref.Star || e.Type != tree.FUNC_TYPE_DEFAULT ||
			e.AggType != 0 || e.WindowSpec != nil || len(e.OrderBy) != 0 ||
			!function.IsRowLocalDataBuiltin(ref.ColName()) {
			return false
		}
		return sessionScalarExprs(e.Exprs)
	case *tree.Tuple:
		return sessionScalarExprs(e.Exprs)
	}
	return false
}

func sessionScalarExprs(exprs tree.Exprs) bool {
	for _, expr := range exprs {
		if !sessionScalarExpr(expr) {
			return false
		}
	}
	return true
}

func normalizeTransactionReadOnly(ctx context.Context, name string, value any) (int64, error) {
	original := value
	if val, ok := value.(string); ok {
		switch strings.ToLower(val) {
		case "on", "true":
			value = int64(1)
		case "off", "false":
			value = int64(0)
		}
	}
	converted, err := gSysVarsDefs["transaction_read_only"].Type.Convert(value)
	if err != nil {
		return 0, moerr.NewWrongValueForVar(ctx, name, fmt.Sprint(original))
	}
	return converted.(int64), nil
}

func nextTransactionReadOnlyMode(ctx context.Context, name string, value any) (tree.AccessModeType, error) {
	converted, err := normalizeTransactionReadOnly(ctx, name, value)
	if err != nil {
		return tree.ACCESS_MODE_NONE, err
	}
	if converted == 1 {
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
	if statementMutatesSequence(stmt) {
		return true
	}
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

// statementMutatesSequence checks expressions before a statement can evaluate
// a sequence mutation or open a transaction workspace.
func statementMutatesSequence(stmt tree.Statement) bool {
	switch st := stmt.(type) {
	case *tree.Select:
		return selectMentionsSequenceMutation(st)
	case *tree.ParenSelect:
		return selectMentionsSequenceMutation(st.Select)
	case *tree.Do:
		for _, item := range st.Exprs {
			if exprMentionsSequenceMutation(item.Expr) {
				return true
			}
		}
	case *tree.Insert:
		for _, value := range st.PartitionValues {
			if exprMentionsSequenceMutation(value.Expr) {
				return true
			}
		}
		return selectMentionsSequenceMutation(st.Rows) || withMentionsSequenceMutation(st.With) ||
			tableExprMentionsSequenceMutation(st.Table) || assignmentsMentionSequenceMutation(st.OnDuplicateUpdate) ||
			selectExprsMentionSequenceMutation(st.Returning)
	case *tree.Replace:
		return selectMentionsSequenceMutation(st.Rows) || tableExprMentionsSequenceMutation(st.Table) ||
			selectExprsMentionSequenceMutation(st.Returning)
	case *tree.Update:
		return assignmentsMentionSequenceMutation(st.Exprs) || withMentionsSequenceMutation(st.With) ||
			dmlMentionsSequenceMutation(st.Tables, st.From, st.Where, st.OrderBy, st.Limit, st.Returning)
	case *tree.Delete:
		return withMentionsSequenceMutation(st.With) ||
			dmlMentionsSequenceMutation(st.Tables, &tree.From{Tables: st.TableRefs}, st.Where, st.OrderBy, st.Limit, st.Returning)
	case *tree.ValuesStatement:
		return rowsMentionSequenceMutation(st.Rows) || orderByMentionsSequenceMutation(st.OrderBy) ||
			limitMentionsSequenceMutation(st.Limit)
	case *tree.SetVar:
		for _, assignment := range st.Assignments {
			if assignment == nil {
				continue
			}
			if exprMentionsSequenceMutation(assignment.Value) ||
				exprMentionsSequenceMutation(assignment.Reserved) {
				return true
			}
		}
	}
	return false
}

func assignmentsMentionSequenceMutation(assignments tree.UpdateExprs) bool {
	for _, assignment := range assignments {
		if assignment != nil && exprMentionsSequenceMutation(assignment.Expr) {
			return true
		}
	}
	return false
}

func selectExprsMentionSequenceMutation(exprs tree.SelectExprs) bool {
	for _, expr := range exprs {
		if exprMentionsSequenceMutation(expr.Expr) {
			return true
		}
	}
	return false
}

func dmlMentionsSequenceMutation(tables tree.TableExprs, from *tree.From, where *tree.Where, order tree.OrderBy, limit *tree.Limit, returning tree.SelectExprs) bool {
	for _, table := range tables {
		if tableExprMentionsSequenceMutation(table) {
			return true
		}
	}
	if from != nil {
		for _, table := range from.Tables {
			if tableExprMentionsSequenceMutation(table) {
				return true
			}
		}
	}
	return (where != nil && exprMentionsSequenceMutation(where.Expr)) ||
		orderByMentionsSequenceMutation(order) || limitMentionsSequenceMutation(limit) ||
		selectExprsMentionSequenceMutation(returning)
}

func withMentionsSequenceMutation(with *tree.With) bool {
	if with == nil {
		return false
	}
	for _, cte := range with.CTEs {
		if cte == nil {
			continue
		}
		if body, ok := cte.Stmt.(tree.SelectStatement); ok {
			if selectStatementMentionsSequenceMutation(body) {
				return true
			}
		} else if statementMutatesSequence(cte.Stmt) {
			return true
		}
	}
	return false
}

func selectMentionsSequenceMutation(sel *tree.Select) bool {
	if sel == nil {
		return false
	}
	if withMentionsSequenceMutation(sel.With) {
		return true
	}
	if selectStatementMentionsSequenceMutation(sel.Select) {
		return true
	}
	if orderByMentionsSequenceMutation(sel.OrderBy) {
		return true
	}
	if limitMentionsSequenceMutation(sel.Limit) {
		return true
	}
	if sel.TimeWindow != nil {
		tw := sel.TimeWindow
		if tw.Interval != nil && exprMentionsSequenceMutation(tw.Interval.Val) {
			return true
		}
		if tw.Sliding != nil && exprMentionsSequenceMutation(tw.Sliding.Val) {
			return true
		}
		if tw.Fill != nil && exprMentionsSequenceMutation(tw.Fill.Val) {
			return true
		}
	}
	return false
}

func selectStatementMentionsSequenceMutation(s tree.SelectStatement) bool {
	switch c := s.(type) {
	case nil:
		return false
	case *tree.SelectClause:
		if c.From != nil {
			for _, te := range c.From.Tables {
				if tableExprMentionsSequenceMutation(te) {
					return true
				}
			}
		}
		for _, se := range c.Exprs {
			if exprMentionsSequenceMutation(se.Expr) {
				return true
			}
		}
		if c.Where != nil && exprMentionsSequenceMutation(c.Where.Expr) {
			return true
		}
		if c.Having != nil && exprMentionsSequenceMutation(c.Having.Expr) {
			return true
		}
		if c.GroupBy != nil {
			for _, exprs := range c.GroupBy.GroupByExprsList {
				if exprsMentionSequenceMutation(exprs) {
					return true
				}
			}
			return exprsMentionSequenceMutation(c.GroupBy.GroupingSet)
		}
		return false
	case *tree.UnionClause:
		return selectStatementMentionsSequenceMutation(c.Left) ||
			selectStatementMentionsSequenceMutation(c.Right)
	case *tree.ParenSelect:
		return selectMentionsSequenceMutation(c.Select)
	case *tree.Select:
		return selectMentionsSequenceMutation(c)
	case *tree.ValuesClause:
		return rowsMentionSequenceMutation(c.Rows)
	}
	return false
}

func tableExprMentionsSequenceMutation(te tree.TableExpr) bool {
	switch t := te.(type) {
	case nil:
		return false
	case *tree.AliasedTableExpr:
		return tableExprMentionsSequenceMutation(t.Expr)
	case *tree.JoinTableExpr:
		if tableExprMentionsSequenceMutation(t.Left) || tableExprMentionsSequenceMutation(t.Right) {
			return true
		}
		if on, ok := t.Cond.(*tree.OnJoinCond); ok && exprMentionsSequenceMutation(on.Expr) {
			return true
		}
		return false
	case *tree.TableFunction:
		return (t.Func != nil && exprMentionsSequenceMutation(t.Func)) || selectMentionsSequenceMutation(t.SelectStmt)
	case *tree.StatementSource:
		return statementMutatesSequence(t.Statement)
	case *tree.ApplyTableExpr:
		return tableExprMentionsSequenceMutation(t.Left) || tableExprMentionsSequenceMutation(t.Right)
	case *tree.ParenTableExpr:
		return tableExprMentionsSequenceMutation(t.Expr)
	case *tree.Select:
		return selectMentionsSequenceMutation(t)
	case *tree.ParenSelect:
		return selectMentionsSequenceMutation(t.Select)
	case *tree.Subquery:
		return selectStatementMentionsSequenceMutation(t.Select)
	}
	return false
}

func rowsMentionSequenceMutation(rows []tree.Exprs) bool {
	for _, row := range rows {
		if exprsMentionSequenceMutation(row) {
			return true
		}
	}
	return false
}

func limitMentionsSequenceMutation(limit *tree.Limit) bool {
	return limit != nil && (exprMentionsSequenceMutation(limit.Offset) || exprMentionsSequenceMutation(limit.Count))
}

func orderByMentionsSequenceMutation(orderBy tree.OrderBy) bool {
	for _, order := range orderBy {
		if order != nil && exprMentionsSequenceMutation(order.Expr) {
			return true
		}
	}
	return false
}

func windowSpecMentionsSequenceMutation(spec *tree.WindowSpec) bool {
	if spec == nil {
		return false
	}
	for _, e := range spec.PartitionBy {
		if exprMentionsSequenceMutation(e) {
			return true
		}
	}
	if orderByMentionsSequenceMutation(spec.OrderBy) {
		return true
	}
	if spec.Frame != nil {
		frame := spec.Frame
		for _, bound := range []*tree.FrameBound{frame.Start, frame.End} {
			if bound != nil && exprMentionsSequenceMutation(bound.Expr) {
				return true
			}
		}
	}
	return false
}

// Follow expression children without rewriting the AST, which may be shared
// by later executions of a prepared statement.
func exprMentionsSequenceMutation(expr tree.Expr) bool {
	switch e := expr.(type) {
	case nil:
		return false
	case *tree.Subquery:
		return selectStatementMentionsSequenceMutation(e.Select)
	case *tree.ExprList:
		return exprsMentionSequenceMutation(e.Exprs)
	case *tree.ParenExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.NotExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsNullExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsNotNullExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsUnknownExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsNotUnknownExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsTrueExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsNotTrueExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsFalseExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.IsNotFalseExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.AndExpr:
		return exprMentionsSequenceMutation(e.Left) || exprMentionsSequenceMutation(e.Right)
	case *tree.OrExpr:
		return exprMentionsSequenceMutation(e.Left) || exprMentionsSequenceMutation(e.Right)
	case *tree.XorExpr:
		return exprMentionsSequenceMutation(e.Left) || exprMentionsSequenceMutation(e.Right)
	case *tree.ComparisonExpr:
		return exprMentionsSequenceMutation(e.Left) || exprMentionsSequenceMutation(e.Right) ||
			exprMentionsSequenceMutation(e.Escape)
	case *tree.RangeCond:
		return exprMentionsSequenceMutation(e.Left) || exprMentionsSequenceMutation(e.From) ||
			exprMentionsSequenceMutation(e.To)
	case *tree.UnaryExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.BinaryExpr:
		return exprMentionsSequenceMutation(e.Left) || exprMentionsSequenceMutation(e.Right)
	case *tree.CastExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.BitCastExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.SerialExtractExpr:
		return exprMentionsSequenceMutation(e.SerialExpr) || exprMentionsSequenceMutation(e.IndexExpr)
	case *tree.IntervalExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.DefaultVal:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.VarExpr:
		return exprMentionsSequenceMutation(e.Expr)
	case *tree.FuncExpr:
		return sequenceFuncExprMutates(e) || exprsMentionSequenceMutation(e.Exprs) ||
			orderByMentionsSequenceMutation(e.OrderBy) || windowSpecMentionsSequenceMutation(e.WindowSpec)
	case *tree.Tuple:
		return exprsMentionSequenceMutation(e.Exprs)
	case *tree.CaseExpr:
		if exprMentionsSequenceMutation(e.Expr) {
			return true
		}
		for _, when := range e.Whens {
			if when == nil {
				continue
			}
			if exprMentionsSequenceMutation(when.Cond) || exprMentionsSequenceMutation(when.Val) {
				return true
			}
		}
		return exprMentionsSequenceMutation(e.Else)
	case tree.SampleExpr:
		columns, _ := e.GetColumns()
		return exprsMentionSequenceMutation(columns)
	case *tree.SampleExpr:
		return exprMentionsSequenceMutation(*e)
	case *tree.FullTextMatchExpr:
		for _, keyPart := range e.KeyParts {
			if keyPart != nil && exprMentionsSequenceMutation(keyPart.Expr) {
				return true
			}
		}
		return exprMentionsSequenceMutation(e.Pattern)
	}
	return false
}

func exprsMentionSequenceMutation(exprs tree.Exprs) bool {
	for _, expr := range exprs {
		if exprMentionsSequenceMutation(expr) {
			return true
		}
	}
	return false
}

func sequenceFuncExprMutates(fn *tree.FuncExpr) bool {
	if fn.FuncName != nil && isSequenceMutator(fn.FuncName.Origin()) {
		return true
	}
	name, ok := fn.Func.FunctionReference.(*tree.UnresolvedName)
	return ok && isSequenceMutator(name.ColName())
}

func isSequenceMutator(name string) bool {
	return strings.EqualFold(name, "nextval") || strings.EqualFold(name, "setval")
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
