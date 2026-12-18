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
	case nil, *tree.NumVal, *tree.StrVal, *tree.ParamExpr, *tree.UnresolvedName, *tree.TimeUnitExpr:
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
			!function.IsSessionScalarBuiltin(ref.ColName(), len(e.Exprs)) {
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

type statementTxnAccess struct {
	stmt      tree.Statement
	workspace bool
	readOnly  bool
}

// The caller holds th.mu. Session workspaces use the session default and
// leave a one-shot mode pending. Effectful SET expressions also honor a
// pending READ ONLY so they cannot write around the application restriction.
func (th *TxnHandler) statementAccessMode(ses FeSession, stmt tree.Statement) statementTxnAccess {
	next := th.nextAccessMode
	_, client := ses.(*Session)
	workspace := client && (next != tree.ACCESS_MODE_NONE || setsNextTransactionReadOnly(stmt)) && usesSessionWorkspace(stmt)
	if !workspace {
		return statementTxnAccess{stmt: stmt, readOnly: txnAccessMode(ses, stmt, next)}
	}
	_, set := stmt.(*tree.SetVar)
	return statementTxnAccess{
		stmt: stmt, workspace: true,
		readOnly: txnAccessMode(ses, stmt, tree.ACCESS_MODE_NONE) || set && next == tree.ACCESS_MODE_READ_ONLY,
	}
}

func (th *TxnHandler) readOnlyMode() (active, readOnly bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.inActiveTxnUnsafe(), th.txnReadOnly
}

func enforceReadOnlyTxnAccessMode(ses *Session, execCtx *ExecCtx, input *UserInput, stmt tree.Statement) error {
	// A multi-statement request reuses ExecCtx across transaction boundaries.
	execCtx.readOnlyLockCheck, execCtx.readOnlyUpdateTargetCheck = false, false
	execCtx.statementAccess = statementTxnAccess{}
	if execCtx.inMigration || ses.GetIsInternal() || input.isInternal() {
		return nil
	}
	txnStmt := stmt
	if execute, ok := stmt.(*tree.Execute); ok {
		prepared, err := getSQLExecutePreparedStmt(execCtx.reqCtx, ses, string(execute.Name))
		if err != nil {
			return err
		}
		txnStmt = prepared.PrepareStmt
	}
	th := ses.GetTxnHandler()
	th.mu.Lock()
	active, readOnly := th.inActiveTxnUnsafe(), th.txnReadOnly
	if !active {
		execCtx.statementAccess = th.statementAccessMode(ses, txnStmt)
		readOnly = execCtx.statementAccess.readOnly
	}
	th.mu.Unlock()
	if !readOnly {
		return nil
	}

	err := checkReadOnlyStatement(ses, execCtx, input, stmt)
	if !active && !execCtx.statementAccess.workspace && moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction) {
		// Admission precedes Create. A rejected implicit application write
		// consumes the one-shot mode even though it never opens a workspace.
		th.setNextTransactionAccessMode(tree.ACCESS_MODE_NONE)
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
	if statementRequiresPersistentWriteAccess(ses, stmt, db, remap, execCtx) {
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

func statementRequiresPersistentWriteAccess(ses FeSession, stmt tree.Statement, db string, remap map[string]string, ec *ExecCtx) bool {
	if (readOnlyAST{ses: ses, db: db, remap: remap}).statementHasWriteEffects(stmt) {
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
	case *tree.Select, *tree.ParenSelect, *tree.SelectClause, *tree.UnionClause, *tree.ValuesClause:
		return false
	case *tree.ExplainAnalyze:
		return statementRequiresPersistentWriteAccess(ses, st.Statement, db, remap, ec)
	case *tree.ExplainPhyPlan:
		return statementRequiresPersistentWriteAccess(ses, st.Statement, db, remap, ec)
	}
	return stmt.GetQueryType() == tree.QueryTypeDDL || changesSessionCatalog(stmt, nil)
}

// readOnlyAST checks expressions before a statement can evaluate a sequence
// mutation or acquire an exclusive lock. It never modifies the parsed AST.
type readOnlyAST struct {
	ses   FeSession
	db    string
	remap map[string]string
	ctes  *readOnlyCTEScope
}

type readOnlyCTEScope struct {
	parent *readOnlyCTEScope
	decls  []*tree.CTE
}

func (w readOnlyAST) statementHasWriteEffects(stmt tree.Statement) bool {
	switch st := stmt.(type) {
	case *tree.Select, *tree.ParenSelect, *tree.SelectClause, *tree.UnionClause, *tree.ValuesClause:
		return w.selectBody(st, false)
	case *tree.Do:
		for _, item := range st.Exprs {
			if w.expr(item.Expr) {
				return true
			}
		}
	case *tree.Insert:
		w, denied := w.withCTEs(st.With)
		if denied {
			return true
		}
		for _, value := range st.PartitionValues {
			if w.expr(value.Expr) {
				return true
			}
		}
		return w.selectQuery(st.Rows, false) || w.table(st.Table, false) || w.assignments(st.OnDuplicateUpdate) ||
			w.selectExprs(st.Returning)
	case *tree.Replace:
		return w.selectQuery(st.Rows, false) || w.table(st.Table, false) ||
			w.selectExprs(st.Returning)
	case *tree.Update:
		w, denied := w.withCTEs(st.With)
		return denied || w.assignments(st.Exprs) ||
			w.dml(st.Tables, st.From, st.Where, st.OrderBy, st.Limit, st.Returning)
	case *tree.Delete:
		w, denied := w.withCTEs(st.With)
		return denied || w.dml(st.Tables, &tree.From{Tables: st.TableRefs}, st.Where, st.OrderBy, st.Limit, st.Returning)
	case *tree.ValuesStatement:
		return w.rows(st.Rows) || w.orderBy(st.OrderBy) || w.limit(st.Limit)
	case *tree.SetVar:
		for _, assignment := range st.Assignments {
			if assignment == nil {
				continue
			}
			if w.expr(assignment.Value) || w.expr(assignment.Reserved) {
				return true
			}
		}
	}
	return false
}

func (w readOnlyAST) assignments(assignments tree.UpdateExprs) bool {
	for _, assignment := range assignments {
		if assignment != nil && w.expr(assignment.Expr) {
			return true
		}
	}
	return false
}

func (w readOnlyAST) selectExprs(exprs tree.SelectExprs) bool {
	for _, expr := range exprs {
		if w.expr(expr.Expr) {
			return true
		}
	}
	return false
}

func (w readOnlyAST) dml(tables tree.TableExprs, from *tree.From, where *tree.Where, order tree.OrderBy, limit *tree.Limit, returning tree.SelectExprs) bool {
	for _, table := range tables {
		if w.table(table, false) {
			return true
		}
	}
	if from != nil {
		for _, table := range from.Tables {
			if w.table(table, false) {
				return true
			}
		}
	}
	return (where != nil && w.expr(where.Expr)) ||
		w.orderBy(order) || w.limit(limit) ||
		w.selectExprs(returning)
}

// A declaration sees the preceding CTEs. The query body sees the whole WITH.
func (w readOnlyAST) withCTEs(with *tree.With) (readOnlyAST, bool) {
	if with == nil {
		return w, false
	}
	scope := readOnlyCTEScope{parent: w.ctes}
	w.ctes = &scope
	for i, cte := range with.CTEs {
		scope.decls = with.CTEs[:i]
		if cte != nil && w.statementHasWriteEffects(cte.Stmt) {
			return w, true
		}
	}
	scope.decls = with.CTEs
	return w, false
}

func (w readOnlyAST) selectQuery(sel *tree.Select, lockSources bool) bool {
	if sel == nil {
		return false
	}
	w, denied := w.withCTEs(sel.With)
	if denied {
		return true
	}
	if sel.SelectLockInfo != nil {
		switch sel.SelectLockInfo.LockType {
		case tree.SelectLockForUpdate, tree.SelectLockForUpdateNoWait, tree.SelectLockForUpdateWaitN, tree.SelectLockForUpdateSkipLocked:
			lockSources = true
		}
	}
	if w.selectBody(sel.Select, lockSources) {
		return true
	}
	if w.orderBy(sel.OrderBy) {
		return true
	}
	if w.limit(sel.Limit) {
		return true
	}
	if sel.TimeWindow != nil {
		tw := sel.TimeWindow
		if tw.Interval != nil && w.expr(tw.Interval.Val) {
			return true
		}
		if tw.Sliding != nil && w.expr(tw.Sliding.Val) {
			return true
		}
		if tw.Fill != nil && w.expr(tw.Fill.Val) {
			return true
		}
	}
	return false
}

func (w readOnlyAST) selectBody(s tree.SelectStatement, lockSources bool) bool {
	switch c := s.(type) {
	case nil:
		return false
	case *tree.SelectClause:
		if c.From != nil {
			for _, te := range c.From.Tables {
				if w.table(te, lockSources) {
					return true
				}
			}
		}
		for _, se := range c.Exprs {
			if w.expr(se.Expr) {
				return true
			}
		}
		if c.Where != nil && w.expr(c.Where.Expr) {
			return true
		}
		if c.Having != nil && w.expr(c.Having.Expr) {
			return true
		}
		if c.GroupBy != nil {
			for _, exprs := range c.GroupBy.GroupByExprsList {
				if w.exprs(exprs) {
					return true
				}
			}
			return w.exprs(c.GroupBy.GroupingSet)
		}
		return false
	case *tree.UnionClause:
		return w.selectBody(c.Left, lockSources) ||
			w.selectBody(c.Right, lockSources)
	case *tree.ParenSelect:
		return w.selectQuery(c.Select, lockSources)
	case *tree.Select:
		return w.selectQuery(c, lockSources)
	case *tree.ValuesClause:
		return w.rows(c.Rows)
	}
	return false
}

// A lock reaches FROM sources, including derived tables. A scalar subquery
// or CTE body is checked for its own locking clause.
func (w readOnlyAST) table(te tree.TableExpr, lockSources bool) bool {
	switch t := te.(type) {
	case *tree.TableName:
		return lockSources && w.permanentLockSource(t)
	case *tree.AliasedTableExpr:
		return w.table(t.Expr, lockSources)
	case *tree.JoinTableExpr:
		if w.table(t.Left, lockSources) || w.table(t.Right, lockSources) {
			return true
		}
		if on, ok := t.Cond.(*tree.OnJoinCond); ok && w.expr(on.Expr) {
			return true
		}
		return false
	case *tree.TableFunction:
		return (t.Func != nil && w.expr(t.Func)) || w.selectQuery(t.SelectStmt, false)
	case *tree.StatementSource:
		return w.statementHasWriteEffects(t.Statement)
	case *tree.ApplyTableExpr:
		return w.table(t.Left, lockSources) || w.table(t.Right, lockSources)
	case *tree.ParenTableExpr:
		return w.table(t.Expr, lockSources)
	case *tree.Select:
		return w.selectQuery(t, lockSources)
	case *tree.ParenSelect:
		return w.selectQuery(t.Select, lockSources)
	case *tree.Subquery:
		return w.selectBody(t.Select, lockSources)
	}
	return false
}

func (w readOnlyAST) rows(rows []tree.Exprs) bool {
	for _, row := range rows {
		if w.exprs(row) {
			return true
		}
	}
	return false
}

func (w readOnlyAST) limit(limit *tree.Limit) bool {
	return limit != nil && (w.expr(limit.Offset) || w.expr(limit.Count))
}

func (w readOnlyAST) orderBy(orderBy tree.OrderBy) bool {
	for _, order := range orderBy {
		if order != nil && w.expr(order.Expr) {
			return true
		}
	}
	return false
}

func (w readOnlyAST) windowSpec(spec *tree.WindowSpec) bool {
	if spec == nil {
		return false
	}
	for _, e := range spec.PartitionBy {
		if w.expr(e) {
			return true
		}
	}
	if w.orderBy(spec.OrderBy) {
		return true
	}
	if spec.Frame != nil {
		frame := spec.Frame
		for _, bound := range []*tree.FrameBound{frame.Start, frame.End} {
			if bound != nil && w.expr(bound.Expr) {
				return true
			}
		}
	}
	return false
}

// Follow expression children without rewriting the AST, which may be shared
// by later executions of a prepared statement.
func (w readOnlyAST) expr(expr tree.Expr) bool {
	switch e := expr.(type) {
	case nil:
		return false
	case *tree.Subquery:
		return w.selectBody(e.Select, false)
	case *tree.ExprList:
		return w.exprs(e.Exprs)
	case *tree.ParenExpr:
		return w.expr(e.Expr)
	case *tree.NotExpr:
		return w.expr(e.Expr)
	case *tree.IsNullExpr:
		return w.expr(e.Expr)
	case *tree.IsNotNullExpr:
		return w.expr(e.Expr)
	case *tree.IsUnknownExpr:
		return w.expr(e.Expr)
	case *tree.IsNotUnknownExpr:
		return w.expr(e.Expr)
	case *tree.IsTrueExpr:
		return w.expr(e.Expr)
	case *tree.IsNotTrueExpr:
		return w.expr(e.Expr)
	case *tree.IsFalseExpr:
		return w.expr(e.Expr)
	case *tree.IsNotFalseExpr:
		return w.expr(e.Expr)
	case *tree.AndExpr:
		return w.expr(e.Left) || w.expr(e.Right)
	case *tree.OrExpr:
		return w.expr(e.Left) || w.expr(e.Right)
	case *tree.XorExpr:
		return w.expr(e.Left) || w.expr(e.Right)
	case *tree.ComparisonExpr:
		return w.expr(e.Left) || w.expr(e.Right) ||
			w.expr(e.Escape)
	case *tree.RangeCond:
		return w.expr(e.Left) || w.expr(e.From) ||
			w.expr(e.To)
	case *tree.UnaryExpr:
		return w.expr(e.Expr)
	case *tree.BinaryExpr:
		return w.expr(e.Left) || w.expr(e.Right)
	case *tree.CastExpr:
		return w.expr(e.Expr)
	case *tree.BitCastExpr:
		return w.expr(e.Expr)
	case *tree.SerialExtractExpr:
		return w.expr(e.SerialExpr) || w.expr(e.IndexExpr)
	case *tree.IntervalExpr:
		return w.expr(e.Expr)
	case *tree.DefaultVal:
		return w.expr(e.Expr)
	case *tree.VarExpr:
		return w.expr(e.Expr)
	case *tree.FuncExpr:
		return sequenceFuncExprMutates(e) || w.exprs(e.Exprs) ||
			w.orderBy(e.OrderBy) || w.windowSpec(e.WindowSpec)
	case *tree.Tuple:
		return w.exprs(e.Exprs)
	case *tree.CaseExpr:
		if w.expr(e.Expr) {
			return true
		}
		for _, when := range e.Whens {
			if when == nil {
				continue
			}
			if w.expr(when.Cond) || w.expr(when.Val) {
				return true
			}
		}
		return w.expr(e.Else)
	case tree.SampleExpr:
		columns, _ := e.GetColumns()
		return w.exprs(columns)
	case *tree.SampleExpr:
		return w.expr(*e)
	case *tree.FullTextMatchExpr:
		for _, keyPart := range e.KeyParts {
			if keyPart != nil && w.expr(keyPart.Expr) {
				return true
			}
		}
		return w.expr(e.Pattern)
	}
	return false
}

func (w readOnlyAST) exprs(exprs tree.Exprs) bool {
	for _, expr := range exprs {
		if w.expr(expr) {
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

func (w readOnlyAST) permanentLockSource(table *tree.TableName) bool {
	if table == nil || table.ObjectName == "" {
		return false
	}
	db := w.db
	if table.SchemaName == "" {
		if table.ObjectName == "dual" {
			return false
		}
		for scope := w.ctes; scope != nil; scope = scope.parent {
			for _, cte := range scope.decls {
				if cte != nil && cte.Name != nil && cte.Name.Alias == table.ObjectName {
					return false
				}
			}
		}
	} else {
		db = string(table.SchemaName)
		if dst, ok := w.remap[db]; ok {
			db = dst
		}
	}
	_, temporary := w.ses.GetTempTable(db, string(table.ObjectName))
	return !temporary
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
