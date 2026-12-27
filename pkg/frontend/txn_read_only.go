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
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func setTransactionCharacteristics(ses *Session, execCtx *ExecCtx, stmt *tree.SetTransaction) error {
	ctx := execCtx.reqCtx
	if stmt.Global {
		if err := doCheckRole(ctx, ses); err != nil {
			return err
		}
	}
	th := ses.GetTxnHandler()
	next := !stmt.Session && !stmt.Global
	if next {
		th.mu.Lock()
		defer th.mu.Unlock()
		if th.inActiveTxnUnsafe() {
			return moerr.NewCantChangeTxCharacteristics(ctx)
		}
	}

	// Keep the last clause of each kind, as in the 4.2 access-mode implementation.
	mode := tree.ACCESS_MODE_NONE
	isolation := tree.ISOLATION_LEVEL_NONE
	isolationClauses := 0
	for _, item := range stmt.CharacterList {
		if item.IsLevel {
			isolation = item.Isolation
			isolationClauses++
		} else {
			mode = item.Access
		}
	}
	var level string
	switch isolation {
	case tree.ISOLATION_LEVEL_READ_COMMITTED:
		level = "READ-COMMITTED"
	case tree.ISOLATION_LEVEL_REPEATABLE_READ:
		level = "REPEATABLE-READ"
	case tree.ISOLATION_LEVEL_NONE:
	default:
		if isolationClauses <= 1 {
			return moerr.NewNotSupported(ctx, isolation.String())
		}
		// Legacy multi-isolation lists ignore an unsupported final level and still apply access mode.
	}
	if next {
		if level != "" {
			th.nextTxnIsolation = isolation
		}
		if mode != tree.ACCESS_MODE_NONE {
			th.nextAccessMode = mode
		}
		return nil
	}

	var assignments []globalSysVarAssignment
	if level != "" {
		assignments = append(assignments, globalSysVarAssignment{name: "transaction_isolation", value: level})
	}
	if mode != tree.ACCESS_MODE_NONE {
		var readOnly int64
		if mode == tree.ACCESS_MODE_READ_ONLY {
			readOnly = 1
		}
		assignments = append(assignments, globalSysVarAssignment{name: "transaction_read_only", value: readOnly})
	}
	if stmt.Global {
		return ses.applyGlobalSysVars(ctx, assignments, nil)
	}
	for _, assignment := range assignments {
		if err := ses.SetSessionSysVar(ctx, assignment.name, assignment.value); err != nil {
			return err
		}
		applySetSystemVariableEffects(ses, execCtx, assignment.name, assignment.value, false)
	}
	return nil
}

func transactionReadOnlyValue(ctx context.Context, name string, value any) (int64, error) {
	original := value
	if str, ok := value.(string); ok {
		switch strings.ToLower(str) {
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

func (th *TxnHandler) setNextAccessMode(mode tree.AccessModeType) {
	th.mu.Lock()
	defer th.mu.Unlock()
	th.nextAccessMode = mode
}

func (th *TxnHandler) hasPendingCharacteristics() bool {
	if th == nil {
		return false
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.hasPendingCharacteristicsUnsafe()
}

func (th *TxnHandler) hasPendingCharacteristicsUnsafe() bool {
	return th.nextAccessMode != tree.ACCESS_MODE_NONE || th.nextTxnIsolation != tree.ISOLATION_LEVEL_NONE
}

func (th *TxnHandler) clearPendingCharacteristicsUnsafe() {
	th.nextAccessMode = tree.ACCESS_MODE_NONE
	th.nextTxnIsolation = tree.ISOLATION_LEVEL_NONE
}

func (th *TxnHandler) readOnlyMode() (active, readOnly bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.inActiveTxnUnsafe(), th.txnReadOnly
}

func readOnlyTxn(ses FeSession) bool {
	if ses == nil {
		return false
	}
	if back, ok := ses.(*backSession); ok && back.procedureReadOnly {
		return true
	}
	if th := ses.GetTxnHandler(); th != nil {
		active, readOnly := th.readOnlyMode()
		return active && readOnly
	}
	return false
}

func transactionStatement(ses *Session, execCtx *ExecCtx) (tree.Statement, error) {
	if execute, ok := execCtx.stmt.(*tree.Execute); ok {
		prepared, err := getSQLExecutePreparedStmt(execCtx.reqCtx, ses, string(execute.Name))
		if err != nil {
			return nil, err
		}
		return prepared.PrepareStmt, nil
	}
	return execCtx.stmt, nil
}

func isTransactionIsolationAssignment(assignment *tree.VarAssignmentExpr) bool {
	return assignment.System && canonicalSystemVariableName(assignment.Name) == "transaction_isolation"
}

func setsNextTransactionIsolation(assignment *tree.VarAssignmentExpr) bool {
	return assignment.Unqualified && !assignment.Global && isTransactionIsolationAssignment(assignment)
}

func setsNextTransactionCharacteristic(assignment *tree.VarAssignmentExpr) bool {
	return assignment.SetsNextTransactionReadOnly() || setsNextTransactionIsolation(assignment)
}

func setsNextTransactionCharacteristics(stmt tree.Statement) bool {
	if set, ok := stmt.(*tree.SetVar); ok {
		for _, assignment := range set.Assignments {
			if setsNextTransactionCharacteristic(assignment) {
				return true
			}
		}
	}
	return false
}

func transactionIsolationValue(ctx context.Context, value any) (tree.IsolationLevelType, error) {
	converted, err := gSysVarsDefs["transaction_isolation"].GetType().Convert(value)
	if err != nil {
		return tree.ISOLATION_LEVEL_NONE, err
	}
	switch converted {
	case "READ-COMMITTED":
		return tree.ISOLATION_LEVEL_READ_COMMITTED, nil
	case "REPEATABLE-READ":
		return tree.ISOLATION_LEVEL_REPEATABLE_READ, nil
	default:
		return tree.ISOLATION_LEVEL_NONE, moerr.NewNotSupportedf(ctx, "transaction isolation level %s is not supported", converted)
	}
}

func (th *TxnHandler) publishNextCharacteristics(mode tree.AccessModeType, isolation tree.IsolationLevelType) {
	if mode == tree.ACCESS_MODE_NONE && isolation == tree.ISOLATION_LEVEL_NONE {
		return
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	if mode != tree.ACCESS_MODE_NONE {
		th.nextAccessMode = mode
	}
	if isolation != tree.ISOLATION_LEVEL_NONE {
		th.nextTxnIsolation = isolation
	}
}

// A pending characteristic survives session workspaces and scalar queries.
// SELECT and DO start provisionally and the bound query decides if they
// actually use the application transaction.
func (th *TxnHandler) startingCharacteristics(execCtx *ExecCtx, stmt tree.Statement) (readOnly, sessionWorkspace bool, isolation tree.IsolationLevelType) {
	client, ok := execCtx.ses.(*Session)
	if !ok || execCtx.inMigration {
		return false, false, tree.ISOLATION_LEVEL_NONE
	}
	value, _ := client.GetSessionSysVar("transaction_read_only")
	readOnly = value == int64(1)
	pending := th.nextAccessMode
	isolation = th.nextTxnIsolation
	switch st := stmt.(type) {
	case *tree.BeginTransaction:
		switch st.Modes.RwMode {
		case tree.READ_WRITE_MODE_READ_ONLY:
			return true, false, isolation
		case tree.READ_WRITE_MODE_READ_WRITE:
			return false, false, isolation
		}
	case *tree.SetVar:
		return readOnly || pending == tree.ACCESS_MODE_READ_ONLY, true, tree.ISOLATION_LEVEL_NONE
	case *tree.PrepareStmt, *tree.PrepareString, *tree.PrepareVar, *tree.Deallocate,
		*tree.Reset, *tree.Use, *tree.ShowCreateProcedure, *tree.ShowCreateUserStmt,
		*tree.ShowVariables, *tree.ShowWarnings, *tree.ShowErrors, *tree.ShowStatus:
		return readOnly, true, tree.ISOLATION_LEVEL_NONE
	case *tree.Select:
		sessionWorkspace = st.Ep == nil && th.hasPendingCharacteristicsUnsafe()
	case *tree.ParenSelect, *tree.Do:
		sessionWorkspace = th.hasPendingCharacteristicsUnsafe()
	}
	if pending != tree.ACCESS_MODE_NONE {
		readOnly = pending == tree.ACCESS_MODE_READ_ONLY
	}
	return readOnly, sessionWorkspace, isolation
}

func (th *TxnHandler) consumePendingCharacteristics() {
	th.mu.Lock()
	defer th.mu.Unlock()
	if th.txnSessionWorkspace {
		th.txnSessionWorkspace = false
		th.clearPendingCharacteristicsUnsafe()
	}
}

func sequenceMutator(id int32) bool {
	return id == function.NEXTVAL || id == function.SETVAL
}

func consumesTransactionCharacteristics(q *plan.Query) bool {
	for _, node := range q.GetNodes() {
		switch node.GetNodeType() {
		case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_FUNCTION_SCAN,
			plan.Node_MATERIAL_SCAN, plan.Node_EXTERNAL_FUNCTION, plan.Node_LOCK_OP:
			return true
		}
		if compile.NodeHasFunction(node, func(id int32) bool {
			switch id {
			case function.CURRVAL, function.LASTVAL, function.LOAD_FILE, function.LOAD_TEXT,
				function.MO_TABLE_ROWS, function.MO_TABLE_SIZE, function.MO_TABLE_COL_MIN,
				function.MO_TABLE_COL_MAX, function.INTERNAL_AUTO_INCREMENT:
				return true
			default:
				return function.HasExecutionSideEffects(id)
			}
		}) {
			return true
		}
	}
	return false
}

func checkTransactionPlan(ctx context.Context, ses FeSession, execCtx *ExecCtx, stmt tree.Statement, p *plan.Plan) error {
	q := p.GetQuery()
	if execCtx != nil && execCtx.inMigration {
		return nil
	}
	if q != nil && execCtx != nil &&
		(execCtx.input == nil || !execCtx.input.isSetExpression || execCtx.input.isDoExpression) {
		switch stmt.(type) {
		case *tree.Select, *tree.ParenSelect:
			if th := ses.GetTxnHandler(); th != nil && th.hasSessionWorkspace() && consumesTransactionCharacteristics(q) {
				th.consumePendingCharacteristics()
			}
		}
	}
	if !readOnlyTxn(ses) {
		return nil
	}
	if _, explain := stmt.(*tree.ExplainStmt); explain {
		return nil
	}
	if planChangesCatalog(p) || readOnlyPlanWrites(q) {
		return moerr.NewCantExecuteInReadOnlyTransaction(ctx)
	}
	return nil
}

func (th *TxnHandler) hasSessionWorkspace() bool {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.txnSessionWorkspace
}

func readOnlyPlanWrites(q *plan.Query) bool {
	if q == nil {
		return false
	}
	// The planner lowers INSERT/ON DUPLICATE, UPDATE, DELETE, REPLACE and
	// MERGE to these operators. Read sources never establish write targets.
	for _, node := range q.Nodes {
		switch node.GetNodeType() {
		case plan.Node_INSERT:
			if !temporaryPlanTable(q, node.GetInsertCtx().GetTableDef()) {
				return true
			}
		case plan.Node_DELETE:
			if !temporaryPlanTable(q, node.GetDeleteCtx().GetTableDef()) {
				return true
			}
		case plan.Node_MULTI_UPDATE:
			for _, target := range node.GetUpdateCtxList() {
				if !temporaryPlanTable(q, target.GetTableDef()) {
					return true
				}
			}
		}
		for _, target := range node.GetLockTargets() {
			if target.GetMode() == lock.LockMode_Exclusive && !temporaryPlanLock(q, target.TableId) {
				return true
			}
		}
		if compile.NodeHasFunction(node, sequenceMutator) {
			return true
		}
	}
	return false
}

func temporaryPlanTable(q *plan.Query, def *plan.TableDef) bool {
	if def.GetIsTemporary() {
		return true
	}
	if !isIndexTable(def.GetName()) {
		return false
	}
	// A hidden index can be written only when its bound base table is temporary.
	for _, node := range q.Nodes {
		base := node.GetTableDef()
		if base.GetIsTemporary() && base.DbName == def.DbName {
			for _, index := range base.Indexes {
				if index.GetIndexTableName() == def.Name {
					return true
				}
			}
		}
	}
	return false
}

func temporaryPlanLock(q *plan.Query, tableID uint64) bool {
	for _, node := range q.Nodes {
		for _, def := range []*plan.TableDef{node.GetTableDef(), node.GetInsertCtx().GetTableDef(), node.GetDeleteCtx().GetTableDef()} {
			if def != nil && def.TblId == tableID && temporaryPlanTable(q, def) {
				return true
			}
		}
		for _, target := range node.GetUpdateCtxList() {
			if def := target.GetTableDef(); def != nil && def.TblId == tableID && temporaryPlanTable(q, def) {
				return true
			}
		}
	}
	return false
}

// Frontend commands that mutate persistent state without a query plan.
func guardReadOnlyCommand(ctx context.Context, ses FeSession, stmt tree.Statement) error {
	if stmt == nil {
		return nil
	}
	switch st := stmt.(type) {
	case *tree.Reset:
		return nil
	case *tree.CallStmt:
		// The procedure runs in a separate transaction. A caller's rollback
		// cannot undo its persistent writes. Read-only calls inherit the guard.
		if client, ok := ses.(*Session); ok && !client.GetIsInternal() &&
			client.GetTxnHandler().InMultiStmtTransactionMode() && !readOnlyTxn(client) {
			return moerr.NewNotSupported(ctx, "CALL in a multi-statement transaction")
		}
		if !isIcebergBuiltinProcedure(st) {
			return nil
		}
	case *tree.LoadTable, *tree.LockTableStmt, *tree.SetLogserviceSettings, *tree.SetDefaultRole, *tree.SetPassword,
		*tree.OptimizeTableStmt, *tree.RepairTableStmt:
	case *tree.Select:
		if st.Ep == nil {
			return nil
		}
	default:
		if stmt.StmtKind().ExecLocation() != tree.EXEC_IN_FRONTEND ||
			(stmt.GetQueryType() != tree.QueryTypeDDL && stmt.GetQueryType() != tree.QueryTypeDCL &&
				!changesSessionCatalog(stmt, nil)) {
			return nil
		}
	}
	if !readOnlyTxn(ses) {
		return nil
	}
	return moerr.NewCantExecuteInReadOnlyTransaction(ctx)
}
