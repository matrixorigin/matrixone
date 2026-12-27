// Copyright 2021 Matrix Origin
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

package frontend

import (
	"context"
	"fmt"
	"maps"
	"strconv"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

type SpStatus int

const (
	SpOk        SpStatus = 0
	SpNotOk     SpStatus = 1
	SpBranchHit SpStatus = 2
	SpLeaveLoop SpStatus = 3
	SpIterLoop  SpStatus = 4
)

// procedureExecutionScope belongs to one user-origin CALL. Nested calls get
// their own saved SQL mode while sharing the client's statement diagnostics.
type procedureExecutionScope struct {
	sqlMode     string
	diagnostics *Session
	foundRows   uint64

	// A child sees pending outputs of its callers, but a failed CALL must
	// not leak partial results when a Starlark caller handles the error.
	parent  *procedureExecutionScope
	outputs *setVariableOverlay
}

func (scope *procedureExecutionScope) output(name string) *UserDefinedVar {
	name = sqlcompat.ToLower(name)
	for ; scope != nil && scope.outputs != nil; scope = scope.parent {
		if v := scope.outputs.user[name]; v != nil {
			return v
		}
	}
	return nil
}

// Explicit SET and DO writes survive rollback and supersede every older
// pending assignment to the same session variable.
func (scope *procedureExecutionScope) supersedeOutput(name string) {
	name = sqlcompat.ToLower(name)
	for ; scope != nil && scope.outputs != nil; scope = scope.parent {
		delete(scope.outputs.user, name)
	}
}

type procedureSQLModeKey struct{}

type Interpreter struct {
	ctx          context.Context
	ses          FeSession
	bh           BackgroundExec
	varScope     *[]map[string]interface{}
	varTypeScope *[]map[string]plan.Type
	fmtctx       *tree.FmtCtx
	replayMode   string
	result       []ExecResult
	argsOrder    []string                     // declaration order, including aliased OUT arguments
	argsAttr     map[string]tree.InOutArgType // used for IN, OUT, IN/OUT check
	argsMap      map[string]tree.Expr         // used for argument to parameter mapping
	argsType     map[string]plan.Type         // declared SQL type for every parameter
	outParamMap  map[string]interface{}       // used for storing and updating OUT type arg

	lastAffectedRows     int64
	initialAffectedRows  int64
	procedure            *procedureExecutionScope
	statementClockActive bool
}

func (interpreter *Interpreter) activateProcedure() {
	if back, ok := interpreter.bh.(*backExec); ok && back.backSes != nil {
		back.backSes.procedure = interpreter.procedure
	}
}

func (interpreter *Interpreter) resetProcedureDiagnostics() {
	if back, ok := interpreter.bh.(*backExec); ok && back.backSes != nil && back.backSes.procedure != nil {
		back.backSes.procedure.diagnostics.resetDiagnostics()
	}
}

func (interpreter *Interpreter) ensureVariableScopes() {
	if interpreter.varScope == nil {
		var scopes []map[string]interface{}
		interpreter.varScope = &scopes
	}
	if interpreter.varTypeScope == nil {
		var scopes []map[string]plan.Type
		interpreter.varTypeScope = &scopes
	}
	for len(*interpreter.varTypeScope) < len(*interpreter.varScope) {
		*interpreter.varTypeScope = append(*interpreter.varTypeScope, make(map[string]plan.Type))
	}
	if len(*interpreter.varTypeScope) > len(*interpreter.varScope) {
		*interpreter.varTypeScope = (*interpreter.varTypeScope)[:len(*interpreter.varScope)]
	}
	for i := range *interpreter.varTypeScope {
		if (*interpreter.varTypeScope)[i] == nil {
			(*interpreter.varTypeScope)[i] = make(map[string]plan.Type)
		}
	}
}

func (interpreter *Interpreter) storedProcedureContext() context.Context {
	interpreter.ensureVariableScopes()
	if interpreter.ctx == nil {
		interpreter.ctx = context.Background()
	}
	if scopes, ok := interpreter.ctx.Value(defines.VarScopeKey{}).(*[]map[string]interface{}); ok && scopes == interpreter.varScope {
		if typeScopes, ok := interpreter.ctx.Value(defines.VarScopeTypeKey{}).(*[]map[string]plan.Type); ok && typeScopes == interpreter.varTypeScope {
			if inSp, _ := interpreter.ctx.Value(defines.InSp{}).(bool); inSp {
				return interpreter.ctx
			}
		}
	}
	ctx := context.WithValue(interpreter.ctx, defines.VarScopeKey{}, interpreter.varScope)
	ctx = context.WithValue(ctx, defines.VarScopeTypeKey{}, interpreter.varTypeScope)
	return context.WithValue(ctx, defines.InSp{}, true)
}

func (interpreter *Interpreter) evaluateStoredProcedureExpr(e tree.Expr, targetType *plan.Type) (interface{}, error) {
	return interpreter.evaluateStoredProcedureExprMode(e, targetType, true)
}

func (interpreter *Interpreter) evaluateStoredProcedureDoExpr(e tree.Expr) (interface{}, error) {
	return interpreter.evaluateStoredProcedureExprMode(e, nil, false)
}

func (interpreter *Interpreter) beginProcedureStatementClock() func() {
	if interpreter.statementClockActive {
		return func() {}
	}
	back, ok := interpreter.bh.(*backExec)
	if !ok || back.backSes == nil || back.backSes.procedure == nil || interpreter.ses == nil {
		return func() {}
	}
	txnCompileCtx := interpreter.ses.GetTxnCompileCtx()
	if txnCompileCtx == nil || txnCompileCtx.execCtx == nil {
		return func() {}
	}
	proc := txnCompileCtx.GetProcess()
	if proc == nil || proc.Base == nil {
		return func() {}
	}
	prevUnixTime := proc.Base.UnixTime
	proc.Base.UnixTime = statementUnixTimeNano(interpreter.ses, nil)
	interpreter.statementClockActive = true
	return func() {
		interpreter.statementClockActive = false
		proc.Base.UnixTime = prevUnixTime
	}
}

func (interpreter *Interpreter) evaluateStoredProcedureExprMode(e tree.Expr, targetType *plan.Type, allowUnresolvedString bool) (interface{}, error) {
	ctx := interpreter.storedProcedureContext()
	interpreter.ctx = ctx
	var warningSink plan2.JSONMergeWarningSink
	if back, ok := interpreter.bh.(*backExec); ok && back.backSes != nil && back.backSes.procedure != nil {
		ctx = context.WithValue(ctx, procedureSQLModeKey{}, back.backSes.procedure)
		warningSink = back.backSes
	} else if interpreter.procedure != nil && interpreter.procedure.diagnostics != nil {
		warningSink = interpreter.procedure.diagnostics
	}
	if warningSink != nil {
		ctx = plan2.WithJSONMergeWarningContext(ctx, warningSink, plan2.JSONMergeWarningUser)
	} else {
		ctx = plan2.WithJSONMergeWarningContext(ctx, nil, plan2.JSONMergeWarningInternalReprepare)
	}
	defer interpreter.beginProcedureStatementClock()()
	return interpreter.evaluateExprInContextMode(ctx, e, targetType, allowUnresolvedString)
}

func (interpreter *Interpreter) evaluateExprInContext(ctx context.Context, e tree.Expr, targetType *plan.Type) (interface{}, error) {
	return interpreter.evaluateExprInContextMode(ctx, e, targetType, true)
}

func (interpreter *Interpreter) evaluateExprInContextMode(ctx context.Context, e tree.Expr, targetType *plan.Type, allowUnresolvedString bool) (interface{}, error) {
	txnCompileCtx := interpreter.ses.GetTxnCompileCtx()
	if scope := interpreter.procedure; scope != nil {
		// SET, DECLARE, DO and argument expressions use the caller's process
		// synchronously. Restore its seed even if evaluation fails.
		proc := txnCompileCtx.GetProcess()
		defer proc.SetFoundRows(proc.GetFoundRows())
		proc.SetFoundRows(scope.foundRows)
	}
	previousCtx := txnCompileCtx.GetContext()
	txnCompileCtx.SetContext(ctx)
	defer txnCompileCtx.SetContext(previousCtx)
	if targetType != nil {
		return GetSimpleExprValueWithType(ctx, e, interpreter.ses, *targetType)
	}
	if !allowUnresolvedString {
		return GetSimpleExprValueStrict(ctx, e, interpreter.ses)
	}
	return GetSimpleExprValue(ctx, e, interpreter.ses)
}

func (interpreter *Interpreter) recordAffectedRows() {
	if provider, ok := interpreter.bh.(backgroundExecRowCount); ok {
		interpreter.lastAffectedRows = provider.GetLastAffectedRows()
	}
}

func (interpreter *Interpreter) setAffectedRows(rows int64) {
	interpreter.lastAffectedRows = rows
	if provider, ok := interpreter.bh.(backgroundExecRowCount); ok {
		provider.SetLastAffectedRows(rows)
	}
}

func (interpreter *Interpreter) GetResult() []ExecResult {
	return interpreter.result
}

func (interpreter *Interpreter) GetExprString(input tree.Expr) string {
	interpreter.fmtctx.Reset()
	input.Format(interpreter.fmtctx)
	return interpreter.fmtctx.String()
}

func (interpreter *Interpreter) GetStatementString(input tree.Statement) string {
	interpreter.fmtctx.Reset()
	input.Format(interpreter.fmtctx)
	return interpreter.fmtctx.String()
}

// Format and reparse each statement with the procedure's creation mode.
// Rebinding a fresh AST on each iteration avoids sharing planner mutations.
func (interpreter *Interpreter) setReplayMode(mode string) {
	opts := []tree.FmtCtxOption{
		tree.WithQuoteIdentifier(), tree.WithSingleQuoteString(),
		tree.WithReplayableComparisonOps(), tree.WithByteExactBinaryLiterals(),
		tree.WithExplicitFloatZeroScale(),
	}
	if mysql.ParseSQLModeFlags(mode).Has(mysql.SQLModeNoBackslashEscapes) {
		opts = append(opts, tree.WithNoBackslashEscape())
	}
	interpreter.fmtctx = tree.NewFmtCtx(dialect.MYSQL, opts...)
	interpreter.replayMode = mode
}

func (interpreter *Interpreter) execFormattedSQL(sql string) error {
	if interpreter.procedure != nil || interpreter.replayMode != "" {
		return interpreter.bh.ExecWithSQLMode(interpreter.ctx, sql, interpreter.replayMode)
	}
	return interpreter.bh.Exec(interpreter.ctx, sql)
}

// A local INTO owns at most one row across all output batches. Preserve
// physical types (including binary JSON and wide decimals) through assignment.
type procedureInto struct {
	targets    []plan.Type
	ctx        context.Context
	columns    int
	mp         *mpool.MPool
	projection []*plan.ColDef
	mu         sync.Mutex
	row        *batch.Batch
}

func (dst *procedureInto) capture(bat *batch.Batch, _ *perfcounter.CounterSet) error {
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	dst.mu.Lock()
	defer dst.mu.Unlock()
	if len(bat.Vecs) != dst.columns {
		return moerr.NewSelectIntoColumns(dst.ctx)
	}
	if dst.row != nil || bat.RowCount() > 1 {
		return moerr.NewSelectIntoRows(dst.ctx)
	}
	for _, vec := range bat.Vecs {
		switch vec.GetType().Oid {
		case types.T_TS, types.T_Rowid, types.T_Blockid, types.T_Objectid, types.T_tuple:
			return moerr.NewInvalidArg(dst.ctx, "SELECT INTO source type", vec.GetType().Oid)
		}
	}
	// The runner owns the source and its allocation account. Assignment
	// happens only after the runner has returned and cardinality is known.
	var err error
	dst.row, err = bat.DupWithoutAllocationAccount(dst.mp)
	return err
}

func (interpreter *Interpreter) selectInto(stmt *tree.Select, clause *tree.SelectClause) error {
	names := clause.IntoLocals
	targets := make([]plan.Type, len(names))
	for i, name := range names {
		typ, ok := interpreter.GetSpVarType(name)
		if !ok {
			return moerr.NewInvalidInputf(interpreter.ctx, "undeclared variable %s", name)
		}
		targets[i] = typ
	}

	// Send a regular SELECT through the procedure's transaction and policy
	// checks. Do not mutate the stored AST: a loop can execute it again.
	query, projection := *stmt, *clause
	projection.IntoLocals = nil
	query.Select = &projection
	back, ok := unwrapBackgroundExec(interpreter.bh).(*backExec)
	if !ok || back.backSes == nil {
		return moerr.NewInternalError(interpreter.ctx, "missing SELECT INTO executor")
	}
	dst := &procedureInto{ctx: interpreter.ctx, targets: targets, columns: len(names), mp: interpreter.ses.GetTxnCompileCtx().GetProcess().Mp()}
	back.backSes.procedureInto = dst
	defer func() {
		back.backSes.procedureInto = nil
		if dst.row != nil {
			dst.row.Clean(dst.mp)
		}
	}()
	if err := interpreter.execFormattedSQL(interpreter.GetStatementString(&query)); err != nil {
		return err
	}

	if dst.row == nil {
		interpreter.setAffectedRows(0)
		if scope := interpreter.procedure; scope != nil && scope.diagnostics != nil {
			warnings := scope.diagnostics.NewWarningDiagnosticBatch()
			warnings.AddWarning(moerr.ER_SP_FETCH_NO_DATA, func() string { return "No data - zero rows fetched, selected, or processed" })
			scope.diagnostics.PublishWarningDiagnosticBatch(warnings)
		}
		return nil
	}

	// Publish only after every conversion has succeeded, using the same
	// assignment coercion as SET. NULL is a value, unlike a missing row.
	values := make([]any, len(names))
	for i, vec := range dst.row.Vecs {
		if vec.IsNull(0) {
			continue
		}
		source := plan2.MakePlan2Type(vec.GetType())
		// Physical vectors lack the ENUM/SET member list. The resolved
		// projection carries it when the query returns a stored ordinal.
		if i < len(dst.projection) && dst.projection[i].Typ.Id == source.Id && (dst.projection[i].Typ.Enumvalues != "" || dst.projection[i].Typ.EnumCollation != 0) {
			source = dst.projection[i].Typ
		}
		expr := plan2.GetColExpr(source, 0, int32(i))
		value, err := evalSimplePlanExpr(interpreter.ctx, expr, interpreter.ses, &targets[i], dst.row)
		if err != nil {
			return err
		}
		values[i] = value
	}
	for i, name := range names {
		if err := interpreter.SetSpVar(name, values[i]); err != nil {
			return err
		}
	}
	interpreter.setAffectedRows(1)
	return nil
}

func (interpreter *Interpreter) executeSQL(stmt tree.Statement) (SpStatus, error) {
	interpreter.bh.ClearExecResultSet()
	interpreter.ctx = interpreter.storedProcedureContext()
	if sel, ok := stmt.(*tree.Select); ok {
		if clause, ok := sel.Select.(*tree.SelectClause); ok && len(clause.IntoLocals) != 0 {
			if err := interpreter.selectInto(sel, clause); err != nil {
				return SpNotOk, err
			}
			return SpOk, nil
		}
	}
	var err error
	if _, ok := stmt.(*tree.PrepareString); ok && interpreter.procedure != nil {
		// The embedded SQL is raw text, not a formatted procedure AST.
		err = interpreter.bh.ExecStmt(interpreter.ctx, stmt)
	} else {
		err = interpreter.execFormattedSQL(interpreter.GetStatementString(stmt))
	}
	if err != nil {
		return SpNotOk, err
	}
	interpreter.recordAffectedRows()
	erArray, err := getResultSet(interpreter.ctx, interpreter.bh)
	if err != nil {
		return SpNotOk, err
	}
	// Empty SELECTs still send column metadata and terminate a result set.
	// Ignore empty status responses, which have no columns.
	for _, result := range erArray {
		if result.GetRowCount() != 0 || result.GetColumnCount() != 0 {
			interpreter.result = append(interpreter.result, result)
		}
	}
	return SpOk, nil
}

func (interpreter *Interpreter) GetSpVar(varName string) (interface{}, error) {
	interpreter.ensureVariableScopes()
	varName = sqlcompat.ToLower(varName)
	for i := len(*interpreter.varScope) - 1; i >= 0; i-- {
		curScope := (*interpreter.varScope)[i]
		val, ok := curScope[varName]
		if ok {
			return val, nil
		}
	}
	return "", nil
}

func (interpreter *Interpreter) GetSpVarType(varName string) (plan.Type, bool) {
	interpreter.ensureVariableScopes()
	varName = sqlcompat.ToLower(varName)
	for i := len(*interpreter.varScope) - 1; i >= 0; i-- {
		if _, ok := (*interpreter.varScope)[i][varName]; ok {
			typ, typeOK := (*interpreter.varTypeScope)[i][varName]
			return typ, typeOK
		}
	}
	return plan.Type{}, false
}

// Return error if variable is not declared yet. PARAM is an exception!
func (interpreter *Interpreter) SetSpVar(name string, value interface{}) error {
	interpreter.ensureVariableScopes()
	name = sqlcompat.ToLower(name)
	for i := len(*interpreter.varScope) - 1; i >= 0; i-- {
		curScope := (*interpreter.varScope)[i]
		if _, ok := curScope[name]; ok {
			curScope[name] = value
			return nil
		}
	}
	// loop up OUT param and SET in-place
	if _, ok := interpreter.outParamMap[name]; ok {
		// save at local
		interpreter.outParamMap[name] = value
		return nil
	}
	return moerr.NewNotSupported(interpreter.ctx, fmt.Sprintf("variable %s has to be declared using DECLARE.", name))
}

func (interpreter *Interpreter) assignOutput(name string, value any) error {
	return interpreter.assignTypedOutput(name, value, types.Type{})
}

func (interpreter *Interpreter) assignTypedOutput(name string, value any, declared types.Type) error {
	// Both binary data and exact decimals are materialized as Go strings.
	// Preserve the assignment type even for NULL. Other values, including
	// Starlark results, follow the session's normal inference rules.
	var typ types.Type
	switch kind := prepareParamKindFromType(declared.Oid); kind {
	case vector.PrepareParamBinaryString, vector.PrepareParamDecimal:
		typ = userVariableValueType(value, kind, false, declared)
	}
	if scope := interpreter.procedure; scope != nil && scope.outputs != nil {
		owner := scope.diagnostics
		if typ.Oid == types.T_any {
			typ = owner.userDefinedVarType(value, false)
			if prev := scope.output(name); typ.Oid == types.T_any && prev != nil {
				typ = prev.Type
			}
		}
		return scope.outputs.stageUser(owner, name, value, "", typ)
	}
	if typ.Oid != types.T_any {
		if owner := upstreamUserSession(interpreter.ses); owner != nil {
			return owner.setUserDefinedVarWithType(name, value, "", typ)
		}
	}
	return interpreter.ses.SetUserDefinedVar(name, value, "")
}

func (interpreter *Interpreter) FlushParam() error {
	for _, k := range interpreter.argsOrder {
		v := (*interpreter.varScope)[0][k]
		if _, ok := interpreter.argsMap[k]; ok && (interpreter.argsAttr[k] == tree.TYPE_INOUT || interpreter.argsAttr[k] == tree.TYPE_OUT) {
			name := interpreter.argsMap[k].(*tree.VarExpr).Name
			arg := interpreter.argsType[k]
			typ := plan2.MakeTypeByPlan2Type(arg)
			if types.IsSetType(typ.Oid, arg.Enumvalues, arg.EnumCollation) {
				domain, err := types.GetSetDomain(arg.Enumvalues, arg.EnumCollation)
				if err != nil {
					return err
				}
				// Keep the ordinary string contract for reversible SETs. A
				// lossy label must never become the only copy of an OUT value.
				if scope := interpreter.procedure; !domain.DisplayReversible() && scope != nil && scope.outputs != nil {
					out := newUserDefinedVar(v, "", typ, nil)
					out.SetMembers, out.SetCollation = arg.Enumvalues, arg.EnumCollation
					scope.outputs.user[sqlcompat.ToLower(name)] = out
					continue
				}
				if v != nil {
					bits, ok := v.(uint64)
					if !ok {
						return moerr.NewInvalidArg(interpreter.ctx, "SET bitmap", v)
					}
					v, err = domain.FormatValue(bits)
					if err != nil {
						return err
					}
				}
			}
			if err := interpreter.assignTypedOutput(name, v, typ); err != nil {
				return err
			}
		}
	}

	return nil
}

func (interpreter *Interpreter) GetSimpleExprValueWithSpVar(e tree.Expr) (interface{}, error) {
	return interpreter.evaluateStoredProcedureExpr(e, nil)
}

// Currently we support only binary, unary and comparison expression.
func (interpreter *Interpreter) MatchExpr(expr tree.Expr) (tree.Expr, error) {
	switch e := expr.(type) {
	case *tree.BinaryExpr:
		leftExpr, err := interpreter.MatchExpr(e.Left)
		if err != nil {
			return nil, err
		}
		rightExpr, err := interpreter.MatchExpr(e.Right)
		if err != nil {
			return nil, err
		}
		return &tree.BinaryExpr{
			Op:    e.Op,
			Left:  leftExpr,
			Right: rightExpr,
		}, nil
	case *tree.UnaryExpr:
	case *tree.ComparisonExpr:
		leftExpr, err := interpreter.MatchExpr(e.Left)
		if err != nil {
			return nil, err
		}
		rightExpr, err := interpreter.MatchExpr(e.Right)
		if err != nil {
			return nil, err
		}
		return &tree.ComparisonExpr{
			Op:     e.Op,
			SubOp:  e.SubOp,
			Left:   leftExpr,
			Right:  rightExpr,
			Escape: e.Escape,
		}, nil
	case *tree.AndExpr:
	case *tree.XorExpr:
	case *tree.OrExpr:
	case *tree.NotExpr:
	case *tree.IsNullExpr:
	case *tree.IsNotNullExpr:
	case *tree.IsUnknownExpr:
	case *tree.IsNotUnknownExpr:
	case *tree.IsTrueExpr:
	case *tree.IsNotTrueExpr:
	case *tree.IsFalseExpr:
	case *tree.IsNotFalseExpr:
	case *tree.FuncExpr:
	case *tree.UnresolvedName:
		// change column name to var name
		val, err := interpreter.GetSpVar(e.ColName())
		if err != nil {
			return nil, err
		}
		retName := &tree.UnresolvedName{
			NumParts:  e.NumParts,
			Star:      e.Star,
			CStrParts: e.CStrParts,
		}
		retName.CStrParts[0] = tree.NewCStr(fmt.Sprintf("%v", val), 1)
		return retName, nil
	default:
		return e, nil
	}
	return nil, nil
}

// Evaluate condition by sending it to bh with a select
func (interpreter *Interpreter) EvalCond(cond string) (int, error) {
	interpreter.resetProcedureDiagnostics()
	// The generated SELECT observes the preceding result, but evaluating
	// a condition must not replace that result for the branch body.
	if scope := interpreter.procedure; scope != nil {
		defer func(saved uint64) { scope.foundRows = saved }(scope.foundRows)
	}
	savedAffectedRows := interpreter.lastAffectedRows
	defer interpreter.setAffectedRows(savedAffectedRows)

	interpreter.bh.ClearExecResultSet()
	interpreter.ctx = interpreter.storedProcedureContext()
	err := interpreter.execFormattedSQL("select " + cond)
	if err != nil {
		return 0, err
	}
	erArray, err := getResultSet(interpreter.ctx, interpreter.bh)
	if err != nil {
		return 0, err
	}

	if execResultArrayHasData(erArray) {
		cond, err := erArray[0].GetInt64(interpreter.ctx, 0, 0)
		if err != nil {
			return 0, err
		}
		return int(cond), nil
	}
	return 0, nil
}

func (interpreter *Interpreter) ExecuteSp(stmt tree.Statement, dbName string, bg bool) error {
	return interpreter.withProcedureOutputs(bg, func() error {
		if err := interpreter.executeSpBody(stmt, dbName, bg); err != nil {
			return err
		}
		return interpreter.FlushParam()
	})
}

// A successful child returns its outputs to the caller. Only the owner
// publishes to the session, after its deferred finishTxn has succeeded.
func (interpreter *Interpreter) withProcedureOutputs(bg bool, execute func() error) error {
	if interpreter.argsOrder == nil {
		// Direct users of the interpreter may provide only an argument map.
		for name := range interpreter.argsMap {
			interpreter.argsOrder = append(interpreter.argsOrder, name)
		}
	}
	scope := interpreter.procedure
	if scope == nil || scope.diagnostics == nil {
		return execute()
	}
	if bg {
		caller, ok := interpreter.ses.(*backSession)
		if !ok || caller.procedure == nil || caller.procedure.outputs == nil {
			return execute()
		}
		scope.parent = caller.procedure
	}
	scope.outputs = &setVariableOverlay{user: make(map[string]*UserDefinedVar)}
	defer func() {
		scope.outputs = nil
		scope.parent = nil
	}()
	if err := execute(); err != nil {
		return err
	}
	if scope.parent != nil {
		maps.Copy(scope.parent.outputs.user, scope.outputs.user)
		return nil
	}
	// Staging has already resolved NULL and binary types. Publish all
	// outputs together, including any SET member definitions.
	owner := scope.diagnostics
	owner.mu.Lock()
	if owner.userDefinedVars == nil {
		owner.userDefinedVars = make(map[string]*UserDefinedVar, len(scope.outputs.user))
	}
	maps.Copy(owner.userDefinedVars, scope.outputs.user)
	owner.mu.Unlock()
	return nil
}

func (interpreter *Interpreter) executeSpBody(stmt tree.Statement, dbName string, bg bool) (err error) {
	curScope := make(map[string]interface{})
	curTypeScope := make(map[string]plan.Type)
	interpreter.ensureVariableScopes()
	argumentCtx := interpreter.ctx
	if interpreter.procedure != nil && interpreter.procedure.diagnostics != nil {
		argumentCtx = plan2.WithJSONMergeWarningContext(
			argumentCtx, interpreter.procedure.diagnostics, plan2.JSONMergeWarningUser)
	} else {
		argumentCtx = plan2.WithJSONMergeWarningContext(
			argumentCtx, nil, plan2.JSONMergeWarningInternalReprepare)
	}
	interpreter.bh.ClearExecResultSet()

	// use current database as default
	err = interpreter.bh.Exec(interpreter.ctx, "use "+sqlquote.Ident(dbName))
	if err != nil {
		return err
	}

	// A top-level procedure owns its transaction. A nested CALL already runs
	// through a shared-transaction background executor and must reuse it.
	if !bg {
		err = interpreter.bh.Exec(interpreter.ctx, "begin;")
		defer func() {
			err = finishTxn(interpreter.ctx, interpreter.bh, err)
		}()
		if err != nil {
			return err
		}
	}

	// save parameters as local variables
	*interpreter.varScope = append(*interpreter.varScope, curScope)
	*interpreter.varTypeScope = append(*interpreter.varTypeScope, curTypeScope)
	interpreter.ctx = interpreter.storedProcedureContext()
	for _, name := range interpreter.argsOrder {
		v := interpreter.argsMap[name]
		argType, hasArgType := interpreter.argsType[name]
		if hasArgType {
			curTypeScope[name] = argType
		}
		var value interface{}
		if varParam, ok := v.(*tree.VarExpr); ok && !varParam.System {
			if interpreter.argsAttr[name] == tree.TYPE_OUT {
				curScope[name] = nil
			} else { // For INOUT and IN type, fetch store its previous value
				interpreter.bh.ClearExecResultSet()
				userVar, getErr := interpreter.ses.GetUserDefinedVar(varParam.Name)
				if getErr != nil {
					return getErr
				}
				if userVar == nil {
					// raise an error as INOUT / IN type param has to have a value
					return moerr.NewNotSupported(interpreter.ctx, fmt.Sprintf("parameter %s with type INOUT or IN has to have a specified value.", name))
				}
				if hasArgType {
					value, err = interpreter.evaluateExprInContext(argumentCtx, v, &argType)
				} else {
					value, err = interpreter.evaluateExprInContext(argumentCtx, v, nil)
				}
				if err != nil {
					return err
				}
				curScope[name] = value
			}
		} else {
			// if param type is INOUT or OUT and the param is not provided with variable expr, raise an error
			if interpreter.argsAttr[name] == tree.TYPE_INOUT || interpreter.argsAttr[name] == tree.TYPE_OUT {
				return moerr.NewNotSupported(interpreter.ctx, fmt.Sprintf("parameter %s with type INOUT or OUT has to be passed in using @.", name))
			}
			// evaluate the param
			if hasArgType {
				value, err = interpreter.evaluateExprInContext(argumentCtx, v, &argType)
			} else {
				value, err = interpreter.evaluateExprInContext(argumentCtx, v, nil)
			}
			if err != nil {
				return err
			}
			curScope[name] = value
		}
	}

	interpreter.setAffectedRows(interpreter.initialAffectedRows)
	interpreter.activateProcedure()
	_, err = interpreter.interpret(stmt)
	return err
}

func (interpreter *Interpreter) interpret(stmt tree.Statement) (SpStatus, error) {
	if stmt == nil {
		return SpOk, nil
	}
	switch st := stmt.(type) {
	case *tree.CompoundStmt:
		// create new variable scope and push it
		curScope := make(map[string]interface{})
		curTypeScope := make(map[string]plan.Type)
		interpreter.ensureVariableScopes()
		*interpreter.varScope = append(*interpreter.varScope, curScope)
		*interpreter.varTypeScope = append(*interpreter.varTypeScope, curTypeScope)
		defer func() {
			*interpreter.varScope = (*interpreter.varScope)[:len(*interpreter.varScope)-1]
			*interpreter.varTypeScope = (*interpreter.varTypeScope)[:len(*interpreter.varTypeScope)-1]
		}()
		interpreter.ses.Info(interpreter.ctx, "current scope level: "+strconv.Itoa(len(*interpreter.varScope)))
		// recursively execute
		for _, innerSt := range st.Stmts {
			_, err := interpreter.interpret(innerSt)
			if err != nil {
				return SpNotOk, err
			}
		}
		return SpOk, nil
	case *tree.RepeatStmt:
		for {
			// first execute body
			for _, stmt := range st.Body {
				_, err := interpreter.interpret(stmt)
				if err != nil {
					return SpNotOk, err
				}
			}
			// then evaluate condition
			condStr := interpreter.GetExprString(st.Cond)
			condVal, err := interpreter.EvalCond(condStr)
			if err != nil {
				return SpNotOk, err
			}
			if condVal == 1 {
				break
			}
		}
	case *tree.WhileStmt:
		for {
			// first evaluate
			condStr := interpreter.GetExprString(st.Cond)
			condVal, err := interpreter.EvalCond(condStr)
			if err != nil {
				return SpNotOk, err
			}
			if condVal == 0 {
				break
			}
			// then execute body
			for _, stmt := range st.Body {
				_, err := interpreter.interpret(stmt)
				if err != nil {
					return SpNotOk, err
				}
			}
		}
	case *tree.LoopStmt:
	start:
		for {
			for _, stmt := range st.Body {
				status, err := interpreter.interpret(stmt)
				if err != nil {
					return SpNotOk, err
				}
				if status == SpLeaveLoop {
					// check label here using stmt
					goto exit
				}
				if status == SpIterLoop {
					// check label here using stmt
					goto start
				}
			}
		}
	exit:
		return SpOk, nil
	case *tree.IterateStmt:
		return SpIterLoop, nil
	case *tree.LeaveStmt:
		return SpLeaveLoop, nil
	case *tree.ElseIfStmt:
		// evaluate condition
		condStr := interpreter.GetExprString(st.Cond)
		condVal, err := interpreter.EvalCond(condStr)
		if err != nil {
			return SpNotOk, err
		}
		if condVal == 1 {
			// execute current else-if branch, remember to terminate other else-if
			for _, bodyStmt := range st.Body {
				status, err := interpreter.interpret(bodyStmt)
				if err != nil {
					return SpNotOk, err
				}
				if status == SpBranchHit || status == SpIterLoop || status == SpLeaveLoop {
					return status, nil
				}
			}
			return SpBranchHit, nil
		} else {
			return SpOk, nil
		}
	case *tree.IfStmt:
		// evaluate condition
		condStr := interpreter.GetExprString(st.Cond)
		condVal, err := interpreter.EvalCond(condStr)
		if err != nil {
			return SpNotOk, err
		}
		if condVal == 1 {
			// execute current branch
			for _, bodyStmt := range st.Body {
				status, err := interpreter.interpret(bodyStmt)
				if err != nil {
					return SpNotOk, err
				}
				if status == SpBranchHit || status == SpIterLoop || status == SpLeaveLoop {
					return status, nil
				}
			}
		} else {
			if len(st.Elifs) != 0 {
				// bunch of elif branch
				for _, elifStmt := range st.Elifs {
					status, err := interpreter.interpret(elifStmt)
					if err != nil {
						return SpNotOk, err
					}
					if status == SpBranchHit {
						// this means this else-if branch gets executed, no need to execute the rest elseif and else.
						goto end
					}
					if status == SpIterLoop || status == SpLeaveLoop {
						return status, nil
					}
				}
			}
			// else branch
			for _, elseStmt := range st.Else {
				status, err := interpreter.interpret(elseStmt)
				if err != nil {
					return SpNotOk, err
				}
				if status == SpBranchHit || status == SpIterLoop || status == SpLeaveLoop {
					return status, nil
				}
			}
		end:
			break
		}
	case *tree.WhenStmt:
		// any whenstmt that comes here will get executed, as we've already evaluated the condition in casestmt
		for _, stmt := range st.Body {
			// we use this branch
			_, err := interpreter.interpret(stmt)
			if err != nil {
				return SpNotOk, err
			}
		}
	case *tree.CaseStmt:
		// match case expression with all of its whens
		for _, whenStmt := range st.Whens {
			// build equality checker
			equalityExpr := &tree.ComparisonExpr{
				Op:    tree.EQUAL,
				Left:  st.Expr,
				Right: whenStmt.Cond,
			}
			condVal, err := interpreter.EvalCond(interpreter.GetExprString(equalityExpr))
			if err != nil {
				return SpNotOk, err
			}
			if condVal == 1 {
				// we use this branch
				_, err := interpreter.interpret(whenStmt)
				if err != nil {
					return SpNotOk, err
				}
				return SpOk, nil
			}
		}

		// none of the WHEN branch hit, we execute ELSE
		for _, stmt := range st.Else {
			_, err := interpreter.interpret(stmt)
			if err != nil {
				return SpNotOk, err
			}
		}
		return SpOk, nil
	case *tree.Declare:
		interpreter.resetProcedureDiagnostics()
		interpreter.ensureVariableScopes()
		declaredType, err := plan2.GetTypeFromAst(interpreter.ctx, st.ColumnType)
		if err != nil {
			return SpNotOk, err
		}
		var value interface{}
		// store variables into current scope
		if st.DefaultVal != nil {
			value, err = interpreter.evaluateStoredProcedureExpr(st.DefaultVal, &declaredType)
			if err != nil {
				return SpNotOk, err
			}
		}
		for _, v := range st.Variables {
			name := sqlcompat.ToLower(v)
			(*interpreter.varScope)[len(*interpreter.varScope)-1][name] = value
			(*interpreter.varTypeScope)[len(*interpreter.varTypeScope)-1][name] = declaredType
		}
		return SpOk, nil
	case *tree.Do:
		// Evaluate scalar expressions against the body scope without SET's
		// bare-identifier string fallback. Discarding a value must not create
		// a visible SELECT result.
		interpreter.resetProcedureDiagnostics()
		defer interpreter.beginProcedureStatementClock()()
		for _, item := range st.Exprs {
			value, err := interpreter.evaluateStoredProcedureDoExpr(item.Expr)
			if err != nil {
				return SpNotOk, err
			}
			if item.Target != nil {
				if err := interpreter.ses.SetUserDefinedVar(item.Target.Name, value, interpreter.GetStatementString(st)); err != nil {
					return SpNotOk, err
				}
				interpreter.procedure.supersedeOutput(item.Target.Name)
			}
		}
		interpreter.setAffectedRows(0)
	case *tree.SetVar:
		interpreter.resetProcedureDiagnostics()
		if err := interpreter.setVariables(st.Assignments); err != nil {
			return SpNotOk, err
		}
	default:
		if !isDiagnosticsStatement(stmt) {
			interpreter.resetProcedureDiagnostics()
		}
		return interpreter.executeSQL(st)
	}
	return SpOk, nil
}

func (interpreter *Interpreter) setVariables(assignments []*tree.VarAssignmentExpr) error {
	interpreter.ensureVariableScopes()
	defer interpreter.beginProcedureStatementClock()()
	owner := upstreamUserSession(interpreter.ses)
	staged := &setVariableOverlay{user: make(map[string]*UserDefinedVar)}
	execCtx := interpreter.ses.GetTxnCompileCtx().execCtx
	previous := execCtx.setVariables
	execCtx.setVariables = staged
	defer func() { execCtx.setVariables = previous }()

	// A temporary innermost scope exposes validated assignments to later
	// expressions without changing the values that a handler sees on error.
	locals := make(map[string]interface{})
	localTypes := make(map[string]plan.Type)
	evaluate := func() error {
		scopes, typeScopes := *interpreter.varScope, *interpreter.varTypeScope
		*interpreter.varScope = append(scopes, locals)
		*interpreter.varTypeScope = append(typeScopes, localTypes)
		defer func() {
			*interpreter.varScope = scopes
			*interpreter.varTypeScope = typeScopes
		}()
		for _, assign := range assignments {
			name := sqlcompat.ToLower(assign.Name)
			// SET NAMES and SET CHARACTER SET also have System=false, but
			// only an explicit @ assignment writes a user variable.
			if !assign.System && assign.ExplicitScope != "" {
				if owner == nil {
					return moerr.NewInternalError(interpreter.ctx, "do not support set user defined var in background exec")
				}
				value, err := interpreter.GetSimpleExprValueWithSpVar(assign.Value)
				if err != nil {
					return err
				}
				sql := "set @" + name + " = " + interpreter.GetExprString(assign.Value)
				if staged.user[name] == nil {
					staged.user[name] = interpreter.procedure.output(name)
				}
				if err := staged.stageUser(owner, name, value, sql, owner.userDefinedVarType(value, false)); err != nil {
					return err
				}
				continue
			}

			if !assign.System || assign.ExplicitScope != "" || assign.Global || assign.Unqualified || assign.SetNames {
				return moerr.NewNotSupported(interpreter.ctx, "SET of system variables in a stored procedure")
			}
			declaredType, ok := interpreter.GetSpVarType(name)
			if !ok {
				return moerr.NewNotSupported(interpreter.ctx, fmt.Sprintf("variable %s has to be declared using DECLARE.", name))
			}
			value, err := interpreter.evaluateStoredProcedureExpr(assign.Value, &declaredType)
			if err != nil {
				return err
			}
			locals[name], localTypes[name] = value, declaredType
		}
		return nil
	}
	if err := evaluate(); err != nil {
		return err
	}
	for name, value := range locals {
		if err := interpreter.SetSpVar(name, value); err != nil {
			return err
		}
	}
	for name, variable := range staged.user {
		if err := owner.setUserDefinedVarWithType(name, variable.Value, variable.Sql, variable.Type); err != nil {
			return err
		}
		interpreter.procedure.supersedeOutput(name)
	}
	if len(staged.user) != 0 {
		interpreter.setAffectedRows(0)
	}
	return nil
}
