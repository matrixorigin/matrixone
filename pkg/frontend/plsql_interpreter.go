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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type SpStatus int

const (
	SpOk        SpStatus = 0
	SpNotOk     SpStatus = 1
	SpBranchHit SpStatus = 2
	SpLeaveLoop SpStatus = 3
	SpIterLoop  SpStatus = 4
)

type spResult struct {
	status SpStatus
	label  tree.Identifier
}

func (result spResult) isLoopControl() bool {
	return result.status == SpLeaveLoop || result.status == SpIterLoop
}

type Interpreter struct {
	ctx          context.Context
	ses          FeSession
	bh           BackgroundExec
	varScope     *[]map[string]interface{}
	varTypeScope *[]map[string]plan.Type
	fmtctx       *tree.FmtCtx
	result       []ExecResult
	argsAttr     map[string]tree.InOutArgType // used for IN, OUT, IN/OUT check
	argsMap      map[string]tree.Expr         // used for argument to parameter mapping
	argsType     map[string]plan.Type         // declared SQL type for every parameter
	outParamMap  map[string]interface{}       // used for storing and updating OUT type arg

	radixMagnitude      bool
	exactJSONDecimal    bool
	bodySQLMode         string
	lastAffectedRows    int64
	initialAffectedRows int64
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

func (interpreter *Interpreter) savedBodyContext() context.Context {
	ctx := function.WithPersistedRadixBinding(interpreter.ctx, !interpreter.radixMagnitude)
	return function.WithPersistedJSONDecimalBinding(ctx, !interpreter.exactJSONDecimal)
}

func (interpreter *Interpreter) evaluateStoredProcedureExpr(e tree.Expr, targetType *plan.Type) (interface{}, error) {
	// Bound ownership: keep only the base procedure-scoped context on the
	// interpreter. storedProcedureContext returns interpreter.ctx while the
	// variable-scope pointers are unchanged, so persisting a wrapped context
	// here would retain one more wrapper on every repeated SET in a loop;
	// the marker rides a temporary context handed to the evaluation alone
	// (the same statement-local shape EvalCond uses), and the compile
	// context is still restored by evaluateExprInContext's deferred
	// cleanup.
	interpreter.ctx = interpreter.storedProcedureContext()
	savedBodyCtx := interpreter.savedBodyContext()
	// Only the saved body owns this policy, not the initial CALL arguments.
	proc := interpreter.ses.GetTxnCompileCtx().GetProcess()
	return withProcedureExpressionSequenceState(interpreter.ses, proc, func() (interface{}, error) {
		return interpreter.evaluateExprInContext(savedBodyCtx, e, targetType)
	})
}

// withProcedureExpressionSequenceState keeps direct interpreter expressions on
// the same session snapshot as background SQL. Evaluation errors return without
// publication; the next evaluation refreshes from the owning session again.
func withProcedureExpressionSequenceState(ses FeSession, proc *process.Process, evaluate func() (interface{}, error)) (interface{}, error) {
	owner := upstreamUserSession(ses)
	if owner != nil && proc != nil {
		refreshCallerSequenceStateAfterCall(owner, proc)
	}
	value, err := evaluate()
	if err != nil {
		return value, err
	}
	publishSequenceStateToSession(owner, proc)
	return value, nil
}

func (interpreter *Interpreter) evaluateExprInContext(ctx context.Context, e tree.Expr, targetType *plan.Type) (interface{}, error) {
	txnCompileCtx := interpreter.ses.GetTxnCompileCtx()
	previousCtx := txnCompileCtx.GetContext()
	txnCompileCtx.SetContext(ctx)
	defer txnCompileCtx.SetContext(previousCtx)
	if targetType != nil {
		return GetSimpleExprValueWithType(ctx, e, interpreter.ses, *targetType)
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
	tree.WithPreserveIndexType().Apply(interpreter.fmtctx)
	input.Format(interpreter.fmtctx)
	return interpreter.fmtctx.String()
}

func prepareStringUsesStoredSQLMode(
	ctx context.Context,
	stmt *tree.PrepareString,
	lowerCase int64,
	storedSQLMode string,
	callerSQLMode string,
) bool {
	if stmt == nil {
		return false
	}
	return prepareSQLUsesStoredSQLMode(ctx, stmt.Sql, lowerCase, storedSQLMode, callerSQLMode)
}

func prepareSQLUsesStoredSQLMode(
	ctx context.Context,
	sql string,
	lowerCase int64,
	storedSQLMode string,
	callerSQLMode string,
) bool {
	parseSingleDo := func(mode string) (isDo bool, single bool, err error) {
		stmts, err := parsers.ParseWithSQLMode(ctx, dialect.MYSQL, sql, lowerCase, mode)
		if err != nil {
			return false, false, err
		}
		defer freeStatements(stmts)
		if len(stmts) != 1 {
			return false, false, nil
		}
		_, ok := stmts[0].(*tree.Do)
		return ok, true, nil
	}
	isDo, single, err := parseSingleDo(storedSQLMode)
	if err == nil && single {
		return isDo
	}
	// Stored-mode parsing either failed or did not yield a single statement:
	// if caller mode would parse the text as a single DO, keep it on the
	// stored-mode path so the owning routine's parse or single-statement check
	// rejects it instead of succeeding under caller rules. Ordinary non-DO
	// handles keep their established caller-mode path.
	if callerSQLMode != storedSQLMode {
		if callerDo, callerSingle, callerErr := parseSingleDo(callerSQLMode); callerErr == nil && callerSingle && callerDo {
			return true
		}
	}
	return false
}

func (interpreter *Interpreter) prepareSQLUsesStoredSQLMode(ctx context.Context, sql string) bool {
	lowerCase := int64(1)
	callerSQLMode := ""
	if interpreter.ses != nil {
		lowerCase = parserLowerCaseTableNames(interpreter.ses)
		callerSQLMode = sessionSQLModeForParser(interpreter.ses)
	}
	return prepareSQLUsesStoredSQLMode(ctx, sql, lowerCase, interpreter.bodySQLMode, callerSQLMode)
}

func formatProcedureStatementForSQLMode(stmt tree.Statement, sqlMode string) string {
	opts := []tree.FmtCtxOption{tree.WithQuoteString(true), tree.WithQuoteIdentifier()}
	if mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes) {
		opts = append(opts, tree.WithNoBackslashEscape())
	}
	return tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
}

func (interpreter *Interpreter) executeSQL(stmt tree.Statement) (spResult, error) {
	interpreter.bh.ClearExecResultSet()
	interpreter.ctx = interpreter.storedProcedureContext()
	// executeSQL compiles persisted procedure body text, not CALL-site arguments.
	savedBodyCtx := interpreter.savedBodyContext()
	var input = UserInput{sql: interpreter.GetStatementString(stmt), procedureStatement: true}
	switch st := stmt.(type) {
	case *tree.Do:
		input.stmt = st
		input.parserSQLMode = interpreter.bodySQLMode
		input.useParserSQLMode = true
	case *tree.PrepareStmt:
		if _, ok := st.Stmt.(*tree.Do); ok {
			input.sql = formatProcedureStatementForSQLMode(st, interpreter.bodySQLMode)
			input.stmt = st
			input.parserSQLMode = interpreter.bodySQLMode
			input.useParserSQLMode = true
		}
	case *tree.PrepareString:
		// Borrow the already-parsed PrepareString AST directly so outer
		// formatting never corrupts inner backslash/quote literals, and enable
		// stored-mode parsing only for procedure-prepared DO handles (including
		// DO strings rejected by the stored SQL mode). Non-DO procedure PREPARE
		// stays on the ordinary caller-mode path so established non-DO parsing
		// and migration semantics remain intact.
		input.stmt = st
		if interpreter.prepareSQLUsesStoredSQLMode(savedBodyCtx, st.Sql) {
			input.parserSQLMode = interpreter.bodySQLMode
			input.useParserSQLMode = true
		}
	case *tree.PrepareVar:
		// Resolve the runtime SQL text from the user variable and apply the
		// same DO-only stored-mode classification as PREPARE ... FROM '...'.
		input.stmt = st
		if interpreter.ses != nil {
			if prepareSQL, err := prepareSQLFromUserVar(interpreter.ses, st.Var); err == nil &&
				interpreter.prepareSQLUsesStoredSQLMode(savedBodyCtx, prepareSQL) {
				input.parserSQLMode = interpreter.bodySQLMode
				input.useParserSQLMode = true
			}
		}
	}
	var err error
	if back, ok := interpreter.bh.(*backExec); ok {
		err = back.exec(savedBodyCtx, &input)
	} else if input.stmt != nil {
		err = interpreter.bh.ExecStmt(savedBodyCtx, input.stmt)
	} else {
		err = interpreter.bh.Exec(savedBodyCtx, input.sql)
	}
	if err != nil {
		return spResult{status: SpNotOk}, err
	}
	interpreter.recordAffectedRows()
	erArray, err := getResultSet(savedBodyCtx, interpreter.bh)
	if err != nil {
		return spResult{status: SpNotOk}, err
	}
	if execResultArrayHasData(erArray) {
		interpreter.result = append(interpreter.result, erArray...)
	}
	return spResult{}, nil
}

func (interpreter *Interpreter) GetSpVar(varName string) (interface{}, error) {
	interpreter.ensureVariableScopes()
	varName = strings.ToLower(varName)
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
	varName = strings.ToLower(varName)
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
	name = strings.ToLower(name)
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

func (interpreter *Interpreter) FlushParam() error {
	for k, v := range (*interpreter.varScope)[0] {
		if _, ok := interpreter.argsMap[k]; ok && (interpreter.argsAttr[k] == tree.TYPE_INOUT || interpreter.argsAttr[k] == tree.TYPE_OUT) {
			// save INOUT at session
			interpreter.bh.ClearExecResultSet()
			// system setvar execution
			err := interpreter.ses.SetUserDefinedVar(interpreter.argsMap[k].(*tree.VarExpr).Name, v, "")
			if err != nil {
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
	savedAffectedRows := interpreter.lastAffectedRows
	defer interpreter.setAffectedRows(savedAffectedRows)

	interpreter.bh.ClearExecResultSet()
	interpreter.ctx = interpreter.storedProcedureContext()
	// Conditions bind under the saved body's own authoring policy.
	savedBodyCtx := interpreter.savedBodyContext()
	err := interpreter.bh.Exec(savedBodyCtx, "select "+cond)
	if err != nil {
		return 0, err
	}
	erArray, err := getResultSet(savedBodyCtx, interpreter.bh)
	if err != nil {
		return 0, err
	}

	if execResultArrayHasData(erArray) {
		isNull, err := erArray[0].ColumnIsNull(interpreter.ctx, 0, 0)
		if err != nil {
			return 0, err
		}
		if isNull {
			// SQL NULL is not true for procedure loop and branch conditions.
			return 0, nil
		}
		if mrs, ok := erArray[0].(*MysqlResultSet); ok {
			column, err := mrs.GetColumn(interpreter.ctx, 0)
			if err != nil {
				return 0, err
			}
			switch column.ColumnType() {
			case defines.MYSQL_TYPE_FLOAT, defines.MYSQL_TYPE_DOUBLE,
				defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
				cond, err := mrs.GetFloat64(interpreter.ctx, 0, 0)
				if err != nil {
					return 0, err
				}
				if cond != 0 {
					return 1, nil
				}
				return 0, nil
			}
		}
		cond, err := erArray[0].GetInt64(interpreter.ctx, 0, 0)
		if err != nil {
			return 0, err
		}
		return int(cond), nil
	}
	return 0, nil
}

// EvalCaseWhenCond evaluates a simple-CASE WHEN equality condition the same
// way EvalCond does, and additionally reports whether the result is SQL NULL.
// SQL NULL is a valid result of the generated equality expression (for
// example CASE 1 WHEN NULL); the simple CASE statement keeps its original
// NULL disposition of matching no branch while raising no error.
func (interpreter *Interpreter) EvalCaseWhenCond(cond string) (int, bool, error) {
	savedAffectedRows := interpreter.lastAffectedRows
	defer interpreter.setAffectedRows(savedAffectedRows)

	interpreter.bh.ClearExecResultSet()
	interpreter.ctx = interpreter.storedProcedureContext()
	savedBodyCtx := interpreter.savedBodyContext()
	if err := interpreter.bh.Exec(savedBodyCtx, "select "+cond); err != nil {
		return 0, false, err
	}
	erArray, err := getResultSet(savedBodyCtx, interpreter.bh)
	if err != nil {
		return 0, false, err
	}

	if execResultArrayHasData(erArray) {
		// Decide SQL NULL from the typed result state before the numeric
		// conversion, so a NULL comparison value is not mistaken for an
		// evaluation error.
		if isNull, nullErr := erArray[0].ColumnIsNull(interpreter.ctx, 0, 0); nullErr == nil && isNull {
			return 0, true, nil
		}
		condVal, err := erArray[0].GetInt64(interpreter.ctx, 0, 0)
		if err != nil {
			return 0, false, err
		}
		return int(condVal), false, nil
	}
	return 0, false, nil
}

// sqlProcedureTxnKey marks the body of a SQL procedure that owns its background transaction.
type sqlProcedureTxnKey struct{}

func keepProcedureWritesOnCaseMiss(ctx context.Context, caller *Session, err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrSPCaseNotFound) && ctx.Err() == nil &&
		caller != nil && caller.getRoutine() != nil &&
		!caller.GetTxnHandler().InMultiStmtTransactionMode() && !sessionRollsBackTxnOnError(caller, err)
}

func keepNestedProcedureWritesOnCaseMiss(ses FeSession, execCtx *ExecCtx, err error) bool {
	if !moerr.IsMoErrCode(err, moerr.ErrSPCaseNotFound) {
		return false
	}
	if _, ok := ses.(*backSession); !ok {
		return false
	}
	if _, ok := execCtx.stmt.(*tree.CallStmt); !ok {
		return false
	}
	return execCtx.reqCtx.Value(sqlProcedureTxnKey{}) == true &&
		ses.GetTxnHandler().InMultiStmtTransactionMode() &&
		keepProcedureWritesOnCaseMiss(execCtx.reqCtx, upstreamUserSession(ses), err)
}

func (interpreter *Interpreter) ExecuteSp(stmt tree.Statement, dbName string, bg bool) (err error) {
	curScope := make(map[string]interface{})
	curTypeScope := make(map[string]plan.Type)
	interpreter.ensureVariableScopes()
	argumentCtx := interpreter.ctx
	interpreter.bh.ClearExecResultSet()

	// use current database as default
	err = interpreter.bh.Exec(interpreter.ctx, "use "+dbName)
	if err != nil {
		return err
	}

	// A top-level procedure owns its transaction. A nested CALL already runs
	// through a shared-transaction background executor and must reuse it.
	if !bg {
		err = interpreter.bh.Exec(interpreter.ctx, "begin;")
		defer func() {
			// A CASE miss stops the routine but keeps completed writes for a
			// standalone, autocommitting client CALL.
			caller, _ := interpreter.ses.(*Session)
			if keepProcedureWritesOnCaseMiss(interpreter.ctx, caller, err) {
				if commitErr := finishTxn(interpreter.ctx, interpreter.bh, nil); commitErr != nil {
					err = commitErr
				}
				return
			}
			err = finishTxn(interpreter.ctx, interpreter.bh, err)
		}()
		if err != nil {
			return err
		}
		interpreter.ctx = context.WithValue(interpreter.ctx, sqlProcedureTxnKey{}, true)
	}

	// save parameters as local variables
	*interpreter.varScope = append(*interpreter.varScope, curScope)
	*interpreter.varTypeScope = append(*interpreter.varTypeScope, curTypeScope)
	interpreter.ctx = interpreter.storedProcedureContext()
	for k, v := range interpreter.argsMap {
		name := strings.ToLower(k)
		argType, hasArgType := interpreter.argsType[name]
		if hasArgType {
			curTypeScope[name] = argType
		}
		var value interface{}
		if varParam, ok := v.(*tree.VarExpr); ok {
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
	result, err := interpreter.interpret(stmt)
	if err != nil {
		return err
	}
	if result.isLoopControl() {
		command := "LEAVE"
		if result.status == SpIterLoop {
			command = "ITERATE"
		}
		return moerr.NewSyntaxErrorf(interpreter.ctx, "%s with no matching label: %s", command, result.label)
	}

	err = interpreter.FlushParam()
	if err != nil {
		return err
	}

	// err = interpreter.bh.Exec(interpreter.ctx, "commit;")
	// if err != nil {
	// 	return err
	// }

	return nil
}

// interpretStatements stops the current statement list on a loop transfer.
func (interpreter *Interpreter) interpretStatements(stmts []tree.Statement) (spResult, error) {
	for _, stmt := range stmts {
		result, err := interpreter.interpret(stmt)
		if err != nil || result.isLoopControl() {
			return result, err
		}
	}
	return spResult{}, nil
}

func (interpreter *Interpreter) interpret(stmt tree.Statement) (spResult, error) {
	if stmt == nil {
		return spResult{}, nil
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
		return interpreter.interpretStatements(st.Stmts)
	case *tree.RepeatStmt:
		for {
			if err := interpreter.ctx.Err(); err != nil {
				return spResult{}, err
			}
			result, err := interpreter.interpretStatements(st.Body)
			if err != nil {
				return result, err
			}
			if result.isLoopControl() {
				if result.label != st.Name {
					return result, nil
				}
				if result.status == SpLeaveLoop {
					return spResult{}, nil
				}
				// ITERATE restarts the body, bypassing the UNTIL condition.
				continue
			}
			condStr := interpreter.GetExprString(st.Cond)
			condVal, err := interpreter.EvalCond(condStr)
			if err != nil {
				return spResult{status: SpNotOk}, err
			}
			if condVal != 0 {
				return spResult{}, nil
			}
		}
	case *tree.WhileStmt:
		for {
			if err := interpreter.ctx.Err(); err != nil {
				return spResult{}, err
			}
			condStr := interpreter.GetExprString(st.Cond)
			condVal, err := interpreter.EvalCond(condStr)
			if err != nil {
				return spResult{status: SpNotOk}, err
			}
			if condVal == 0 {
				return spResult{}, nil
			}
			result, err := interpreter.interpretStatements(st.Body)
			if err != nil {
				return result, err
			}
			if result.isLoopControl() {
				if result.label != st.Name {
					return result, nil
				}
				if result.status == SpLeaveLoop {
					return spResult{}, nil
				}
			}
		}
	case *tree.LoopStmt:
		for {
			if err := interpreter.ctx.Err(); err != nil {
				return spResult{}, err
			}
			result, err := interpreter.interpretStatements(st.Body)
			if err != nil {
				return result, err
			}
			if result.isLoopControl() {
				if result.label != st.Name {
					return result, nil
				}
				if result.status == SpLeaveLoop {
					return spResult{}, nil
				}
			}
		}
	case *tree.IterateStmt:
		return spResult{status: SpIterLoop, label: st.Name}, nil
	case *tree.LeaveStmt:
		return spResult{status: SpLeaveLoop, label: st.Name}, nil
	case *tree.ElseIfStmt:
		condStr := interpreter.GetExprString(st.Cond)
		condVal, err := interpreter.EvalCond(condStr)
		if err != nil {
			return spResult{status: SpNotOk}, err
		}
		if condVal == 0 {
			return spResult{}, nil
		}
		result, err := interpreter.interpretStatements(st.Body)
		if err != nil || result.isLoopControl() {
			return result, err
		}
		return spResult{status: SpBranchHit}, nil
	case *tree.IfStmt:
		condStr := interpreter.GetExprString(st.Cond)
		condVal, err := interpreter.EvalCond(condStr)
		if err != nil {
			return spResult{status: SpNotOk}, err
		}
		if condVal != 0 {
			return interpreter.interpretStatements(st.Body)
		}
		for _, elifStmt := range st.Elifs {
			result, err := interpreter.interpret(elifStmt)
			if err != nil || result.isLoopControl() {
				return result, err
			}
			if result.status == SpBranchHit {
				return spResult{}, nil
			}
		}
		return interpreter.interpretStatements(st.Else)
	case *tree.WhenStmt:
		// CASE evaluates the condition before dispatching to this branch.
		return interpreter.interpretStatements(st.Body)
	case *tree.CaseStmt:
		// match case expression with all of its whens
		for _, whenStmt := range st.Whens {
			// build equality checker
			equalityExpr := &tree.ComparisonExpr{
				Op:    tree.EQUAL,
				Left:  st.Expr,
				Right: whenStmt.Cond,
			}
			condVal, isNull, err := interpreter.EvalCaseWhenCond(interpreter.GetExprString(equalityExpr))
			if err != nil {
				return spResult{status: SpNotOk}, err
			}
			if isNull {
				// SQL NULL equality (e.g. CASE 1 WHEN NULL) is not an
				// evaluation error and never matches under the documented
				// CASE contract: keep checking the remaining WHEN clauses
				// in order, so a later matching WHEN, the ELSE clause, and
				// any later WHEN evaluation error are all reached.
				continue
			}
			if condVal == 1 {
				return interpreter.interpret(whenStmt)
			}
		}

		if st.Else == nil {
			return spResult{status: SpNotOk}, moerr.NewSPCaseNotFound(interpreter.ctx)
		}
		return interpreter.interpretStatements(st.Else)
	case *tree.Declare:
		interpreter.ensureVariableScopes()
		declaredType, err := plan2.GetTypeFromAst(interpreter.ctx, st.ColumnType)
		if err != nil {
			return spResult{status: SpNotOk}, err
		}
		var value interface{}
		// store variables into current scope
		if st.DefaultVal != nil {
			value, err = interpreter.evaluateStoredProcedureExpr(st.DefaultVal, &declaredType)
			if err != nil {
				return spResult{status: SpNotOk}, err
			}
		}
		for _, v := range st.Variables {
			name := strings.ToLower(v)
			(*interpreter.varScope)[len(*interpreter.varScope)-1][name] = value
			(*interpreter.varTypeScope)[len(*interpreter.varTypeScope)-1][name] = declaredType
		}
		return spResult{}, nil
	case *tree.SetVar:
		for _, assign := range st.Assignments {
			name := assign.Name

			if !assign.System {
				value, err := interpreter.GetSimpleExprValueWithSpVar(assign.Value)
				if err != nil {
					return spResult{status: SpNotOk}, err
				}
				setSQL := "set @" + name + " = " + interpreter.GetExprString(assign.Value)
				if err = interpreter.ses.SetUserDefinedVar(name, value, setSQL); err != nil {
					return spResult{status: SpNotOk}, err
				}
				interpreter.setAffectedRows(0)
			} else {
				// custom defined variable
				declaredType, ok := interpreter.GetSpVarType(name)
				if !ok {
					return spResult{status: SpNotOk}, moerr.NewNotSupported(interpreter.ctx, fmt.Sprintf("variable %s has to be declared using DECLARE.", name))
				}
				// get updated value
				value, err := interpreter.evaluateStoredProcedureExpr(assign.Value, &declaredType)
				if err != nil {
					return spResult{status: SpNotOk}, err
				}

				// update local value
				err = interpreter.SetSpVar(name, value)
				if err != nil {
					return spResult{status: SpNotOk}, err
				}
			}
		}
	default: // normal sql. Since we don't support SELECT INTO for now, we don't have to worry about updating variables
		return interpreter.executeSQL(st)
	}
	return spResult{}, nil
}
