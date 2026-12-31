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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/objectkey"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	mo_config "github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/debug/goroutine"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type CloseFlag struct {
	//closed flag
	closed uint32
}

// 1 for closed
// 0 for others
func (cf *CloseFlag) setClosed(value uint32) {
	atomic.StoreUint32(&cf.closed, value)
}

func (cf *CloseFlag) Open() {
	cf.setClosed(0)
}

func (cf *CloseFlag) Close() {
	cf.setClosed(1)
}

func (cf *CloseFlag) IsClosed() bool {
	return atomic.LoadUint32(&cf.closed) != 0
}

func (cf *CloseFlag) IsOpened() bool {
	return atomic.LoadUint32(&cf.closed) == 0
}

func Max(a int, b int) int {
	if a < b {
		return b
	} else {
		return a
	}
}

// GetRoutineId gets the routine id
func GetRoutineId() uint64 {
	return goroutine.GetRoutineId()
}

/*
path exists in the system
return:
true/false - exists or not.
true/false - file or directory
error
*/
var PathExists = func(path string) (bool, bool, error) {
	fi, err := os.Stat(path)
	if err == nil {
		return true, !fi.IsDir(), nil
	}
	if os.IsNotExist(err) {
		return false, false, err
	}

	return false, false, err
}

func getSystemVariables(configFile string) (*mo_config.FrontendParameters, error) {
	sv := &mo_config.FrontendParameters{
		MongoDB:   *mo_config.NewMongoDBParameters(),
		ArrowLoad: *mo_config.NewArrowLoadParameters(),
	}
	var err error
	_, err = toml.DecodeFile(configFile, sv)
	if err != nil {
		return nil, err
	}
	return sv, err
}

func getParameterUnit(configFile string, eng engine.Engine, txnClient TxnClient) (*mo_config.ParameterUnit, error) {
	sv, err := getSystemVariables(configFile)
	if err != nil {
		return nil, err
	}
	sv.SetDefaultValues()
	pu := mo_config.NewParameterUnit(sv, eng, txnClient, engine.Nodes{})

	return pu, nil
}

// WildcardMatch matches an ASCII LIKE pattern with the default backslash escape.
func WildcardMatch(pattern, target string) bool {
	return wildcardMatch(pattern, target, true)
}

func wildcardMatch(pattern, target string, escapeEnabled bool) bool {
	var p = 0
	var t = 0
	var positionOfPercentPlusOne int = -1
	var positionOfTargetEncounterPercent int = -1
	plen := len(pattern)
	tlen := len(target)
	for t < tlen {
		// A trailing backslash is literal. On a mismatch, retry from the
		// last unescaped percent, including any escape that follows it.
		escaped := escapeEnabled && p+1 < plen && pattern[p] == '\\'
		if escaped {
			p++
		}
		//%
		if p < plen && !escaped && pattern[p] == '%' {
			p++
			positionOfPercentPlusOne = p
			if p >= plen {
				//pattern end with %
				return true
			}
			//means % matches empty
			positionOfTargetEncounterPercent = t
		} else if p < plen && (pattern[p] == target[t] || (!escaped && pattern[p] == '_')) {
			p++
			t++
		} else {
			if positionOfPercentPlusOne == -1 {
				//have not matched a %
				return false
			}
			if positionOfTargetEncounterPercent == -1 {
				return false
			}
			//backtrace to last % position + 1
			p = positionOfPercentPlusOne
			//means % matches multiple characters
			positionOfTargetEncounterPercent++
			t = positionOfTargetEncounterPercent
		}
	}
	//skip %
	for p < plen && pattern[p] == '%' {
		p++
	}
	return p >= plen
}

// getExprValue executes the expression and returns the value.
func getExprValue(e tree.Expr, ses *Session, execCtx *ExecCtx, isBin ...*bool) (interface{}, error) {
	if len(isBin) > 0 {
		*isBin[0] = false
	}
	value, _, err := getExprValueWithPrepareMeta(e, ses, execCtx, false, nil, nil)
	return value, err
}

// Capture the binary-literal flag from the SELECT generation that produced the
// value. The result batches do not carry it, and the PREPARE binding may be stale.
type setReplayResponder struct {
	scalarExpressionResponder
	isBin *bool
}

func (r *setReplayResponder) RespPreMeta(execCtx *ExecCtx, _ any) error {
	isBin, err := selectIntoResultIsBin(execCtx.proc, execCtx.cw.Plan())
	if err == nil && len(isBin) == 1 {
		*r.isBin = isBin[0]
	}
	return err
}

func getExprValueWithPrepareMeta(
	e tree.Expr,
	ses *Session,
	execCtx *ExecCtx,
	preparedExpression bool,
	runtimeDomain *types.RuntimeStringDomain,
	leafIsBin *bool,
) (interface{}, plan.Type, error) {
	/*
		CORNER CASE:
			SET character_set_results = utf8; // e = tree.UnresolvedName{'utf8'}.

			tree.UnresolvedName{'utf8'} can not be resolved as the column of some table.
	*/
	switch v := e.(type) {
	case *tree.UnresolvedName:
		// set @a = on, type of a is bool.
		return v.ColName(), plan.Type{Id: int32(types.T_text)}, nil
	}

	return evalScalarExpression(e, ses, execCtx, preparedExpression, false, runtimeDomain, leafIsBin)
}

// DO uses SELECT semantics, without SET's special treatment of bare names.
func evalScalarExpression(
	e tree.Expr,
	ses *Session,
	execCtx *ExecCtx,
	preparedExpression, discard bool,
	runtimeDomain *types.RuntimeStringDomain,
	leafIsBin *bool,
) (interface{}, plan.Type, error) {
	var err error

	table := &tree.TableName{}
	table.ObjectName = "dual"

	//1.composite the 'select (expr) from dual'
	compositedSelect := &tree.Select{
		Select: &tree.SelectClause{
			Exprs: tree.SelectExprs{
				tree.SelectExpr{
					Expr: e,
				},
			},
			From: &tree.From{
				Tables: tree.TableExprs{
					&tree.JoinTableExpr{
						JoinType: tree.JOIN_TYPE_CROSS,
						Left: &tree.AliasedTableExpr{
							Expr: table,
						},
					},
				},
			},
		},
	}

	//2.run the select

	// CALL owns the transaction and process. Session variables and connection
	// properties come from the upstream client.
	var execution FeSession = ses
	state, proc := &ses.feSessionImpl, ses.proc
	if back, ok := execCtx.ses.(*backSession); ok {
		execution, state, proc = back, &back.feSessionImpl, execCtx.proc
	}
	output := discardExpressionResult
	if !discard {
		state.ClearResultBatches()
		defer state.ClearResultBatches()
		output = batchFetcher
	}
	compiler := execution.GetTxnCompileCtx()
	previousDB, previousCW := compiler.GetDatabase(), compiler.tcw
	database, remap := previousDB, execCtx.remapDb
	if preparedExpression {
		if cw, ok := execCtx.cw.(*TxnComputationWrapper); ok && cw.preparedStmt != nil {
			database, remap = cw.preparedStmt.defaultDatabase, cw.preparedStmt.remapDb
		}
	}
	// Bind both planning and DATABASE() for the lifetime of this expression,
	// including the type rebind below. Never change the client's selected DB.
	previousProcDB := proc.Base.SessionInfo.Database
	// The derived SELECT disables the session limit. A following statement
	// in the same COM_QUERY reuses this process without rebuilding SessionInfo.
	previousSelectLimit := proc.Base.SessionInfo.ApplySQLSelectLimit
	tempExecCtx := ExecCtx{
		reqCtx: execCtx.reqCtx, ses: execution, proc: proc, remapDb: remap,
		stagedUserVariables: execCtx.stagedUserVariables,
	}
	defer func() {
		compiler.SetDatabase(previousDB)
		compiler.SetExecCtx(execCtx)
		compiler.tcw = previousCW
		proc.Base.SessionInfo.Database = previousProcDB
		proc.Base.SessionInfo.ApplySQLSelectLimit = previousSelectLimit
		tempExecCtx.Close()
	}()
	compiler.SetDatabase(database)
	proc.Base.SessionInfo.Database = database
	input := &UserInput{
		stmt:                       compositedSelect,
		isInternalInput:            true,
		sameStatementAuthorization: true,
		isSetExpression:            true,
		isPreparedExpression:       preparedExpression,
		remapDb:                    remap,
	}
	if preparedExpression && execCtx.cw != nil {
		input.preparedParamVals = execCtx.cw.ParamVals()
		input.preparedBinaryExecute = execCtx.input != nil && execCtx.input.isBinaryProtExecute
	}
	live := ses.GetResponser()
	if live == nil {
		live = &NullResp{}
	}
	var resper Responser = &scalarExpressionResponder{live: live, database: database}
	if leafIsBin != nil {
		resper = &setReplayResponder{scalarExpressionResponder: scalarExpressionResponder{live: live, database: database}, isBin: leafIsBin}
	}
	err = executeStmtInSameSession(state, &tempExecCtx, input, resper, output)
	if err != nil || discard {
		return nil, plan.Type{}, err
	}

	batches := state.GetResultBatches()
	if len(batches) == 0 {
		return nil, plan.Type{}, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s does not generate a value", e.String())
	}

	if batches[0].VectorCount() > 1 {
		return nil, plan.Type{}, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s generates multi columns value", e.String())
	}

	//evaluate the count of rows, the count of columns
	count := 0
	var resultVec *vector.Vector
	for _, b := range batches {
		if b.RowCount() == 0 {
			continue
		}
		count += b.RowCount()
		if count > 1 {
			return nil, plan.Type{}, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s generates multi rows value", e.String())
		}
		if resultVec == nil && b.GetVector(0).Length() != 0 {
			resultVec = b.GetVector(0)
		}
	}

	if resultVec == nil {
		return nil, plan.Type{}, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s does not generate a value", e.String())
	}

	// Decimal coefficients and NULL transports can lose the logical source
	// type. Recover it with the assignment binder, preserving typed NULLs.
	var planExpr *plan.Expr
	oid := resultVec.GetType().Oid
	if oid == types.T_decimal64 || oid == types.T_decimal128 || oid == types.T_decimal256 || resultVec.IsNull(0) {
		planExpr, err = plan2.BindSetVariableResultType(
			e, compiler, preparedExpression)
		if err != nil {
			return nil, plan.Type{}, err
		}
	}

	if runtimeDomain != nil {
		*runtimeDomain = types.RuntimeStringInherit
	}
	resultType := plan2.MakePlan2Type(resultVec.GetType())
	if planExpr != nil &&
		(oid == types.T_decimal64 || oid == types.T_decimal128 || oid == types.T_decimal256) {
		// EXECUTE can specialize the result scale after the assignment binder
		// captures the template type. Keep the synthetic SELECT's runtime scale
		// for both formatting and typed NULL assignment.
		planExpr.Typ.Scale = int32(resultVec.GetType().Scale)
	}
	if resultVec.IsNull(0) {
		if leafIsBin != nil {
			*leafIsBin = false
		}
		resultType = planExpr.Typ
		runtimeType := resultVec.GetType()
		if preparedExpression && runtimeType.Oid != types.T_any &&
			(runtimeType.Oid != types.T_text || planExpr.Typ.Id == int32(types.T_text)) {
			resultType = plan2.MakePlan2Type(runtimeType)
		}
		// A user-variable NULL is displayed as TEXT by the projection binder,
		// but SET @dst = @src must copy its logical source domain. In
		// particular, an untyped NULL must remain ANY for the next consumer.
		if source, ok := e.(*tree.VarExpr); ok && !source.System {
			variable, getErr := compiler.lookupUserDefinedVar(source.Name)
			if getErr == nil && variable != nil {
				resultType = variable.Type
			}
		}
	}
	value, err := getValueFromVector(execCtx.reqCtx, resultVec, ses, planExpr)
	return value, resultType, err
}

// systemVariableNumericCopy gives a user variable assigned directly from a
// system variable (SET @v = @@x, parentheses allowed) the variable's numeric
// value and type. A Boolean or DOUBLE system variable is projected as TEXT
// (see systemVariableDeclaredType), but its value is numeric, and in MySQL the
// copy is too: SET @lim = @@autocommit makes @lim the integer 1, which a
// prepared LIMIT accepts. Every other assignment is returned unchanged.
func systemVariableNumericCopy(
	ses FeSession, e tree.Expr, value any, valueType plan.Type,
) (any, plan.Type, error) {
	for {
		paren, ok := e.(*tree.ParenExpr)
		if !ok {
			break
		}
		e = paren.Expr
	}
	source, ok := e.(*tree.VarExpr)
	if !ok || !source.System || value == nil || !types.T(valueType.Id).IsMySQLString() {
		return value, valueType, nil
	}
	native, err := ses.GetTxnCompileCtx().ResolveVariable(source.Name, true, source.Global)
	if err != nil {
		return nil, plan.Type{}, err
	}
	switch v := native.(type) {
	case int:
		native = int64(v)
	case int8:
		native = int64(v)
	case int16:
		native = int64(v)
	case int32:
		native = int64(v)
	case int64:
	case uint:
		native = uint64(v)
	case uint8:
		native = uint64(v)
	case uint16:
		native = uint64(v)
	case uint32:
		native = uint64(v)
	case uint64:
	case float32:
		native = float64(v)
	case float64:
	case bool:
		// A Boolean system variable is TINYINT(1) in MySQL.
		native = int64(0)
		if v {
			native = int64(1)
		}
	default:
		return value, valueType, nil
	}
	return native, inferUserDefinedVarType(native), nil
}

func getPreparedPlanExprValueWithMeta(
	expr *plan.Expr,
	ses *Session,
	execCtx *ExecCtx,
	runtimeDomain *types.RuntimeStringDomain,
	isBin *bool,
) (interface{}, plan.Type, error) {
	restore := bindFrontendExpressionContext(execCtx.proc, execCtx.reqCtx)
	defer restore()
	executor, err := colexec.NewExpressionExecutor(execCtx.proc, expr)
	if err != nil {
		return nil, plan.Type{}, err
	}
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(1)
	defer input.Clean(execCtx.proc.Mp())
	result, err := executor.Eval(execCtx.proc, []*batch.Batch{input}, nil)
	if err != nil {
		return nil, plan.Type{}, err
	}
	if isBin != nil {
		if *isBin, err = colexec.ExprIsBinLiteral(execCtx.proc, expr); err != nil {
			return nil, plan.Type{}, err
		}
	}
	if runtimeDomain != nil {
		*runtimeDomain = types.RuntimeStringInherit
	}
	value, err := getValueFromVector(execCtx.reqCtx, result, ses, expr)
	return value, plan2.MakePlan2Type(result.GetType()), err
}

// bindFrontendExpressionContext borrows only the pipeline context field for
// synchronous frontend evaluation. The caller must restore it after consuming
// and freeing the result; query cancellation and compiler state stay untouched.
func bindFrontendExpressionContext(proc *process.Process, ctx context.Context) func() {
	previous := proc.Ctx
	proc.Ctx = ctx
	return func() { proc.Ctx = previous }
}

// GetSimpleExprValue supports single values and unary minus.
func GetSimpleExprValue(ctx context.Context, e tree.Expr, feSes FeSession) (interface{}, error) {
	return getSimpleExprValue(ctx, e, feSes, nil)
}

// GetSimpleExprValueWithType evaluates an expression after coercing it to the
// supplied assignment target. This preserves declared stored-procedure types
// even when their runtime representation is a Go string (for example DECIMAL).
func GetSimpleExprValueWithType(ctx context.Context, e tree.Expr, feSes FeSession, targetType plan.Type) (interface{}, error) {
	return getSimpleExprValue(ctx, e, feSes, &targetType)
}

func getSimpleExprValue(ctx context.Context, e tree.Expr, feSes FeSession, targetType *plan.Type) (interface{}, error) {
	var planExpr *plan.Expr
	if v, ok := e.(*tree.UnresolvedName); ok && !storedProcedureVariableExists(ctx, v.ColName()) {
		// Preserve SET @a = on behavior. A stored-procedure variable with the
		// same syntax is instead bound through its declared type below.
		if targetType == nil {
			return v.ColName(), nil
		}
		planExpr = plan2.MakePlan2StringConstExprWithType(v.ColName())
	} else {
		builder := plan2.NewQueryBuilder(plan.Query_SELECT, feSes.GetTxnCompileCtx(), false, false)
		bindContext := plan2.NewBindContext(builder, nil)
		binder := plan2.NewSetVarBinder(builder, bindContext)
		var err error
		planExpr, err = binder.BindExpr(e, 0, false)
		if err != nil {
			return nil, err
		}
	}

	if targetType != nil {
		var err error
		planExpr, err = plan2.MakePlan2AssignmentCastExpr(ctx, planExpr, *targetType)
		if err != nil {
			return nil, err
		}
	}

	proc := feSes.GetTxnCompileCtx().GetProcess()
	// Runtime expressions need the current request, including its values and
	// cancellation, without resetting compiler-owned query state.
	evalCtx := attachValue(ctx, defines.EngineKey{}, feSes.GetTxnHandler().GetStorage())
	restore := bindFrontendExpressionContext(proc, evalCtx)
	defer restore()
	vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, planExpr)
	if err != nil {
		return nil, err
	}

	defer free()
	value, err := getValueFromVector(ctx, vec, feSes, planExpr)
	return value, err
}

func storedProcedureVariableExists(ctx context.Context, name string) bool {
	inSp, _ := ctx.Value(defines.InSp{}).(bool)
	if !inSp {
		return false
	}
	scopes, ok := ctx.Value(defines.VarScopeKey{}).(*[]map[string]interface{})
	if !ok || scopes == nil {
		return false
	}
	name = strings.ToLower(name)
	for i := len(*scopes) - 1; i >= 0; i-- {
		if _, ok := (*scopes)[i][name]; ok {
			return true
		}
	}
	return false
}

func getValueFromVector(ctx context.Context, vec *vector.Vector, feSes FeSession, expr *plan2.Expr) (interface{}, error) {
	if vec.IsConstNull() || vec.GetNulls().Contains(0) {
		return nil, nil
	}
	if vec.GetType().Oid.IsRune() {
		return string(types.AppendRawRuneUTF8(nil, vec.GetRawBytesAt(0))), nil
	}
	switch vec.GetType().Oid {
	case types.T_bool:
		return vector.MustFixedColNoTypeCheck[bool](vec)[0], nil
	case types.T_bit:
		return vector.MustFixedColNoTypeCheck[uint64](vec)[0], nil
	case types.T_int8:
		return vector.MustFixedColNoTypeCheck[int8](vec)[0], nil
	case types.T_int16:
		return vector.MustFixedColNoTypeCheck[int16](vec)[0], nil
	case types.T_int32:
		return vector.MustFixedColNoTypeCheck[int32](vec)[0], nil
	case types.T_int64:
		return vector.MustFixedColNoTypeCheck[int64](vec)[0], nil
	case types.T_uint8:
		return vector.MustFixedColNoTypeCheck[uint8](vec)[0], nil
	case types.T_uint16:
		return vector.MustFixedColNoTypeCheck[uint16](vec)[0], nil
	case types.T_uint32:
		return vector.MustFixedColNoTypeCheck[uint32](vec)[0], nil
	case types.T_uint64:
		return vector.MustFixedColNoTypeCheck[uint64](vec)[0], nil
	case types.T_float32:
		return vector.MustFixedColNoTypeCheck[float32](vec)[0], nil
	case types.T_bf16:
		return vector.MustFixedColNoTypeCheck[types.BF16](vec)[0].ToFloat32(), nil
	case types.T_float16:
		return vector.MustFixedColNoTypeCheck[types.Float16](vec)[0].ToFloat32(), nil
	case types.T_float8:
		return vector.MustFixedColNoTypeCheck[types.Float8](vec)[0].ToFloat32(), nil
	case types.T_float4:
		return vector.MustFixedColNoTypeCheck[types.Float4](vec)[0].ToFloat32(), nil
	case types.T_float64:
		return vector.MustFixedColNoTypeCheck[float64](vec)[0], nil
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_text, types.T_blob, types.T_datalink:
		return vec.GetStringAt(0), nil
	case types.T_array_float32:
		return slices.Clone(vector.GetArrayAt[float32](vec, 0)), nil
	case types.T_array_float64:
		return slices.Clone(vector.GetArrayAt[float64](vec, 0)), nil
	case types.T_array_float8, types.T_array_float4:
		return types.BlockScaledValue{Oid: vec.GetType().Oid, Cell: bytes.Clone(vec.GetBytesAt(0))}, nil
	case types.T_array_bf16:
		return slices.Clone(vector.GetArrayAt[types.BF16](vec, 0)), nil
	case types.T_array_float16:
		return slices.Clone(vector.GetArrayAt[types.Float16](vec, 0)), nil
	case types.T_array_int8:
		return slices.Clone(vector.GetArrayAt[int8](vec, 0)), nil
	case types.T_array_uint8:
		return slices.Clone(vector.GetArrayAt[uint8](vec, 0)), nil
	case types.T_decimal64:
		val := vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, 0)
		return val.Format(expr.Typ.Scale), nil
	case types.T_decimal128:
		val := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, 0)
		return val.Format(expr.Typ.Scale), nil
	case types.T_decimal256:
		val := vector.GetFixedAtNoTypeCheck[types.Decimal256](vec, 0)
		return val.Format(expr.Typ.Scale), nil
	case types.T_json:
		val := vec.GetBytesAt(0)
		byteJson := types.DecodeJson(val)
		return byteJson.String(), nil
	case types.T_uuid:
		val := vector.MustFixedColNoTypeCheck[types.Uuid](vec)[0]
		return val.String(), nil
	case types.T_date:
		val := vector.MustFixedColNoTypeCheck[types.Date](vec)[0]
		return val.String(), nil
	case types.T_time:
		val := vector.MustFixedColNoTypeCheck[types.Time](vec)[0]
		return val.String2(vec.GetType().Scale), nil
	case types.T_datetime:
		val := vector.MustFixedColNoTypeCheck[types.Datetime](vec)[0]
		return val.String2(vec.GetType().Scale), nil
	case types.T_timestamp:
		val := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)[0]
		return val.String2(feSes.GetTimeZone(), vec.GetType().Scale), nil
	case types.T_year:
		val := vector.MustFixedColNoTypeCheck[types.MoYear](vec)[0]
		return val.String(), nil
	case types.T_enum:
		return vector.MustFixedColNoTypeCheck[types.Enum](vec)[0], nil
	default:
		return nil, moerr.NewInvalidArg(ctx, "variable type", vec.GetType().Oid.String())
	}
}

type statementStatus int

const (
	success statementStatus = iota
	fail
)

func (s statementStatus) String() string {
	switch s {
	case success:
		return "success"
	case fail:
		return "fail"
	}
	return "running"
}

// logStatementStatus prints the status of the statement into the log.
func logStatementStatus(
	ctx context.Context,
	ses FeSession,
	_ tree.Statement,
	status statementStatus,
	err error,
) {
	logStatementStringStatus(ctx, ses, "", status, err)
}

// logStatementStringStatus
// if stmtStr == "", get the query statement from FeSession or motrace.StatementInfo
// (which migrate from logStatementStatus).
// This op is aim to avoid string copy in 'status == success' case.
func logStatementStringStatus(
	ctx context.Context,
	ses FeSession,
	stmtStr string,
	status statementStatus,
	err error,
) {
	logStatementStringStatusWithLog(ctx, ses, stmtStr, status, err, true)
}

// logStatementStringStatusWithLog always performs statement accounting, even
// when a caller has suppressed a repetitive statement failure log.
func logStatementStringStatusWithLog(
	ctx context.Context,
	ses FeSession,
	stmtStr string,
	status statementStatus,
	err error,
	writeLog bool,
) {
	var getFormatedSqlStr = func() string {
		var str = stmtStr
		if len(stmtStr) == 0 {
			if stm := ses.GetStmtInfo(); stm == nil {
				str = ses.GetSqlOfStmt()
			} else {
				// case `execute __prepared_stmt_id__;`: this value holds the raw prepare statement and raw args.
				str = stm.CopyStatementInfo()
			}
		}
		str = commonutil.Abbreviate(str, int(getPu(ses.GetService()).SV.LengthOfQueryPrinted))
		return str
	}
	if status == success {
		if ses.LogDebug() {
			str := getFormatedSqlStr()
			ses.Debug(ctx, "query trace status", logutil.StatementField(str), logutil.StatusField(status.String()))
		}
		err = nil // make sure: it is nil for EndStatement
	} else if writeLog {
		str := getFormatedSqlStr()
		ses.Error(
			ctx,
			"query trace status",
			logutil.StatementField(str),
			logutil.StatusField(status.String()),
			logutil.ErrorField(err),
			logutil.TxnInfoField(ses.GetStaticTxnInfo()),
		)
	}
	if status == fail {
		if concrete, ok := ses.(*Session); ok && concrete.deferStatementCompletion(err) {
			return
		}
	}
	finishStatementAccounting(ctx, ses, err)
}

func finishStatementAccounting(ctx context.Context, ses FeSession, err error) {
	// A same-session derived statement without its own StatementInfo belongs to
	// the enclosing client statement. The outer request owns both its terminal
	// accounting and protocol counters.
	if ses.IsDerivedStmt() && ses.GetStmtInfo() == nil && resource.RootFromContext(ctx) != nil {
		return
	}
	if concrete, ok := ses.(*Session); ok {
		concrete.rotateResponseOutputWait(ctx)
	}
	var outBytes, outPacket int64
	switch resper := ses.GetResponser().(type) {
	case *MysqlResp:
		outBytes, outPacket = resper.mysqlRrWr.CalculateOutTrafficBytes(true)
	}
	// pls make sure: NO ONE use the ses.tStmt after EndStatement
	if !ses.IsBackgroundSession() {
		if stmt := ses.GetStmtInfo(); stmt != nil {
			stmt.EndStatement(ctx, err, ses.SendRows(), outBytes, outPacket)
		}
	}
	// need just below EndStatement
	ses.SetTStmt(nil)
}

func (ses *Session) beginResponseAccounting() {
	// Requests are serialized per session, so reset at the request boundary.
	// This prevents handshake and statement-less responses from leaking into the
	// next SQL statement's protocol counters.
	if resper, ok := ses.GetResponser().(*MysqlResp); ok {
		resper.mysqlRrWr.CalculateOutTrafficBytes(true)
	}
	ses.responseAccounting = true
	ses.pendingStatementFailed = false
	ses.pendingStatementError = nil
	ses.installResponseOutputWaitTracker(new(responseOutputWaitTracker))
}

type responseOutputWaitTrackerInstaller interface {
	setResponseOutputWaitTracker(*responseOutputWaitTracker)
}

func (ses *Session) installResponseOutputWaitTracker(tracker *responseOutputWaitTracker) {
	ses.responseOutputWait = tracker
	if resper, ok := ses.GetResponser().(*MysqlResp); ok {
		if installer, ok := resper.mysqlRrWr.(responseOutputWaitTrackerInstaller); ok {
			installer.setResponseOutputWaitTracker(tracker)
		}
	}
}

func (ses *Session) rotateResponseOutputWait(ctx context.Context) {
	tracker := ses.responseOutputWait
	var next *responseOutputWaitTracker
	if ses.responseAccounting {
		next = new(responseOutputWaitTracker)
	}
	ses.installResponseOutputWaitTracker(next)
	if tracker == nil {
		return
	}
	totalNS := tracker.totalNS.Load()
	operatorNS := tracker.operatorNS.Load()
	root := resource.RootFromContext(ctx)
	if totalNS < 0 || operatorNS < 0 || operatorNS > totalNS {
		if root != nil {
			root.AddLocal(resource.Delta{Quality: resource.QualityInvariantFailure})
		}
		return
	}
	// Immediate writes inside Output.Call are already classified by its
	// analyzer and subtracted from active time. Add only writes that happened
	// later (buffer flush, EOF/OK, or an error response) at the statement root.
	unclassifiedNS := totalNS - operatorNS
	if unclassifiedNS > 0 && root != nil {
		var usage resource.Usage
		usage.WaitNS[resource.WaitOutput] = uint64(unclassifiedNS)
		root.MergeExecution(resource.ExecutionSummary{Usage: usage})
	}
}

func (ses *Session) deferStatementCompletion(err error) bool {
	if !ses.responseAccounting {
		return false
	}
	ses.pendingStatementFailed = true
	if ses.pendingStatementError == nil {
		ses.pendingStatementError = err
	}
	return true
}

func (ses *Session) finishResponseAccounting(ctx context.Context, responseErr error, responseFailed bool) {
	if !ses.responseAccounting {
		return
	}
	ses.responseAccounting = false
	err := ses.pendingStatementError
	failed := ses.pendingStatementFailed
	ses.pendingStatementFailed = false
	ses.pendingStatementError = nil
	if err == nil && (failed || responseFailed) {
		err = responseErr
	}
	if err == nil && failed {
		err = moerr.NewInternalError(ctx, "statement failed")
	}
	// Always consume the request counters, including requests that did not
	// create a StatementInfo (PING, rewrite sidecars, and similar commands).
	finishStatementAccounting(ctx, ses, err)
}

func getLogger(sid string) *log.MOLogger {
	return moruntime.GetLogger(sid)
}

// appendSessionField append session id, transaction id and statement id to the fields
// history:
// #15877, discard ses.GetTxnInfo(), it need ses.Lock(). may cause deadlock: locked by itself.
// #16028, depend on ses.GetStmtProfile() itself do the log. get rid of StatementInfo.
func appendSessionField(fields []zap.Field, ses FeSession) []zap.Field {
	if ses != nil {
		fields = append(fields, logutil.SessionIdField(uuid.UUID(ses.GetUUID()).String()))
		p := ses.GetStmtProfile()
		if p.GetStmtId() != dumpUUID {
			fields = append(fields, logutil.StatementIdField(uuid.UUID(p.GetStmtId()).String()))
		}
		if txnId := p.GetTxnId(); txnId != dumpUUID {
			fields = append(fields, logutil.TxnIdField(hex.EncodeToString(txnId[:])))
		}
	}
	return fields
}

// isCmdFieldListSql checks the sql is the cmdFieldListSql or not.
func isCmdFieldListSql(sql string) bool {
	if len(sql) < cmdFieldListSqlLen {
		return false
	}
	prefix := sql[:cmdFieldListSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdFieldListSql) == 0
}

// makeCmdFieldListSql makes the internal CMD_FIELD_LIST sql
func makeCmdFieldListSql(query string) string {
	nullIdx := strings.IndexRune(query, rune(0))
	if nullIdx != -1 {
		query = query[:nullIdx]
	}
	return cmdFieldListSql + " " + query
}

// parseCmdFieldList parses the internal cmd field list
func parseCmdFieldList(ctx context.Context, sql string) (*InternalCmdFieldList, error) {
	if !isCmdFieldListSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the CMD_FIELD_LIST")
	}
	tableName := strings.TrimSpace(sql[len(cmdFieldListSql):])
	return &InternalCmdFieldList{tableName: tableName}, nil
}

// isCmdGetSnapshotTsSql checks the sql is the cmdGetSnapshotTsSql or not.
func isCmdGetSnapshotTsSql(sql string) bool {
	if len(sql) < cmdGetSnapshotTsSqlLen {
		return false
	}
	prefix := sql[:cmdGetSnapshotTsSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdGetSnapshotTsSql) == 0
}

// makeGetSnapshotTsSql makes the internal getsnapshotts sql
func makeGetSnapshotTsSql(snapshotName, accountName, publicationName string) string {
	return fmt.Sprintf("%s %s %s %s", cmdGetSnapshotTsSql, snapshotName, accountName, publicationName)
}

// parseCmdGetSnapshotTs parses the internal cmd getsnapshotts
// format: getsnapshotts <snapshotName> <accountName> <publicationName>
func parseCmdGetSnapshotTs(ctx context.Context, sql string) (*InternalCmdGetSnapshotTs, error) {
	if !isCmdGetSnapshotTsSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the GET_SNAPSHOT_TS command")
	}
	params := strings.TrimSpace(sql[cmdGetSnapshotTsSqlLen:])
	parts := strings.Fields(params)
	if len(parts) != 3 {
		return nil, moerr.NewInternalError(ctx, "invalid getsnapshotts command format, expected: getsnapshotts <snapshotName> <accountName> <publicationName>")
	}
	return &InternalCmdGetSnapshotTs{
		snapshotName:    parts[0],
		accountName:     parts[1],
		publicationName: parts[2],
	}, nil
}

// isCmdGetDatabasesSql checks the sql is the cmdGetDatabasesSql or not.
func isCmdGetDatabasesSql(sql string) bool {
	if len(sql) < cmdGetDatabasesSqlLen {
		return false
	}
	prefix := sql[:cmdGetDatabasesSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdGetDatabasesSql) == 0
}

// makeGetDatabasesSql makes the internal getdatabases sql
func makeGetDatabasesSql(snapshotName, accountName, publicationName, level, dbName, tableName string) string {
	return fmt.Sprintf("%s %s %s %s %s %s %s", cmdGetDatabasesSql, snapshotName, accountName, publicationName, level, dbName, tableName)
}

// parseCmdGetDatabases parses the internal cmd getdatabases
// format: getdatabases <snapshotName> <accountName> <publicationName> <level> <dbName> <tableName>
func parseCmdGetDatabases(ctx context.Context, sql string) (*InternalCmdGetDatabases, error) {
	if !isCmdGetDatabasesSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the GET_DATABASES command")
	}
	params := strings.TrimSpace(sql[cmdGetDatabasesSqlLen:])
	parts := strings.Fields(params)
	if len(parts) != 6 {
		return nil, moerr.NewInternalError(ctx, "invalid getdatabases command format, expected: getdatabases <snapshotName> <accountName> <publicationName> <level> <dbName> <tableName>")
	}
	return &InternalCmdGetDatabases{
		snapshotName:    parts[0],
		accountName:     parts[1],
		publicationName: parts[2],
		level:           parts[3],
		dbName:          parts[4],
		tableName:       parts[5],
	}, nil
}

// isCmdGetMoIndexesSql checks the sql is the cmdGetMoIndexesSql or not.
func isCmdGetMoIndexesSql(sql string) bool {
	if len(sql) < cmdGetMoIndexesSqlLen {
		return false
	}
	prefix := sql[:cmdGetMoIndexesSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdGetMoIndexesSql) == 0
}

// makeGetMoIndexesSql makes the internal getmoindexes sql
func makeGetMoIndexesSql(tableId uint64, subscriptionAccountName, publicationName, snapshotName string) string {
	return fmt.Sprintf("%s %d %s %s %s", cmdGetMoIndexesSql, tableId, subscriptionAccountName, publicationName, snapshotName)
}

// parseCmdGetMoIndexes parses the internal cmd getmoindexes
// format: getmoindexes <tableId> <subscriptionAccountName> <publicationName> <snapshotName>
func parseCmdGetMoIndexes(ctx context.Context, sql string) (*InternalCmdGetMoIndexes, error) {
	if !isCmdGetMoIndexesSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the GET_MO_INDEXES command")
	}
	params := strings.TrimSpace(sql[cmdGetMoIndexesSqlLen:])
	parts := strings.Fields(params)
	if len(parts) != 4 {
		return nil, moerr.NewInternalError(ctx, "invalid getmoindexes command format, expected: getmoindexes <tableId> <subscriptionAccountName> <publicationName> <snapshotName>")
	}
	tableId, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return nil, moerr.NewInternalErrorf(ctx, "invalid tableId: %s", parts[0])
	}
	return &InternalCmdGetMoIndexes{
		tableId:                 tableId,
		subscriptionAccountName: parts[1],
		publicationName:         parts[2],
		snapshotName:            parts[3],
	}, nil
}

// isCmdGetDdlSql checks the sql is the cmdGetDdlSql or not.
func isCmdGetDdlSql(sql string) bool {
	if len(sql) < cmdGetDdlSqlLen {
		return false
	}
	prefix := sql[:cmdGetDdlSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdGetDdlSql) == 0
}

// makeGetDdlSql makes the internal getddl sql
func makeGetDdlSql(snapshotName, subscriptionAccountName, publicationName, level, dbName, tableName string) string {
	return fmt.Sprintf("%s %s %s %s %s %s %s", cmdGetDdlSql, snapshotName, subscriptionAccountName, publicationName, level, dbName, tableName)
}

// parseCmdGetDdl parses the internal cmd getddl
// format: getddl <snapshotName> <subscriptionAccountName> <publicationName> <level> <dbName> <tableName>
func parseCmdGetDdl(ctx context.Context, sql string) (*InternalCmdGetDdl, error) {
	if !isCmdGetDdlSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the GET_DDL command")
	}
	params := strings.TrimSpace(sql[cmdGetDdlSqlLen:])
	parts := strings.Fields(params)
	if len(parts) != 6 {
		return nil, moerr.NewInternalError(ctx, "invalid getddl command format, expected: getddl <snapshotName> <subscriptionAccountName> <publicationName> <level> <dbName> <tableName>")
	}
	return &InternalCmdGetDdl{
		snapshotName:            parts[0],
		subscriptionAccountName: parts[1],
		publicationName:         parts[2],
		level:                   parts[3],
		dbName:                  parts[4],
		tableName:               parts[5],
	}, nil
}

// isCmdGetObjectSql checks the sql is the cmdGetObjectSql or not.
func isCmdGetObjectSql(sql string) bool {
	if len(sql) < cmdGetObjectSqlLen {
		return false
	}
	prefix := sql[:cmdGetObjectSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdGetObjectSql) == 0
}

// makeGetObjectSql makes the internal getobject sql
func makeGetObjectSql(subscriptionAccountName, publicationName, objectName string, chunkIndex int64) string {
	return fmt.Sprintf("%s %s %s %s %d", cmdGetObjectSql, subscriptionAccountName, publicationName, objectName, chunkIndex)
}

// parseCmdGetObject parses the internal cmd getobject
// format: getobject <subscriptionAccountName> <publicationName> <objectName> <chunkIndex>
func parseCmdGetObject(ctx context.Context, sql string) (*InternalCmdGetObject, error) {
	if !isCmdGetObjectSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the GET_OBJECT command")
	}
	params := strings.TrimSpace(sql[cmdGetObjectSqlLen:])
	parts := strings.Fields(params)
	if len(parts) != 4 {
		return nil, moerr.NewInternalError(ctx, "invalid getobject command format, expected: getobject <subscriptionAccountName> <publicationName> <objectName> <chunkIndex>")
	}
	chunkIndex, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil {
		return nil, moerr.NewInternalErrorf(ctx, "invalid chunkIndex: %s", parts[3])
	}
	return &InternalCmdGetObject{
		subscriptionAccountName: parts[0],
		publicationName:         parts[1],
		objectName:              parts[2],
		chunkIndex:              chunkIndex,
	}, nil
}

// isCmdObjectListSql checks the sql is the cmdObjectListSql or not.
func isCmdObjectListSql(sql string) bool {
	if len(sql) < cmdObjectListSqlLen {
		return false
	}
	prefix := sql[:cmdObjectListSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdObjectListSql) == 0
}

// makeObjectListSql makes the internal objectlist sql
func makeObjectListSql(snapshotName, againstSnapshotName, subscriptionAccountName, publicationName string) string {
	return fmt.Sprintf("%s %s %s %s %s", cmdObjectListSql, snapshotName, againstSnapshotName, subscriptionAccountName, publicationName)
}

// parseCmdObjectList parses the internal cmd objectlist
// format: objectlist <snapshotName> <againstSnapshotName> <subscriptionAccountName> <publicationName>
// Note: againstSnapshotName can be "-" to indicate empty
func parseCmdObjectList(ctx context.Context, sql string) (*InternalCmdObjectList, error) {
	if !isCmdObjectListSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the OBJECT_LIST command")
	}
	params := strings.TrimSpace(sql[cmdObjectListSqlLen:])
	parts := strings.Fields(params)
	if len(parts) != 4 {
		return nil, moerr.NewInternalError(ctx, "invalid objectlist command format, expected: objectlist <snapshotName> <againstSnapshotName> <subscriptionAccountName> <publicationName>")
	}
	againstSnapshotName := parts[1]
	if againstSnapshotName == "-" {
		againstSnapshotName = ""
	}
	return &InternalCmdObjectList{
		snapshotName:            parts[0],
		againstSnapshotName:     againstSnapshotName,
		subscriptionAccountName: parts[2],
		publicationName:         parts[3],
	}, nil
}

// isCmdCheckSnapshotFlushedSql checks the sql is the cmdCheckSnapshotFlushedSql or not.
func isCmdCheckSnapshotFlushedSql(sql string) bool {
	if len(sql) < cmdCheckSnapshotFlushedSqlLen {
		return false
	}
	prefix := sql[:cmdCheckSnapshotFlushedSqlLen]
	return strings.Compare(strings.ToLower(prefix), cmdCheckSnapshotFlushedSql) == 0
}

// makeCheckSnapshotFlushedSql makes the internal checksnapshotflushed sql
func makeCheckSnapshotFlushedSql(snapshotName, subscriptionAccountName, publicationName string) string {
	return fmt.Sprintf("%s %s %s %s", cmdCheckSnapshotFlushedSql, snapshotName, subscriptionAccountName, publicationName)
}

// parseCmdCheckSnapshotFlushed parses the internal cmd checksnapshotflushed
// format: checksnapshotflushed <snapshotName> <subscriptionAccountName> <publicationName>
func parseCmdCheckSnapshotFlushed(ctx context.Context, sql string) (*InternalCmdCheckSnapshotFlushed, error) {
	if !isCmdCheckSnapshotFlushedSql(sql) {
		return nil, moerr.NewInternalError(ctx, "it is not the CHECK_SNAPSHOT_FLUSHED command")
	}
	params := strings.TrimSpace(sql[cmdCheckSnapshotFlushedSqlLen:])
	parts := strings.Fields(params)
	if len(parts) != 3 {
		return nil, moerr.NewInternalError(ctx, "invalid checksnapshotflushed command format, expected: checksnapshotflushed <snapshotName> <subscriptionAccountName> <publicationName>")
	}
	return &InternalCmdCheckSnapshotFlushed{
		snapshotName:            parts[0],
		subscriptionAccountName: parts[1],
		publicationName:         parts[2],
	}, nil
}

func getVariableValue(varDefault interface{}) string {
	switch val := varDefault.(type) {
	case int64:
		return fmt.Sprintf("%d", val)
	case uint64:
		return fmt.Sprintf("%d", val)
	case int8:
		return fmt.Sprintf("%d", val)
	case float64:
		// 0.1 => 0.100000
		// 0.0000001 -> 1.000000e-7
		if val >= 1e-6 {
			return fmt.Sprintf("%.6f", val)
		} else {
			return fmt.Sprintf("%.6e", val)
		}
	case string:
		return val
	default:
		return ""
	}
}

func makeServerVersion(pu *mo_config.ParameterUnit, version string) string {
	return pu.SV.ServerVersionPrefix + version
}

// getUserProfile returns the account, user, role of the account
func getUserProfile(account *TenantInfo) (string, string, string) {
	var (
		accountName string
		userName    string
		roleName    string
	)

	if account != nil {
		accountName = account.GetTenant()
		userName = account.GetUser()
		roleName = account.GetDefaultRole()
	} else {
		accountName = sysAccountName
		userName = rootName
		roleName = moAdminRoleName
	}
	return accountName, userName, roleName
}

// RewriteError rewrites the error info
func RewriteError(err error, username string) (uint16, string, string) {
	if err == nil {
		return moerr.ER_INTERNAL_ERROR, "", ""
	}
	var errorCode uint16
	var sqlState string
	var msg string

	errMsg := strings.ToLower(err.Error())
	if isAuthenticationRejected(err) ||
		(!isAuthenticationPreAuthUnavailable(err) && needConvertedToAccessDeniedError(errMsg)) {
		failed := moerr.MysqlErrorMsgRefer[moerr.ER_ACCESS_DENIED_ERROR]
		if len(username) > 0 {
			tipsFormat := "Access denied for user %s. %s"
			msg = fmt.Sprintf(tipsFormat, getUserPart(username), err.Error())
		} else {
			msg = err.Error()
		}
		errorCode = failed.ErrorCode
		sqlState = failed.SqlStates[0]
	} else {
		//Reference To : https://github.com/matrixorigin/matrixone/pull/12396/files#r1374443578
		// Keep direct mappings, but never promote a wrapped control,
		// information or warning code (e.g. a proxy plugin rejection).
		errImpl, direct := err.(*moerr.Error)
		if direct || (errors.As(err, &errImpl) && errImpl.IsRealError()) {
			if errImpl.MySQLCode() != moerr.ER_UNKNOWN_ERROR {
				errorCode = errImpl.MySQLCode()
			} else {
				errorCode = errImpl.ErrorCode()
			}
			msg = err.Error()
			sqlState = errImpl.SqlState()
		} else {
			failed := moerr.MysqlErrorMsgRefer[moerr.ER_INTERNAL_ERROR]
			msg = err.Error()
			errorCode = failed.ErrorCode
			sqlState = failed.SqlStates[0]
		}
	}
	return errorCode, sqlState, msg
}

func needConvertedToAccessDeniedError(errMsg string) bool {
	if strings.Contains(errMsg, "check password failed") ||
		/*
			following two cases are suggested by the peers from the mo cloud team.
			we keep the consensus with them.
		*/
		strings.Contains(errMsg, "suspended") ||
		strings.Contains(errMsg, "source address") &&
			strings.Contains(errMsg, "is not authorized") {
		return true
	}
	return false
}

const (
	quitStr = "MysqlClientQuit"
)

// makeExecuteSql composes the diagnostic environment, prepared SQL and values.
// The existing output limit bounds construction; Abbreviate owns the final UTF-8
// boundary and ellipsis semantics.
func makeExecuteSql(ctx context.Context, ses *Session, stmt tree.Statement, binExec bool, prepareName, envStmt string, limit int) string {
	if ses == nil || stmt == nil {
		return commonutil.Abbreviate(envStmt, limit)
	}
	name := prepareName
	var variables []*tree.VarExpr
	if !binExec {
		execute, ok := stmt.(*tree.Execute)
		if !ok {
			return commonutil.Abbreviate(envStmt, limit)
		}
		name = string(execute.Name)
		variables = execute.Variables
	}
	prepared, err := ses.GetPrepareStmt(ctx, name)
	if err != nil || prepared == nil {
		return commonutil.Abbreviate(envStmt, limit)
	}
	if limit == 0 || limit < -1 {
		return ""
	}
	var bb strings.Builder
	appendPart := func(part string) bool {
		if limit > 0 && len(part) > limit-bb.Len() {
			remaining := limit - bb.Len()
			// Retain a complete crossing rune for the common boundary owner,
			// plus evidence that the complete diagnostic exceeds the limit.
			keep := remaining + min(len(part)-remaining, utf8.UTFMax)
			bb.WriteString(part[:keep])
			return false
		}
		bb.WriteString(part)
		return true
	}
	finish := func() string { return commonutil.Abbreviate(bb.String(), limit) }
	if !appendPart(envStmt) || !appendPart(" // ") {
		return finish()
	}
	// Only scan the saved SQL when its diagnostic can be retained. Redact
	// before clipping so a later privacy marker cannot expose an earlier prefix.
	preparedSQL := redactStatementTextForLogging(prepared.PrepareStmt, strings.TrimSpace(prepared.Sql))
	if !appendPart(preparedSQL) || !appendPart(" ; ") {
		return finish()
	}
	if len(variables) != 0 {
		for i, variable := range variables {
			if i != 0 && !appendPart(" ; ") {
				return finish()
			}
			userVal, err := ses.GetUserDefinedVar(variable.Name)
			if err == nil && userVal != nil && !appendPart(userVal.Sql) {
				return finish()
			}
		}
	} else if prepared.params != nil {
		vs := vector.MustFixedColNoTypeCheck[types.Varlena](prepared.params)
		for i := 0; i < prepared.params.Length(); i++ {
			if i != 0 && !appendPart(" ; ") {
				return finish()
			}
			if prepared.params.GetNulls().Contains(uint64(i)) {
				if !appendPart("NULL") {
					return finish()
				}
				continue
			}
			value := vs[i].UnsafeGetString(prepared.params.GetArea())
			if limit > 0 && bb.Len() == limit && len(value) > 0 {
				appendPart("x") // Overflow is known; the discarded value needs no rendering.
				return finish()
			}
			if isTextExecuteParam(value) {
				if !appendPart(value) {
					return finish()
				}
				continue
			}
			length := len(value)
			if limit > 0 {
				length = min(length, (limit-bb.Len())/2)
			}
			var encoded bytes.Buffer
			writeSQLHexLiteral(&encoded, commonutil.UnsafeStringToBytes(value[:length]))
			literal := encoded.String()
			if length < len(value) {
				// A partial value has no closing quote in the complete prefix.
				literal = literal[:len(literal)-1]
			}
			if !appendPart(literal) {
				return finish()
			}
		}
	}
	return finish()
}

// isTextExecuteParam selects the compatible text presentation without copying
// execution bytes. Visible values may require a full scan to detect a malformed
// final byte; discarded values are never classified.
func isTextExecuteParam(value string) bool {
	for offset, r := range value {
		if (r < 0x20 && r != '\t' && r != '\n' && r != '\r') || r == 0x7f {
			return false
		}
		if r == utf8.RuneError {
			if _, width := utf8.DecodeRuneInString(value[offset:]); width == 1 {
				return false
			}
		}
	}
	return true
}

func convertRowsIntoBatch(pool *mpool.MPool, cols []Column, rows [][]any) (*batch.Batch, *plan.ResultColDef, error) {
	return convertRowsIntoBatchInLocation(pool, cols, rows, time.Local)
}

// convertRowsIntoBatchInLocation converts frontend result rows into a batch.
// Some producers, such as DATA BRANCH DIFF, render temporal values as text in
// the session time zone; loc is the zone used to read TIMESTAMP text back.
func convertRowsIntoBatchInLocation(pool *mpool.MPool, cols []Column, rows [][]any, loc *time.Location) (_ *batch.Batch, _ *plan.ResultColDef, err error) {
	if loc == nil {
		loc = time.Local
	}
	planColDefs, colTyps, colNames, err := mysqlColDef2PlanResultColDef(cols)
	if err != nil {
		return nil, nil, err
	}
	//1. make vector type
	bat := batch.NewWithSize(len(colNames))
	// On error, free the vectors already built in pool.
	defer func() {
		if err != nil {
			bat.Clean(pool)
		}
	}()
	//2. make batch
	cnt := len(rows)
	bat.SetRowCount(cnt)
	for colIndex, typ := range colTyps {
		vec := vector.NewVec(typ, pool)
		bat.Vecs[colIndex] = vec
		mask := vec.GetNulls().GetBitmap()

		// typeswitch:partial colTyps come from mysqlColDef2PlanResultColDef, which maps MySQL FLOAT/DOUBLE only to T_float32/T_float64
		switch typ.Oid {
		case types.T_json:
			for _, row := range rows {
				var doc bytejson.ByteJson
				// DIFF provides native JSON. Parse only cells supplied as JSON text.
				switch v := row[colIndex].(type) {
				case nil:
				case bytejson.ByteJson:
					doc = v
				case []byte:
					doc, err = types.ParseSliceToByteJson(v)
				case string:
					doc, err = types.ParseStringToByteJson(v)
				default:
					return nil, nil, moerr.NewInternalErrorNoCtxf("cannot convert %T to JSON", v)
				}
				if err != nil {
					return nil, nil, err
				}
				if err = vector.AppendByteJson(vec, doc, row[colIndex] == nil, pool); err != nil {
					return nil, nil, err
				}
			}
		case types.T_blob:
			for _, row := range rows {
				var val []byte
				switch v := row[colIndex].(type) {
				case nil:
				case []byte:
					val = v
				case string:
					val = []byte(v)
				default:
					return nil, nil, moerr.NewInternalErrorNoCtxf("cannot convert %T to BLOB", v)
				}
				if err = vector.AppendBytes(vec, val, row[colIndex] == nil, pool); err != nil {
					return nil, nil, err
				}
			}
		case types.T_varchar, types.T_text, types.T_varbinary:
			// Byte-valued and vector-valued cells must save the exact bytes
			// the client-visible result presents (issue #31535): fmt.Sprintf
			// renders []byte and vector values as numeric lists.
			for rowIdx, row := range rows {
				var val []byte
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = textRowValueBytes(row[colIndex])
				}
				err := vector.AppendBytes(vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}

		case types.T_int8:
			for rowIdx, row := range rows {
				var val int8
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(int8)
				}
				err := vector.AppendFixed[int8](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_int16:
			for rowIdx, row := range rows {
				var val int16
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(int16)
				}

				err := vector.AppendFixed[int16](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_year:
			for rowIdx, row := range rows {
				var val types.MoYear
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(types.MoYear)
				}

				err := vector.AppendFixed[types.MoYear](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_int32:
			for rowIdx, row := range rows {
				var val int32
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(int32)
				}

				err := vector.AppendFixed[int32](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_int64:
			for rowIdx, row := range rows {
				var val int64
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(int64)
				}

				err := vector.AppendFixed[int64](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_uint8:
			for rowIdx, row := range rows {
				var val uint8
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					unchecked, uerr := getUnsignedRowValue(row[colIndex])
					if uerr != nil {
						return nil, nil, uerr
					}
					if unchecked > math.MaxUint8 {
						return nil, nil, moerr.NewInternalErrorNoCtxf("%d can't convert to uint8 type", unchecked)
					}
					val = uint8(unchecked)
				}

				err := vector.AppendFixed[uint8](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_uint16:
			for rowIdx, row := range rows {
				var val uint16
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					unchecked, uerr := getUnsignedRowValue(row[colIndex])
					if uerr != nil {
						return nil, nil, uerr
					}
					if unchecked > math.MaxUint16 {
						return nil, nil, moerr.NewInternalErrorNoCtxf("%d can't convert to uint16 type", unchecked)
					}
					val = uint16(unchecked)
				}

				err := vector.AppendFixed[uint16](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_uint32:
			for rowIdx, row := range rows {
				var val uint32
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					unchecked, uerr := getUnsignedRowValue(row[colIndex])
					if uerr != nil {
						return nil, nil, uerr
					}
					if unchecked > math.MaxUint32 {
						return nil, nil, moerr.NewInternalErrorNoCtxf("%d can't convert to uint32 type", unchecked)
					}
					val = uint32(unchecked)
				}

				err := vector.AppendFixed[uint32](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_uint64, types.T_bit:
			for rowIdx, row := range rows {
				var val uint64
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else if val, err = getUnsignedRowValue(row[colIndex]); err != nil {
					return nil, nil, err
				} else if typ.Oid == types.T_bit && val>>typ.Width != 0 {
					return nil, nil, moerr.NewInternalErrorNoCtxf("%d exceeds BIT(%d)", val, typ.Width)
				}

				err := vector.AppendFixed[uint64](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_float64:
			for rowIdx, row := range rows {
				var val float64
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(float64)
				}

				err := vector.AppendFixed[float64](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_float32:
			for rowIdx, row := range rows {
				var val float32
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(float32)
				}

				err := vector.AppendFixed[float32](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_date:
			for rowIdx, row := range rows {
				var val types.Date
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else if val, err = getDateFromRowValue(row[colIndex]); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Date](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_time:
			for rowIdx, row := range rows {
				var val types.Time
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else if val, err = getTimeFromRowValue(row[colIndex], typ.Scale); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Time](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_datetime:
			for rowIdx, row := range rows {
				var val types.Datetime
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else if val, err = getDatetimeFromRowValue(row[colIndex], typ.Scale); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Datetime](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_timestamp:
			for rowIdx, row := range rows {
				var val types.Timestamp
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					timeStampRowVal := row[colIndex]
					switch v := timeStampRowVal.(type) {
					case types.Timestamp:
						val = v
					case string:
						val, err = types.ParseTimestamp(loc, v, typ.Scale)
						if err != nil {
							return nil, nil, err
						}
					default:
						return nil, nil, moerr.NewInternalErrorNoCtxf("%v can't convert to timestamp type", v)
					}
				}
				err := vector.AppendFixed[types.Timestamp](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_decimal64:
			for rowIdx, row := range rows {
				var val types.Decimal64
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else if val, err = getDecimal64FromRowValue(row[colIndex], typ); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Decimal64](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_decimal128:
			for rowIdx, row := range rows {
				var val types.Decimal128
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else if val, err = getDecimal128FromRowValue(row[colIndex], typ); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Decimal128](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_decimal256:
			for rowIdx, row := range rows {
				var val types.Decimal256
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else if val, err = getDecimal256FromRowValue(row[colIndex], typ); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Decimal256](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_enum:
			for rowIdx, row := range rows {
				var val types.Enum
				if row[colIndex] == nil {
					if err = markResultNull(mask, rowIdx, cnt); err != nil {
						return nil, nil, err
					}
				} else {
					val = row[colIndex].(types.Enum)
				}

				err := vector.AppendFixed[types.Enum](vec, val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		default:
			return nil, nil, moerr.NewInternalErrorNoCtxf("unsupported type %d", typ.Oid)
		}
	}
	return bat, planColDefs, nil
}

// markResultNull extends the owned mask through the current word, requiring
// the same backing capacity as extending to row alone.
func markResultNull(mask *bitmap.Bitmap, row, rowCount int) error {
	if int64(row) >= mask.Len() {
		const rowsPerWord = 64
		end := row + min(rowCount-row, rowsPerWord-row%rowsPerWord)
		if err := mask.TryExpandWithSize(end); err != nil {
			return err
		}
	}
	mask.Add(uint64(row))
	return nil
}

// textRowValueBytes renders a hand-built result row value as the exact bytes
// the client-visible result presents. []byte cells (VARCHAR/VARBINARY engine
// values) carry their raw bytes, and vector cells render with the same
// ArrayToString text the protocol shows; other scalar types keep their
// existing fmt.Sprintf presentation (issue #31535).
func textRowValueBytes(value any) []byte {
	switch v := value.(type) {
	case string:
		return []byte(v)
	case []byte:
		return v
	case []float32:
		return []byte(types.ArrayToString[float32](v))
	case []float64:
		return []byte(types.ArrayToString[float64](v))
	case []types.BF16:
		return []byte(types.ArrayToString[types.BF16](v))
	case []types.Float16:
		return []byte(types.ArrayToString[types.Float16](v))
	case []int8:
		return []byte(types.ArrayToString[int8](v))
	case types.BlockScaledValue:
		text, berr := types.BlockScaledToString(v.Cell)
		if berr != nil {
			return []byte(fmt.Sprintf("%v", value))
		}
		return []byte(text)
	default:
		return []byte(fmt.Sprintf("%v", value))
	}
}

func getDecimal64FromRowValue(v any, typ types.Type) (types.Decimal64, error) {
	switch val := v.(type) {
	case types.Decimal64:
		return val, nil
	case string:
		return types.ParseDecimal64(val, typ.Width, typ.Scale)
	case []byte:
		return types.ParseDecimal64(string(val), typ.Width, typ.Scale)
	default:
		return 0, moerr.NewInternalErrorNoCtxf("%v can't convert to decimal64 type", v)
	}
}

func getDecimal128FromRowValue(v any, typ types.Type) (types.Decimal128, error) {
	switch val := v.(type) {
	case types.Decimal128:
		return val, nil
	case string:
		return types.ParseDecimal128(val, typ.Width, typ.Scale)
	case []byte:
		return types.ParseDecimal128(string(val), typ.Width, typ.Scale)
	default:
		return types.Decimal128{}, moerr.NewInternalErrorNoCtxf("%v can't convert to decimal128 type", v)
	}
}

func getDecimal256FromRowValue(v any, typ types.Type) (types.Decimal256, error) {
	switch val := v.(type) {
	case types.Decimal256:
		return val, nil
	case string:
		return types.ParseDecimal256(val, typ.Width, typ.Scale)
	case []byte:
		return types.ParseDecimal256(string(val), typ.Width, typ.Scale)
	default:
		return types.Decimal256{}, moerr.NewInternalErrorNoCtxf("%v can't convert to decimal256 type", v)
	}
}

// getUnsignedRowValue resolves a hand-built result row value into its exact
// unsigned integer form. Values that cannot be represented without sign
// wraparound fail instead of being coerced or truncated: unsigned counts,
// including values above MaxInt64, must never cross into a signed
// destination type (issue #31498).
func getUnsignedRowValue(v any) (uint64, error) {
	switch val := v.(type) {
	case uint64:
		return val, nil
	case int64:
		if val < 0 {
			return 0, moerr.NewInternalErrorNoCtxf("%d can't convert to unsigned type", val)
		}
		return uint64(val), nil
	default:
		return 0, moerr.NewInternalErrorNoCtxf("%v can't convert to unsigned integer type", v)
	}
}

func cleanBatch(pool *mpool.MPool, data ...*batch.Batch) {
	for _, item := range data {
		if item != nil {
			item.Clean(pool)
		}
	}
}

func mysqlColDef2PlanResultColDef(cols []Column) (*plan.ResultColDef, []types.Type, []string, error) {
	if len(cols) == 0 {
		return nil, nil, nil, nil
	}

	resultCols := make([]*plan.ColDef, len(cols))
	resultColTypes := make([]types.Type, len(cols))
	resultColNames := make([]string, len(cols))
	for i, col := range cols {
		resultColNames[i] = col.Name()
		resultCols[i] = &plan.ColDef{
			Name: col.Name(),
		}
		var pType plan.Type
		var tType types.Type
		columnType := col.ColumnType()
		// TEXT result metadata uses a BLOB-family wire type with a text
		// charset. Recover the internal TEXT type before saving frontend rows.
		if mysqlColumn, ok := col.(*MysqlColumn); ok && mysqlColumn.Charset() != charsetBinary {
			switch columnType {
			case defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_BLOB,
				defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB:
				columnType = defines.MYSQL_TYPE_TEXT
			}
		}
		switch columnType {
		case defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_VARCHAR:
			// A VAR_STRING/VARCHAR column carrying the binary charset is a
			// VARBINARY engine value: its cells hold raw bytes, and the saved
			// result must keep the binary type instead of coercing them into
			// text (issue #31535).
			if mysqlColumn, ok := col.(*MysqlColumn); ok && mysqlColumn.Charset() == charsetBinary {
				pType = plan.Type{
					Id: int32(types.T_varbinary),
				}
				tType = types.New(types.T_varbinary, types.MaxVarBinaryLen, 0)
			} else {
				pType = plan.Type{
					Id: int32(types.T_varchar),
				}
				tType = types.New(types.T_varchar, types.MaxVarcharLen, 0)
			}
		case defines.MYSQL_TYPE_JSON:
			tType = types.T_json.ToType()
			pType = plan.Type{Id: int32(tType.Oid)}
		case defines.MYSQL_TYPE_BIT:
			if col.Length() == 0 || col.Length() > types.MaxBitLen {
				return nil, nil, nil, moerr.NewInternalErrorNoCtxf("invalid BIT width %d", col.Length())
			}
			tType = types.New(types.T_bit, int32(col.Length()), 0)
			pType = plan.Type{Id: int32(tType.Oid), Width: tType.Width}
		case defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_BLOB,
			defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB:
			// setMysqlColumnTypeInfo uses MaxUint32 for an unbounded BLOB.
			tType = types.T_blob.ToType()
			if col.Length() <= math.MaxInt32 {
				tType.Width = int32(col.Length())
			}
			pType = plan.Type{Id: int32(tType.Oid), Width: tType.Width}
		case defines.MYSQL_TYPE_TEXT:
			pType = plan.Type{
				Id: int32(types.T_text),
			}
			tType = types.New(types.T_text, types.MaxVarcharLen, 0)
		case defines.MYSQL_TYPE_TINY:
			// Wire integer columns must round-trip their signedness into the
			// saved result metadata: an unsigned count published by SHOW COUNT(*)
			// belongs in an unsigned destination vector, where values above
			// MaxInt64 survive without truncation (issue #31498).
			if col.IsSigned() {
				pType = plan.Type{
					Id: int32(types.T_int8),
				}
				tType = types.New(types.T_int8, 0, 0)
			} else {
				pType = plan.Type{
					Id: int32(types.T_uint8),
				}
				tType = types.New(types.T_uint8, 0, 0)
			}
		case defines.MYSQL_TYPE_SHORT:
			if col.IsSigned() {
				pType = plan.Type{
					Id: int32(types.T_int16),
				}
				tType = types.New(types.T_int16, 0, 0)
			} else {
				pType = plan.Type{
					Id: int32(types.T_uint16),
				}
				tType = types.New(types.T_uint16, 0, 0)
			}
		case defines.MYSQL_TYPE_YEAR:
			pType = plan.Type{
				Id:    int32(types.T_year),
				Width: 4,
			}
			tType = types.T_year.ToType()
		case defines.MYSQL_TYPE_LONG:
			if col.IsSigned() {
				pType = plan.Type{
					Id: int32(types.T_int32),
				}
				tType = types.New(types.T_int32, 0, 0)
			} else {
				pType = plan.Type{
					Id: int32(types.T_uint32),
				}
				tType = types.New(types.T_uint32, 0, 0)
			}
		case defines.MYSQL_TYPE_LONGLONG:
			if col.IsSigned() {
				pType = plan.Type{
					Id: int32(types.T_int64),
				}
				tType = types.New(types.T_int64, 0, 0)
			} else {
				pType = plan.Type{
					Id: int32(types.T_uint64),
				}
				tType = types.New(types.T_uint64, 0, 0)
			}
		case defines.MYSQL_TYPE_DOUBLE:
			pType = plan.Type{
				Id: int32(types.T_float64),
			}
			tType = types.New(types.T_float64, 0, 0)
		case defines.MYSQL_TYPE_FLOAT:
			pType = plan.Type{
				Id: int32(types.T_float32),
			}
			tType = types.New(types.T_float32, 0, 0)
		case defines.MYSQL_TYPE_DATE:
			pType = plan.Type{
				Id: int32(types.T_date),
			}
			tType = types.New(types.T_date, 0, 0)
		case defines.MYSQL_TYPE_TIME:
			scale := mysqlTemporalColScale(col)
			pType = plan.Type{
				Id:    int32(types.T_time),
				Scale: scale,
			}
			tType = types.New(types.T_time, 0, scale)
		case defines.MYSQL_TYPE_DATETIME:
			scale := mysqlTemporalColScale(col)
			pType = plan.Type{
				Id:    int32(types.T_datetime),
				Scale: scale,
			}
			tType = types.New(types.T_datetime, 0, scale)
		case defines.MYSQL_TYPE_TIMESTAMP:
			scale := mysqlTemporalColScale(col)
			pType = plan.Type{
				Id:    int32(types.T_timestamp),
				Scale: scale,
			}
			tType = types.New(types.T_timestamp, 0, scale)
		case defines.MYSQL_TYPE_ENUM:
			pType = plan.Type{
				Id: int32(types.T_enum),
			}
			tType = types.New(types.T_enum, 0, 0)
		case defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
			var err error
			tType, err = mysqlDecimalColType(col)
			if err != nil {
				return nil, nil, nil, err
			}
			pType = plan.Type{
				Id:    int32(tType.Oid),
				Width: tType.Width,
				Scale: tType.Scale,
			}
		default:
			return nil, nil, nil, moerr.NewInternalErrorNoCtxf("unsupported mysql type %d", col.ColumnType())
		}
		resultCols[i].Typ = pType
		resultColTypes[i] = tType
	}
	return &plan.ResultColDef{
		ResultCols: resultCols,
	}, resultColTypes, resultColNames, nil
}

const mysqlDecimalExtraLength uint32 = 1

// mysqlTemporalColScale returns the fractional-second precision a
// TIME/DATETIME/TIMESTAMP result column declares, so saved results keep it.
func mysqlTemporalColScale(col Column) int32 {
	decimalCol, ok := col.(mysqlDecimalColumn)
	if !ok {
		return 0
	}
	scale := int32(decimalCol.Decimal())
	if scale < 0 || scale > 6 {
		return 0
	}
	return scale
}

// Saved result rows carry temporal values either as MatrixOne values or, for
// producers that render rows as text (DATA BRANCH DIFF), as strings.
func getDateFromRowValue(value any) (types.Date, error) {
	switch v := value.(type) {
	case types.Date:
		return v, nil
	case string:
		return types.ParseDateCast(v)
	default:
		return 0, moerr.NewInternalErrorNoCtxf("%v can't convert to date type", v)
	}
}

func getTimeFromRowValue(value any, scale int32) (types.Time, error) {
	switch v := value.(type) {
	case types.Time:
		return v, nil
	case string:
		return types.ParseTime(v, scale)
	default:
		return 0, moerr.NewInternalErrorNoCtxf("%v can't convert to time type", v)
	}
}

func getDatetimeFromRowValue(value any, scale int32) (types.Datetime, error) {
	switch v := value.(type) {
	case types.Datetime:
		return v, nil
	case string:
		return types.ParseDatetime(v, scale)
	default:
		return 0, moerr.NewInternalErrorNoCtxf("%v can't convert to datetime type", v)
	}
}

type mysqlDecimalColumn interface {
	Column
	Decimal() uint8
}

func mysqlDecimalColType(col Column) (types.Type, error) {
	decimalCol, ok := col.(mysqlDecimalColumn)
	if !ok {
		return types.Type{}, moerr.NewInternalErrorNoCtxf("missing decimal scale for mysql type %d", col.ColumnType())
	}

	scale := int32(decimalCol.Decimal())
	precision, err := mysqlDecimalPrecisionFromColumn(col, scale)
	if err != nil {
		return types.Type{}, err
	}

	return mysqlDecimalType(precision, scale), nil
}

func mysqlDecimalPrecisionFromColumn(col Column, scale int32) (int32, error) {
	length := col.Length()
	if length == 0 {
		return 0, moerr.NewInternalErrorNoCtxf("missing decimal precision for mysql type %d", col.ColumnType())
	}

	// MySQL DECIMAL display length includes the sign and decimal point when present.
	metadataExtraLength := uint32(0)
	if scale > 0 {
		metadataExtraLength += mysqlDecimalExtraLength
	}
	if col.IsSigned() {
		metadataExtraLength += mysqlDecimalExtraLength
	}

	if length <= metadataExtraLength {
		return 0, moerr.NewInternalErrorNoCtxf("invalid decimal metadata length %d scale %d for mysql type %d", length, scale, col.ColumnType())
	}

	precision := length - metadataExtraLength
	if precision < uint32(scale) {
		return 0, moerr.NewInternalErrorNoCtxf("invalid decimal precision %d scale %d for mysql type %d", precision, scale, col.ColumnType())
	}
	if precision > uint32(types.T_decimal256.ToType().Width) {
		return 0, moerr.NewInternalErrorNoCtxf("invalid decimal precision %d for mysql type %d", precision, col.ColumnType())
	}

	return int32(precision), nil
}

func mysqlDecimalDisplayLength(precision, scale int32, signed bool) uint32 {
	length := uint32(precision)
	if scale > 0 {
		length += mysqlDecimalExtraLength
	}
	if signed && precision > 0 {
		length += mysqlDecimalExtraLength
	}
	if length == 0 {
		return 1
	}
	return length
}

// padZerofillDecimalText left-pads the integer part of a formatted DECIMAL
// cell with zeros to intDigits, matching MySQL's ZEROFILL rendering
// (field.cc pads the pre-point digits when the column is declared ZEROFILL).
// Callers gate on the result column's ZEROFILL flag, so derived expressions
// (mask zero) and plain decimals always pass intDigits 0. NULLs are handled
// by every caller before this point. Empty or negative text passes through
// unchanged: the unsigned domain admission already keeps attributed values
// non-negative, and a defensive pass-through can never corrupt such cells.
func padZerofillDecimalText(text string, intDigits int) string {
	if intDigits <= 0 || len(text) == 0 || text[0] == '-' {
		return text
	}
	intLen := len(text)
	if dot := strings.IndexByte(text, '.'); dot >= 0 {
		intLen = dot
	}
	if intLen >= intDigits {
		return text
	}
	return strings.Repeat("0", intDigits-intLen) + text
}

func mysqlDecimalType(precision, scale int32) types.Type {
	switch {
	case precision > types.T_decimal128.ToType().Width:
		return types.New(types.T_decimal256, precision, scale)
	case precision > types.T_decimal64.ToType().Width:
		return types.New(types.T_decimal128, precision, scale)
	default:
		return types.New(types.T_decimal64, precision, scale)
	}
}

// convertEngineColumnTypeToMysqlType preserves the logical integer subtype
// when the physical vector OID is shared by INT and MEDIUMINT.
func convertEngineColumnTypeToMysqlType(ctx context.Context, typ types.Type, col *MysqlColumn) error {
	if err := convertEngineTypeToMysqlType(ctx, typ.Oid, col); err != nil {
		return err
	}
	if typ.IsMediumInt() {
		col.SetColumnType(defines.MYSQL_TYPE_INT24)
	}
	return nil
}

func setMysqlColumnTypeInfo(ctx context.Context, typ types.Type, col *MysqlColumn) error {
	if typ.Oid.IsRune() {
		// a RuneX column is described as the CHAR(N) / VARCHAR(N) it stands for
		typ = typ.RuneStringType()
	}
	if err := typ.ValidateCollation(); err != nil {
		return err
	}
	if typ.Charset != 255 {
		if err := collation.ValidateMetadata(uint32(typ.Charset), uint32(typ.CollationVersion)); err != nil {
			return err
		}
	}
	if err := convertEngineColumnTypeToMysqlType(ctx, typ, col); err != nil {
		return err
	}
	if typ.Oid == types.T_geometry || typ.Oid == types.T_geometry32 {
		col.geometryOid, col.geometryWidth = typ.Oid, typ.Width
		setMysqlColumnTypeMetadata(col, typ)
		col.SetCharset(charsetBinary)
		col.SetFlag(col.Flag() | uint16(defines.BINARY_FLAG))
		return nil
	}
	if typ.Oid == types.T_blob {
		length := uint32(math.MaxUint32)
		if typ.Width > 0 {
			length = uint32(typ.Width)
		}
		setMysqlBinaryBlobColumnMetadata(col, length)
		return nil
	}
	setMysqlColumnTypeMetadata(col, typ)
	setCharacter(col)
	// Keep zero-value protocol defaults. Explicit collation metadata comes
	// from the same capability owner as admission; 255 is a numeric CAST marker.
	if typ.Charset != types.CharsetLegacy && typ.Charset != 255 {
		d, err := collation.EffectiveDefinition(uint32(typ.Charset), uint32(typ.CollationVersion))
		if err != nil {
			return err
		}
		col.SetCharset(d.ProtocolID)
		if d.Semantics == collation.BinaryBytes || d.Semantics == collation.LegacyBin || d.Semantics == collation.BinPadSpace || d.Semantics == collation.UCA900Bin {
			col.SetFlag(col.Flag() | uint16(defines.BINARY_FLAG))
		}
	}
	if typ.Oid == types.T_binary || typ.Oid == types.T_varbinary {
		col.SetFlag(col.Flag() | uint16(defines.BINARY_FLAG))
	}
	return nil
}

func setMysqlBinaryBlobColumnMetadata(col *MysqlColumn, length uint32) {
	switch length {
	case 0, math.MaxUint32:
		col.SetColumnType(defines.MYSQL_TYPE_BLOB)
	case types.MaxTinyTextLen:
		col.SetColumnType(defines.MYSQL_TYPE_TINY_BLOB)
	case types.MaxMediumTextLen:
		col.SetColumnType(defines.MYSQL_TYPE_MEDIUM_BLOB)
	case types.MaxLongTextLen:
		col.SetColumnType(defines.MYSQL_TYPE_LONG_BLOB)
	default:
		switch {
		case length <= types.MaxTinyTextLen:
			col.SetColumnType(defines.MYSQL_TYPE_TINY_BLOB)
		case length <= types.MaxStringSize:
			col.SetColumnType(defines.MYSQL_TYPE_BLOB)
		case length <= types.MaxMediumTextLen:
			col.SetColumnType(defines.MYSQL_TYPE_MEDIUM_BLOB)
		default:
			col.SetColumnType(defines.MYSQL_TYPE_LONG_BLOB)
		}
	}
	col.SetCharset(charsetBinary)
	col.SetLength(length)
	col.SetFlag(col.Flag() | uint16(defines.BLOB_FLAG|defines.BINARY_FLAG))
}

// setMysqlOpaqueBinaryBlobColumnMetadata describes an internal binary payload
// whose chunk size is not a MySQL BLOB family declaration. Keep it as generic
// BLOB metadata instead of deriving TINY/MEDIUM/LONG_BLOB from the transport
// limit.
func setMysqlOpaqueBinaryBlobColumnMetadata(col *MysqlColumn, length uint32) {
	col.SetColumnType(defines.MYSQL_TYPE_BLOB)
	col.SetCharset(charsetBinary)
	col.SetLength(length)
	col.SetFlag(col.Flag() | uint16(defines.BLOB_FLAG|defines.BINARY_FLAG))
}

const mysqlDecimalNotSpecified = 0x1f

func setMysqlColumnTypeMetadata(col *MysqlColumn, typ types.Type) {
	if typ.IsDecimal() {
		// DECIMAL display length depends on scale and signedness, not just precision.
		col.SetLength(mysqlDecimalDisplayLength(typ.Width, typ.Scale, col.IsSigned()))
	} else if typ.IsMediumInt() {
		// ColumnDefinition41 uses MySQL's default MEDIUMINT display widths:
		// 9 characters for signed values and 8 for unsigned values.
		if col.IsSigned() {
			col.SetLength(9)
		} else {
			col.SetLength(8)
		}
	} else if typ.Oid == types.T_year {
		// Keep YEAR metadata consistent with regular query result columns.
		col.SetLength(4)
	} else if typ.Oid == types.T_date {
		col.SetLength(10)
	} else if typ.Oid == types.T_time {
		col.SetLength(mysqlTemporalDisplayLength(10, typ.Scale))
	} else if typ.Oid == types.T_datetime || typ.Oid == types.T_timestamp {
		col.SetLength(mysqlTemporalDisplayLength(19, typ.Scale))
	} else if typ.Oid == types.T_text {
		// TEXT-family widths are already declared in bytes. A width of zero is
		// the ordinary TEXT declaration (65535 bytes), not an empty result.
		length := uint32(types.MaxStringSize)
		if typ.Width > 0 {
			length = uint32(typ.Width)
		}
		col.SetLength(length)
	} else if typ.Oid == types.T_char || typ.Oid == types.T_varchar {
		// Protocol::ColumnDefinition41 expresses column_length in bytes. Character
		// string widths are declared in characters, so the byte multiplier must
		// match the collation emitted by setMysqlColumnTypeInfo.
		if typ.Oid == types.T_varchar && typ.Width == 0 {
			// Synthesized VARCHAR result columns historically use zero as an
			// unspecified width and must keep their unbounded metadata.
			col.SetLength(math.MaxUint32)
		} else {
			col.SetLength(mysqlStringColumnLength(typ.Width, mysqlTextMaxBytesPerCharacter(typ.Charset)))
		}
	} else if typ.Oid == types.T_binary || typ.Oid == types.T_varbinary {
		// Binary string widths are already declared in bytes.
		col.SetLength(mysqlStringColumnLength(typ.Width, 1))
	} else {
		setColLength(col, typ.Width)
	}
	// MySQL uses 0x1f (DECIMAL_NOT_SPECIFIED) for FLOAT and DOUBLE
	// without an explicit display scale. Clients use this metadata when
	// converting binary floating-point results to text. bf16, float16,
	// float8 and float4 are sent as FLOAT.
	if (typ.Oid == types.T_float32 || typ.Oid == types.T_float64 || typ.Oid.IsLowPrecisionFloat()) &&
		(typ.Scale < 0 || typ.Width == 0 && typ.Scale == 0) {
		col.SetDecimal(mysqlDecimalNotSpecified)
		return
	}
	col.SetDecimal(typ.Scale)
}

func mysqlTemporalDisplayLength(base int, scale int32) uint32 {
	if scale > 0 {
		return uint32(base + 1 + int(scale))
	}
	return uint32(base)
}

func mysqlTextMaxBytesPerCharacter(charset uint8) uint32 {
	switch charset {
	case types.CharsetUTF8, types.CharsetUTF8MB4Bin:
		return utf8mb4MaxBytesPerCharacter
	case types.CharsetUTF8MB4UnicodeCI:
		return utf8mb4MaxBytesPerCharacter
	case types.CharsetUTF8MB3UnicodeCI:
		return 3
	case types.CharsetBinary:
		return 1
	default:
		// Legacy and unknown text metadata is emitted as utf8_general_ci.
		return utf8MaxBytesPerCharacter
	}
}

func mysqlStringColumnLength(width int32, maxBytesPerCharacter uint32) uint32 {
	if width < 0 {
		return math.MaxUint32
	}
	length := uint64(width) * uint64(maxBytesPerCharacter)
	if length > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(length)
}

// sessionRollsBackTxnOnError reports whether the session has opted into
// treating this error as fatal to the whole transaction rather than to the
// statement alone.
//
// The shared moerr.MustRollbackTxn policy covers infrastructure -- deadlock,
// lock timeout, a backend that went away -- failures after which the
// transaction genuinely cannot continue, and it is only twelve of the ~240
// error codes MO defines. Every other error, from a syntax error to a
// constraint violation, rolls back the statement alone and leaves the
// transaction open, which is MySQL's behaviour and MO's default. An
// application that treats any failed statement as fatal to its unit of work
// can ask for the stricter behaviour per session.
//
// Only real errors qualify. moerr also carries Ok signals, Info codes and
// Warning codes; a warning such as a truncated value travels as the same type
// but must never discard a transaction, so IsRealError gates this.
//
// A background session never opts in: backSession.GetSessionSysVar answers nil
// for anything outside its small allowlist, so internal work -- catalog
// maintenance, restores, the statement of another user's session -- keeps
// MySQL semantics even when the variable is set globally.
func sessionRollsBackTxnOnError(ses FeSession, inputErr error) bool {
	if ses == nil || inputErr == nil {
		return false
	}
	// Only moerr distinguishes an error from a warning, and only a warning is
	// exempt. Anything that is NOT a moerr has no warning form to be -- it is
	// a failure -- so it must roll back like any other error, or the setting
	// would silently mean "any error MO happens to have wrapped".
	var me *moerr.Error
	if errors.As(inputErr, &me) && !me.IsRealError() {
		return false
	}
	val, err := ses.GetSessionSysVar("mo_rollback_txn_on_error")
	if err != nil {
		return false
	}
	v, _ := val.(int8)
	return v > 0
}

func isErrorRollbackWholeTxn(inputErr error) bool {
	return moerr.MustRollbackTxn(inputErr)
}

func skipClientQuit(info string) bool {
	return strings.Contains(info, quitStr)
}

// UserInput
// normally, just use the sql.
// for some special statement, like 'set_var', we need to use the stmt.
// if the stmt is not nil, we neglect the sql.
type UserInput struct {
	sql              string
	hashedSql        string
	stmtName         string
	stmt             tree.Statement
	parserSQLMode    string
	useParserSQLMode bool
	rewritePolicy    *rewritePolicySnapshot
	// rewritePolicyMaterialized means sql already carries the frozen policy as
	// a leading hint. Nested ANALYZE queries use it to enable hint decoding
	// without injecting the same rules a second time.
	rewritePolicyMaterialized bool
	// nativePrepare identifies the synthetic PREPARE wrapper used for a wire request.
	nativePrepare bool
	// Trusted derived SQL is part of its parent statement authorization.
	sameStatementAuthorization bool
	preparePlan                *plan.Plan // binary protocol execute
	sqlSourceType              []string
	// Fragments belong only to this input's successful scheduling parse. They
	// can be reused by statement recording while the SQL and parser mode match.
	recordFragments     []mysql.SQLFragment
	recordSQL           string
	recordSQLMode       string
	isRestore           bool
	isBinaryProtExecute bool
	// preparedDefaultDatabase is captured from COM_STMT_EXECUTE before txn
	// admission; binary execution passes the inner AST rather than tree.Execute.
	preparedDefaultDatabase string
	// isCursorExecute marks a COM_STMT_EXECUTE using MySQL's
	// CURSOR_TYPE_READ_ONLY flag. Its rows are retained for COM_STMT_FETCH.
	isCursorExecute bool
	// isSetExpression marks an AST-only SELECT synthesized to evaluate a SET
	// assignment. Such statements have no stable SQL cache key.
	isSetExpression bool
	// isPreparedExpression marks a nested SET-derived expression that is being
	// evaluated as part of prepared-statement execution.
	isPreparedExpression  bool
	preparedParamVals     []any
	preparedBinaryExecute bool
	// isInternalInput mark this UserInput is come from mo internal.
	// replace old logic: (stmt != nil)
	// cc isInternal()
	isInternalInput bool
	// A user-authored procedure statement publishes generated IDs to its caller.
	procedureStatement bool
	// operator account, the account executes restoration
	// e.g. sys takes a snapshot sn1 for acc1, then restores acc1 from snapshot sn1. In this scenario, sys is the operator account
	isRestoreByTs bool
	opAccount     uint32
	toAccount     uint32
	// remapDb carries the policy captured when a prepared statement was built.
	// EXECUTE text has no original rewrite hint, so the policy must be restored
	// explicitly before authorization and planning.
	remapDb map[string]string
}

func (ui *UserInput) getSql() string {
	return ui.sql
}

func (ui *UserInput) clearRecordFragments() {
	ui.recordFragments = nil
	ui.recordSQL = ""
	ui.recordSQLMode = ""
}

func (ui *UserInput) setRecordFragments(fragments []mysql.SQLFragment, sqlMode string) {
	if fragments == nil {
		return
	}
	ui.recordFragments = fragments
	ui.recordSQL = ui.sql
	ui.recordSQLMode = sqlMode
}

func (ui *UserInput) genHash() {
	ui.hashedSql = hashString(ui.sql)
}

func (ui *UserInput) getHash() string {
	return ui.hashedSql
}

func (ui *UserInput) getPreparePlan() *plan.Plan {
	return ui.preparePlan
}

// getStmt if the stmt is not nil, we neglect the sql.
func (ui *UserInput) getStmt() tree.Statement {
	return ui.stmt
}

func (ui *UserInput) getSqlSourceTypes() []string {
	return ui.sqlSourceType
}

// isInternal return true if the stmt is not nil.
// it means the statement is not from any client.
// currently, we use it to handle the 'set_var' statement.
func (ui *UserInput) isInternal() bool {
	return ui.isInternalInput
}

func (ui *UserInput) isPreparedExpr() bool {
	return ui != nil && ui.isPreparedExpression
}

func (ui *UserInput) canUsePlanCache() bool {
	return ui != nil && !ui.isSetExpression
}

func (ui *UserInput) genSqlSourceType(ses FeSession) {
	source := constant.InternalSql
	if !ui.isInternalSQLSource(ses) {
		source = constant.ExternSql
		if hasSQLSourceTag(ui.getSql()) {
			source = statementSQLSource(ui.getSql(), sessionSQLModeForParser(ses))
		}
	}
	ui.setSqlSourceTypes(ses, []string{source})
}

func (ui *UserInput) isInternalSQLSource(ses FeSession) bool {
	tenant := ses.GetTenantInfo()
	internal := ui.isInternal() || tenant == nil || strings.HasPrefix(ui.getSql(), cmdFieldListSql)
	if tenant != nil {
		special := authenticatedSpecialUser(tenant)
		internal = internal || special || tenant.GetTenant() == sysAccountName && tenant.GetUser() == "internal"
	}
	return internal
}

// setSqlSourceTypes publishes a complete statement-aligned vector. Internal
// provenance is authoritative for every slot, not only the first statement.
func (ui *UserInput) setSqlSourceTypes(ses FeSession, sources []string) {
	if ui.isInternalSQLSource(ses) {
		for i := range sources {
			sources[i] = constant.InternalSql
		}
	}
	ui.sqlSourceType = sources
}

func sourceWithComment(source, comment string) string {
	if !strings.HasPrefix(comment, "/*") || !strings.HasSuffix(comment, "*/") {
		return source
	}
	switch strings.TrimSpace(comment[2 : len(comment)-2]) {
	case cloudNoUserTag:
		return constant.CloudNoUserSql
	case cloudUserTag, saveResultTag:
		if source != constant.CloudNoUserSql {
			return constant.CloudUserSql
		}
	}
	return source
}

// Absence excludes source markers; presence still requires lexical validation.
func hasSQLSourceTag(sql string) bool {
	return strings.Contains(sql, cloudUserTag) || strings.Contains(sql, cloudNoUserTag) || strings.Contains(sql, saveResultTag)
}

// Source scans see ordinary comments, which are lexical space between a
// qualification period and its identifier. Keep the previous significant token.
func scanSQLSourceToken(scanner *mysql.Scanner, previousToken *int) (int, string) {
	var token int
	var value string
	if *previousToken == int('.') {
		token, value = scanner.ScanWithCommentsAfterDot()
	} else {
		token, value = scanner.ScanWithComments()
	}
	if token != mysql.COMMENT {
		*previousToken = token
	}
	return token, value
}

func statementSQLSource(sql, sqlMode string) string {
	if !hasSQLSourceTag(sql) {
		return constant.ExternSql
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sqlMode))
	defer mysql.PutScanner(scanner)
	source := constant.ExternSql
	previousToken := 0
	for {
		token, comment := scanSQLSourceToken(scanner, &previousToken)
		if token == mysql.COMMENT {
			source = sourceWithComment(source, comment)
		}
		if token == 0 || token == mysql.EofChar() || token == mysql.LEX_ERROR {
			return source
		}
	}
}

// sqlSourcesByFragment scans the whole lexical stream: a grammar fragment can
// start inside a MySQL executable comment. Unfiltered fragments are ordered
// trimmed slices of sql, so recovering their ends needs no second SQL parser.
func sqlSourcesByFragment(ctx context.Context, sql, sqlMode string, fragments []mysql.SQLFragment, internalSource bool) ([]string, error) {
	scanSources := !internalSource && hasSQLSourceTag(sql)
	var ends []int
	if scanSources {
		ends = make([]int, len(fragments))
	}
	sources := make([]string, len(fragments))
	cursor := 0
	for i, fragment := range fragments {
		sources[i] = constant.ExternSql
		if internalSource {
			sources[i] = constant.InternalSql
		}
		if fragment.Start < cursor || !fragment.MatchesSource(sql) {
			return nil, moerr.NewInternalError(ctx, "SQL fragment is not in its input")
		}
		cursor = fragment.End
		if scanSources {
			ends[i] = cursor
		}
	}
	if !scanSources {
		return sources, nil
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sqlMode))
	defer mysql.PutScanner(scanner)
	i := 0
	previousToken := 0
	for {
		token, comment := scanSQLSourceToken(scanner, &previousToken)
		if token == mysql.COMMENT {
			start := scanner.Pos - len(comment)
			for i < len(ends) && start >= ends[i] {
				i++
			}
			if i < len(sources) {
				sources[i] = sourceWithComment(sources[i], comment)
			}
		}
		if token == 0 || token == mysql.EofChar() || token == mysql.LEX_ERROR {
			return sources, nil
		}
	}
}

// Parse failures have no executable AST boundaries. Keep diagnostic text and
// provenance paired using lexical delimiters; never infer markers beyond a
// lexical failure. These entries are for recording only, not execution.
func (ui *UserInput) parseErrorRecords(ses FeSession) ([]string, []string) {
	sql := ui.getSql()
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sessionSQLModeForParser(ses)))
	defer mysql.PutScanner(scanner)
	var records, sources []string
	start := 0
	source := constant.ExternSql
	previousToken := 0
	appendRecord := func(end int) {
		records = append(records, strings.Join(parsers.HandleSqlForRecord(sql[start:end]), ";"))
		sources = append(sources, source)
	}
	for {
		token, comment := scanSQLSourceToken(scanner, &previousToken)
		switch token {
		case mysql.COMMENT:
			source = sourceWithComment(source, comment)
		case ';':
			appendRecord(scanner.Pos - 1)
			start, source = scanner.Pos, constant.ExternSql
		case 0, mysql.LEX_ERROR:
			if start < len(sql) || len(records) == 0 {
				appendRecord(len(sql))
			}
			// Apply internal protection without publishing diagnostic slots on ui.
			diagnostic := *ui
			diagnostic.setSqlSourceTypes(ses, sources)
			return records, diagnostic.sqlSourceType
		}
	}
}

func (ui *UserInput) getSqlSourceType(i int) string {
	sqlType := constant.ExternSql
	if i < len(ui.sqlSourceType) {
		sqlType = ui.sqlSourceType[i]
	}
	return sqlType
}

const (
	issue3482SqlPrefix    = "load data local infile"
	issue3482SqlPrefixLen = len(issue3482SqlPrefix)
)

// !!!NOTE!!! For debug
// https://github.com/matrixorigin/MO-Cloud/issues/3482
// TODO: remove it in the future
func (ui *UserInput) isIssue3482Sql() bool {
	if ui == nil {
		return false
	}
	sql := ui.getSql()
	sqlLen := len(sql)
	if sqlLen <= issue3482SqlPrefixLen {
		return false
	}
	return strings.HasPrefix(strings.ToLower(sql), issue3482SqlPrefix)
}

func unboxExprStr(ctx context.Context, expr tree.Expr) (string, error) {
	if e, ok := expr.(*tree.NumVal); ok && e.ValType == tree.P_char {
		return e.String(), nil
	}
	return "", moerr.NewInternalError(ctx, "invalid expr type")
}

type strParamBinder struct {
	ctx    context.Context
	params *vector.Vector
	err    error
}

func (b *strParamBinder) bind(e tree.Expr) string {
	if b.err != nil {
		return ""
	}

	switch val := e.(type) {
	case *tree.NumVal:
		return val.String()
	case *tree.ParamExpr:
		return b.params.GetStringAt(val.Offset - 1)
	default:
		b.err = moerr.NewInternalErrorf(b.ctx, "invalid params type %T", e)
		return ""
	}
}

func (b *strParamBinder) bindIdentStr(ident *tree.AccountIdentified) string {
	if b.err != nil {
		return ""
	}

	switch ident.Typ {
	case tree.AccountIdentifiedByPassword,
		tree.AccountIdentifiedWithSSL:
		return b.bind(ident.Str)
	default:
		return ""
	}
}

func resetBits(t *uint32, val uint32) {
	if t == nil {
		return
	}
	*t = val
}

func setBits(t *uint32, bit uint32) {
	if t == nil {
		return
	}
	*t |= bit
}

func clearBits(t *uint32, bit uint32) {
	if t == nil {
		return
	}
	*t &= ^bit
}

func bitsIsSet(t uint32, bit uint32) bool {
	return t&bit != 0
}

func attachValue(ctx context.Context, key, val any) context.Context {
	if ctx == nil {
		panic("context is nil")
	}

	return context.WithValue(ctx, key, val)
}

const KeySep = objectkey.Separator

func genKey(dbName, tblName string) string {
	return objectkey.Encode(dbName, tblName)
}

func normalizeViewDependencyKey(key string) (string, error) {
	databaseName, viewName, _, err := plan2.ParseViewDependencyKey(key)
	if err != nil {
		return "", err
	}
	return genKey(databaseName, viewName), nil
}

func splitKey(key string) (string, string) {
	return objectkey.Decode(key)
}

type toposort struct {
	next map[string][]string
}

func (g *toposort) addVertex(v string) {
	if _, ok := g.next[v]; ok {
		return
	}
	g.next[v] = make([]string, 0)
}

func (g *toposort) addEdge(from, to string) {
	if _, ok := g.next[from]; !ok {
		g.next[from] = make([]string, 0)
	}
	g.next[from] = append(g.next[from], to)
}

func (g *toposort) sort() (ans []string, err error) {
	inDegree := make(map[string]uint)
	for u := range g.next {
		inDegree[u] = 0
	}
	for _, nextVertices := range g.next {
		for _, v := range nextVertices {
			inDegree[v] += 1
		}
	}

	var noPreVertices []string
	for v, deg := range inDegree {
		if deg == 0 {
			noPreVertices = append(noPreVertices, v)
		}
	}

	for len(noPreVertices) > 0 {
		// find vertex whose inDegree = 0
		v := noPreVertices[0]
		noPreVertices = noPreVertices[1:]
		ans = append(ans, v)

		// update the next vertices from v
		for _, to := range g.next[v] {
			inDegree[to] -= 1
			if inDegree[to] == 0 {
				noPreVertices = append(noPreVertices, to)
			}
		}
	}

	if len(ans) != len(inDegree) {
		err = moerr.NewInternalErrorNoCtx("There is a cycle in dependency graph")
	}
	return
}

func ToRequest(payload []byte) *Request {
	req := &Request{
		cmd:  CommandType(payload[0]),
		data: payload[1:],
	}

	return req
}

// CancelCheck checks if the given context has been canceled.
// If the context is canceled, it returns the context's error.
func CancelCheck(Ctx context.Context) error {
	select {
	case <-Ctx.Done():
		return Ctx.Err()
	default:
		return nil
	}
}

func checkMoreResultSet(status uint16, isLastStmt bool) uint16 {
	if !isLastStmt {
		status |= SERVER_MORE_RESULTS_EXISTS
	}
	return status
}

func Copy[T any](src []T) []T {
	if src == nil {
		return nil
	}
	if len(src) == 0 {
		return []T{}
	}
	dst := make([]T, len(src))
	copy(dst, src)
	return dst
}

func hashString(s string) string {
	hash := sha256.New()
	hash.Write(commonutil.UnsafeStringToBytes(s))
	hashBytes := hash.Sum(nil)
	return hex.EncodeToString(hashBytes)
}

func colDef2MysqlColumn(ctx context.Context, col *plan.ColDef) (*MysqlColumn, error) {
	var err error
	c := new(MysqlColumn)
	c.SetName(col.Name)
	c.SetOrgName(col.GetOriginCaseName())
	c.SetTable(col.TblName)
	orgTable := col.OriginTblName
	if orgTable == "" {
		orgTable = col.TblName
	}
	c.SetOrgTable(orgTable)
	c.SetAutoIncr(col.Typ.AutoIncr)
	c.SetSchema(col.DbName)
	typ, err := types.TypeFromPlan(col.Typ)
	if err != nil {
		return nil, err
	}
	// Result columns of an attributed DECIMAL carry the catalog numeric
	// attribute mask in the plan type (#30940). The UNSIGNED flag must be
	// installed before setMysqlColumnTypeInfo so the DECIMAL display length
	// follows MySQL's unsigned form (mysqlDecimalDisplayLength signed=false);
	// ZEROFILL additionally sets the protocol flag and the render pad digits.
	// Derived expressions carry mask zero and keep the plain signed metadata.
	if mask := col.Typ.GetNumericAttributes(); mask != 0 && typ.IsDecimal() {
		c.SetSigned(false)
		if mask&types.NumericAttributeZerofill != 0 {
			c.SetFlag(c.Flag() | uint16(defines.ZEROFILL_FLAG))
			if digits := typ.Width - typ.Scale; digits > 0 {
				c.zerofillPadIntDigits = digits
			}
		}
	}
	if err = setMysqlColumnTypeInfo(ctx, typ, c); err != nil {
		return nil, err
	}
	if col.EnumSetResultType != nil && typ.Oid.IsMySQLString() {
		if err = setEnumSetResultMetadata(ctx, col.EnumSetResultType, typ.Charset, c); err != nil {
			return nil, err
		}
	}
	if typ.Oid == types.T_blob && typ.Width == 0 && col.OriginTblName != "" {
		// A directly selected table BLOB has MySQL's regular BLOB capacity.
		// Width-less computed BLOB expressions keep the conservative upper bound
		// installed by setMysqlColumnTypeInfo instead.
		c.SetLength(math.MaxUint16)
	}
	setColFlag(c, col)
	if presentation := col.IntegerResultPresentation; presentation != nil && (typ.Oid == types.T_int64 || typ.Oid == types.T_uint64) {
		c.SetLength(presentation.DisplayLength)
		c.SetDecimal(0)
	}

	// MySQL represents predicate results as numeric 0/1 values. Keep native
	// BOOLEAN columns on the dedicated BOOL path, but advertise a computed BOOL
	// result as a regular TINYINT so JDBC clients do not reinterpret the
	// metadata expression as a Java Boolean. The planner carries this decision
	// independently from origin/key metadata, which can be lost across DISTINCT
	// and set operations.
	if isComputedBooleanResult(col) {
		tiny := defines.MYSQL_TYPE_TINY
		c.SetLength(tiny.GetLength(0))
	}

	// For TIMESTAMPADD function compatibility with MySQL:
	// GetResultColumnsFromPlan sets the return type based on input type and unit:
	// - DATE input + date unit → DATE type (MYSQL_TYPE_DATE)
	// - DATE input + time unit → DATETIME type (MYSQL_TYPE_DATETIME)
	// - DATETIME input → DATETIME type (MYSQL_TYPE_DATETIME)

	convertMysqlTextTypeToBlobType(c)
	return c, nil
}

func isComputedBooleanResult(col *plan.ColDef) bool {
	if col == nil || types.T(col.Typ.Id) != types.T_bool {
		return false
	}
	switch col.ResultColumnKind {
	case plan.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED:
		return true
	case plan.ResultColumnKind_RESULT_COLUMN_KIND_STORED:
		return false
	default:
		// Keep the legacy fallback for plans produced before result-column
		// provenance was serialized.
		return col.OriginName == "" && col.OriginTblName == "" && col.TblName == ""
	}
}

// isLegal checks if the sqls are legal parsed by the mo parser.
// if there is at least one sql can be parsed, it returns true
func isLegal(name string, sqls []string) bool {
	name = strings.TrimSpace(name)
	if len(name) == 0 || len(sqls) == 0 {
		return false
	}
	for _, sql := range sqls {
		if len(sql) == 0 {
			return false
		}
	}
	yes := false
	for _, sql := range sqls {
		_, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
		if err != nil {
			continue
		}
		yes = true
		break
	}
	return yes
}

// hasSpecialChars checks the string have special characters (','  '.'  ':' '`')
func hasSpecialChars(s string) bool {
	return strings.ContainsAny(s, ",.:`")
}

/*
accountNameIsLegal checks the account name legal or not.
rule:

	if create account name or create account `name` can succeed,
	it is legal.

	it means all most all string can be legal.
*/
func accountNameIsLegal(name string) bool {
	if hasSpecialChars(name) {
		return false
	}
	name = strings.TrimSpace(name)
	createAccountSqls := []string{
		"create account " + name + " ADMIN_NAME 'admin' IDENTIFIED BY '111'",
		"create account `" + name + "` ADMIN_NAME 'admin' IDENTIFIED BY '111'",
	}
	return isLegal(name, createAccountSqls)
}

// replaceStr replaces s[start:end] by s2
func replaceStr(s string, start, end int, s2 string) string {
	if start >= end || start < 0 || end < 0 {
		return s
	}
	if end <= len(s) {
		return s[:start] + s2 + s[end:]
	}
	return s
}

func buildTableDefFromMoColumns(ctx context.Context, accountId uint64, dbName, table string, ses FeSession) (*plan.TableDef, error) {
	bh := NewShareTxnBackgroundExec(ctx, ses, false)
	defer bh.Close()
	var (
		sql     string
		erArray []ExecResult
		err     error
	)

	sql, err = getTableColumnDefSql(accountId, dbName, table)
	if err != nil {
		return nil, err
	}

	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	if !execResultArrayHasData(erArray) {
		return nil, moerr.NewNoSuchTable(ctx, dbName, table)
	}

	// LIMIT 0 may skip loading a base table's complete engine definition, but
	// View columns in mo_columns are only a creation-time snapshot. Return the
	// kind, not those columns, so the planner takes the normal View binding path.
	kind, err := erArray[0].GetString(ctx, 0, 7)
	if err != nil {
		return nil, err
	}
	if kind == catalog.SystemViewRel {
		return &plan.TableDef{Name: table, DbName: dbName, TableType: kind}, nil
	}
	cols, err := extractTableDefColumns(erArray, ctx, dbName, table)
	if err != nil {
		return nil, err
	}

	tableID, err := erArray[0].GetUint64(ctx, 0, 8)
	if err != nil {
		return nil, err
	}
	version, err := erArray[0].GetUint64(ctx, 0, 9)
	if err != nil {
		return nil, err
	}
	databaseID, err := erArray[0].GetUint64(ctx, 0, 10)
	if err != nil {
		return nil, err
	}
	return &plan.TableDef{
		Name:      table,
		DbName:    dbName,
		Cols:      cols,
		TableType: kind,
		TblId:     tableID,
		DbId:      databaseID,
		Version:   uint32(version),
	}, nil
}

func extractTableDefColumns(erArray []ExecResult, ctx context.Context, dbName, table string) ([]*plan.ColDef, error) {
	cols := make([]*plan.ColDef, 0)
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			colName, err := result.GetString(ctx, i, 0)
			if err != nil {
				return nil, err
			}

			colType, err := result.GetString(ctx, i, 1)
			if err != nil {
				return nil, err
			}

			typ := new(types.Type)
			err = typ.Unmarshal([]byte(colType))
			if err != nil {
				return nil, err
			}

			colNum, err := result.GetUint64(ctx, i, 2)
			if err != nil {
				return nil, err
			}

			attDefault, err := result.GetString(ctx, i, 4)
			if err != nil {
				return nil, err
			}
			def := new(plan.Default)
			err = types.Decode([]byte(attDefault), def)
			if err != nil {
				return nil, err
			}

			isHidden, err := result.GetInt64(ctx, i, 6)
			if err != nil {
				return nil, err
			}

			cols = append(cols, &plan.ColDef{
				TblName:    table,
				DbName:     dbName,
				ColId:      colNum,
				Name:       strings.ToLower(colName),
				OriginName: colName,
				Hidden:     isHidden == 1,
				Typ: plan.Type{
					Id:               int32(typ.Oid),
					Width:            typ.Width,
					Scale:            typ.Scale,
					Charset:          uint32(typ.Charset),
					CollationVersion: uint32(typ.CollationVersion),
					Table:            table,
					NotNullable:      !def.NullAbility,
				},
				Default: def,
			})
		}
	}
	return cols, nil
}

var _ Allocator = new(LeakCheckAllocator)

const (
	leakCheckAllocatorModeNormal = iota
	leakCheckAllocatorModeAllocReturnErr
	leakCheckAllocatorModeAllocPanic
)

type LeakCheckAllocator struct {
	sync.Mutex
	allocated uint64
	freed     uint64
	records   map[unsafe.Pointer]int
	mod       int
}

func NewLeakCheckAllocator() *LeakCheckAllocator {
	return &LeakCheckAllocator{
		records: make(map[unsafe.Pointer]int),
	}
}

func (lca *LeakCheckAllocator) Alloc(capacity int) ([]byte, error) {
	lca.Lock()
	defer lca.Unlock()
	if lca.mod == leakCheckAllocatorModeAllocReturnErr {
		return nil, moerr.NewInternalErrorNoCtx("leak check allocator returns eror")
	} else if lca.mod == leakCheckAllocatorModeAllocPanic {
		panic("leak check allocator panic")
	}
	buf := make([]byte, capacity)
	lca.allocated += uint64(len(buf))
	lca.records[unsafe.Pointer(&buf[0])] = capacity
	return buf, nil
}

func (lca *LeakCheckAllocator) Free(bytes []byte) {
	if len(bytes) == 0 {
		return
	}
	lca.Lock()
	defer lca.Unlock()
	if _, ok := lca.records[unsafe.Pointer(&bytes[0])]; ok {
		delete(lca.records, unsafe.Pointer(&bytes[0]))
	} else {
		panic(fmt.Sprintf("no such ptr %v", unsafe.Pointer(&bytes[0])))
	}
	lca.freed += uint64(len(bytes))
}

func (lca *LeakCheckAllocator) CheckBalance() bool {
	lca.Lock()
	defer lca.Unlock()
	return lca.allocated == lca.freed && len(lca.records) == 0
}
