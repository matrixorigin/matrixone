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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/objectkey"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	mo_config "github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/debug/goroutine"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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
		MongoDB: *mo_config.NewMongoDBParameters(),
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

// WildcardMatch implements wildcard pattern match algorithm.
// pattern and target are ascii characters
// TODO: add \_ and \%
func WildcardMatch(pattern, target string) bool {
	var p = 0
	var t = 0
	var positionOfPercentPlusOne int = -1
	var positionOfTargetEncounterPercent int = -1
	plen := len(pattern)
	tlen := len(target)
	for t < tlen {
		//%
		if p < plen && pattern[p] == '%' {
			p++
			positionOfPercentPlusOne = p
			if p >= plen {
				//pattern end with %
				return true
			}
			//means % matches empty
			positionOfTargetEncounterPercent = t
		} else if p < plen && (pattern[p] == '_' || pattern[p] == target[t]) { //match or _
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
	return getExprValueWithPrepareMode(e, ses, execCtx, false, isBin...)
}

func getExprValueWithPrepareMode(
	e tree.Expr,
	ses *Session,
	execCtx *ExecCtx,
	preparedExpression bool,
	isBin ...*bool,
) (interface{}, error) {
	return getExprValueWithPrepareMeta(e, ses, execCtx, preparedExpression, nil, isBin...)
}

func getExprValueWithPrepareMeta(
	e tree.Expr,
	ses *Session,
	execCtx *ExecCtx,
	preparedExpression bool,
	valueType *types.Type,
	isBin ...*bool,
) (interface{}, error) {
	/*
		CORNER CASE:
			SET character_set_results = utf8; // e = tree.UnresolvedName{'utf8'}.

			tree.UnresolvedName{'utf8'} can not be resolved as the column of some table.
	*/
	switch v := e.(type) {
	case *tree.UnresolvedName:
		// set @a = on, type of a is bool.
		if len(isBin) > 0 {
			*isBin[0] = false
		}
		if valueType != nil {
			*valueType = types.T_text.ToType()
		}
		return v.ColName(), nil
	}

	return evalScalarExpression(e, ses, execCtx, preparedExpression, scalarValue, valueType, isBin...)
}

type scalarExpressionMode uint8

const (
	scalarValue scalarExpressionMode = iota
	scalarDiscard
	scalarCheckReadOnly
)

// evalScalarExpression uses SELECT semantics for scalar expressions, including
// subquery privileges. The SET-only bare name handling stays with its caller.
func evalScalarExpression(
	e tree.Expr,
	ses *Session,
	execCtx *ExecCtx,
	preparedExpression bool,
	mode scalarExpressionMode,
	valueType *types.Type,
	isBin ...*bool,
) (interface{}, error) {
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

	// SET expressions can read tables through scalar subqueries. Apply the
	// active role rules to the generated SELECT before executing it.
	if err := applyRoleRulesToSetExpression(execCtx, ses, compositedSelect, e, preparedExpression); err != nil {
		return nil, err
	}

	_, isDo := execCtx.stmt.(*tree.Do)
	tempExecCtx := ExecCtx{
		reqCtx:            execCtx.reqCtx,
		ses:               ses,
		remapDb:           execCtx.remapDb,
		setVariables:      execCtx.setVariables,
		statementUnixTime: execCtx.statementUnixTime,
	}
	if preparedExpression && execCtx.prepareStmt != nil {
		// An unqualified table in this derived SELECT belongs to the
		// database in effect at PREPARE, even after USE.
		compiler := ses.GetTxnCompileCtx()
		defer compiler.SetDatabase(compiler.GetDatabase())
		compiler.SetDatabase(execCtx.prepareStmt.defaultDatabase)
		// Both the read-only check and doComQuery bind the compiler to
		// tempExecCtx through result type inference. Keep the parent
		// statement's marker ordinals when evaluating one assignment.
		if domains := execCtx.prepareStmt.setParamDomains; len(domains) != 0 {
			tempExecCtx.reqCtx = plan2.WithSetParameterDomains(tempExecCtx.reqCtx, domains)
		}
		tempExecCtx.remapDb = execCtx.prepareStmt.remapDb
		tempExecCtx.boundUserVariableTypes = execCtx.prepareStmt.userVariableTypes
		if types, changed := preparedVariableTypes(ses, tempExecCtx.boundUserVariableTypes); changed {
			tempExecCtx.boundUserVariableTypes = types
		}
	}
	tempExecCtx.inheritAuthorizationSnapshot(execCtx)
	defer func() {
		tempExecCtx.Close()
		ses.GetTxnCompileCtx().SetExecCtx(execCtx)
	}()
	if mode == scalarCheckReadOnly {
		// Resolve lock targets in the same database and parameter context as
		// execution. Planning alone must not consume a pending access mode.
		tempExecCtx.proc = ses.GetProc()
		tempExecCtx.input = &UserInput{isSetExpression: true, isPreparedExpression: preparedExpression}
		compiler := ses.GetTxnCompileCtx()
		compiler.SetExecCtx(&tempExecCtx)
		p, err := buildPlanWithPrepareMode(tempExecCtx.reqCtx, ses, compiler, compositedSelect, preparedExpression)
		if err != nil {
			return nil, err
		}
		return nil, checkTransactionPlan(tempExecCtx.reqCtx, ses, nil, compositedSelect, p)
	}

	output := discardExpressionResult
	if mode == scalarValue {
		ses.ClearResultBatches()
		defer ses.ClearResultBatches()
		output = batchFetcher
	}

	err = executeStmtInSameSession(
		tempExecCtx.reqCtx, ses, &tempExecCtx, compositedSelect, preparedExpression, isDo, output)
	if err != nil || mode == scalarDiscard {
		return nil, err
	}

	batches := ses.GetResultBatches()
	if len(batches) == 0 {
		return nil, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s does not generate a value", e.String())
	}

	if batches[0].VectorCount() > 1 {
		return nil, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s generates multi columns value", e.String())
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
			return nil, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s generates multi rows value", e.String())
		}
		if resultVec == nil && b.GetVector(0).Length() != 0 {
			resultVec = b.GetVector(0)
		}
	}

	if resultVec == nil {
		return nil, moerr.NewInternalErrorf(execCtx.reqCtx, "the expr %s does not generate a value", e.String())
	}

	// Some NULL results can lose their logical type in the pipeline.
	var planExpr *plan.Expr
	oid := resultVec.GetType().Oid
	if valueType != nil && (resultVec.IsConstNull() || resultVec.GetNulls().Contains(0)) {
		planExpr, err = plan2.BindSetVariableResultType(
			e, ses.GetTxnCompileCtx(), preparedExpression)
		if err != nil {
			return nil, err
		}
	}

	if len(isBin) > 0 {
		*isBin[0] = resultVec.GetIsBin()
	}
	value, err := getValueFromVector(execCtx.reqCtx, resultVec, effectiveSetTimeZone(execCtx, ses))

	if err == nil && valueType != nil {
		var logicalType *types.Type
		if value == nil && planExpr != nil {
			typ := vector.ProtoTypeToType(planExpr.Typ)
			if !preparedExpression || oid == types.T_any || (oid == types.T_text && typ.Oid != types.T_text) {
				logicalType = &typ
			}
		}
		*valueType = userVariableResultType(value, resultVec, logicalType)
	}
	return value, err
}

// Use the result vector's SQL metadata, not the display value's Go type.
func userVariableResultType(value any, vec *vector.Vector, logicalNullType *types.Type) types.Type {
	kind := vec.GetPrepareParamKind()
	if kind == vector.PrepareParamNone {
		kind = prepareParamKindFromType(vec.GetType().Oid)
	}
	resultType := *vec.GetType()
	typ := userVariableValueType(value, kind, vec.GetIsBin(), resultType)
	if typ.Oid.IsMySQLString() && resultType.Oid == types.T_varchar && resultType.Charset == types.CharsetBinary {
		// CHAR is VARCHAR with a binary charset. Rebinding it as TEXT would
		// insert an implicit VARCHAR cast that can lose the charset.
		typ = resultType
	}
	if logicalNullType != nil {
		typ = *logicalNullType
	}
	if kind.IsString() && typ.Oid != types.T_any {
		typ.Charset = vec.GetType().Charset
		if vec.GetIsBin() || kind == vector.PrepareParamBinaryString {
			typ.Charset = types.CharsetBinary
		}
	}
	return typ
}

// only support single value and unary minus
func GetSimpleExprValue(ctx context.Context, e tree.Expr, feSes FeSession) (interface{}, error) {
	return getSimpleExprValue(ctx, e, feSes, nil, true)
}

// GetSimpleExprValueStrict evaluates a scalar expression without SET's
// bare-identifier-to-string fallback (used by procedure DO statements).
func GetSimpleExprValueStrict(ctx context.Context, e tree.Expr, feSes FeSession) (interface{}, error) {
	return getSimpleExprValue(ctx, e, feSes, nil, false)
}

// GetSimpleExprValueWithType evaluates an expression after coercing it to the
// supplied assignment target. This preserves declared stored-procedure types
// even when their runtime representation is a Go string (for example DECIMAL).
func GetSimpleExprValueWithType(ctx context.Context, e tree.Expr, feSes FeSession, targetType plan.Type) (interface{}, error) {
	return getSimpleExprValue(ctx, e, feSes, &targetType, true)
}

func getSimpleExprValue(ctx context.Context, e tree.Expr, feSes FeSession, targetType *plan.Type, allowUnresolvedString bool) (interface{}, error) {
	var planExpr *plan.Expr
	if v, ok := e.(*tree.UnresolvedName); ok && allowUnresolvedString && !storedProcedureVariableExists(ctx, v.ColName()) {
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

	return evalSimplePlanExpr(ctx, planExpr, feSes, targetType, nil)
}

func evalSimplePlanExpr(ctx context.Context, planExpr *plan.Expr, feSes FeSession, targetType *plan.Type, input *batch.Batch) (interface{}, error) {
	if targetType != nil {
		var err error
		planExpr, err = plan2.MakePlan2AssignmentCastExpr(ctx, planExpr, *targetType)
		if err != nil {
			return nil, err
		}
	}

	if compile.ExprHasFunction(planExpr, sequenceMutator) && readOnlyTxn(feSes) {
		return nil, moerr.NewCantExecuteInReadOnlyTransaction(ctx)
	}
	txnCompileCtx := feSes.GetTxnCompileCtx()
	// set @a = 'on', type of a is bool. And mo cast rule does not fit set variable rule so delay to convert type.
	// Here the evalExpr may execute some function that needs engine.Engine.
	txnCompileCtx.GetProcess().ReplaceTopCtx(
		attachValue(txnCompileCtx.GetProcess().GetTopContext(),
			defines.EngineKey{},
			feSes.GetTxnHandler().GetStorage()))

	var (
		vec  *vector.Vector
		free func()
		err  error
	)
	if input == nil {
		vec, free, err = colexec.GetReadonlyResultFromNoColumnExpression(txnCompileCtx.GetProcess(), planExpr)
	} else {
		vec, free, err = colexec.GetReadonlyResultFromExpression(txnCompileCtx.GetProcess(), planExpr, []*batch.Batch{input})
	}
	if err != nil {
		return nil, err
	}
	defer free()
	// A stored procedure rebinds values through their declared SQL types.
	// Retain fractional seconds and the actual SET bitmap. A displayed
	// SET can lose empty or duplicate members even in the same domain.
	if targetType != nil && !vec.IsNull(0) {
		switch vec.GetType().Oid {
		case types.T_time:
			return vector.GetFixedAtNoTypeCheck[types.Time](vec, 0).String2(targetType.Scale), nil
		case types.T_datetime:
			return vector.GetFixedAtNoTypeCheck[types.Datetime](vec, 0).String2(targetType.Scale), nil
		case types.T_enum:
			if targetType.Enumvalues != "" {
				members, err := types.DecodeEnumMembers(targetType.Enumvalues, targetType.EnumEncoding)
				if err != nil {
					return nil, err
				}
				return members.Value(vector.GetFixedAtNoTypeCheck[types.Enum](vec, 0))
			}
		}
	}
	return getValueFromVector(ctx, vec, effectiveSetTimeZone(txnCompileCtx.execCtx, feSes))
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
	name = sqlcompat.ToLower(name)
	for i := len(*scopes) - 1; i >= 0; i-- {
		if _, ok := (*scopes)[i][name]; ok {
			return true
		}
	}
	return false
}

func effectiveSetTimeZone(execCtx *ExecCtx, feSes FeSession) *time.Location {
	if execCtx != nil && execCtx.setVariables != nil && execCtx.setVariables.timeZone != nil {
		return execCtx.setVariables.timeZone
	}
	return feSes.GetTimeZone()
}

func getValueFromVector(ctx context.Context, vec *vector.Vector, tz *time.Location) (interface{}, error) {
	if vec.IsConstNull() || vec.GetNulls().Contains(0) {
		return nil, nil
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
	case types.T_float64:
		return vector.MustFixedColNoTypeCheck[float64](vec)[0], nil
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_text, types.T_blob, types.T_datalink:
		return vec.GetStringAt(0), nil
	case types.T_array_float32:
		return slices.Clone(vector.GetArrayAt[float32](vec, 0)), nil
	case types.T_array_float64:
		return slices.Clone(vector.GetArrayAt[float64](vec, 0)), nil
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
		return val.Format(vec.GetType().Scale), nil
	case types.T_decimal128:
		val := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, 0)
		return val.Format(vec.GetType().Scale), nil
	case types.T_decimal256:
		val := vector.GetFixedAtNoTypeCheck[types.Decimal256](vec, 0)
		return val.Format(vec.GetType().Scale), nil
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
		return val.String(), nil
	case types.T_datetime:
		val := vector.MustFixedColNoTypeCheck[types.Datetime](vec)[0]
		return val.String(), nil
	case types.T_timestamp:
		val := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)[0]
		return val.String2(tz, vec.GetType().Scale), nil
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
	} else {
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
func isPositionedParseError(err error) bool {
	var posVal mysql.PositionedErr
	if errors.As(err, &posVal) {
		return true
	}
	var posPtr *mysql.PositionedErr
	return errors.As(err, &posPtr) && posPtr != nil
}

func mysqlWireErrorCode(err *moerr.Error) uint16 {
	if err.ErrorCode() == moerr.ErrFileAlreadyExists {
		return moerr.ER_FILE_EXISTS_ERROR
	}
	if err.MySQLCode() != moerr.ER_UNKNOWN_ERROR {
		return err.MySQLCode()
	}
	return err.ErrorCode()
}

func RewriteError(err error, username string) (uint16, string, string) {
	if err == nil {
		return moerr.ER_INTERNAL_ERROR, "", ""
	}
	var errorCode uint16
	var sqlState string
	var msg string

	if isPositionedParseError(err) {
		return moerr.ER_PARSE_ERROR, "42000", err.Error()
	}
	// A quoted object name (for example, 'suspended') is not a login error.
	var diagnostic *moerr.Error
	if errors.As(err, &diagnostic) && (diagnostic.ErrorCode() == moerr.ErrParseError ||
		diagnostic.MySQLCode() == moerr.ER_CANNOT_USER || diagnostic.MySQLCode() == moerr.ER_SP_DOES_NOT_EXIST ||
		diagnostic.MySQLCode() == moerr.ER_DBACCESS_DENIED_ERROR) {
		return diagnostic.MySQLCode(), diagnostic.SqlState(), err.Error()
	}

	errMsg := strings.ToLower(err.Error())
	if needConvertedToAccessDeniedError(errMsg) {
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
		var moErr *moerr.Error
		if errors.As(err, &moErr) {
			errorCode = mysqlWireErrorCode(moErr)
			msg = err.Error()
			sqlState = moErr.SqlState()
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

// makeExecuteSql appends the PREPARE sql and its values of parameters for the EXECUTE statement.
// Format 1: execute ... using ...
// execute.... // prepare stmt1 from .... ; set var1 = val1 ; set var2 = val2 ;
// Format 2: COM_STMT_EXECUTE
// execute.... // prepare stmt1 from .... ; param0 ; param1 ...
func makeExecuteSql(ctx context.Context, ses *Session, stmt tree.Statement, binExec bool, prepareName string) string {
	if ses == nil || stmt == nil {
		return ""
	}
	isExec := false
	name := ""
	var Variables []*tree.VarExpr
	if binExec {
		isExec = true
		name = prepareName
	} else if t, ok := stmt.(*tree.Execute); ok {
		isExec = true
		name = string(t.Name)
		Variables = t.Variables
	}
	preSql := ""
	bb := &strings.Builder{}
	//fill prepare parameters
	if isExec {
		prepareStmt, err := ses.GetPrepareStmt(ctx, name)
		if err != nil || prepareStmt == nil {
			return ""
		}
		preSql = strings.TrimSpace(prepareStmt.Sql)
		bb.WriteString(preSql)
		bb.WriteString(" ; ")
		if len(Variables) != 0 {
			//for EXECUTE ... USING statement. append variables if there is.
			//get SET VAR sql
			setVarSqls := make([]string, len(Variables))
			for i, v := range Variables {
				userVal, err := ses.GetUserDefinedVar(v.Name)
				if err == nil && userVal != nil && len(userVal.Sql) != 0 {
					setVarSqls[i] = userVal.Sql
				}
			}
			bb.WriteString(strings.Join(setVarSqls, " ; "))
		} else if prepareStmt.params != nil {
			//for COM_STMT_EXECUTE
			//get value of parameters
			paramCnt := prepareStmt.params.Length()
			paramValues := make([]string, paramCnt)
			vs := vector.MustFixedColNoTypeCheck[types.Varlena](prepareStmt.params)
			for i := 0; i < paramCnt; i++ {
				isNull := prepareStmt.params.GetNulls().Contains(uint64(i))
				if isNull {
					paramValues[i] = "NULL"
				} else {
					paramValues[i] = vs[i].UnsafeGetString(prepareStmt.params.GetArea())
				}
			}
			bb.WriteString(strings.Join(paramValues, " ; "))
		}
	}
	return bb.String()
}

func convertRowsIntoBatch(pool *mpool.MPool, cols []Column, rows [][]any) (*batch.Batch, *plan.ResultColDef, error) {
	planColDefs, colTyps, colNames, err := mysqlColDef2PlanResultColDef(cols)
	if err != nil {
		return nil, nil, err
	}
	//1. make vector type
	bat := batch.New(colNames)
	//2. make batch
	cnt := len(rows)
	bat.SetRowCount(cnt)
	for colIndex, typ := range colTyps {
		bat.Vecs[colIndex] = vector.NewVec(typ)
		nsp := nulls.NewWithSize(cnt)

		switch typ.Oid {
		case types.T_varchar:
			for rowIdx, row := range rows {
				var val string
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					strVal, ok := row[colIndex].(string)
					if ok {
						val = strVal
					} else {
						val = fmt.Sprintf("%v", row[colIndex])
					}
				}
				err := vector.AppendBytes(bat.Vecs[colIndex], []byte(val), false, pool)
				if err != nil {
					return nil, nil, err
				}
			}

		case types.T_text:
			for rowIdx, row := range rows {
				var val string
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					strVal, ok := row[colIndex].(string)
					if ok {
						val = strVal
					} else {
						val = fmt.Sprintf("%v", row[colIndex])
					}
				}

				err := vector.AppendBytes(bat.Vecs[colIndex], []byte(val), false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_int8:
			err = appendResultIntegerColumn[int8](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_uint8:
			err = appendResultIntegerColumn[uint8](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_int16:
			err = appendResultIntegerColumn[int16](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_uint16:
			err = appendResultIntegerColumn[uint16](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_year:
			for rowIdx, row := range rows {
				var val types.MoYear
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					val = row[colIndex].(types.MoYear)
				}

				err := vector.AppendFixed[types.MoYear](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_int32:
			err = appendResultIntegerColumn[int32](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_uint32:
			err = appendResultIntegerColumn[uint32](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_int64:
			err = appendResultIntegerColumn[int64](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_uint64:
			err = appendResultIntegerColumn[uint64](bat.Vecs[colIndex], rows, colIndex, nsp, pool)
		case types.T_float64:
			for rowIdx, row := range rows {
				var val float64
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					val = row[colIndex].(float64)
				}

				err := vector.AppendFixed[float64](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_float32:
			for rowIdx, row := range rows {
				var val float32
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					val = row[colIndex].(float32)
				}

				err := vector.AppendFixed[float32](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_date:
			for rowIdx, row := range rows {
				var val types.Date
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					val = row[colIndex].(types.Date)
				}

				err := vector.AppendFixed[types.Date](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_time:
			for rowIdx, row := range rows {
				var val types.Time
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					val = row[colIndex].(types.Time)
				}

				err := vector.AppendFixed[types.Time](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_datetime:
			for rowIdx, row := range rows {
				var val types.Datetime
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					val = row[colIndex].(types.Datetime)
				}

				err := vector.AppendFixed[types.Datetime](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_timestamp:
			for rowIdx, row := range rows {
				var val types.Timestamp
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					timeStampRowVal := row[colIndex]
					switch v := timeStampRowVal.(type) {
					case types.Timestamp:
						val = v
					case string:
						val, err = types.ParseTimestamp(time.Local, v, typ.Scale)
						if err != nil {
							return nil, nil, err
						}
					default:
						return nil, nil, moerr.NewInternalErrorNoCtxf("%v can't convert to timestamp type", v)
					}
				}
				err := vector.AppendFixed[types.Timestamp](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_decimal64:
			for rowIdx, row := range rows {
				var val types.Decimal64
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else if val, err = getDecimal64FromRowValue(row[colIndex], typ); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Decimal64](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_decimal128:
			for rowIdx, row := range rows {
				var val types.Decimal128
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else if val, err = getDecimal128FromRowValue(row[colIndex], typ); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Decimal128](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_decimal256:
			for rowIdx, row := range rows {
				var val types.Decimal256
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else if val, err = getDecimal256FromRowValue(row[colIndex], typ); err != nil {
					return nil, nil, err
				}

				err := vector.AppendFixed[types.Decimal256](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		case types.T_enum:
			for rowIdx, row := range rows {
				var val types.Enum
				if row[colIndex] == nil {
					nsp.Add(uint64(rowIdx))
				} else {
					val = row[colIndex].(types.Enum)
				}

				err := vector.AppendFixed[types.Enum](bat.Vecs[colIndex], val, false, pool)
				if err != nil {
					return nil, nil, err
				}
			}
		default:
			return nil, nil, moerr.NewInternalErrorNoCtxf("unsupported type %d", typ.Oid)
		}

		if err != nil {
			bat.Clean(pool)
			return nil, nil, err
		}
		bat.Vecs[colIndex].SetNulls(nsp)
	}
	return bat, planColDefs, nil
}

// appendResultIntegerColumn preserves the exact integer width and signedness
// advertised by the result metadata. A mismatched producer returns a
// conversion error.
func appendResultIntegerColumn[T int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64](
	vec *vector.Vector, rows [][]any, colIndex int, nsp *nulls.Nulls, pool *mpool.MPool,
) error {
	for rowIdx, row := range rows {
		if colIndex >= len(row) {
			return moerr.NewInternalErrorNoCtxf("missing integer result column %d in row %d", colIndex, rowIdx)
		}
		var val T
		if row[colIndex] == nil {
			nsp.Add(uint64(rowIdx))
		} else {
			var ok bool
			val, ok = row[colIndex].(T)
			if !ok {
				return moerr.NewInternalErrorNoCtxf("invalid integer result column %d in row %d: expected %T, got %T", colIndex, rowIdx, val, row[colIndex])
			}
		}
		if err := vector.AppendFixed(vec, val, false, pool); err != nil {
			return err
		}
	}
	return nil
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
		switch col.ColumnType() {
		case defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_VARCHAR:
			pType = plan.Type{
				Id: int32(types.T_varchar),
			}
			tType = types.New(types.T_varchar, types.MaxVarcharLen, 0)
		case defines.MYSQL_TYPE_TEXT:
			pType = plan.Type{
				Id: int32(types.T_text),
			}
			tType = types.New(types.T_text, types.MaxVarcharLen, 0)
		case defines.MYSQL_TYPE_TINY:
			oid := types.T_int8
			if !col.IsSigned() {
				oid = types.T_uint8
			}
			pType = plan.Type{Id: int32(oid)}
			tType = types.New(oid, 0, 0)
		case defines.MYSQL_TYPE_SHORT:
			oid := types.T_int16
			if !col.IsSigned() {
				oid = types.T_uint16
			}
			pType = plan.Type{Id: int32(oid)}
			tType = types.New(oid, 0, 0)
		case defines.MYSQL_TYPE_YEAR:
			pType = plan.Type{
				Id:    int32(types.T_year),
				Width: 4,
			}
			tType = types.T_year.ToType()
		case defines.MYSQL_TYPE_LONG:
			oid := types.T_int32
			if !col.IsSigned() {
				oid = types.T_uint32
			}
			pType = plan.Type{Id: int32(oid)}
			tType = types.New(oid, 0, 0)
		case defines.MYSQL_TYPE_LONGLONG:
			oid := types.T_int64
			if !col.IsSigned() {
				oid = types.T_uint64
			}
			pType = plan.Type{Id: int32(oid)}
			tType = types.New(oid, 0, 0)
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
			pType = plan.Type{
				Id: int32(types.T_time),
			}
			tType = types.New(types.T_time, 0, 0)
		case defines.MYSQL_TYPE_DATETIME:
			pType = plan.Type{
				Id: int32(types.T_datetime),
			}
			tType = types.New(types.T_datetime, 0, 0)
		case defines.MYSQL_TYPE_TIMESTAMP:
			pType = plan.Type{
				Id: int32(types.T_timestamp),
			}
			tType = types.New(types.T_timestamp, 0, 0)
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

func setMysqlColumnTypeInfo(ctx context.Context, typ types.Type, col *MysqlColumn) error {
	if err := convertEngineTypeToMysqlType(ctx, typ.Oid, col); err != nil {
		return err
	}
	setMysqlColumnTypeMetadata(col, typ)
	setCharacter(col)
	if typ.Oid.IsMySQLString() && typ.Charset == types.CharsetBinary {
		col.SetCharset(charsetBinary)
	}
	return nil
}

const mysqlDecimalNotSpecified = 0x1f

func setMysqlColumnTypeMetadata(col *MysqlColumn, typ types.Type) {
	if typ.IsDecimal() {
		// DECIMAL display length depends on scale and signedness, not just precision.
		col.SetLength(mysqlDecimalDisplayLength(typ.Width, typ.Scale, col.IsSigned()))

	} else {
		setColLength(col, typ.Width)
	}
	// Clients use MySQL's unspecified scale when decoding binary FLOAT and DOUBLE.
	if (typ.Oid == types.T_float32 || typ.Oid == types.T_float64) &&
		(typ.Scale < 0 || typ.Width == 0 && typ.Scale == 0) {
		col.SetDecimal(mysqlDecimalNotSpecified)
		return
	}
	// Text scale can carry a charset selector. The wire decimals field is
	// reserved for numeric and temporal precision.
	switch typ.Oid {
	case types.T_char, types.T_varchar, types.T_text:
		col.SetDecimal(0)
	default:
		col.SetDecimal(typ.Scale)
	}
}

// errCodeRollbackWholeTxn denotes that the error code
// that should rollback the whole txn
var errCodeRollbackWholeTxn = map[uint16]bool{
	moerr.ErrRetryForCNRollingRestart: false,
	moerr.ErrDeadLockDetected:         false,
	moerr.ErrLockTableBindChanged:     false,
	moerr.ErrLockTableNotFound:        false,
	moerr.ErrDeadlockCheckBusy:        false,
	moerr.ErrLockConflict:             false,
	moerr.ErrRemoteLockWaitTimeout:    false,
	moerr.ErrTxnUnknown:               false,
	moerr.ErrBackendClosed:            false,
	moerr.ErrNoAvailableBackend:       false,
	moerr.ErrBackendCannotConnect:     false,
}

// sessionRollsBackTxnOnError reports whether the session has opted into
// treating this error as fatal to the whole transaction rather than to the
// statement alone.
//
// The static errCodeRollbackWholeTxn set above is infrastructure -- deadlock,
// owner-side lock timeout, a backend that went away -- failures after which the
// transaction genuinely cannot continue, and it is only eleven of the ~240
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
	me, ok := errors.AsType[*moerr.Error](inputErr)
	if !ok || me == nil {
		return false
	}
	_, rollback := errCodeRollbackWholeTxn[me.ErrorCode()]
	return rollback
}

func getRandomErrorRollbackWholeTxn() error {
	x := rand.Intn(len(errCodeRollbackWholeTxn))
	arr := make([]uint16, 0, len(errCodeRollbackWholeTxn))
	for k := range errCodeRollbackWholeTxn {
		arr = append(arr, k)
	}
	return newErrorRollbackWholeTxn(arr[x])
}

// newErrorRollbackWholeTxn keeps the test error factory in sync with
// errCodeRollbackWholeTxn. Its deterministic input lets tests cover every map
// entry instead of relying on getRandomErrorRollbackWholeTxn to select it.
func newErrorRollbackWholeTxn(code uint16) error {
	switch code {
	case moerr.ErrRetryForCNRollingRestart:
		return moerr.NewRetryForCNRollingRestart()
	case moerr.ErrDeadLockDetected:
		return moerr.NewDeadLockDetectedNoCtx()
	case moerr.ErrLockTableBindChanged:
		return moerr.NewLockTableBindChangedNoCtx()
	case moerr.ErrLockTableNotFound:
		return moerr.NewLockTableNotFoundNoCtx()
	case moerr.ErrDeadlockCheckBusy:
		return moerr.NewDeadlockCheckBusyNoCtx()
	case moerr.ErrLockConflict:
		return moerr.NewLockConflictNoCtx()
	case moerr.ErrRemoteLockWaitTimeout:
		return moerr.NewRemoteLockWaitTimeoutNoCtx()
	case moerr.ErrTxnUnknown:
		return moerr.NewTxnUnknown(context.Background(), "test")
	case moerr.ErrBackendClosed:
		return moerr.NewBackendClosedNoCtx()
	case moerr.ErrNoAvailableBackend:
		return moerr.NewNoAvailableBackendNoCtx()
	case moerr.ErrBackendCannotConnect:
		return moerr.NewBackendCannotConnectNoCtx("test")
	default:
		panic(fmt.Sprintf("unsupported error code %d", code))
	}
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
	restoreView      *restoreViewCreationSettings
	rewritePolicy    *rewritePolicySnapshot
	// rewritePolicyMaterialized means sql already carries the frozen policy as
	// a leading hint. Nested ANALYZE queries use it to enable hint decoding
	// without injecting the same rules a second time.
	rewritePolicyMaterialized bool
	preparePlan               *plan.Plan // binary protocol execute
	sqlSourceType             []string
	isRestore                 bool
	isBinaryProtExecute       bool
	// isSetExpression marks an AST-only SELECT synthesized to evaluate a SET
	// assignment. Such statements have no stable SQL cache key.
	isSetExpression bool
	isDoExpression  bool
	// isPreparedExpression marks a nested SET-derived expression that is being
	// evaluated as part of prepared-statement execution.
	isPreparedExpression bool
	// isInternalInput mark this UserInput is come from mo internal.
	// replace old logic: (stmt != nil)
	// cc isInternal()
	isInternalInput bool
	// internalSQLSource preserves unnamed system-executor provenance without
	// changing isInternalInput's parser, diagnostics or query-ID semantics.
	internalSQLSource bool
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
	// The SQL cache key does not include the directory proof for case-sensitive role targets.
	return ui != nil && !ui.isSetExpression && (!ui.rewritePolicy.hasRoleRules() ||
		ui.rewritePolicy.roleRules.lowerCaseTableNames == 1)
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
	internal := ui.internalSQLSource || ui.isInternal() || tenant == nil || strings.HasPrefix(ui.getSql(), cmdFieldListSql)
	if tenant != nil {
		special, _, _ := isSpecialUser(tenant.GetUser())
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

func statementSQLSource(sql, sqlMode string) string {
	if !hasSQLSourceTag(sql) {
		return constant.ExternSql
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sqlMode))
	defer mysql.PutScanner(scanner)
	source := constant.ExternSql
	for {
		token, comment := scanner.ScanWithComments()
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
func sqlSourcesByFragment(ctx context.Context, sql, sqlMode string, fragments []string, internalSource bool) ([]string, error) {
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
		if fragment != "" {
			offset := strings.Index(sql[cursor:], fragment)
			if offset < 0 {
				return nil, moerr.NewInternalError(ctx, "SQL fragment is not in its input")
			}
			cursor += offset + len(fragment)
		}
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
	for {
		token, comment := scanner.ScanWithComments()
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
	appendRecord := func(end int) {
		records = append(records, strings.Join(parsers.HandleSqlForRecord(sql[start:end]), ";"))
		sources = append(sources, source)
	}
	for {
		token, comment := scanner.ScanWithComments()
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

// Keep wire metadata separate from the execution type used to encode rows.
func resultMysqlColumn(ctx context.Context, col *plan.ColDef, query *plan.Query, pos int) (*MysqlColumn, error) {
	c, err := colDef2MysqlColumn(ctx, col)
	if err != nil {
		return nil, err
	}
	origins := query.GetResultOrigins()
	if col.QueryPublicationMetadata != nil || pos < 0 || pos >= len(origins) || origins[pos].Column == "" {
		return c, nil
	}
	origin := &origins[pos]
	c.SetOrgTable(origin.Table)
	c.SetOrgName(origin.Column)
	c.SetTable(origin.Alias)
	c.SetSchema(origin.Schema)
	if origin.MultipleKey {
		c.flag |= uint16(defines.MULTIPLE_KEY_FLAG)
	}
	switch types.T(origin.TypeId) {
	case types.T_binary:
		c.flag |= uint16(defines.BINARY_FLAG)
		c.SetColumnType(defines.MYSQL_TYPE_STRING)
	case types.T_varbinary:
		c.flag |= uint16(defines.BINARY_FLAG)
		c.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	case types.T_enum:
		c.SetColumnType(defines.MYSQL_TYPE_STRING)
		c.flag |= uint16(defines.ENUM_FLAG)
		if origin.EnumCollation == types.EnumCollationGeneralCI {
			c.SetCharset(uint16(Utf8mb4CollationID))
		} else {
			c.SetCharset(uint16(utf8mb4BinCollationID))
			c.flag |= uint16(defines.BINARY_FLAG)
		}
	}
	return c, nil
}

func colDef2MysqlColumn(ctx context.Context, col *plan.ColDef) (*MysqlColumn, error) {
	var err error
	c := new(MysqlColumn)
	c.SetName(col.Name)
	c.SetOrgName(col.GetOriginCaseName())
	c.SetTable(col.TblName)
	c.SetOrgTable(col.TblName)
	c.SetAutoIncr(col.Typ.AutoIncr)
	c.SetSchema(col.DbName)
	typ := vector.ProtoTypeToType(col.Typ)
	if err = setMysqlColumnTypeInfo(ctx, typ, c); err != nil {
		return nil, err
	}
	if col.QueryPublicationMetadata != nil {
		if err := setQueryPublicationResultMetadata(ctx, col, c); err != nil {
			return nil, err
		}
	}
	setColFlag(c, col)

	// For TIMESTAMPADD function compatibility with MySQL:
	// GetResultColumnsFromPlan sets the return type based on input type and unit:
	// - DATE input + date unit → DATE type (MYSQL_TYPE_DATE)
	// - DATE input + time unit → DATETIME type (MYSQL_TYPE_DATETIME)
	// - DATETIME input → DATETIME type (MYSQL_TYPE_DATETIME)

	convertMysqlTextTypeToBlobType(c)
	return c, nil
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

/*
dbNameIsLegal checks the database name legal or not.
rule:

	if create database name or create database `name` can succeed,
	it is legal.

	it means all most all string can be legal.
*/
func dbNameIsLegal(name string) bool {
	name = strings.TrimSpace(name)
	if hasSpecialChars(name) {
		return false
	}
	if name == cdc.CDCPitrGranularity_All {
		return true
	}

	createDBSqls := []string{
		"create database " + name,
		"create database `" + name + "`",
	}
	return isLegal(name, createDBSqls)
}

/*
tableNameIsLegal checks the table name legal or not.
rule:

	if create table name or create table `name` can succeed,
	it is legal.

	it means all most all string can be legal.
*/
func tableNameIsLegal(name string) bool {
	name = strings.TrimSpace(name)
	if hasSpecialChars(name) {
		return false
	}
	if name == cdc.CDCPitrGranularity_All {
		return true
	}

	createTableSqls := []string{
		"create table " + name + "(a int)",
		"create table `" + name + "`(a int)",
	}
	return isLegal(name, createTableSqls)
}

//func tableNameIsRegexpr(s string) bool {
//	if len(s) < 2 {
//		return false
//	}
//	if strings.HasPrefix(s, "/") && strings.HasSuffix(s, "/") {
//		_, err := regexp.Compile(s)
//		if err != nil {
//			return false
//		}
//		return true
//	}
//	return false
//}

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

	cols, err := extractTableDefColumns(erArray, ctx, dbName, table)
	if err != nil {
		return nil, err
	}

	return &plan.TableDef{
		Name:   table,
		DbName: dbName,
		Cols:   cols,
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

			members, err := result.GetString(ctx, i, 7)
			if err != nil {
				return nil, err
			}
			if typ.Oid == types.T_enum {
				if _, err := types.DecodeEnumMembers(members, typ.GetEnumEncoding()); err != nil {
					return nil, err
				}
			}

			cols = append(cols, &plan.ColDef{
				TblName:    table,
				DbName:     dbName,
				ColId:      colNum,
				Name:       sqlcompat.ToLower(colName),
				OriginName: colName,
				Hidden:     isHidden == 1,
				Typ: plan.Type{
					Id:            int32(typ.Oid),
					Width:         typ.Width,
					Scale:         typ.Scale,
					Table:         table,
					Enumvalues:    members,
					EnumEncoding:  typ.GetEnumEncoding(),
					EnumCollation: typ.GetEnumCollation(),
					NotNullable:   !def.NullAbility,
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
