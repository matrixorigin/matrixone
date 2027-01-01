// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var allSupportedFunctions [1000]FuncNew

// register all supported functions.
func initAllSupportedFunctions() {
	for _, fn := range supportedOperators {
		allSupportedFunctions[fn.functionId] = fn
	}
	for _, fn := range supportedStringBuiltIns {
		allSupportedFunctions[fn.functionId] = fn
	}
	for _, fn := range supportedDateAndTimeBuiltIns {
		allSupportedFunctions[fn.functionId] = fn
	}
	for _, fn := range supportedMathBuiltIns {
		allSupportedFunctions[fn.functionId] = fn
	}
	for _, fn := range supportedArrayOperations {
		allSupportedFunctions[fn.functionId] = fn
	}
	for _, fn := range supportedControlBuiltIns {
		allSupportedFunctions[fn.functionId] = fn
	}
	for _, fn := range supportedOthersBuiltIns {
		allSupportedFunctions[fn.functionId] = fn
	}

	for _, fn := range supportedWindowInNewFramework {
		allSupportedFunctions[fn.functionId] = fn
	}
	for _, fn := range supportedAggInNewFramework {
		allSupportedFunctions[fn.functionId] = fn
	}
}

func GetFunctionIsAggregateByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isAggregate()
}

func GetFunctionIsWinFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isWindow()
}

func GetFunctionIsWinOrderFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isWindowOrder()
}

func GetFunctionIsWinValueFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isWindowValue()
}

// GetFunctionIgnoresWindowFrameByName reports whether a window function
// operates on partition-relative row positions instead of the current frame.
func GetFunctionIgnoresWindowFrameByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	return exists && (fid == LAG || fid == LEAD)
}

func GetFunctionIsVolatileOrRealTimeRelatedByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	for _, ov := range allSupportedFunctions[fid].Overloads {
		if ov.volatile || ov.IsRealTimeRelated() {
			return true
		}
	}
	return false
}

// IsRowLocalDataBuiltin recognizes built-ins whose overloads only transform
// their arguments. Foldability alone does not prove the absence of side effects.
func IsRowLocalDataBuiltin(name string) bool {
	name = strings.ToLower(name)
	id, ok := getFunctionIdByNameWithoutErr(name)
	if !ok {
		return false
	}
	switch id {
	case ABS, CEIL, FLOOR, ROUND, LENGTH, LOWER, UPPER:
		return !GetFunctionIsVolatileOrRealTimeRelatedByName(name)
	default:
		return false
	}
}

func GetFunctionIsWinOrderFunById(overloadID int64) bool {
	fid, _ := DecodeOverloadID(overloadID)
	return allSupportedFunctions[fid].isWindowOrder()
}

func GetFunctionIsZonemappableById(ctx context.Context, overloadID int64) (bool, error) {
	overload, err := GetFunctionById(ctx, overloadID)
	if err != nil || overload.CannotFold() {
		return false, err
	}
	fid, _ := DecodeOverloadID(overloadID)
	return allSupportedFunctions[fid].testFlag(plan.Function_ZONEMAPPABLE), nil
}

func GetFunctionById(ctx context.Context, overloadID int64) (f overload, err error) {
	if f, ok := GetFunctionByIdWithoutError(overloadID); ok {
		return f, nil
	}
	return overload{}, moerr.NewInvalidInput(ctx, "function overload id not found")
}

// GetBoundFunction resolves execution semantics that cannot be recovered
// from a stored ordinal alone. Only the returned copy changes.
func GetBoundFunction(ctx context.Context, fn *plan.Function) (overload, error) {
	op, err := GetFunctionById(ctx, fn.GetFunc().GetObj())
	if err == nil && MayWarnOnIntegerCast(fn) {
		op.volatile = true
		op.newOp = nil
		op.newOpWithFree = diagnosticCastOperator
		op.diagnosticIntegerCast = true
	}
	return op, err
}

// The evaluator keeps no state across vectors. An explicit reset preserves
// this binding when a prepared executor is reused with another SQL mode.
func diagnosticCastOperator() (executeLogicOfOverload, executeResetOfOverload, executeFreeOfOverload, executeRetainedBytesOfOverload) {
	return NewDiagnosticExplicitCast, func() error { return nil }, nil, nil
}

func GetLayoutById(ctx context.Context, overloadID int64) (FuncExplainLayout, error) {
	fid, _ := DecodeOverloadID(overloadID)
	if fid < 0 || int(fid) >= len(allSupportedFunctions) || int(fid) != allSupportedFunctions[fid].functionId {
		return 0, moerr.NewInvalidInput(ctx, "function overload id not found")
	}
	return allSupportedFunctions[fid].layout, nil
}

func GetFunctionByIdWithoutError(overloadID int64) (f overload, exists bool) {
	fid, oIndex := DecodeOverloadID(overloadID)
	if fid < 0 || int(fid) >= len(allSupportedFunctions) || int(fid) != allSupportedFunctions[fid].functionId ||
		oIndex < 0 || int(oIndex) >= len(allSupportedFunctions[fid].Overloads) {
		return overload{}, false
	}
	f = allSupportedFunctions[fid].Overloads[oIndex]
	// An unregistered slot can reserve an overload ID used by another branch.
	return f, f.retType != nil
}

func GetFunctionByName(ctx context.Context, name string, args []types.Type) (FuncGetResult, error) {
	return getFunctionByName(ctx, name, args, false)
}

// GetLegacyEpochFunction reproduces v4.2.9 coercions as well as result types.
// Overriding the ID after matching would keep the new input casts.
func GetLegacyEpochFunction(ctx context.Context, name string, args []types.Type) (FuncGetResult, error) {
	return getFunctionByName(ctx, name, args, true)
}

func getFunctionByName(ctx context.Context, name string, args []types.Type, legacyEpoch bool) (r FuncGetResult, err error) {
	r.fid, err = getFunctionIdByName(ctx, name)
	if err != nil {
		return r, err
	}
	f := allSupportedFunctions[r.fid]
	if len(f.Overloads) == 0 || f.checkFn == nil {
		return r, moerr.NewNYIf(ctx, "should implement the function %s", name)
	}

	if legacyEpoch {
		// f is a local copy. Never change the shared registry.
		switch r.fid {
		case UNIX_TIMESTAMP:
			f.checkFn = legacyUnixTimestampTypeMatch
		case FROM_UNIXTIME:
			f.checkFn = fixedTypeMatch
		}
	}
	check := f.checkFn(f.Overloads, args)
	if check.status == failedFunctionParametersWrong && len(args) == 2 && args[0].IsDecimal() && args[1].Oid == types.T_bool {
		// Decimal rounding treats boolean digits as integer positions. Use
		// the existing integer-argument overload and retain the implicit cast.
		switch r.fid {
		case CEIL, FLOOR, ROUND, TRUNCATE:
			targets := []types.Type{args[0], types.T_int64.ToType()}
			if matched := f.checkFn(f.Overloads, targets); matched.status == succeedMatched {
				check = newCheckResultWithCast(matched.idx, targets)
			}
		}
	}
	if r.fid == MINUS && signedUnsignedSubtraction(ctx, args) {
		check = newCheckResultWithCast(3, integerDomainOperands(args))
	}
	if isTemporalComparisonFunction(r.fid) {
		inputs := args
		if check.status == succeedWithCast {
			inputs = check.finalType
		}
		if temporalComparisonTypes(inputs) {
			check.idx = TemporalComparisonOverload
		}
	}
	switch check.status {
	case succeedMatched:
		r.overloadId = int32(check.idx)
		r.retType = f.Overloads[r.overloadId].retType(args)
		r.cannotRunInParallel = f.Overloads[r.overloadId].cannotParallel

	case succeedWithCast:
		r.overloadId = int32(check.idx)
		r.needCast = true
		r.targetTypes = check.finalType
		r.retType = f.Overloads[r.overloadId].retType(r.targetTypes)
		r.cannotRunInParallel = f.Overloads[r.overloadId].cannotParallel

	case failedFunctionParametersWrong:
		if r.fid == JSON_ARRAY_INSERT && !validJSONModifyArgumentCount(len(args)) {
			err = moerr.NewWrongParamCountToNativeFctNoCtx(name)
		} else if r.fid == JSON_SEARCH && len(args) < 3 {
			err = moerr.NewWrongParamCountToNativeFctNoCtx(name)
		} else if r.fid == JSON_DEPTH && check.invalidJSONArgumentIndex != 0 {
			err = jsonDepthArgumentError(ctx, args[0], false)
		} else if r.fid == JSON_SEARCH && check.invalidJSONArgumentIndex != 0 {
			err = jsonSearchDocumentArgumentError(ctx, args[0], false)
		} else if check.invalidJSONArgumentIndex != 0 {
			err = moerr.NewInvalidTypeForJSON(ctx, check.invalidJSONArgumentIndex, name)
		} else if f.isFunction() {
			err = moerr.NewInvalidArg(ctx, fmt.Sprintf("function %s", name), args)
		} else {
			err = moerr.NewInvalidArg(ctx, fmt.Sprintf("operator %s", name), args)
		}

	case failedAggParametersWrong:
		err = moerr.NewInvalidArg(ctx, fmt.Sprintf("aggregate function %s", name), args)

	case failedTooManyFunctionMatched:
		err = moerr.NewInvalidArg(ctx, fmt.Sprintf("too many overloads matched %s", name), args)
	}

	if legacyEpoch && r.fid == FROM_UNIXTIME && len(args) == 1 && err == nil {
		r.retType = types.T_datetime.ToType()
	}
	return r, err
}

// GetFunctionByNameWithOverload validates the arguments using the function's
// normal type checker, then selects a specific overload. It is intended for
// planner-only variants that must keep the same SQL function name and layout.
func GetFunctionByNameWithOverload(
	ctx context.Context, name string, args []types.Type, overloadID int32,
) (r FuncGetResult, err error) {
	r, err = GetFunctionByName(ctx, name, args)
	if err != nil {
		return r, err
	}
	ov, ok := GetFunctionByIdWithoutError(encodeOverloadID(r.fid, overloadID))
	if !ok {
		return FuncGetResult{}, moerr.NewInvalidInputf(ctx, "function overload %s.%d not found", name, overloadID)
	}
	r.overloadId = overloadID
	r.retType = ov.retType(args)
	r.cannotRunInParallel = ov.cannotParallel
	return r, nil
}

// RunFunctionDirectly runs a function directly without any protections.
// It is dangerous and should be used only when you are sure that the overloadID is correct and the inputs are valid.
func RunFunctionDirectly(proc *process.Process, overloadID int64, inputs []*vector.Vector, length int) (*vector.Vector, error) {
	f, err := GetFunctionById(proc.Ctx, overloadID)
	if err != nil {
		return nil, err
	}

	mp := proc.Mp()
	inputTypes := make([]types.Type, len(inputs))
	for i := range inputTypes {
		inputTypes[i] = *inputs[i].GetType()
	}

	result := vector.NewFunctionResultWrapper(f.retType(inputTypes), mp)

	fold := !f.CannotFold() && !f.IsRealTimeRelated() && (!f.HasRowScopedDiagnostics() || length > 0)
	evaluateLength := length
	if fold {
		for _, param := range inputs {
			if !param.IsConst() {
				fold = false
			}
		}
		if fold {
			evaluateLength = 1
		}
	}

	if err = result.PreExtendAndReset(evaluateLength); err != nil {
		result.Free()
		return nil, err
	}
	exec, _, execFree, _ := f.GetExecuteMethod()
	if execFree != nil {
		// NOTE: execFree is only applicable for serial and serial_full.
		// if execFree is not nil, then make sure to call it after exec() is done.
		defer func() { _ = execFree() }()
	}
	evalProc := proc
	var probe *process.WarningDiagnosticBatch
	if fold && f.HasRowScopedDiagnostics() && proc != nil {
		probe = process.NewWarningProbe()
		evalProc = proc.NewNoContextChildProc(0)
		evalProc.Ctx = proc.Ctx
		evalProc.SetWarningDiagnosticBatch(probe)
	}
	err = exec(inputs, result, evalProc, evaluateLength, nil)
	if probe != nil && (err != nil || probe.Warned()) {
		// The probe has no statement-visible effects. Re-evaluate at the
		// requested cardinality so the caller owns diagnostics and errors.
		fold = false
		if err = result.PreExtendAndReset(length); err == nil {
			err = exec(inputs, result, proc, length, nil)
		}
	}
	if err != nil {
		result.Free()
		return nil, err
	}

	vec := result.GetResultVector()
	if fold {
		vec.ToConst()
		vec.SetLength(length)
	}
	return vec, nil
}

func GetAggFunctionNameByID(overloadID int64) string {
	f, exist := GetFunctionByIdWithoutError(overloadID)
	if !exist {
		return "unknown function"
	}
	return f.aggName
}

// DeduceNotNullable helps optimization sometimes.
// deduce notNullable for function
// for example, create table t1(c1 int not null, c2 int, c3 int not null ,c4 int);
// sql select c1+1, abs(c2), cast(c3 as varchar(10)) from t1 where c1=c3;
// we can deduce that c1+1, cast c3 and c1=c3 is notNullable, abs(c2) is nullable.
func DeduceNotNullable(overloadID int64, args []*plan.Expr) bool {
	fid, _ := DecodeOverloadID(overloadID & DistinctMask)
	switch fid {
	case DATABASE:
		// DATABASE and its SCHEMA alias can observe an unset default database.
		return false
	case DIV, INTEGER_DIV, MOD:
		// A zero divisor produces NULL even when both operands are NOT NULL.
		// STRICT describes NULL-input propagation, not a non-NULL output proof.
		return false
	case CONVERT_TZ:
		// Invalid offsets and zero datetimes produce NULL for non-NULL inputs.
		return false
	case FROM_UNIXTIME:
		// Negative or out-of-range epochs produce NULL even for NOT NULL inputs.
		return false
	case DATE_FORMAT:
		// Empty format masks and invalid/zero dates can produce NULL even for NOT NULL inputs.
		return false
	case JSON_SEARCH:
		// No matching string produces SQL NULL even when every input is NOT NULL.
		return false
	case CASE:
		if caseHasTemporalPromotion(args) {
			return false
		}
	case COALESCE:
		for _, arg := range args {
			if arg.Typ.NotNullable {
				return true
			}
		}
		return false
	case GREATEST, LEAST:
		return false
	// Value window functions can synthesize NULLs even when every input is
	// NOT NULL. LAG/LEAD do so outside the partition unless an explicit,
	// non-NULL default is present. FIRST_VALUE/LAST_VALUE can observe an empty
	// frame, and NTH_VALUE can also miss the requested row. The frame is not
	// available here, so keep those contracts conservative.
	case FIRST_VALUE, LAST_VALUE, NTH_VALUE:
		return false
	case LAG, LEAD:
		if len(args) != 3 {
			return false
		}
	}
	if allSupportedFunctions[fid].testFlag(plan.Function_PRODUCE_NO_NULL) {
		return true
	}
	// An aggregate can observe an empty input even when its argument is
	// non-nullable. Only aggregates with an explicit no-NULL contract above
	// may propagate a non-null result through that boundary.
	if allSupportedFunctions[fid].isAggregate() {
		return false
	}

	for _, arg := range args {
		if !arg.Typ.NotNullable {
			return false
		}
	}
	return true
}

func caseHasTemporalPromotion(args []*plan.Expr) bool {
	for i := 1; i < len(args); i += 2 {
		if isTemporalPromotion(args[i]) {
			return true
		}
	}
	// CASE arguments are condition/value pairs followed by ELSE. The ELSE
	// expression is at the final even index and needs the same check.
	if len(args)%2 == 1 && isTemporalPromotion(args[len(args)-1]) {
		return true
	}
	return false
}

func isTemporalPromotion(arg *plan.Expr) bool {
	fn := arg.GetF()
	if fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" || len(fn.Args) == 0 {
		return false
	}
	source := types.T(fn.Args[0].Typ.Id)
	target := types.T(arg.Typ.Id)
	return source.IsDateRelate() && target.IsDateRelate() && source != target
}

// ProducesNoNull reports whether a function's contract guarantees a non-NULL
// result independently of its argument values. This is stronger than
// DeduceNotNullable: STRICT functions such as json_extract can still return
// SQL NULL for non-NULL inputs when a requested value is absent.
func ProducesNoNull(overloadID int64) bool {
	fid, _ := DecodeOverloadID(overloadID)
	return fid >= 0 &&
		int(fid) < len(allSupportedFunctions) &&
		int(fid) == allSupportedFunctions[fid].functionId &&
		allSupportedFunctions[fid].testFlag(plan.Function_PRODUCE_NO_NULL)
}

type FuncGetResult struct {
	fid        int32
	overloadId int32
	retType    types.Type

	cannotRunInParallel bool

	needCast    bool
	targetTypes []types.Type
}

func (fr *FuncGetResult) GetEncodedOverloadID() (overloadID int64) {
	return encodeOverloadID(fr.fid, fr.overloadId)
}

func (fr *FuncGetResult) ShouldDoImplicitTypeCast() (typs []types.Type, should bool) {
	return fr.targetTypes, fr.needCast
}

func (fr *FuncGetResult) GetReturnType() types.Type {
	return fr.retType
}

func (fr *FuncGetResult) CannotRunInParallel() bool {
	return fr.cannotRunInParallel
}

func encodeOverloadID(fid, overloadId int32) (overloadID int64) {
	overloadID = int64(fid)
	overloadID = overloadID << 32
	overloadID |= int64(overloadId)
	return
}

func DecodeOverloadID(overloadID int64) (fid int32, oIndex int32) {
	base := overloadID
	oIndex = int32(overloadID)
	fid = int32(base >> 32)
	return fid, oIndex
}

func IsUserLevelLockFunctionID(fid int32) bool {
	switch fid {
	case GET_LOCK, RELEASE_LOCK, IS_FREE_LOCK, IS_USED_LOCK, RELEASE_ALL_LOCKS:
		return true
	default:
		return false
	}
}

var executionEffectIDs = func() [FUNCTION_END_NUMBER]bool {
	var effects [FUNCTION_END_NUMBER]bool
	for name, id := range functionIdRegister {
		if tree.HasKnownBuiltinExecutionEffect(name) {
			effects[id] = true
		}
	}
	// Arbitrary external UDF code is known only after resolution.
	effects[PYTHON_UDF] = true
	return effects
}()

// HasExecutionSideEffects reports builtins that can change state outside
// ordinary read-only SELECT evaluation.
func HasExecutionSideEffects(fid int32) bool {
	return fid >= 0 && fid < int32(len(executionEffectIDs)) && executionEffectIDs[fid]
}

// IsTotalPredicateOperator reports whether the operator itself is safe on
// every row. Its arguments still need their own checks in both the planner
// and the expression executor.
func IsTotalPredicateOperator(name string) bool {
	switch name {
	case "coalesce", "ifnull", "case", "isnull", "isnotnull", "istrue", "isnottrue", "isfalse", "isnotfalse", "not",
		"and", "or", "=", "<=>", "<>", "!=", "<", "<=", ">", ">=":
		return true
	default:
		return false
	}
}

// EvaluationCountMatters reports calls for which evaluating once per input
// row instead of once per matching pair can change observable behavior.
// CannotFold also covers stable conversions and session inputs, so it
// cannot answer this question. Callers without arguments get a conservative
// answer; callers with arguments must still check the arguments themselves.
func EvaluationCountMatters(overloadID int64, args ...*plan.Expr) bool {
	ov, ok := GetFunctionByIdWithoutError(overloadID)
	return !ok || ov.HasRowScopedDiagnostics() || hasObservableEvaluation(overloadID, args)
}

// hasObservableEvaluation reports effects that an isolated warning sink
// cannot contain, such as reading a clock or advancing a sequence.
func hasObservableEvaluation(overloadID int64, args []*plan.Expr) bool {
	fid, index := DecodeOverloadID(overloadID)
	if HasExecutionSideEffects(fid) || IsUserLevelLockFunctionID(fid) {
		return true
	}
	switch fid {
	case RANDOM, RANDOM_BYTES, UUID, SYSDATE, SLEEP, CURRVAL, LASTVAL:
		return true
	case CONVERT:
		// Both USING overloads can warn per row, but a literal binary target
		// only copies bytes. Unknown targets must retain the same scope.
		if len(args) != 2+int(index) {
			return true
		}
		charset := args[1].GetLit()
		return charset == nil || charset.Isnull || charset.Src != nil ||
			!strings.EqualFold(charset.GetSval(), "binary")
	case UNIX_TIMESTAMP:
		return index == 0 // only the no-argument overload reads the clock
	case LOAD_FILE, LOAD_TEXT, ONNX_RUN, CHECK_ASYNC_DATALINK_SOURCE,
		MO_CPU, MO_CPU_DUMP, MO_MEMORY, MO_MEMORY_USAGE, MO_LOGTAIL_APPLIED_TIME,
		MO_TABLE_ROWS, MO_TABLE_SIZE, MO_TABLE_COL_MIN, MO_TABLE_COL_MAX, INTERNAL_AUTO_INCREMENT:
		// These calls observe external state.
		return true
	}
	return false
}

func getFunctionIdByName(ctx context.Context, name string) (int32, error) {
	if fid, ok := functionIdRegister[name]; ok {
		return fid, nil
	}
	return -1, moerr.NewNotSupportedf(ctx, "function or operator '%s'", name)
}

func getFunctionIdByNameWithoutErr(name string) (int32, bool) {
	fid, exist := functionIdRegister[name]
	return fid, exist
}

// FuncNew stores all information about a function.
// including the unique id that marks the function, the class which the function belongs to,
// and all overloads of the function.
type FuncNew struct {
	// unique id of function.
	functionId int

	// function type.
	class plan.Function_FuncFlag

	// All overloads of the function.
	Overloads []overload

	// checkFn was used to check whether the input type can match the requirement of the function.
	// if matched, return the corresponding id of overload. If type conversion was required,
	// the required type should be returned at the same time.
	checkFn func(overloads []overload, inputs []types.Type) checkResult

	// layout was used for `explain SQL`.
	layout FuncExplainLayout
}

type executeLogicOfOverload func(parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process, length int,
	selectList *FunctionSelectList) error

// executeFreeOfOverload is used to free the resources allocated by the execution logic.
// It is mainly used in SERIAL and SERIAL_FULL.
// NOTE: right now, we are not throwing an error when the free logic failed. However, it is still included
// in case we need it in the future.
type executeFreeOfOverload func() error

// executeResetOfOverload is used to reset the resources allocated by the execution logic.
// It is mainly used in SERIAL and SERIAL_FULL.
// NOTE: right now, we are not throwing an error when the reset logic failed. However, it is still included
// in case we need it in the future.
type executeResetOfOverload func() error

// executeRetainedBytesOfOverload reports non-vector backing allocations kept
// alive by a stateful function operator. It is optional: ordinary functions
// whose complete retained state is represented by executor vectors omit it.
type executeRetainedBytesOfOverload func() uint64

// an overload of a function.
// stores all information about execution logic.
type overload struct {
	overloadId int

	// args records some type information about this overload.
	// in most case, it records, in order, which parameter types the overload required.
	// For example,
	//		args can be `{int64, int64}` of one overload for the `pow` function.
	//		this means the overload can accept {int64, int64} as its input.
	// but it was not necessarily the type directly required by the overload.
	// what it is depends on the logic of function's checkFn.
	args []types.T

	// return type of the overload.
	// parameters are the params actually received when the overload is executed.
	retType func(parameters []types.Type) types.Type

	// the execution logic.
	newOp func() executeLogicOfOverload

	// the execution logic and free logic.
	// NOTE: use either newOp or newOpWithFree.
	newOpWithFree func() (
		executeLogicOfOverload,
		executeResetOfOverload,
		executeFreeOfOverload,
		executeRetainedBytesOfOverload,
	)

	// in fact, the function framework does not directly run aggregate functions and window functions.
	// we use two flags to mark whether function is one of them.
	isAgg bool
	isWin bool

	// aggName is used in aggregate-related error messages.
	aggName string

	// if true, overload was unable to run in parallel.
	// For example,
	//		rand(1) cannot run in parallel because it should use the same rand seed.
	//
	// TODO: there is not a good place to use that in plan now. the attribute is not effective.
	cannotParallel bool

	// if true, overload cannot be folded
	volatile bool
	// Depends on execution-session settings while remaining deterministic
	// within a statement. Schema admission is independent of this flag.
	sessionDependent bool
	// if realTimeRelated, overload cannot be folded when `Prepare`.
	realTimeRelated bool
	// Emits per-evaluated-row diagnostics that folding must not collapse away.
	rowScopedDiagnostics  bool
	diagnosticIntegerCast bool
	// Some released schemas accepted a volatile builtin before its execution
	// metadata was corrected. Keep those definitions replayable in 4.2.
	allowInSchema bool
}

func (ov *overload) CannotFold() bool {
	return ov.volatile || ov.sessionDependent
}

// IsDiagnosticIntegerCast identifies the bound string-to-integer operator
// that skips masked rows and emits NULL in their original positions.
func (ov *overload) IsDiagnosticIntegerCast() bool {
	return ov.diagnosticIntegerCast
}

func (ov *overload) HasRowScopedDiagnostics() bool {
	return ov.rowScopedDiagnostics
}

func (ov *overload) IsRealTimeRelated() bool {
	return ov.realTimeRelated
}

// InvalidInSchema is the DDL admission policy, distinct from evaluation
// volatility so definitions accepted by a released version remain replayable.
func (ov *overload) InvalidInSchema() bool {
	return (ov.volatile || ov.realTimeRelated) && !ov.allowInSchema
}

func (ov *overload) IsAgg() bool {
	return ov.isAgg
}

func (ov *overload) CannotExecuteInParallel() bool {
	return ov.cannotParallel
}

func (ov *overload) GetExecuteMethod() (
	executeLogicOfOverload,
	executeResetOfOverload,
	executeFreeOfOverload,
	executeRetainedBytesOfOverload,
) {
	if ov.newOpWithFree != nil {
		return ov.newOpWithFree()
	}

	fn := ov.newOp()
	return fn, nil, nil, nil
}

func (ov *overload) GetReturnTypeMethod() func(parameters []types.Type) types.Type {
	return ov.retType
}

func (ov *overload) IsWin() bool {
	return ov.isWin
}

func (fn *FuncNew) isFunction() bool {
	return fn.layout == STANDARD_FUNCTION || fn.layout >= NOPARAMETER_FUNCTION
}

func (fn *FuncNew) isAggregate() bool {
	return fn.testFlag(plan.Function_AGG)
}

func (fn *FuncNew) isWindow() bool {
	return fn.testFlag(plan.Function_WIN_ORDER) || fn.testFlag(plan.Function_WIN_VALUE) || fn.testFlag(plan.Function_AGG)
}

func (fn *FuncNew) isWindowOrder() bool {
	return fn.testFlag(plan.Function_WIN_ORDER)
}

func (fn *FuncNew) isWindowValue() bool {
	return fn.testFlag(plan.Function_WIN_VALUE)
}

func (fn *FuncNew) testFlag(funcFlag plan.Function_FuncFlag) bool {
	return fn.class&funcFlag != 0
}

type overloadCheckSituation int

const (
	succeedMatched                overloadCheckSituation = 0
	succeedWithCast               overloadCheckSituation = -1
	failedFunctionParametersWrong overloadCheckSituation = -2
	failedAggParametersWrong      overloadCheckSituation = -3
	failedTooManyFunctionMatched  overloadCheckSituation = -4
)

type checkResult struct {
	status overloadCheckSituation

	// if matched
	idx                      int
	finalType                []types.Type
	invalidJSONArgumentIndex int
}

func newCheckResultWithSuccess(overloadId int) checkResult {
	return checkResult{status: succeedMatched, idx: overloadId}
}

func newCheckResultWithFailure(status overloadCheckSituation) checkResult {
	return checkResult{status: status}
}

func newCheckResultWithInvalidJSONArgument(argumentIndex int) checkResult {
	return checkResult{
		status:                   failedFunctionParametersWrong,
		invalidJSONArgumentIndex: argumentIndex,
	}
}

func newCheckResultWithCast(overloadId int, castType []types.Type) checkResult {
	return checkResult{
		status:    succeedWithCast,
		idx:       overloadId,
		finalType: castType,
	}
}

type FunctionSelectList struct {
	AnyNull    bool
	AllNull    bool
	SelectList []bool
}

func (selectList *FunctionSelectList) ShouldEvalAllRow() bool {
	if selectList == nil {
		return true
	}
	return !selectList.AnyNull
}

func (selectList *FunctionSelectList) IgnoreAllRow() bool {
	if selectList == nil {
		return false
	}
	return selectList.AllNull
}

func (selectList *FunctionSelectList) Contains(row uint64) bool {
	if selectList == nil || len(selectList.SelectList) <= int(row) {
		return false
	}
	return !selectList.SelectList[row]
}

var EncodeOverloadID = encodeOverloadID
var GetFunctionIdByName = getFunctionIdByName
