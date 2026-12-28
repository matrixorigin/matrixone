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

package colexec

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/datalink"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	constBType          = types.T_bool.ToType()
	constI8Type         = types.T_int8.ToType()
	constI16Type        = types.T_int16.ToType()
	constI32Type        = types.T_int32.ToType()
	constI64Type        = types.T_int64.ToType()
	constU8Type         = types.T_uint8.ToType()
	constU16Type        = types.T_uint16.ToType()
	constU32Type        = types.T_uint32.ToType()
	constU64Type        = types.T_uint64.ToType()
	constFType          = types.T_float32.ToType()
	constDType          = types.T_float64.ToType()
	constSType          = types.T_varchar.ToType()
	constBinType        = types.T_varbinary.ToType()
	constDateType       = types.T_date.ToType()
	constTimeType       = types.T_time.ToType()
	constDatetimeType   = types.T_datetime.ToType()
	constEnumType       = types.T_enum.ToType()
	constTimestampTypes = []types.Type{
		types.New(types.T_timestamp, 0, 0),
		types.New(types.T_timestamp, 0, 1),
		types.New(types.T_timestamp, 0, 2),
		types.New(types.T_timestamp, 0, 3),
		types.New(types.T_timestamp, 0, 4),
		types.New(types.T_timestamp, 0, 5),
		types.New(types.T_timestamp, 0, 6),
	}
	//No need to add T_array here, as Array is cast from varchar.
)

// ExpressionExecutor
// generated from plan.Expr, can evaluate the result from vectors directly.
type ExpressionExecutor interface {
	// Eval evaluates the expression and returns the result vector.
	// The result is a read-only vector that is only valid until the next call to Eval.
	Eval(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error)

	// EvalWithoutResultReusing will be removed in the future.
	// It's used to evaluate the expression,
	// and the result's ownership is transferred to the caller except for the column expression.
	EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error)

	// ResetForNextQuery resets the expression to its initial state for a same expression.
	// this is useful to a prepare statement.
	ResetForNextQuery()

	// Free closes the expression and releases all resources.
	Free()

	// IsColumnExpr returns true if the expression is a column expression.
	IsColumnExpr() bool

	TypeName() string
}

// NarrowDecimalEvaluator is implemented by an executor that can deliver its
// decimal result as int64: the exact coefficients at the result type's scale.
type NarrowDecimalEvaluator interface {
	// EvalNarrow evaluates every row of batches, as Eval does with no
	// selection, and returns the result's coefficients. ok is false when the
	// executor cannot: some row is NULL or does not fit int64, or the input is
	// not one it admits. The caller then uses Eval, which gives the same
	// values or raises the same error. vals is read-only and valid until the
	// executor next evaluates.
	EvalNarrow(proc *process.Process, batches []*batch.Batch) (vals []int64, ok bool, err error)
}

// narrowDecimalWidener is implemented by a NarrowDecimalEvaluator that can
// produce Eval's result from its last successful EvalNarrow without
// evaluating again.
type narrowDecimalWidener interface {
	widenLastNarrow() (*vector.Vector, error)
}

// fusedExpressionExecutor is a specialized executor for an expression that
// computes the same rows as its generic root, the executor it falls back to.
// Analyses of an executor tree see through it to that root.
type fusedExpressionExecutor interface {
	genericRoot() *FunctionExpressionExecutor
}

type memoExpressionState struct {
	executor    ExpressionExecutor
	cached      *vector.Vector
	textRows    textRows
	hasTextRows bool
	// Pagination owners also share an evaluation error for the current execution.
	// Ordinary memo roots retain their existing error behavior.
	evaluationError error
	cacheErrors     bool
	// narrow caches the executor's EvalNarrow result once narrowDone.
	narrow     []int64
	narrowDone bool
	narrowOK   bool
	refs       refs.LockedCount
}

// clear forgets the cached results, before the owner's next evaluation.
func (s *memoExpressionState) clear() {
	s.cached = nil
	s.evaluationError = nil
	s.textRows = textRows{}
	s.narrow = nil
	s.narrowDone = false
	s.narrowOK = false
}

type memoExpressionExecutor struct {
	state *memoExpressionState
}

func (expr *memoExpressionExecutor) Eval(
	proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	state := expr.state
	if state.cached != nil {
		return state.cached, nil
	}
	if state.cacheErrors && state.evaluationError != nil {
		return nil, state.evaluationError
	}
	if state.narrowOK {
		// Another reader took the result as int64; reuse that evaluation.
		if w, ok := state.executor.(narrowDecimalWidener); ok {
			result, err := w.widenLastNarrow()
			if err == nil {
				state.cached = result
			}
			return result, err
		}
	}
	result, err := state.executor.Eval(proc, batches, selectList)
	if err == nil {
		state.cached = result
		if state.hasTextRows {
			state.textRows, _ = executorTextRows(state.executor)
		}
	} else if state.cacheErrors {
		state.evaluationError = err
	}
	return result, err
}

// EvalNarrow evaluates the shared expression as int64 at most once per
// evaluation of its owner. After Eval has run it reports false: the caller
// then takes the cached vector from Eval.
func (expr *memoExpressionExecutor) EvalNarrow(
	proc *process.Process, batches []*batch.Batch,
) ([]int64, bool, error) {
	state := expr.state
	if !state.narrowDone {
		if p, ok := state.executor.(NarrowDecimalEvaluator); ok && state.cached == nil {
			vals, ok, err := p.EvalNarrow(proc, batches)
			if err != nil {
				return nil, false, err
			}
			state.narrow, state.narrowOK = vals, ok
		}
		state.narrowDone = true
	}
	return state.narrow, state.narrowOK, nil
}

func (expr *memoExpressionExecutor) EvalWithoutResultReusing(
	proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	return expr.Eval(proc, batches, selectList)
}

func (expr *memoExpressionExecutor) ResetForNextQuery() {}

func (expr *memoExpressionExecutor) Free() {
	if expr.state.refs.TryRelease() {
		expr.state.executor.Free()
		expr.state.executor = nil
		expr.state.clear()
	}
}

func (expr *memoExpressionExecutor) IsColumnExpr() bool { return false }
func (expr *memoExpressionExecutor) TypeName() string   { return "memo expression" }

type memoRootExpressionExecutor struct {
	executor ExpressionExecutor
	states   []*memoExpressionState
	// values are the root's shared value-pick evaluations.
	values []*valueCallState
	// Scalar pagination roots share memo state across operator owners. Their
	// cache is reset by ResetForNextQuery, not by the second owner's Eval.
	preserveMemoAcrossEval bool
}

func (expr *memoRootExpressionExecutor) resetCachedValues() {
	for _, state := range expr.states {
		state.clear()
	}
	for _, state := range expr.values {
		state.newBatch()
	}
}

func (expr *memoRootExpressionExecutor) Eval(
	proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	if !expr.preserveMemoAcrossEval {
		expr.resetCachedValues()
	}
	return expr.executor.Eval(proc, batches, selectList)
}

func (expr *memoRootExpressionExecutor) EvalWithoutResultReusing(
	proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	if !expr.preserveMemoAcrossEval {
		expr.resetCachedValues()
	}
	return expr.executor.EvalWithoutResultReusing(proc, batches, selectList)
}

func (expr *memoRootExpressionExecutor) ResetForNextQuery() {
	expr.executor.ResetForNextQuery()
	for _, state := range expr.states {
		state.clear()
		state.executor.ResetForNextQuery()
	}
}

func (expr *memoRootExpressionExecutor) Free()              { expr.executor.Free() }
func (expr *memoRootExpressionExecutor) IsColumnExpr() bool { return expr.executor.IsColumnExpr() }
func (expr *memoRootExpressionExecutor) TypeName() string   { return expr.executor.TypeName() }

type expressionExecutorBuildContext struct {
	memos           map[int32]*memoExpressionState
	cacheMemoErrors bool
	states          []*memoExpressionState
	joinActivation  *[]ExpressionExecutor
	jsonBindings    map[*plan.Function]*jsonProjectionBinding
	// valueCalls groups the value picks that share an evaluation
	// (bindValueCalls); values are the root's groups (not a list's).
	valueCalls map[*plan.Function]*valueCallGroup
	values     []*valueCallState
}

// root is the root executor built with buildCtx: wrapped to start each
// evaluation with new memo and value-pick results when it has any.
func (buildCtx *expressionExecutorBuildContext) root(executor ExpressionExecutor) ExpressionExecutor {
	if len(buildCtx.states) == 0 && len(buildCtx.values) == 0 {
		return executor
	}
	return &memoRootExpressionExecutor{
		executor: executor, states: buildCtx.states, values: buildCtx.values,
	}
}

type temporalDiagnosticMode uint8

const (
	temporalPerRow temporalDiagnosticMode = iota
	temporalOwnedFilter
	temporalDeferredJoin
)

// Diagnostic policy is lexical: a child's policy cannot change its siblings.
// Memo identities and borrowed activation references accumulate in buildCtx.
type expressionDiagnosticScope struct {
	foldOwnedLiteralNumericCast bool
	joinOwner                   *DeferredJoinDiagnostic
	conditionalJoin             bool
	temporalMode                temporalDiagnosticMode
}

func (scope expressionDiagnosticScope) temporalDiagnosticsPerRow(expr *plan.Expr, deferred bool) bool {
	if deferred || scope.temporalMode == temporalDeferredJoin {
		return false
	}
	return scope.temporalMode != temporalOwnedFilter ||
		!function.IsStatementConstantInput(expr) || function.ContainsRowScopedConversion(expr)
}

// NewOwnedConstantFilterExecutors is only for a single coordinator filter
// whose diagnostic constant casts were excluded from storage pruning.
func NewOwnedConstantFilterExecutors(proc *process.Process, exprs []*plan.Expr) ([]ExpressionExecutor, error) {
	return newExpressionExecutorsWithScope(proc, exprs, nil, expressionDiagnosticScope{
		foldOwnedLiteralNumericCast: true,
		temporalMode:                temporalOwnedFilter,
	})
}

// NewFilterExecutors builds a filter's predicates, as
// NewOwnedConstantFilterExecutors does when ownsConstantCastWarnings, else
// with allocation. The value picks f(x).k of one call in them share one
// evaluation: the filter calls picks.NewBatch before evaluating them on a
// batch, and picks.Compact when it compacts the batch.
func NewFilterExecutors(
	proc *process.Process,
	exprs []*plan.Expr,
	allocation *mpool.MPool,
	ownsConstantCastWarnings bool,
) ([]ExpressionExecutor, *ValuePicks, error) {
	var scope expressionDiagnosticScope
	if ownsConstantCastWarnings {
		allocation = nil
		scope = expressionDiagnosticScope{foldOwnedLiteralNumericCast: true, temporalMode: temporalOwnedFilter}
	}
	picks := BindValuePicks(exprs...)
	executors, err := newExpressionExecutorsWithBindings(proc, exprs, allocation, scope, nil, picks)
	if err != nil {
		return nil, nil, err
	}
	return executors, picks, nil
}

// NewExpressionExecutorsSharingValues is
// NewExpressionExecutorsFromPlanExpressionsWithAllocation for an owner's
// list whose value picks picks groups (BindValuePicks).
func NewExpressionExecutorsSharingValues(
	proc *process.Process,
	exprs []*plan.Expr,
	selection *mpool.MPool,
	picks *ValuePicks,
) ([]ExpressionExecutor, error) {
	return newExpressionExecutorsWithBindings(proc, exprs, selection, expressionDiagnosticScope{}, nil, picks)
}

func NewExpressionExecutorsFromPlanExpressions(proc *process.Process, planExprs []*plan.Expr) (executors []ExpressionExecutor, err error) {
	return NewExpressionExecutorsFromPlanExpressionsWithAllocation(proc, planExprs, nil)
}

// NewExpressionExecutorsFromPlanExpressionsWithAllocation builds a complete
// expression tree whose owned MPool vectors use one immutable allocation
// selection. Borrowed input vectors remain owned and charged by their source.
func NewExpressionExecutorsFromPlanExpressionsWithAllocation(
	proc *process.Process,
	planExprs []*plan.Expr,
	selection *mpool.MPool,
	foldOwnedConstantCasts ...bool,
) (executors []ExpressionExecutor, err error) {
	return newExpressionExecutorsWithScope(proc, planExprs, selection, expressionDiagnosticScope{
		foldOwnedLiteralNumericCast: len(foldOwnedConstantCasts) > 0 && foldOwnedConstantCasts[0],
	})
}

// NewJoinBuildExpressionExecutors isolates diagnostics from statement-constant
// subtrees while HashBuild speculatively computes its keys.
func NewJoinBuildExpressionExecutors(
	proc *process.Process,
	planExprs []*plan.Expr,
	selection *mpool.MPool,
	owner *DeferredJoinDiagnostic,
) ([]ExpressionExecutor, error) {
	return newExpressionExecutorsWithScope(proc, planExprs, selection, expressionDiagnosticScope{
		foldOwnedLiteralNumericCast: true,
		joinOwner:                   owner,
	})
}

// NewJoinProbeExpressionExecutors returns borrowed references to the constant
// subtrees that are unconditionally evaluated by the probe expression. The
// returned roots alone own those executors and must be freed exactly once.
func NewJoinProbeExpressionExecutors(
	proc *process.Process,
	planExprs []*plan.Expr,
	selection *mpool.MPool,
	owner *DeferredJoinDiagnostic,
) ([]ExpressionExecutor, []ExpressionExecutor, error) {
	if owner == nil {
		execs, err := NewExpressionExecutorsFromPlanExpressionsWithAllocation(proc, planExprs, selection)
		return execs, nil, err
	}
	if err := plan.RequireLegacyCollations(planExprs); err != nil {
		return nil, nil, err
	}
	activation := make([]ExpressionExecutor, 0)
	execs := make([]ExpressionExecutor, len(planExprs))
	scope := expressionDiagnosticScope{foldOwnedLiteralNumericCast: true, joinOwner: owner}
	for i, expr := range planExprs {
		buildCtx := &expressionExecutorBuildContext{joinActivation: &activation, valueCalls: bindValueCalls(nil, expr)}
		var err error
		execs[i], err = newExpressionExecutorWithAllocation(proc, expr, selection, buildCtx, scope)
		if err != nil {
			for j := 0; j < i; j++ {
				execs[j].Free()
			}
			return nil, nil, err
		}
		execs[i] = buildCtx.root(execs[i])
	}
	return execs, activation, nil
}

func newExpressionExecutorsWithScope(
	proc *process.Process,
	planExprs []*plan.Expr,
	selection *mpool.MPool,
	scope expressionDiagnosticScope,
) ([]ExpressionExecutor, error) {
	return newExpressionExecutorsWithBindings(proc, planExprs, selection, scope, nil, nil)
}

// newExpressionExecutorsWithBindings builds the executors of planExprs. The
// value picks that picks groups share an evaluation across them; with nil,
// picks share within each root.
func newExpressionExecutorsWithBindings(
	proc *process.Process,
	planExprs []*plan.Expr,
	selection *mpool.MPool,
	scope expressionDiagnosticScope,
	bindings map[*plan.Function]*jsonProjectionBinding,
	picks *ValuePicks,
) (executors []ExpressionExecutor, err error) {
	if err := plan.RequireLegacyCollations(planExprs); err != nil {
		return nil, err
	}
	executors = make([]ExpressionExecutor, len(planExprs))
	for i := range executors {
		buildCtx := &expressionExecutorBuildContext{jsonBindings: bindings}
		if picks != nil {
			buildCtx.valueCalls = picks.groups
		} else {
			buildCtx.valueCalls = bindValueCalls(nil, planExprs[i])
		}
		src := function.TextRowsSlot(planExprs[i])
		if src != nil && planExprs[i].GetLit() != nil && planExprs[i].Typ.Id == int32(types.T_bool) {
			if src.ColPos >= 0 && int(src.ColPos) < i {
				executors[i] = &textRowsProjection{
					source: executors[src.ColPos],
					result: vector.NewFunctionResultWrapper(types.T_bool.ToType(), expressionAllocationMP(proc.Mp(), selection)),
				}
				continue
			}
			err = moerr.NewInternalErrorNoCtx("invalid text mask sibling")
		} else {
			executors[i], err = newExpressionExecutorWithAllocation(proc, planExprs[i], selection, buildCtx, scope)
		}
		if err != nil {
			for j := 0; j < i; j++ {
				executors[j].Free()
			}
			return nil, err
		}
		executors[i] = buildCtx.root(executors[i])
	}
	return executors, err
}

func NewExpressionExecutor(proc *process.Process, planExpr *plan.Expr) (ExpressionExecutor, error) {
	return NewExpressionExecutorWithAllocation(proc, planExpr, nil)
}

func NewExpressionExecutorWithAllocation(
	proc *process.Process,
	planExpr *plan.Expr,
	selection *mpool.MPool,
) (ExpressionExecutor, error) {
	if err := plan.RequireLegacyCollations(planExpr); err != nil {
		return nil, err
	}
	buildCtx := &expressionExecutorBuildContext{valueCalls: bindValueCalls(nil, planExpr)}
	executor, err := newExpressionExecutorWithAllocation(proc, planExpr, selection, buildCtx, expressionDiagnosticScope{})
	if err != nil {
		return nil, err
	}
	return buildCtx.root(executor), nil
}

func newExpressionExecutorWithAllocation(
	proc *process.Process,
	planExpr *plan.Expr,
	selection *mpool.MPool,
	buildCtx *expressionExecutorBuildContext,
	scope expressionDiagnosticScope,
) (ExpressionExecutor, error) {
	typ, typeErr := types.TypeFromPlan(planExpr.Typ)
	if typeErr != nil {
		return nil, typeErr
	}
	if planExpr.AuxId < 0 {
		if buildCtx.memos == nil {
			buildCtx.memos = make(map[int32]*memoExpressionState)
		}
		if state, ok := buildCtx.memos[planExpr.AuxId]; ok {
			state.refs.Retain()
			return &memoExpressionExecutor{state: state}, nil
		}
		withoutMemo := *planExpr
		withoutMemo.AuxId = 0
		executor, err := newExpressionExecutorWithAllocation(proc, &withoutMemo, selection, buildCtx, scope)
		if err != nil {
			return nil, err
		}
		_, hasTextRows := executorTextRows(executor)
		state := &memoExpressionState{
			executor: executor, refs: 1, hasTextRows: hasTextRows,
			cacheErrors: buildCtx.cacheMemoErrors,
		}
		buildCtx.memos[planExpr.AuxId] = state
		buildCtx.states = append(buildCtx.states, state)
		return &memoExpressionExecutor{state: state}, nil
	}
	// ownerMP allocates every vector this executor owns; an accounted view
	// charges them to the expression's account.
	ownerMP := expressionAllocationMP(proc.Mp(), selection)
	switch t := planExpr.Expr.(type) {
	case *plan.Expr_Slot:
		return newDependentSlotExecutor(proc, t.Slot, typ, selection)
	case *plan.Expr_Lit:
		vec, err := generateConstExpressionExecutor(proc, typ, t.Lit, selection)
		if err != nil {
			return nil, err
		}
		executor := NewFixedVectorExpressionExecutor(ownerMP, false, vec)
		executor.isBin = LiteralIsBin(t.Lit)
		executor.textLiteral = types.StaticStringDomain(typ) == types.StringDomainBinary && function.TextRowSource(planExpr)
		return executor, nil

	case *plan.Expr_T:
		vec, err := newExpressionConstNull(typ, 1, selection)
		if err != nil {
			return nil, err
		}
		return NewFixedVectorExpressionExecutor(ownerMP, false, vec), nil

	case *plan.Expr_Col:
		ce := NewColumnExpressionExecutor()
		*ce = ColumnExpressionExecutor{
			mp:         ownerMP,
			relIndex:   int(t.Col.RelPos),
			colIndex:   int(t.Col.ColPos),
			typ:        typ,
			allocation: selection,
		}
		if src := projectedTextColumn(planExpr, typ); src != nil {
			ce.textColumn = &textRowColumn{pos: int(src.ColPos)}
		}
		// [issue#19574]
		// if < 0, it's special for agg or others.
		if ce.relIndex < 0 {
			ce.relIndex = 0
		}
		return ce, nil

	case *plan.Expr_P:
		executor := NewParamExpressionExecutor(ownerMP, int(t.P.Pos), typ)
		executor.allocation = selection
		if !paramTypeReadsTextTransport(typ.Oid) {
			// ParamRef describes the SQL source domain. When the process has no
			// typed value for it (for example a remote peer that only received
			// the TEXT transport), read the TEXT value through a cast built in
			// this expression's own context.
			cast, err := function.GetFunctionByName(proc.Ctx, "cast", []types.Type{types.T_text.ToType(), typ})
			if err != nil {
				executor.Free()
				return nil, err
			}
			physical := &plan.Expr{Typ: planExpr.Typ, Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "cast", Obj: cast.GetEncodedOverloadID()},
				Args: []*plan.Expr{
					{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: t.P.Pos}}},
					{Typ: planExpr.Typ, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
				},
			}}}
			executor.textFallback, err = newExpressionExecutorWithAllocation(proc, physical, selection, buildCtx, scope)
			if err != nil {
				executor.Free()
				return nil, err
			}
		}
		return executor, nil

	case *plan.Expr_V:
		// Validate the full wire value before converting to the uint8 domain.
		if t.V.BoundStringDomain > uint32(types.RuntimeStringBinary)+1 ||
			(t.V.BoundStringDomain != 0 && (t.V.System || !typ.Oid.IsMySQLString())) {
			return nil, moerr.NewInvalidInputf(proc.Ctx, "invalid bound user variable string domain %d", t.V.BoundStringDomain)
		}
		ve := NewVarExpressionExecutor()
		*ve = VarExpressionExecutor{
			mp:         ownerMP,
			name:       t.V.Name,
			system:     t.V.System,
			global:     t.V.Global,
			typ:        typ,
			allocation: selection,
		}
		return ve, nil

	case *plan.Expr_Vec:
		vec := vector.NewVec(types.T_any.ToType(), ownerMP)
		err := vec.UnmarshalBinary(t.Vec.Data)
		if err != nil {
			vec.Free(ownerMP)
			return nil, err
		}
		// The opaque payload may carry a different type than the enclosing Expr.
		// Decoding permits known metadata; executing it still requires admission.
		if err := plan.RequireLegacyCollations(vec.GetType().PlanType()); err != nil {
			vec.Free(ownerMP)
			return nil, err
		}
		// The stable Vector payload does not carry runtime provenance. LiteralVec
		// explicitly records its uniform owner because the same container is used
		// for SQL constants and runtime-filter payloads.
		if rawSource := t.Vec.GetStringSource(); rawSource > uint32(types.StringSourceCOMStmt) {
			vec.Free(ownerMP)
			return nil, moerr.NewInvalidInputf(proc.Ctx, "invalid literal vector string source %d", rawSource)
		}
		return NewFixedVectorExpressionExecutor(ownerMP, true, vec), nil

	case *plan.Expr_List:
		executor := NewListExpressionExecutor()
		resultVecTyp := t.List.List[0].GetTyp()
		typ := types.MustTypeFromPlan(resultVecTyp)
		if err := executor.init(proc, typ, len(t.List.List), selection); err != nil {
			executor.Free()
			return nil, err
		}
		for i := range executor.parameterExecutor {
			subExecutor, paramErr := newExpressionExecutorWithAllocation(proc, t.List.List[i], selection, buildCtx, scope)
			if paramErr != nil {
				executor.Free()
				return nil, paramErr
			}
			executor.SetParameter(i, subExecutor)
		}
		return executor, nil

	case *plan.Expr_F:
		// A Starlark or jq routine call runs as the call of its language's
		// built-in, whose execution binds the body to the language's runtime.
		if routineCall := t.F.GetRoutineCall(); routineCall != nil && !function.IsScriptLanguage(routineCall.Language) {
			executor, err := newRoutineCallExecutor(proc, t.F, routineCall, typ, selection)
			if err != nil {
				return nil, err
			}
			for i := range executor.parameterExecutor {
				child, childErr := newExpressionExecutorWithAllocation(proc, t.F.Args[i], selection, buildCtx, scope)
				if childErr != nil {
					executor.Free()
					return nil, childErr
				}
				executor.SetParameter(i, child)
			}
			return executor, nil
		}
		overloadID := t.F.GetFunc().GetObj()
		// Validate before allocating the result wrapper, including plans retained
		// from the pre-versioned unary TIMESTAMP implementation.
		fid, oid := function.DecodeOverloadID(overloadID)
		if fid == function.LOAD_FK_IGNORE_CHECK {
			if err := function.RequireLoadFKIgnoreProtocol(proc.Ctx, proc); err != nil {
				return nil, err
			}
		}
		if fid == function.TIMESTAMP && oid >= 0 && oid <= 10 {
			want := types.T_timestamp
			if oid >= 5 {
				want = types.T_datetime
			}
			if typ.Oid != want {
				return nil, moerr.NewNotSupportedNoCtx("TIMESTAMP result vector contract mismatch requires rebinding")
			}
		}
		overload, err := function.GetFunctionById(proc.Ctx, overloadID)
		if err != nil {
			return nil, err
		}
		group := buildCtx.valueCalls[t.F]
		if group != nil && group.state != nil {
			group.state.refs.Retain()
			return &valuePickExecutor{state: group.state, pick: int(t.F.ValueIndex) - 1}, nil
		}
		var call *function.ValueCall

		deferDiagnostic := scope.joinOwner != nil &&
			function.IsStatementConstantInput(planExpr) && !function.ContainsRowScopedConversion(planExpr)
		executor := NewFunctionExpressionExecutor()
		{
			// init function folding status.
			executor.folded.reset(ownerMP)
		}
		{
			// init function information for evaluation.
			executor.overloadID = overloadID
			executor.jsonProjection = buildCtx.jsonBindings[t.F]
			// Dynamic casts retain row-level diagnostics. Only the designated
			// coordinator filter may fold a literal cast once per execution.
			executor.stringToNumericCast = !overload.CannotFold() &&
				isStringToNumericCast(planExpr, scope.foldOwnedLiteralNumericCast)
			executor.rowScopedDecimalCast = function.IsExplicitDecimalCast(planExpr)
			executor.volatile = overload.IsVolatile() || executor.stringToNumericCast || executor.rowScopedDecimalCast
			executor.rowScopedDiagnostics = overload.HasRowScopedDiagnostics() ||
				(function.IsTemporalTextDiagnosticCall(planExpr) && scope.temporalDiagnosticsPerRow(planExpr, deferDiagnostic))
			executor.timeDependent = overload.IsRealTimeRelated()
			executor.fid, _ = function.DecodeOverloadID(overloadID)
			if group != nil {
				call, err = overload.GetValueCall(t.F, ownerMP)
				if err == nil {
					executor.evalFn, executor.resetFn, executor.freeFn = call.Eval, call.Reset, call.Free
				}
			} else {
				err = executor.bindExecution(overload.GetPlanExecution(t.F))
			}
			if err != nil {
				executor.Free()
				return nil, err
			}
		}
		if err = executor.init(proc, len(t.F.Args), typ, selection); err != nil {
			executor.Free()
			return nil, err
		}
		executor.parameterTypes = make([]types.Type, len(t.F.Args))
		for i, arg := range t.F.Args {
			executor.parameterTypes[i] = types.MustTypeFromPlan(arg.Typ)
		}

		childScope := scope
		if deferDiagnostic {
			childScope.joinOwner = nil
			childScope.temporalMode = temporalDeferredJoin
		}
		conditional := executor.fid == function.JSON_SEARCH || executor.fid == function.IFF || executor.fid == function.CASE || executor.fid == function.COALESCE
		if !deferDiagnostic && (conditional || executor.fid == function.ELT && int32(executor.overloadID) == 1) {
			childScope.conditionalJoin = true
		}
		// Every row-dependent ELT guards temporal folding, while only its lazy
		// overload guards join activation. Deferred ownership takes precedence.
		if childScope.temporalMode == temporalOwnedFilter && (conditional || executor.fid == function.ELT) &&
			!function.IsStatementConstantInput(planExpr) {
			childScope.temporalMode = temporalPerRow
		}
		for i := range executor.parameterExecutor {
			subExecutor, paramErr := newExpressionExecutorWithAllocation(proc, t.F.Args[i], selection, buildCtx, childScope)
			if paramErr != nil {
				executor.Free()
				return nil, paramErr
			}
			executor.SetParameter(i, subExecutor)
		}
		executor.bindTextRows(planExpr)
		if deferDiagnostic {
			wrapped := &deferredJoinConstantExecutor{
				executor:  executor,
				owner:     scope.joinOwner,
				typ:       typ,
				selection: selection,
			}
			if buildCtx.joinActivation != nil && !scope.conditionalJoin {
				*buildCtx.joinActivation = append(*buildCtx.joinActivation, wrapped)
			}
			return wrapped, nil
		}
		if group != nil {
			group.state = newValueCallState(executor, call, t.F)
			if group.picks == nil {
				buildCtx.values = append(buildCtx.values, group.state)
			} else {
				group.picks.states = append(group.picks.states, group.state)
			}
			return &valuePickExecutor{state: group.state, pick: group.state.pick}, nil
		}
		executor.fuseByteRoundTrip(planExpr)
		return executor, nil
	}

	return nil, moerr.NewNYI(proc.Ctx, fmt.Sprintf("unsupported expression executor for %v now", planExpr))
}

func isStringToNumericCast(expr *plan.Expr, foldOwnedLiteral bool) bool {
	if expr == nil {
		return false
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || len(f.Args) == 0 {
		return false
	}
	name := f.Func.GetObjName()
	switch name {
	case "cast", "cast_strict", "cast_assign", "cast_ignore":
	default:
		return false
	}
	source := types.T(f.Args[0].Typ.Id)
	target := types.T(expr.Typ.Id)
	if !source.IsMySQLString() || !target.ToType().IsNumeric() {
		return false
	}
	return name != "cast" || f.GetSyntaxExplicitCast() || !foldOwnedLiteral ||
		!function.IsStatementConstantInput(f.Args[0])
}

// expressionAllocationMP returns the pool expression-owned vectors allocate
// from: the accounted view when the expression has one, otherwise mp.
func expressionAllocationMP(mp *mpool.MPool, allocation *mpool.MPool) *mpool.MPool {
	if allocation != nil {
		return allocation
	}
	return mp
}

func newExpressionOffHeapVector(
	typ types.Type,
	mp *mpool.MPool,
) (*vector.Vector, error) {
	return vector.NewVec(typ, mp), nil
}

func newExpressionConstNull(
	typ types.Type,
	length int,
	allocation *mpool.MPool,
) (*vector.Vector, error) {
	return vector.NewConstNull(typ, length, allocation), nil
}

func newExpressionConstFixed[T any](
	typ types.Type,
	value T,
	length int,
	mp *mpool.MPool,
	allocation *mpool.MPool,
) (*vector.Vector, error) {
	return vector.NewConstFixed(typ, value, length, expressionAllocationMP(mp, allocation))
}

func newExpressionConstBytes(
	typ types.Type,
	value []byte,
	length int,
	mp *mpool.MPool,
	allocation *mpool.MPool,
) (*vector.Vector, error) {
	return vector.NewConstBytes(typ, value, length, expressionAllocationMP(mp, allocation))
}

func newExpressionConstArray[T types.ArrayElement](
	typ types.Type,
	value []T,
	length int,
	mp *mpool.MPool,
	allocation *mpool.MPool,
) (*vector.Vector, error) {
	return vector.NewConstArray(typ, value, length, expressionAllocationMP(mp, allocation))
}

// FixedVectorExpressionExecutor
// the content of its vector is fixed.
// e.g.
//
//	ConstVector [1, 1, 1, 1, 1]
//	ConstVector [null, null, null]
//	ListVector  ["1", "2", "3", null, "5"]
type FixedVectorExpressionExecutor struct {
	m *mpool.MPool

	noNeedToSetLength bool
	resultVector      *vector.Vector
	// isBin records that resultVector is a plan literal spelled as a
	// hex/bit literal (see LiteralIsBin).
	isBin       bool
	textLiteral bool
}

type FunctionExpressionExecutor struct {
	textRows   *stringSelection
	m          *mpool.MPool
	allocation *mpool.MPool
	// resultType is the declared function return type. Some built-ins refine
	// result metadata (for example temporal scale or decimal width/scale) at
	// runtime, so reusable result vectors must start each evaluation from this
	// stable type before the function applies the current runtime metadata.
	resultType types.Type
	// parameterTypes retain the plan's semantic argument domains. Materialized
	// column vectors can carry only their physical OID after scan/materialization,
	// so Unicode string consumers need this metadata restored at the function
	// boundary.
	parameterTypes []types.Type
	functionInformationForEval
	// branchRows and branchScratch hold the rows each branch of IFF, CASE,
	// COALESCE and JSON ELT is evaluated on. They are allocated from m on
	// first use, re-initialized per batch, and freed in Free.
	branchRows    bitmap.Bitmap
	branchScratch bitmap.Bitmap
	// nonNullRows holds the selected rows without a NULL argument, for a call
	// that skips NULL rows (skipNullRows). Allocated from m on first use,
	// reused across batches, freed in Free.
	nonNullRows bitmap.Bitmap
	// Function implementations evaluate every row they are given: evaluating
	// an unselected row could raise an error or perform a side effect. For a
	// partial selection we therefore compact row-aligned parameters, evaluate
	// only selected rows, and scatter the result back to the original row
	// positions. These buffers are allocated lazily and reused across batches.
	parameterGather
	dictEval           dictEval
	selectedResult     vector.FunctionResultWrapper
	selectedNullResult *vector.Vector

	resultVector vector.FunctionResultWrapper
	// parameters related
	parameterResults  []*vector.Vector
	parameterExecutor []ExpressionExecutor
	// argumentIsBin is the per-argument binary-literal flag published to the
	// kernel through its result wrapper; nil while no argument is binary.
	argumentIsBin  []bool
	jsonProjection *jsonProjectionBinding
	byteRoundTrip  byteRoundTripKind
	iffNullResults [2]*vector.Vector
	// absorbedParameter is an executor-owned, non-NULL placeholder for a
	// proven-unobservable AND RHS or zero-count REPEAT source.
	absorbedParameter *vector.Vector
}

type ColumnExpressionExecutor struct {
	textColumn *textRowColumn
	mp         *mpool.MPool
	allocation *mpool.MPool
	relIndex   int
	colIndex   int

	// result type.
	typ types.Type
	// we should new and cache a null vector here.
	// because we need to change its type when doing the execution for const null vector.
	// but other process may using its type at the same time.
	nullVecCache *vector.Vector
}

func (expr *ColumnExpressionExecutor) GetRelIndex() int {
	return expr.relIndex
}

func (expr *ColumnExpressionExecutor) GetColIndex() int {
	return expr.colIndex
}

type ParamExpressionExecutor struct {
	mp         *mpool.MPool
	allocation *mpool.MPool
	null       *vector.Vector
	// maskedNull is separate from null/vec because it is not a resolved
	// parameter value and must never participate in the folded-value cache.
	maskedNull *vector.Vector
	vec        *vector.Vector
	pos        int
	typ        types.Type

	folded     bool
	foldedNull bool

	// typedVec is this execution's typed parameter: normally typedRef, a
	// read-only reference to the value the process holds; an owned vector
	// only for a conversion the process could not hold.
	typedVec    *vector.Vector
	typedRef    vector.Vector
	typedFolded bool
	// typedFrom is the process's typed parameter typedVec was read from. A
	// different one means new values were installed: typedVec is stale.
	typedFrom *vector.Vector
	// textRef is vec when vec references the TEXT transport, textFrom.
	textRef  vector.Vector
	textFrom *vector.Vector
	// textFallback reads a non-string parameter from the TEXT transport when
	// the process holds no typed value for it.
	textFallback ExpressionExecutor
	// adapter casts a typed value whose source type (adapterSource) differs
	// from typ.
	adapter       ExpressionExecutor
	adapterSource types.Type

	// vecIsBin records that vec holds a binary-flagged prepared parameter
	// of this execution.
	vecIsBin bool
}

func sameParamType(a, b types.Type) bool {
	return a.Oid == b.Oid && a.Width == b.Width && a.Scale == b.Scale
}

// route picks the source of a non-string parameter for this execution: the
// typed value itself (typed), or a cast adapter. Both nil means the TEXT
// transport is read directly.
func (expr *ParamExpressionExecutor) route(proc *process.Process) (typed *vector.Vector, adapter ExpressionExecutor, err error) {
	if paramTypeReadsTextTransport(expr.typ.Oid) {
		return nil, nil, nil
	}
	src := proc.GetTypedPrepareParam(expr.pos)
	if src == nil || src.IsConstNull() || src.GetType().Oid.IsMySQLString() {
		return nil, expr.textFallback, nil
	}
	if sameParamType(*src.GetType(), expr.typ) {
		return src, nil, nil
	}
	// An integer that fits the bound integer type converts exactly. The
	// process converts it once per execution; without a conversion store
	// evalTyped converts it itself.
	converted, err := proc.GetTypedPrepareParamAsInteger(expr.pos, expr.typ)
	if err != nil {
		return nil, nil, err
	}
	if converted != nil {
		return converted, nil, nil
	}
	if _, ok := process.TypedIntegerParamBits(src, expr.typ); ok {
		return src, nil, nil
	}
	source := *src.GetType()
	if expr.adapter != nil {
		if sameParamType(expr.adapterSource, source) {
			return nil, expr.adapter, nil
		}
		expr.adapter.Free()
		expr.adapter = nil
	}
	cast, err := function.GetFunctionByName(proc.Ctx, "cast", []types.Type{source, expr.typ})
	if err != nil {
		return nil, nil, err
	}
	targetType := expr.typ.PlanType()
	physical := &plan.Expr{Typ: targetType, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "cast", Obj: cast.GetEncodedOverloadID()},
		Args: []*plan.Expr{
			{Typ: source.PlanType(), Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(expr.pos)}}},
			{Typ: targetType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		},
	}}}
	expr.adapter, err = NewExpressionExecutorWithAllocation(proc, physical, expr.allocation)
	if err != nil {
		return nil, nil, err
	}
	expr.adapterSource = source
	return nil, expr.adapter, nil
}

// evalTyped returns this execution's typed parameter. A value of the bound
// type is a read-only reference to the process-owned constant, which lives for
// the whole execution: a parameter is materialized once per execution, never
// per executor. Only an integer conversion without a process conversion store
// is materialized here.
func (expr *ParamExpressionExecutor) evalTyped(proc *process.Process, src *vector.Vector, rowCount int) (*vector.Vector, error) {
	if !expr.typedFolded {
		if expr.typedVec != nil {
			expr.typedVec.Free(expr.mp)
			expr.typedVec = nil
		}
		var vec *vector.Vector
		var err error
		if sameParamType(*src.GetType(), expr.typ) {
			if err = src.WindowInto(&expr.typedRef, 0, src.Length()); err == nil {
				vec = &expr.typedRef
			}
		} else if bits, ok := process.TypedIntegerParamBits(src, expr.typ); ok {
			vec, err = process.NewIntegerParamConst(expr.typ, bits, expr.mp)
		} else {
			err = moerr.NewInternalErrorNoCtxf("typed parameter %s cannot be read as %s",
				src.GetType().String(), expr.typ.String())
		}
		if err != nil {
			return nil, err
		}
		expr.typedVec = vec
		expr.typedFolded = true
		expr.typedFrom = proc.GetTypedPrepareParam(expr.pos)
	}
	expr.typedVec.SetLength(rowCount)
	return expr.typedVec, nil
}

func (expr *ParamExpressionExecutor) Eval(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error) {
	var typed *vector.Vector
	var err error
	// Once this execution's typed value is folded, its route is settled,
	// unless the process now holds other typed values.
	if expr.typedFolded && proc.GetTypedPrepareParam(expr.pos) != expr.typedFrom {
		expr.typedFolded = false
	}
	if !expr.typedFolded {
		var adapter ExpressionExecutor
		typed, adapter, err = expr.route(proc)
		if err != nil {
			return nil, err
		}
		// A conversion owns the selection handling of its whole subtree.
		if adapter != nil {
			return adapter.Eval(proc, batches, selectList)
		}
	}
	// Scalar values stay physically constant, but their logical cardinality
	// must follow the input batch for downstream materialization and shuffle.
	rowCount := expressionRowCount(batches)
	if noRowsSelected(selectList, rowCount) {
		if expr.maskedNull == nil {
			expr.maskedNull, err = newExpressionConstNull(expr.typ, 1, expr.allocation)
			if err != nil {
				return nil, err
			}
		}
		expr.maskedNull.SetLength(rowCount)
		return expr.maskedNull, nil
	}
	if typed != nil || expr.typedFolded {
		return expr.evalTyped(proc, typed, rowCount)
	}
	// A folded value belongs to the TEXT transport it was read from.
	if expr.folded && proc.GetPrepareParams() != expr.textFrom {
		expr.folded = false
	}
	if expr.folded {
		if expr.foldedNull {
			expr.null.SetLength(rowCount)
			return expr.null, nil
		}
		expr.vec.SetLength(rowCount)
		return expr.vec, nil
	}

	val, err := proc.GetPrepareParamsAt(expr.pos)
	if err != nil {
		return nil, err
	}

	if val == nil {
		if expr.null == nil {
			expr.null, err = newExpressionConstNull(expr.typ, 1, expr.allocation)
			if err != nil {
				return nil, err
			}
		}
		expr.folded = true
		expr.foldedNull = true
		expr.textFrom = proc.GetPrepareParams()
		expr.null.SetLength(rowCount)
		return expr.null, nil
	}

	// The value is a read-only reference to its row of the TEXT transport,
	// which the prepared statement owns for the whole execution: reading a
	// string parameter allocates nothing.
	transport := proc.GetPrepareParams()
	row := expr.pos
	if transport.IsConst() {
		row = 0
	}
	if expr.vec != nil && expr.vec != &expr.textRef {
		expr.vec.Free(expr.mp)
	}
	expr.vec = nil
	if err = transport.WindowInto(&expr.textRef, row, row+1); err != nil {
		return nil, err
	}
	expr.textRef.SetType(expr.typ)
	expr.textRef.ToConst()
	expr.vec = &expr.textRef
	expr.vecIsBin = proc.GetPrepareParamIsBin(expr.pos)
	expr.folded = true
	expr.foldedNull = false
	expr.textFrom = transport
	expr.vec.SetLength(rowCount)
	return expr.vec, nil
}

func (expr *ParamExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	_, adapter, err := expr.route(proc)
	if err != nil {
		return nil, err
	}
	if adapter != nil {
		return adapter.EvalWithoutResultReusing(proc, batches, nil)
	}
	vec, err := expr.Eval(proc, batches, nil)
	if err != nil {
		return nil, err
	}
	switch vec {
	case expr.null:
		expr.null = nil
	case expr.typedVec:
		if vec.IsReadOnly() {
			// The caller owns the result; the parameter itself stays shared.
			return vec.Dup(expr.mp)
		}
		expr.typedVec = nil
		expr.typedFolded = false
	case &expr.textRef:
		// The caller owns the result; the parameter itself stays shared. The
		// reference keeps the whole TEXT transport area, which holds every
		// parameter, so copy only this value.
		return vector.NewConstBytes(*vec.GetType(), vec.GetBytesAt(0), vec.Length(), expr.mp)
	default:
		expr.vec = nil
	}
	expr.folded = false
	expr.foldedNull = false
	return vec, nil
}

func (expr *ParamExpressionExecutor) Free() {
	if expr == nil {
		return
	}

	if expr.vec != nil {
		expr.vec.Free(expr.mp)
		expr.vec = nil
	}
	if expr.null != nil {
		expr.null.Free(expr.mp)
		expr.null = nil
	}
	if expr.maskedNull != nil {
		expr.maskedNull.Free(expr.mp)
		expr.maskedNull = nil
	}
	if expr.typedVec != nil {
		expr.typedVec.Free(expr.mp)
		expr.typedVec = nil
	}
	if expr.adapter != nil {
		expr.adapter.Free()
		expr.adapter = nil
	}
	if expr.textFallback != nil {
		expr.textFallback.Free()
		expr.textFallback = nil
	}
	reuse.Free[ParamExpressionExecutor](expr, nil)
}

func (expr *ParamExpressionExecutor) IsColumnExpr() bool {
	return false
}

type VarExpressionExecutor struct {
	mp         *mpool.MPool
	allocation *mpool.MPool
	null       *vector.Vector
	// maskedNull lets a skipped variable avoid the resolver without changing
	// the value cache used by a later selected evaluation.
	maskedNull *vector.Vector
	vec        *vector.Vector

	name   string
	system bool
	global bool
	typ    types.Type

	// isBin records that the variable's current value (vec or null) is
	// binary-flagged; it is resolved on every evaluation.
	isBin bool
}

func (expr *VarExpressionExecutor) Eval(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error) {
	// Scalar values stay physically constant, but their logical cardinality
	// must follow the input batch for downstream materialization and shuffle.
	rowCount := expressionRowCount(batches)
	if noRowsSelected(selectList, rowCount) {
		if expr.maskedNull == nil {
			var err error
			expr.maskedNull, err = newExpressionConstNull(expr.typ, 1, expr.allocation)
			if err != nil {
				return nil, err
			}
		}
		expr.maskedNull.SetLength(rowCount)
		return expr.maskedNull, nil
	}
	resolveVariableFunc := proc.GetResolveVariableFunc()
	if resolveVariableFunc == nil {
		return nil, moerr.NewInternalErrorf(proc.Ctx, "resolve variable function is not set for variable %s", expr.name)
	}
	val, err := resolveVariableFunc(expr.name, expr.system, expr.global)
	if err != nil {
		return nil, err
	}
	if expr.isBin, err = userVariableIsBin(proc, expr.name, expr.system, expr.global); err != nil {
		return nil, err
	}
	if val == nil {
		if expr.null == nil {
			expr.null, err = util.GenVectorByVarValueWithAllocation(
				proc, expr.typ, nil, expr.allocation,
			)
		}
		if err == nil {
			expr.null.SetLength(rowCount)
		}
		return expr.null, err
	}

	if expr.vec == nil {
		expr.vec, err = util.GenVectorByVarValueWithAllocation(
			proc, expr.typ, val, expr.allocation,
		)
	} else if !expr.typ.IsVarlen() || expr.typ.Oid == types.T_json || expr.typ.Oid.IsArray() {
		// Fixed-width user-variable values (including DECIMAL), JSON values, and
		// array/vector values need typed reconstruction on every evaluation.
		// Reusing the generic varlena update path would either reinterpret a
		// fixed vector's backing memory as a Varlena, skip JSON's binary
		// encoding, or replace array element bytes with display text such as
		// "[1 2 3]".
		expr.vec.Free(expr.mp)
		expr.vec, err = util.GenVectorByVarValueWithAllocation(
			proc, expr.typ, val, expr.allocation,
		)
	} else {
		switch v := val.(type) {
		case []byte:
			err = vector.SetConstBytes(expr.vec, v, 1, expr.mp)
		case string:
			err = vector.SetConstBytes(expr.vec, commonutil.UnsafeStringToBytes(v), 1, expr.mp)
		default:
			err = vector.SetConstBytes(expr.vec, commonutil.UnsafeStringToBytes(fmt.Sprintf("%v", v)), 1, expr.mp)
		}
	}
	if err == nil {
		expr.vec.SetLength(rowCount)
	}
	return expr.vec, err
}

func (expr *VarExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	vec, err := expr.Eval(proc, batches, nil)
	if err != nil {
		return nil, err
	}
	if vec == expr.null {
		expr.null = nil
		return vec, nil
	}
	expr.vec = nil
	return vec, nil
}

func (expr *VarExpressionExecutor) Free() {
	if expr == nil {
		return
	}
	if expr.vec != nil {
		expr.vec.Free(expr.mp)
		expr.vec = nil
	}
	if expr.null != nil {
		expr.null.Free(expr.mp)
		expr.null = nil
	}
	if expr.maskedNull != nil {
		expr.maskedNull.Free(expr.mp)
		expr.maskedNull = nil
	}
	reuse.Free[VarExpressionExecutor](expr, nil)
}

func (expr *VarExpressionExecutor) IsColumnExpr() bool {
	return false
}

type ListExpressionExecutor struct {
	mp         *mpool.MPool
	allocation *mpool.MPool

	typ               types.Type
	resultVector      *vector.Vector
	parameterExecutor []ExpressionExecutor
}

func (expr *ListExpressionExecutor) Eval(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error) {

	if expr.resultVector == nil {
		var err error
		expr.resultVector, err = newExpressionOffHeapVector(expr.typ, expr.mp)
		if err != nil {
			return nil, err
		}
	} else {
		expr.resultVector.CleanOnlyData()
	}
	if err := expr.resultVector.PreExtend(len(expr.parameterExecutor), expr.mp); err != nil {
		return nil, err
	}
	for i := range expr.parameterExecutor {
		vec, err := expr.parameterExecutor[i].Eval(proc, batches, selectList)
		if err != nil {
			return nil, err
		}
		err = expr.resultVector.UnionOne(vec, 0, expr.mp)
		if err != nil {
			return nil, err
		}
	}
	expr.resultVector.SetLength(len(expr.parameterExecutor))
	return expr.resultVector, nil
}

func (expr *ListExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	vec, err := expr.Eval(proc, batches, nil)
	if err != nil {
		return nil, err
	}
	expr.resultVector = nil
	return vec, nil
}

func (expr *ListExpressionExecutor) Free() {
	if expr == nil {
		return
	}
	for _, e := range expr.parameterExecutor {
		if e != nil {
			e.Free()
		}
	}
	if expr.resultVector != nil {
		expr.resultVector.Free(expr.mp)
		expr.resultVector = nil
	}
	reuse.Free[ListExpressionExecutor](expr, nil)
}

func (expr *ListExpressionExecutor) IsColumnExpr() bool {
	return false
}

func (expr *ListExpressionExecutor) Init(proc *process.Process, typ types.Type, parameterNum int) {
	if err := expr.init(proc, typ, parameterNum, nil); err != nil {
		panic(err)
	}
}

func (expr *ListExpressionExecutor) init(
	proc *process.Process,
	typ types.Type,
	parameterNum int,
	selection *mpool.MPool,
) error {
	m := expressionAllocationMP(proc.Mp(), selection)

	expr.typ = typ
	expr.mp = m
	expr.allocation = selection
	expr.parameterExecutor = make([]ExpressionExecutor, parameterNum)
	var err error
	expr.resultVector, err = newExpressionOffHeapVector(typ, m)
	return err
}

func (expr *ListExpressionExecutor) SetParameter(index int, executor ExpressionExecutor) {
	expr.parameterExecutor[index] = executor
}

func (expr *ListExpressionExecutor) ResetForNextQuery() {
	for _, e := range expr.parameterExecutor {
		e.ResetForNextQuery()
	}
}

func (expr *FunctionExpressionExecutor) Init(
	proc *process.Process,
	parameterNum int,
	retType types.Type) (err error) {
	return expr.init(proc, parameterNum, retType, nil)
}

func (expr *FunctionExpressionExecutor) init(
	proc *process.Process,
	parameterNum int,
	retType types.Type,
	selection *mpool.MPool,
) (err error) {
	m := expressionAllocationMP(proc.Mp(), selection)

	expr.m = m
	expr.allocation = selection
	expr.resultType = retType
	expr.parameterResults = make([]*vector.Vector, parameterNum)
	expr.parameterExecutor = make([]ExpressionExecutor, parameterNum)

	expr.resultVector = vector.NewFunctionResultWrapper(retType, m)
	return nil
}

func (expr *FunctionExpressionExecutor) resetResultType(result vector.FunctionResultWrapper) {
	if result == nil {
		return
	}
	if vec := result.GetResultVector(); vec != nil {
		vec.SetType(expr.resultType)
	}
}

func expressionRowCount(batches []*batch.Batch) int {
	if len(batches) > 0 {
		return batches[0].RowCount()
	}
	return 1
}

func (expr *FunctionExpressionExecutor) EvalIff(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (err error) {
	expr.parameterResults[0], err = expr.parameterExecutor[0].Eval(proc, batches, selectList)
	if err != nil {
		return err
	}
	rowCount := expressionRowCount(batches)
	trueBranch, falseBranch := &expr.branchRows, &expr.branchScratch
	if err = trueBranch.InitWithSize(int64(rowCount), expr.m); err != nil {
		return err
	}
	if err = falseBranch.InitWithSize(int64(rowCount), expr.m); err != nil {
		return err
	}
	mode := function.CompatibilityModeFromProcess(proc)
	conditionIsBin := isBinaryLiteralResult(expr.parameterExecutor[0], expr.parameterResults[0])

	for i := 0; i < rowCount; i++ {
		if selectList != nil && !selectList.Contains(uint64(i)) {
			continue
		}
		truth, err := function.IffConditionTruthyAt(expr.parameterResults[0], uint64(i), conditionIsBin, mode)
		if err != nil {
			return err
		}
		if truth {
			trueBranch.Add(uint64(i))
		} else {
			falseBranch.Add(uint64(i))
		}
	}

	if !trueBranch.IsEmpty() {
		expr.parameterResults[1], err = expr.parameterExecutor[1].Eval(proc, batches, trueBranch)
		if err != nil {
			return err
		}
	} else {
		expr.parameterResults[1], err = expr.iffNullResult(0, rowCount)
		if err != nil {
			return err
		}
	}
	if !falseBranch.IsEmpty() {
		expr.parameterResults[2], err = expr.parameterExecutor[2].Eval(proc, batches, falseBranch)
		if err != nil {
			return err
		}
		return nil
	}
	expr.parameterResults[2], err = expr.iffNullResult(1, rowCount)
	return err
}

// EvalJSONStringElt evaluates the selector first and masks each value subtree.
// Only overload 1 has this JSON-aware, selected-consumer execution contract.
func (expr *FunctionExpressionExecutor) EvalJSONStringElt(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) error {
	index, err := expr.parameterExecutor[0].Eval(proc, batches, selectList)
	if err != nil {
		return err
	}
	expr.parameterResults[0] = index
	rowCount := expressionRowCount(batches)
	selected := &expr.branchRows
	var signedIndex vector.FunctionParameterWrapper[int64]
	var unsignedIndex vector.FunctionParameterWrapper[uint64]
	switch index.GetType().Oid {
	case types.T_int64:
		signedIndex = vector.GenerateFunctionFixedTypeParameter[int64](index)
	case types.T_uint64, types.T_bit:
		unsignedIndex = vector.GenerateFunctionFixedTypeParameter[uint64](index)
	}
	for branch := 1; branch < len(expr.parameterExecutor); branch++ {
		if err = selected.InitWithSize(int64(rowCount), expr.m); err != nil {
			return err
		}
		for row := 0; row < rowCount; row++ {
			if selectList != nil && !selectList.Contains(uint64(row)) {
				continue
			}
			match := false
			switch {
			case signedIndex != nil:
				value, isNull := signedIndex.GetValue(uint64(row))
				match = !isNull && value == int64(branch)
			case unsignedIndex != nil:
				value, isNull := unsignedIndex.GetValue(uint64(row))
				match = !isNull && value == uint64(branch)
			}
			if match {
				selected.Add(uint64(row))
			}
		}
		expr.parameterResults[branch], err = expr.parameterExecutor[branch].Eval(proc, batches, selected)
		if err != nil {
			return err
		}
	}
	return nil
}

// initSelected sets b to the rows sel selects among the first rowCount rows;
// a nil sel selects all of them. b is owned by the executor and reused.
func (expr *FunctionExpressionExecutor) initSelected(b, sel *bitmap.Bitmap, rowCount int) error {
	if sel == nil {
		if err := b.InitWithSize(int64(rowCount), expr.m); err != nil {
			return err
		}
		if rowCount > 0 {
			b.AddRange(0, uint64(rowCount))
		}
		return nil
	}
	return b.InitWith(sel, expr.m)
}

// A prepared numeric parameter can pass through a runtime CAST before the
// private integer-argument conversion. CAST may materialize a flat vector
// even though its input is a scalar. Only follow CASTs here: an arbitrary
// function of a scalar need not itself have scalar semantics.
func scalarIntegerArgumentSource(executor ExpressionExecutor) bool {
	switch source := executor.(type) {
	case *memoExpressionExecutor:
		return scalarIntegerArgumentSource(source.state.executor)
	case fusedExpressionExecutor:
		return scalarIntegerArgumentSource(source.genericRoot())
	case *FixedVectorExpressionExecutor:
		return source.resultVector.IsConst()
	case *ParamExpressionExecutor, *VarExpressionExecutor:
		return true
	case *FunctionExpressionExecutor:
		return source.fid == function.CAST && len(source.parameterExecutor) > 0 &&
			scalarIntegerArgumentSource(source.parameterExecutor[0])
	default:
		return false
	}
}

func (expr *FunctionExpressionExecutor) hasScalarIntegerArgumentSource() bool {
	if expr.fid != function.CAST || len(expr.parameterExecutor) == 0 {
		return false
	}
	_, overload := function.DecodeOverloadID(expr.overloadID)
	if overload != function.IntegerArgumentCastOverload && overload != function.TruncatedIntegerArgumentCastOverload {
		return false
	}
	return scalarIntegerArgumentSource(expr.parameterExecutor[0])
}

// scalarExpressionValue proves a row-independent value and tracks whether its
// tree owns row-scoped diagnostics. Neither property permits skipping execution.
// Use executor ancestry rather than vector shape: a column can happen to contain
// a constant vector in one batch.
func scalarExpressionValue(executor ExpressionExecutor) (scalar, diagnostic bool) {
	switch source := executor.(type) {
	case *memoExpressionExecutor:
		return scalarExpressionValue(source.state.executor)
	case *memoRootExpressionExecutor:
		return scalarExpressionValue(source.executor)
	case fusedExpressionExecutor:
		return scalarExpressionValue(source.genericRoot())
	case *FixedVectorExpressionExecutor:
		return source.resultVector.IsConst(), false
	case *ParamExpressionExecutor:
		// The TEXT fallback carries the conversion's diagnostics; a typed value
		// has none, so its analysis is the conservative one.
		if source.textFallback != nil {
			return scalarExpressionValue(source.textFallback)
		}
		return true, false
	case *VarExpressionExecutor:
		return true, false
	case *FunctionExpressionExecutor:
		// CAST's row-evaluation flags protect diagnostics, rather than
		// declaring its converted value nondeterministic.
		if source.timeDependent || (source.volatile && !source.stringToNumericCast && !source.rowScopedDecimalCast) {
			return false, false
		}
		diagnostic = source.rowScopedDiagnostics
		for _, parameter := range source.parameterExecutor {
			parameterScalar, parameterDiagnostic := scalarExpressionValue(parameter)
			if !parameterScalar {
				return false, false
			}
			diagnostic = diagnostic || parameterDiagnostic
		}
		return true, diagnostic
	default:
		return false, false
	}
}

func (expr *FunctionExpressionExecutor) hasScalarDiagnosticValue() bool {
	scalar, diagnostic := scalarExpressionValue(expr)
	return scalar && diagnostic
}

func (expr *FunctionExpressionExecutor) iffNullResult(index, length int) (*vector.Vector, error) {
	typ := expr.resultType
	result := expr.iffNullResults[index]
	if result == nil || *result.GetType() != typ {
		if result != nil {
			result.Free(expr.m)
			expr.iffNullResults[index] = nil
		}
		var err error
		result, err = newExpressionConstNull(typ, length, expr.allocation)
		if err != nil {
			return nil, err
		}
		expr.iffNullResults[index] = result
	} else {
		result.SetLength(length)
	}
	return result, nil
}

func nativeJSONCaseError(proc *process.Process) error {
	return moerr.NewNotSupported(proc.Ctx,
		"JSON CASE condition requires the MySQL conditional boolean contracts; a MatrixOne native-mode session cannot evaluate it")
}

// Folding and dependent expressions choose an arm before the CASE kernel
// runs. They must agree with EvalCase even when the condition stays JSON.
func scalarCaseConditionTruthy(proc *process.Process, condition *vector.Vector) (bool, error) {
	mode := function.CompatibilityModeFromProcess(proc)
	if condition.GetType().Oid == types.T_json && mode != function.SQLCompatibilityMySQL {
		return false, nativeJSONCaseError(proc)
	}
	return function.IffConditionTruthyAt(condition, 0, false, mode)
}

func (expr *FunctionExpressionExecutor) EvalCase(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (err error) {
	rowCount := expressionRowCount(batches)
	mode := function.CompatibilityModeFromProcess(proc)
	remaining, selectedBranch := &expr.branchRows, &expr.branchScratch
	if err = expr.initSelected(remaining, selectList, rowCount); err != nil {
		return err
	}
	for i := 0; i < len(expr.parameterExecutor); i += 2 {
		expr.parameterResults[i], err = expr.parameterExecutor[i].Eval(proc, batches, remaining)
		if err != nil {
			return err
		}
		if i != len(expr.parameterExecutor)-1 {
			if err = selectedBranch.InitWithSize(int64(rowCount), expr.m); err != nil {
				return err
			}
			if expr.parameterResults[i].GetType().Oid == types.T_json {
				if mode != function.SQLCompatibilityMySQL {
					// A native-mode statement never binds a JSON condition, so
					// reaching one here means a persisted expression authored
					// with the conditional contracts is being consumed
					// cross-mode. Fail closed with the typed error instead of
					// letting the BOOL parameter decoding assert on a T_json
					// vector and never decode JSON as BOOL.
					return nativeJSONCaseError(proc)
				}
				// A JSON condition keeps its own domain through the searched CASE
				// and evaluates per row with MySQL conditional numeric coercion,
				// the same kernel IF uses. Only an explicit CAST takes the strict
				// JSON-to-BOOL path, which the BOOL parameter wrapper below would
				// also wrongly demand here. A native-mode statement never binds a
				// JSON condition (legacy admission), so it keeps the base
				// behavior below byte-identically.
				for j := 0; j < rowCount; j++ {
					truth, evalErr := function.IffConditionTruthyAt(expr.parameterResults[i], uint64(j), false, mode)
					if evalErr != nil {
						return evalErr
					}
					if truth && remaining.Contains(uint64(j)) {
						remaining.Remove(uint64(j))
						selectedBranch.Add(uint64(j))
					}
				}
			} else if !remaining.IsEmpty() {
				// An exhausted remaining mask can no longer select a row, and
				// Bitmap.IsEmpty reads the maintained popCount in O(1), so a
				// later ordinary-BOOL branch skips the physical-row member scan
				// instead of walking every row to find none remaining. The
				// condition above stays evaluated and the arm selector stays
				// initialized empty, so parameter filling, the selected rows,
				// and every observable error are unchanged.
				bs := vector.GenerateFunctionFixedTypeParameter[bool](expr.parameterResults[i])

				for j := 0; j < rowCount; j++ {
					if !remaining.Contains(uint64(j)) {
						continue
					}
					if b, null := bs.GetValue(uint64(j)); !null && b {
						remaining.Remove(uint64(j))
						selectedBranch.Add(uint64(j))
					}
				}
			}
			expr.parameterResults[i+1], err = expr.parameterExecutor[i+1].Eval(proc, batches, selectedBranch)
			if err != nil {
				return err
			}
		} else if expr.textRows != nil {
			return expr.recordTextArm(i, remaining, rowCount)
		}
	}
	return err
}

func (expr *FunctionExpressionExecutor) EvalCoalesce(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (err error) {
	rowCount := expressionRowCount(batches)
	remaining := &expr.branchRows
	if err = expr.initSelected(remaining, selectList, rowCount); err != nil {
		return err
	}

	for i := range expr.parameterExecutor {
		expr.parameterResults[i], err = expr.parameterExecutor[i].Eval(proc, batches, remaining)
		if err != nil {
			return err
		}
		if err = expr.recordTextArm(i, remaining, rowCount); err != nil {
			return err
		}
		// A row stays for the next argument only while this one is NULL.
		switch result := expr.parameterResults[i]; {
		case result.IsConstNull():
		case result.IsConst() || result.GetNulls().IsEmpty():
			remaining.Clear()
		default:
			nullRows := result.GetNulls().GetBitmap()
			if nullRows.Len() > remaining.Len() {
				// A reused result can retain a NULL bitmap longer than this batch.
				var currentRows bitmap.Bitmap
				currentRows.InitView(nullRows, 0, remaining.Len())
				nullRows = &currentRows
			}
			remaining.And(nullRows)
		}
	}
	return nil
}

// jsonSearchArgumentNeedsPrefixCheck identifies arguments whose evaluation
// can fail or emit diagnostics. Reading a column or a literal is safe.
func jsonSearchArgumentNeedsPrefixCheck(executor ExpressionExecutor) bool {
	switch source := executor.(type) {
	case *ColumnExpressionExecutor, *FixedVectorExpressionExecutor:
		return false
	case *memoExpressionExecutor:
		return jsonSearchArgumentNeedsPrefixCheck(source.state.executor)
	case *memoRootExpressionExecutor:
		return jsonSearchArgumentNeedsPrefixCheck(source.executor)
	default:
		return true
	}
}

func (expr *FunctionExpressionExecutor) evalJSONSearchArguments(
	proc *process.Process, batches []*batch.Batch, selected *bitmap.Bitmap, rowCount int,
) (*bitmap.Bitmap, error) {
	document, err := expr.parameterExecutor[0].Eval(proc, batches, selected)
	if err != nil {
		return nil, err
	}
	expr.parameterResults[0] = document
	outerSelection := selected
	if document.IsConstNull() || !document.GetNulls().IsEmpty() {
		rows := &expr.branchRows
		if err := expr.initSelected(rows, selected, rowCount); err != nil {
			return nil, err
		}
		if document.IsConstNull() {
			rows.Clear()
		} else {
			for row := 0; row < rowCount; row++ {
				if err := function.CheckJSONExtractRow(proc.Ctx, row); err != nil {
					return nil, err
				}
				if document.IsNull(uint64(row)) {
					rows.Remove(uint64(row))
				}
			}
		}
		selected = rows
	}
	if rowCount == 0 {
		return selected, nil
	}
	// The escape remains row-independent and its diagnostics belong to the
	// enclosing expression, including calls with a NULL document.
	evalEscape := func() error {
		if len(expr.parameterExecutor) <= 3 {
			return nil
		}
		value, err := expr.parameterExecutor[3].Eval(proc, batches, outerSelection)
		expr.parameterResults[3] = value
		return err
	}
	if noRowsSelected(selected, rowCount) {
		return selected, evalEscape()
	}

	// Use MySQL's document, mode, paths, then pattern evaluation order.
	// Values that are read without executing an expression need no prefix
	// check: the kernel validates their contents in the same order.
	lastComputed := -1
	if jsonSearchArgumentNeedsPrefixCheck(expr.parameterExecutor[2]) {
		lastComputed = len(expr.parameterExecutor)
	} else {
		for i := 4; i < len(expr.parameterExecutor); i++ {
			if jsonSearchArgumentNeedsPrefixCheck(expr.parameterExecutor[i]) {
				lastComputed = i
			}
		}
		if lastComputed < 0 && jsonSearchArgumentNeedsPrefixCheck(expr.parameterExecutor[1]) {
			lastComputed = 1
		}
	}
	if lastComputed >= 0 {
		isBin := isBinaryLiteralResult(expr.parameterExecutor[0], document)
		if err := function.ValidateJSONSearchDocuments(proc, document, isBin, rowCount, selected); err != nil {
			return nil, err
		}
	}
	if lastComputed > 1 && selected != &expr.branchRows {
		if err := expr.initSelected(&expr.branchRows, selected, rowCount); err != nil {
			return nil, err
		}
		selected = &expr.branchRows
	}

	eval := func(i int) error {
		expr.parameterResults[i], err = expr.parameterExecutor[i].Eval(proc, batches, selected)
		if err != nil {
			return err
		}
		if i == 1 {
			if err := evalEscape(); err != nil {
				return err
			}
		}
		if i != 2 && i < lastComputed {
			value := expr.parameterResults[i]
			isBin := isBinaryLiteralResult(expr.parameterExecutor[i], value)
			return function.AdvanceJSONSearchRows(proc, value, isBin, rowCount, selected, i, expr.m)
		}
		return nil
	}
	if err := eval(1); err != nil {
		return nil, err
	}
	for i := 4; i < len(expr.parameterExecutor); i++ {
		if noRowsSelected(selected, rowCount) {
			return selected, nil
		}
		if err := eval(i); err != nil {
			return nil, err
		}
	}
	if !noRowsSelected(selected, rowCount) {
		if err := eval(2); err != nil {
			return nil, err
		}
	}
	return selected, nil
}

// selectedRowCount returns how many of the first rowCount rows sel selects;
// a nil sel selects every row.
func selectedRowCount(sel *bitmap.Bitmap, rowCount int) int {
	if sel == nil {
		return rowCount
	}
	if sel.Len() <= int64(rowCount) {
		return sel.Count()
	}
	return sel.CountRange(0, uint64(rowCount))
}

func noRowsSelected(sel *bitmap.Bitmap, rowCount int) bool {
	return sel != nil && selectedRowCount(sel, rowCount) == 0
}

// hasConstNull reports whether a strict call's arguments make every row
// NULL.
func hasConstNull(parameters []*vector.Vector) bool {
	for _, p := range parameters {
		if p.IsConstNull() {
			return true
		}
	}
	return false
}

func (expr *FunctionExpressionExecutor) makeNullResult(rowCount int) (*vector.Vector, error) {
	expr.resetResultType(expr.resultVector)
	if err := expr.resultVector.PreExtendAndReset(rowCount); err != nil {
		return nil, err
	}
	result := expr.resultVector.GetResultVector()
	result.SetAllNulls(rowCount)
	result.SetLength(rowCount)
	return result, nil
}

// Memo executors only share evaluation; they do not change whether their
// underlying result is aligned with the input batch rows.
func isRowAlignedExpressionExecutor(executor ExpressionExecutor) bool {
	for {
		switch source := executor.(type) {
		case *memoExpressionExecutor:
			executor = source.state.executor
		case *memoRootExpressionExecutor:
			executor = source.executor
		case fusedExpressionExecutor:
			executor = source.genericRoot()
		case *ColumnExpressionExecutor, *valuePickExecutor:
			return true
		case *FunctionExpressionExecutor:
			return !source.folded.canFold
		case *ParamExpressionExecutor:
			// A TEXT-transported parameter is evaluated by its conversion; a typed
			// value is a constant, which the caller passes through unchanged.
			if source.textFallback == nil {
				return false
			}
			executor = source.textFallback
		default:
			return false
		}
	}
}

type parameterGather struct {
	selectedParameterResults []*vector.Vector
	selectedParameterVectors []*vector.Vector
	// selectedParameterGathers gather variable-length arguments without
	// copying their payload; see vector.AreaBorrowingGather.
	selectedParameterGathers []vector.AreaBorrowingGather
}

func (g *parameterGather) free(mp *mpool.MPool) {
	for _, parameter := range g.selectedParameterVectors {
		if parameter != nil {
			parameter.Free(mp)
		}
	}
	for i := range g.selectedParameterGathers {
		g.selectedParameterGathers[i].Free(mp)
	}
}

func (g *parameterGather) gather(expr *FunctionExpressionExecutor, parameters []*vector.Vector, selectList *bitmap.Bitmap) ([]*vector.Vector, error) {
	if len(g.selectedParameterResults) == 0 && len(parameters) > 0 {
		g.selectedParameterResults = make([]*vector.Vector, len(parameters))
		g.selectedParameterVectors = make([]*vector.Vector, len(parameters))
		g.selectedParameterGathers = make([]vector.AreaBorrowingGather, len(parameters))
	}
	for i, parameter := range parameters {
		// Constants, folded vectors, and list/vector literals are not row-aligned.
		// They must be passed through unchanged.
		rowAligned := isRowAlignedExpressionExecutor(expr.parameterExecutor[i])
		if rowAligned && !parameter.IsConst() {
			if parameter.GetType().IsVarlen() {
				// The kernel reads the compact argument only during the call
				// below, while parameter is unchanged: borrow its area instead
				// of copying the selected payload.
				view, err := g.selectedParameterGathers[i].Gather(parameter, selectList, expr.m)
				if err != nil {
					return nil, err
				}
				g.selectedParameterResults[i] = view
				continue
			}
			selected := g.selectedParameterVectors[i]
			if selected == nil {
				var err error
				selected, err = newExpressionOffHeapVector(
					*parameter.GetType(), expr.m,
				)
				if err != nil {
					return nil, err
				}
				g.selectedParameterVectors[i] = selected
			} else {
				selected.Reset(*parameter.GetType())
			}
			if err := selected.UnionByMask(parameter, selectList, expr.m); err != nil {
				return nil, err
			}
			g.selectedParameterResults[i] = selected
			continue
		}
		g.selectedParameterResults[i] = parameter
	}

	return g.selectedParameterResults, nil
}

func (expr *FunctionExpressionExecutor) evalSelectedRows(
	proc *process.Process,
	rowCount int,
	selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	if expr.fid == function.JSON_EXTRACT {
		for row := 0; row < rowCount; row++ {
			if err := function.CheckJSONExtractRow(proc.Ctx, row); err != nil {
				return nil, err
			}
		}
	}

	selectedCount := selectedRowCount(selectList, rowCount)
	parameters, err := expr.parameterGather.gather(expr, expr.parameterResults, selectList)
	if err != nil {
		return nil, err
	}
	if expr.selectedResult == nil {
		expr.selectedResult = vector.NewFunctionResultWrapper(expr.resultType, expr.m)
	}
	expr.resetResultType(expr.selectedResult)
	if !expr.allocatesResult {
		if err := expr.selectedResult.PreExtendAndReset(selectedCount); err != nil {
			return nil, err
		}
	}
	expr.publishArgumentIsBin(expr.selectedResult)
	parameters = expr.semanticParameterVectors(parameters)
	if expr.textRows != nil && expr.textRows.source >= 0 {
		err = expr.evalStringKernel(parameters, expr.selectedResult, proc, selectedCount, selectList)
	} else {
		err = expr.evalFn(parameters, expr.selectedResult, proc, selectedCount)
	}
	if err != nil {
		return nil, err
	}
	// The full-length result is sized after the call: a call that waits
	// for admission holds none of it.
	expr.resetResultType(expr.resultVector)
	if err := expr.resultVector.PreExtendAndReset(rowCount); err != nil {
		return nil, err
	}

	selectedResult := expr.selectedResult.GetResultVector()
	runtimeType := *selectedResult.GetType()

	result := expr.resultVector.GetResultVector()
	result.SetType(runtimeType)
	result.ResetWithSameType()
	if selectedCount > 0 && (expr.hasScalarIntegerArgumentSource() || expr.hasScalarDiagnosticValue()) {
		// The compact result was evaluated only for selected rows. A scalar
		// source gives every selected row the same converted value; publish the
		// first selected value through our owned result wrapper before widening
		// its logical length. In particular row zero may have been skipped.
		// Skipped rows are not evaluated or observed by the masked parent.
		if err := result.UnionOne(selectedResult, 0, expr.m); err != nil {
			return nil, err
		}
		result.ToConst()
		result.SetLength(rowCount)
		return result, nil
	}
	if !result.IsReadOnly() {
		// Selected rows take the compact results in order; the rest are NULL.
		// The compact result is dead after this, so a variable-length result
		// takes its area instead of copying the payload.
		if err := result.ScatterByMaskTakingArea(selectedResult, selectList, rowCount, expr.m); err != nil {
			return nil, err
		}
	} else {
		if expr.selectedNullResult == nil {
			var err error
			expr.selectedNullResult, err = newExpressionConstNull(
				runtimeType, 1, expr.allocation,
			)
			if err != nil {
				return nil, err
			}
		} else {
			expr.selectedNullResult.SetType(runtimeType)
			expr.selectedNullResult.SetLength(1)
		}
		selectedRow := int64(0)
		for row := 0; row < rowCount; row++ {
			if selectList.Contains(uint64(row)) {
				if err := result.UnionOne(selectedResult, selectedRow, expr.m); err != nil {
					return nil, err
				}
				selectedRow++
			} else if err := result.UnionOne(expr.selectedNullResult, 0, expr.m); err != nil {
				return nil, err
			}
		}
	}

	return result, nil
}

// removeNullRows returns the rows of selectList (every row when nil) whose
// arguments are all non-NULL, a word at a time; none is true when no row is
// left. It returns selectList itself when no argument has a NULL. A constant
// NULL argument is answered before it is called.
func (expr *FunctionExpressionExecutor) removeNullRows(selectList *bitmap.Bitmap, rowCount int) (rows *bitmap.Bitmap, none bool, err error) {
	anyNull := false
	for _, p := range expr.parameterResults {
		if !p.IsConst() && p.GetNulls().Any() {
			anyNull = true
		}
	}
	if !anyNull {
		return selectList, false, nil
	}
	rows = &expr.nonNullRows
	if err = rows.InitWithSize(int64(rowCount), expr.m); err != nil {
		return nil, false, err
	}
	words := (rowCount + 63) / 64
	for i := 0; i < words; i++ {
		w := ^uint64(0)
		if selectList != nil {
			w = selectList.Word(i)
		}
		if tail := rowCount - 64*i; tail < 64 {
			w &= 1<<uint(tail) - 1
		}
		for _, p := range expr.parameterResults {
			if !p.IsConst() {
				w &^= p.GetNulls().GetBitmap().Word(i)
			}
		}
		if w != 0 {
			rows.OrWord(i, w)
		}
	}
	if rows.IsEmpty() {
		return nil, true, nil
	}
	if selectList == nil && rows.Count() == rowCount {
		return nil, false, nil
	}
	return rows, false, nil
}

// evaluatesArgumentsOnSubsets reports whether Eval may evaluate an argument
// on fewer rows than it was given: the branches of IFF, CASE, COALESCE and
// JSON ELT, or a proven-absorbing AND/REPEAT argument. Every other function
// evaluates each argument on its own rows and selection. Keep in step with
// Eval's dispatch below.
func (expr *FunctionExpressionExecutor) evaluatesArgumentsOnSubsets() bool {
	switch expr.fid {
	case function.IFF, function.CASE, function.COALESCE, function.JSON_SEARCH:
		return true
	case function.ELT:
		return int32(expr.overloadID) == 1
	case function.AND:
		return expr.canSkipAndRHS()
	case function.REPEAT:
		return expr.canSkipRepeatSource()
	}
	return false
}

func (expr *FunctionExpressionExecutor) Eval(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error) {
	if len(batches) == 0 {
		batches = []*batch.Batch{batch.EmptyForConstFoldBatch}
	}
	rowCount := expressionRowCount(batches)
	if expr.textRows != nil && !expr.folded.canFold {
		expr.textRows.rows = textRows{}
	}
	if expr.fid == function.JSON_SEARCH {
		if err := proc.Ctx.Err(); err != nil {
			return nil, err
		}
	}
	selectedCount := -1
	if expr.fid == function.JSON_EXTRACT && selectList != nil && !expr.folded.canFold {
		for row := 0; row < rowCount; row++ {
			if err := function.CheckJSONExtractRow(proc.Ctx, row); err != nil {
				return nil, err
			}
		}
		selectedCount = selectedRowCount(selectList, rowCount)
		if selectedCount == 0 {
			return expr.makeNullResult(rowCount)
		}
	} else if !expr.folded.canFold && noRowsSelected(selectList, rowCount) {
		return expr.makeNullResult(rowCount)
	}
	if expr.folded.needFoldingCheck {
		if err := expr.doFold(proc, proc.GetBaseProcessRunningStatus()); err != nil {
			return nil, err
		}
	}
	if expr.folded.canFold {
		if len(batches) > 0 {
			return expr.getFoldedVector(batches[0].RowCount()), nil
		}
		return expr.getFoldedVector(1), nil
	}

	var err error
	if expr.fid == function.IFF {
		err = expr.EvalIff(proc, batches, selectList)
		if err != nil {
			return nil, err
		}
	} else if expr.fid == function.CASE {
		err = expr.EvalCase(proc, batches, selectList)
		if err != nil {
			return nil, err
		}
	} else if expr.fid == function.ELT && int32(expr.overloadID) == 1 {
		err = expr.EvalJSONStringElt(proc, batches, selectList)
		if err != nil {
			return nil, err
		}
	} else if expr.fid == function.COALESCE {
		err = expr.EvalCoalesce(proc, batches, selectList)
		if err != nil {
			return nil, err
		}
	} else if expr.fid == function.JSON_SEARCH {
		selectList, err = expr.evalJSONSearchArguments(proc, batches, selectList, rowCount)
		if err != nil {
			return nil, err
		}
		if rowCount == 0 || noRowsSelected(selectList, rowCount) {
			if err := proc.Ctx.Err(); err != nil {
				return nil, err
			}
			return expr.makeNullResult(rowCount)
		}
	} else if expr.canSkipAndRHS() {
		if err = expr.evalAbsorbingAnd(proc, batches, selectList); err != nil {
			return nil, err
		}
	} else if expr.canSkipRepeatSource() {
		if err = expr.evalAbsorbingRepeat(proc, batches, selectList); err != nil {
			return nil, err
		}
	} else {
		for i := range expr.parameterExecutor {
			expr.parameterResults[i], err = expr.parameterExecutor[i].Eval(proc, batches, selectList)
			if err != nil {
				return nil, err
			}
		}
	}

	return expr.evalWithParameters(proc, batches, selectList, selectedCount, rowCount)
}

// evalWithParameters owns the normal post-parameter evaluation path. An
// absorbing proof may call it with exactly the parameters it has already
// evaluated, rather than repeating those arguments on a fallback.
func (expr *FunctionExpressionExecutor) evalWithParameters(
	proc *process.Process,
	batches []*batch.Batch,
	selectList *bitmap.Bitmap,
	selectedCount int,
	rowCount int,
) (*vector.Vector, error) {
	var err error
	if expr.strict && rowCount > 0 {
		if hasConstNull(expr.parameterResults) {
			return expr.makeNullResult(rowCount)
		}
		if expr.skipNullRows {
			rows, none, err := expr.removeNullRows(selectList, rowCount)
			if err != nil {
				return nil, err
			}
			if none {
				return expr.makeNullResult(rowCount)
			}
			if rows != selectList {
				selectList, selectedCount = rows, -1
			}
		}
	}

	// Bound consumers share the same row demand and use physical row indexes.
	bound := expr.rowJSONProjection()
	if bound != nil && bound.group.frame.input == batches[0] &&
		expr.parameterResults[0].GetType().Oid != types.T_json {
		expr.resetResultType(expr.resultVector)
		if err := expr.resultVector.PreExtendAndReset(rowCount); err != nil {
			return nil, err
		}
		if err := bound.eval(proc, expr.parameterResults, expr.resultVector, rowCount, selectList); err != nil {
			return nil, err
		}
		return expr.resultVector.GetResultVector(), nil
	}

	if selectList != nil {
		if selectedCount < 0 {
			selectedCount = selectedRowCount(selectList, rowCount)
		}
		if selectedCount < rowCount {
			return expr.evalSelectedRows(proc, rowCount, selectList)
		}
	}

	if rowCount > 0 && bound == nil {
		if out, ok, err := expr.evalOnDict(proc, rowCount); err != nil || ok {
			return out, err
		}
	}

	if expr.outputFn != nil && !(rowCount > 0 && (expr.hasScalarIntegerArgumentSource() || expr.hasScalarDiagnosticValue())) {
		// Every row is selected: the callable's output is the result.
		return expr.outputFn(expr.semanticParameterVectors(expr.parameterResults), proc, rowCount)
	}

	expr.resetResultType(expr.resultVector)
	if selectList == nil && expr.allocation != nil && expr.resultType.Oid == types.T_bool && expr.booleanProducesNoNulls() {
		err = vector.MustFunctionResult[bool](expr.resultVector).PreExtendAndResetNonNull(rowCount)
	} else if expr.resultType.Oid == types.T_decimal128 && selectList == nil && expr.allocation != nil && expr.decimal128ProducesNoNulls() {
		err = vector.MustFunctionResult[types.Decimal128](expr.resultVector).PreExtendAndResetNonNull(rowCount)
	} else {
		err = expr.resultVector.PreExtendAndReset(rowCount)
	}
	if err != nil {
		return nil, err
	}
	// Every row is selected here: partial selections returned through
	// evalSelectedRows above.
	parameters := expr.parameterResults
	expr.publishArgumentIsBin(expr.resultVector)
	parameters = expr.semanticParameterVectors(parameters)
	if expr.fid == function.IFF && parameters[0] == expr.parameterResults[0] {
		err = function.IffWithTruth(parameters, expr.resultVector, proc, rowCount, &expr.branchRows)
	} else if expr.textRows != nil && expr.textRows.source >= 0 {
		err = expr.evalStringKernel(parameters, expr.resultVector, proc, rowCount, nil)
	} else {
		err = expr.evalFn(parameters, expr.resultVector, proc, rowCount)
	}
	if err != nil {
		return nil, err
	}
	// Partial selections returned through evalSelectedRows above.
	// Publish value constancy only after real execution has emitted all effects.
	// This does not set canFold: parents must still evaluate this subtree.
	if rowCount > 0 && (expr.hasScalarIntegerArgumentSource() || expr.hasScalarDiagnosticValue()) {
		expr.resultVector.GetResultVector().ToConst()
	}

	return expr.resultVector.GetResultVector(), nil
}

// semanticParameterVectors creates short-lived read-only metadata views for
// native Unicode string arguments. Column vectors are shared with their input
// batch and may retain only a physical OID after scan/materialization; using
// the plan domain here keeps equality, IN and other string kernels on the same
// collation without mutating the batch or reinterpreting fixed-width storage.
func (expr *FunctionExpressionExecutor) semanticParameterVectors(parameters []*vector.Vector) []*vector.Vector {
	if len(expr.parameterTypes) == 0 || len(expr.parameterTypes) != len(parameters) {
		return parameters
	}
	var views []*vector.Vector
	for i, vec := range parameters {
		if vec == nil {
			continue
		}
		typ := expr.parameterTypes[i]
		if !types.IsUnicodeCollation(typ.Charset) || vec.GetType().Oid != typ.Oid {
			continue
		}
		switch typ.Oid {
		case types.T_char, types.T_varchar, types.T_blob, types.T_text:
			if *vec.GetType() == typ {
				continue
			}
			if views == nil {
				views = make([]*vector.Vector, len(parameters))
				copy(views, parameters)
			}
			view := *vec
			view.SetType(typ)
			views[i] = &view
		}
	}
	if views == nil {
		return parameters
	}
	return views
}

func (expr *FunctionExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	vec, err := expr.Eval(proc, batches, nil)
	if err != nil {
		return nil, err
	}
	if !expr.folded.canFold && expr.detachFn != nil && vec != expr.resultVector.GetResultVector() {
		// the callable's own output, which it hands over.
		if out := expr.detachFn(); out == vec {
			return vec, nil
		}
		return nil, moerr.NewInternalErrorNoCtx("callable detached a vector it did not return")
	}
	if expr.folded.canFold || vec != expr.resultVector.GetResultVector() {
		// a folded constant, or a callable's own output: neither is the
		// wrapper's to hand over.
		return vec.Dup(expr.m)
	}
	expr.resultVector.SetResultVector(nil)
	return vec, nil
}

// bindExecution sets the functions that run the executor's bound call.
func (expr *FunctionExpressionExecutor) bindExecution(e function.Execution, err error) error {
	if err != nil {
		return err
	}
	expr.evalFn, expr.resetFn, expr.freeFn, expr.outputFn = e.Eval, e.Reset, e.Free, e.Output
	expr.detachFn = e.Detach
	// SkipNullRows implies Strict.
	expr.strict, expr.skipNullRows = e.Strict || e.SkipNullRows, e.SkipNullRows
	expr.allocatesResult = e.AllocatesResult
	return nil
}

func (expr *FunctionExpressionExecutor) Free() {
	if expr == nil {
		return
	}
	if expr.resultVector != nil {
		expr.resultVector.Free()
		expr.resultVector = nil
	}
	expr.freeIffNullResults()
	if expr.textRows != nil {
		expr.textRows.free(expr.m)
	}
	expr.branchRows.Free()
	expr.branchScratch.Free()
	expr.nonNullRows.Free()
	if expr.selectedResult != nil {
		expr.selectedResult.Free()
		expr.selectedResult = nil
	}
	if expr.selectedNullResult != nil {
		expr.selectedNullResult.Free(expr.m)
		expr.selectedNullResult = nil
	}
	expr.parameterGather.free(expr.m)
	expr.dictEval.free(expr.m)
	if expr.absorbedParameter != nil {
		expr.absorbedParameter.Free(expr.m)
		expr.absorbedParameter = nil
	}
	for _, p := range expr.parameterExecutor {
		if p != nil {
			p.Free()
		}
	}
	if expr.freeFn != nil {
		_ = expr.freeFn()
		expr.freeFn = nil
	}
	expr.outputFn, expr.detachFn = nil, nil
	reuse.Free[FunctionExpressionExecutor](expr, nil)
}

func (expr *FunctionExpressionExecutor) SetParameter(index int, executor ExpressionExecutor) {
	expr.parameterExecutor[index] = executor
}

func (expr *FunctionExpressionExecutor) IsColumnExpr() bool {
	return false
}

func (expr *ColumnExpressionExecutor) Eval(_ *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {

	relIndex := expr.relIndex
	// XXX it's a bad hack here. root cause is pipeline set a wrong relation index here.
	if len(batches) == 1 {
		relIndex = 0
	}

	if relIndex >= len(batches) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"column expression eval: relIndex %d out of range, batches length %d",
			relIndex, len(batches))
	}

	if expr.textColumn != nil {
		if err := expr.textColumn.read(batches[relIndex], expr.mp); err != nil {
			return nil, err
		}
	}
	vec := batches[relIndex].Vecs[expr.colIndex]
	if vec.IsConstNull() {
		var err error
		vec, err = expr.getConstNullVec(expr.typ, vec.Length())
		if err != nil {
			return nil, err
		}
	}
	return vec, nil
}

func (expr *ColumnExpressionExecutor) getConstNullVec(
	typ types.Type,
	length int,
) (*vector.Vector, error) {
	if expr.nullVecCache != nil {
		expr.nullVecCache.SetType(typ)
		expr.nullVecCache.SetLength(length)
	} else {
		var err error
		expr.nullVecCache, err = newExpressionConstNull(typ, length, expr.allocation)
		if err != nil {
			return nil, err
		}
	}
	return expr.nullVecCache, nil
}

func (expr *ColumnExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	vec, err := expr.Eval(proc, batches, nil)
	if vec == expr.nullVecCache {
		expr.nullVecCache = nil
	}
	return vec, err
}

func (expr *ColumnExpressionExecutor) Free() {
	if expr == nil {
		return
	}
	if expr.nullVecCache != nil {
		expr.nullVecCache.Free(expr.mp)
		expr.nullVecCache = nil
	}
	if expr.textColumn != nil {
		expr.textColumn.mask.Free()
	}
	reuse.Free[ColumnExpressionExecutor](expr, nil)
}

func (expr *ColumnExpressionExecutor) IsColumnExpr() bool {
	return true
}

func (expr *FixedVectorExpressionExecutor) Eval(_ *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	if !expr.noNeedToSetLength {
		expr.resultVector.SetLength(batches[0].RowCount())
	}
	return expr.resultVector, nil
}

func (expr *FixedVectorExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	vec, err := expr.Eval(proc, batches, nil)
	if err != nil {
		return nil, err
	}
	return vec.Dup(expr.m)
}

func (expr *FixedVectorExpressionExecutor) Free() {
	if expr == nil {
		return
	}
	defer reuse.Free[FixedVectorExpressionExecutor](expr, nil)
	if expr.resultVector == nil {
		return
	}
	// The executor owns its vector, created with expr.m (or a read-only
	// constant NULL, whose Free only drops references).
	expr.resultVector.Free(expr.m)
	expr.resultVector = nil
}

func (expr *FixedVectorExpressionExecutor) IsColumnExpr() bool {
	return false
}

func generateConstExpressionExecutor(
	proc *process.Process,
	typ types.Type,
	con *plan.Literal,
	selection *mpool.MPool,
) (vec *vector.Vector, err error) {
	// Validate the plan field even though the value carries no source.
	if _, err = DecodeLiteralStringSource(con); err != nil {
		return nil, err
	}
	// Allocation belongs to this constructor until a successful return
	// transfers it; it was made with the expression's allocation pool.
	defer func() {
		if err != nil && vec != nil {
			vec.Free(expressionAllocationMP(proc.Mp(), selection))
			vec = nil
		}
	}()
	if con.GetIsnull() {
		vec, err = newExpressionConstNull(typ, 1, selection)
	} else {
		switch val := con.GetValue().(type) {
		case *plan.Literal_Bval:
			vec, err = newExpressionConstFixed(constBType, val.Bval, 1, proc.Mp(), selection)
		case *plan.Literal_I8Val:
			vec, err = newExpressionConstFixed(constI8Type, int8(val.I8Val), 1, proc.Mp(), selection)
		case *plan.Literal_I16Val:
			vec, err = newExpressionConstFixed(constI16Type, int16(val.I16Val), 1, proc.Mp(), selection)
		case *plan.Literal_I32Val:
			if typ.Oid == types.T_year {
				vec, err = newExpressionConstFixed(typ, types.MoYear(val.I32Val), 1, proc.Mp(), selection)
			} else {
				vec, err = newExpressionConstFixed(constI32Type, val.I32Val, 1, proc.Mp(), selection)
			}
		case *plan.Literal_I64Val:
			vec, err = newExpressionConstFixed(constI64Type, val.I64Val, 1, proc.Mp(), selection)
		case *plan.Literal_U8Val:
			vec, err = newExpressionConstFixed(constU8Type, uint8(val.U8Val), 1, proc.Mp(), selection)
		case *plan.Literal_U16Val:
			vec, err = newExpressionConstFixed(constU16Type, uint16(val.U16Val), 1, proc.Mp(), selection)
		case *plan.Literal_U32Val:
			vec, err = newExpressionConstFixed(constU32Type, val.U32Val, 1, proc.Mp(), selection)
		case *plan.Literal_U64Val:
			if typ.Oid == types.T_bit {
				vec, err = newExpressionConstFixed(typ, val.U64Val, 1, proc.Mp(), selection)
			} else {
				vec, err = newExpressionConstFixed(constU64Type, val.U64Val, 1, proc.Mp(), selection)
			}
		case *plan.Literal_Fval:
			vec, err = newExpressionConstFixed(constFType, val.Fval, 1, proc.Mp(), selection)
		case *plan.Literal_Dval:
			vec, err = newExpressionConstFixed(constDType, val.Dval, 1, proc.Mp(), selection)
		case *plan.Literal_Dateval:
			vec, err = newExpressionConstFixed(constDateType, types.Date(val.Dateval), 1, proc.Mp(), selection)
		case *plan.Literal_Timeval:
			vec, err = newExpressionConstFixed(typ, types.Time(val.Timeval), 1, proc.Mp(), selection)
		case *plan.Literal_Datetimeval:
			vec, err = newExpressionConstFixed(typ, types.Datetime(val.Datetimeval), 1, proc.Mp(), selection)
		case *plan.Literal_Decimal64Val:
			cd64 := val.Decimal64Val
			d64 := types.Decimal64(cd64.A)
			vec, err = newExpressionConstFixed(typ, d64, 1, proc.Mp(), selection)
		case *plan.Literal_Decimal128Val:
			cd128 := val.Decimal128Val
			d128 := types.Decimal128{B0_63: uint64(cd128.A), B64_127: uint64(cd128.B)}
			vec, err = newExpressionConstFixed(typ, d128, 1, proc.Mp(), selection)
		case *plan.Literal_Timestampval:
			scale := typ.Scale
			if scale < 0 || scale > 6 {
				return nil, moerr.NewErrTooBigPrecision(proc.Ctx, int64(scale), "TIMESTAMP", 6)
			}
			vec, err = newExpressionConstFixed(constTimestampTypes[scale], types.Timestamp(val.Timestampval), 1, proc.Mp(), selection)
		case *plan.Literal_Sval:
			sval := val.Sval
			// A folded CAST keeps its resolved SQL binary subtype so downstream
			// consumers such as JSON constructors can preserve MySQL type tags.
			if typ.Oid == types.T_binary || typ.Oid == types.T_varbinary || typ.Oid == types.T_blob {
				vec, err = newExpressionConstBytes(typ, []byte(sval), 1, proc.Mp(), selection)
			} else if typ.Oid == types.T_geometry || typ.Oid == types.T_json {
				vec, err = newExpressionConstBytes(typ, []byte(sval), 1, proc.Mp(), selection)
			} else if typ.Oid == types.T_array_float32 {
				array, err1 := types.StringToArray[float32](sval)
				if err1 != nil {
					return nil, err1
				}
				vec, err = newExpressionConstArray(typ, array, 1, proc.Mp(), selection)
			} else if typ.Oid == types.T_array_float64 {
				array, err1 := types.StringToArray[float64](sval)
				if err1 != nil {
					return nil, err1
				}
				vec, err = newExpressionConstArray(typ, array, 1, proc.Mp(), selection)
			} else if typ.Oid == types.T_datalink {
				_, _, err1 := datalink.ParseDatalink(sval, proc)
				if err1 != nil {
					return nil, err1
				}
				vec, err = newExpressionConstBytes(constBinType, []byte(sval), 1, proc.Mp(), selection)
			} else if typ.Oid.IsMySQLString() {
				// String literals use the executor's canonical VARCHAR container,
				// but must retain the plan charset. Raw HEX/BIT literals are
				// VARCHAR-shaped with CharsetBinary, while an empty SQL string is
				// plan-typed CHAR and still materializes as VARCHAR for consumers.
				constStringType := constSType
				constStringType.Charset = typ.Charset
				constStringType.CollationVersion = typ.CollationVersion
				vec, err = newExpressionConstBytes(constStringType, []byte(sval), 1, proc.Mp(), selection)
			} else {
				vec, err = newExpressionConstBytes(constSType, []byte(sval), 1, proc.Mp(), selection)
			}
		case *plan.Literal_Defaultval:
			defaultVal := val.Defaultval
			vec, err = newExpressionConstFixed(constBType, defaultVal, 1, proc.Mp(), selection)
		case *plan.Literal_EnumVal:
			vec, err = newExpressionConstFixed(constEnumType, types.Enum(val.EnumVal), 1, proc.Mp(), selection)
		case *plan.Literal_VecVal:
			switch typ.Oid {
			case types.T_array_float32:
				vec, err = newExpressionConstArray(typ, types.BytesToArray[float32]([]byte(val.VecVal)), 1, proc.Mp(), selection)
			case types.T_array_float64:
				vec, err = newExpressionConstArray(typ, types.BytesToArray[float64]([]byte(val.VecVal)), 1, proc.Mp(), selection)
			case types.T_array_bf16:
				vec, err = newExpressionConstArray(typ, types.BytesToArray[types.BF16]([]byte(val.VecVal)), 1, proc.Mp(), selection)
			case types.T_array_float16:
				vec, err = newExpressionConstArray(typ, types.BytesToArray[types.Float16]([]byte(val.VecVal)), 1, proc.Mp(), selection)
			case types.T_array_int8:
				vec, err = newExpressionConstArray(typ, types.BytesToArray[int8]([]byte(val.VecVal)), 1, proc.Mp(), selection)
			case types.T_array_uint8:
				vec, err = newExpressionConstArray(typ, types.BytesToArray[uint8]([]byte(val.VecVal)), 1, proc.Mp(), selection)
			case types.T_array_float8, types.T_array_float4:
				// a vecf8/vecf4 constant is its stored cell
				vec, err = newExpressionConstBytes(typ, []byte(val.VecVal), 1, proc.Mp(), selection)
			default:
				return nil, moerr.NewNYI(proc.Ctx, fmt.Sprintf("vector constant of type %s", typ))
			}
		default:
			return nil, moerr.NewNYI(proc.Ctx, fmt.Sprintf("const expression %v", con.GetValue()))
		}
	}
	return vec, err
}

// DecodeLiteralStringSource validates the protobuf-width encoding before
// narrowing it to the runtime enum. Scalar literal consumers must share this
// boundary so malformed plans cannot depend on the chosen execution path.
func DecodeLiteralStringSource(literal *plan.Literal) (types.StringSource, error) {
	if literal == nil || literal.GetStringSource() == 0 {
		return types.StringSourceLiteral, nil
	}
	rawSource := literal.GetStringSource()
	if rawSource > uint32(types.StringSourceCOMStmt)+1 {
		return types.StringSourceExpression,
			moerr.NewInvalidInputNoCtxf("invalid literal string source %d", rawSource)
	}
	source := types.StringSource(rawSource - 1)
	if !source.Valid() {
		return types.StringSourceExpression,
			moerr.NewInvalidInputNoCtxf("invalid literal string source %d", literal.GetStringSource())
	}
	return source, nil
}

func GenerateConstListExpressionExecutor(proc *process.Process, exprs []*plan.Expr) (result *vector.Vector, err error) {
	if err := plan.RequireLegacyCollations(exprs); err != nil {
		return nil, err
	}
	lenList := len(exprs)
	typ, err := types.TypeFromPlan(exprs[0].Typ)
	if err != nil {
		return nil, err
	}
	vec, err := proc.AllocVectorOfRows(typ, lenList, nil)
	if err != nil {
		return nil, err
	}
	// The constructor owns the partial vector until successful return.
	defer func() {
		if err != nil {
			vec.Free(proc.Mp())
			result = nil
		}
	}()
	for i := 0; i < lenList; i++ {
		expr := exprs[i]
		t := expr.GetLit()
		if t == nil {
			return nil, moerr.NewInternalError(proc.Ctx, "args in list must be constant")
		}
		if _, err = DecodeLiteralStringSource(t); err != nil {
			return nil, err
		}
		if t.GetIsnull() {
			vec.GetNulls().Set(uint64(i))
		} else {
			switch val := t.GetValue().(type) {
			case *plan.Literal_Bval:
				veccol := vector.MustFixedColNoTypeCheck[bool](vec)
				veccol[i] = val.Bval
			case *plan.Literal_I8Val:
				veccol := vector.MustFixedColNoTypeCheck[int8](vec)
				veccol[i] = int8(val.I8Val)
			case *plan.Literal_I16Val:
				veccol := vector.MustFixedColNoTypeCheck[int16](vec)
				veccol[i] = int16(val.I16Val)
			case *plan.Literal_I32Val:
				veccol := vector.MustFixedColNoTypeCheck[int32](vec)
				veccol[i] = val.I32Val
			case *plan.Literal_I64Val:
				veccol := vector.MustFixedColNoTypeCheck[int64](vec)
				veccol[i] = val.I64Val
			case *plan.Literal_U8Val:
				veccol := vector.MustFixedColNoTypeCheck[uint8](vec)
				veccol[i] = uint8(val.U8Val)
			case *plan.Literal_U16Val:
				veccol := vector.MustFixedColNoTypeCheck[uint16](vec)
				veccol[i] = uint16(val.U16Val)
			case *plan.Literal_U32Val:
				veccol := vector.MustFixedColNoTypeCheck[uint32](vec)
				veccol[i] = val.U32Val
			case *plan.Literal_U64Val:
				veccol := vector.MustFixedColNoTypeCheck[uint64](vec)
				veccol[i] = val.U64Val
			case *plan.Literal_Fval:
				veccol := vector.MustFixedColNoTypeCheck[float32](vec)
				veccol[i] = val.Fval
			case *plan.Literal_Dval:
				veccol := vector.MustFixedColNoTypeCheck[float64](vec)
				veccol[i] = val.Dval
			case *plan.Literal_Dateval:
				veccol := vector.MustFixedColNoTypeCheck[types.Date](vec)
				veccol[i] = types.Date(val.Dateval)
			case *plan.Literal_Timeval:
				veccol := vector.MustFixedColNoTypeCheck[types.Time](vec)
				veccol[i] = types.Time(val.Timeval)
			case *plan.Literal_Datetimeval:
				veccol := vector.MustFixedColNoTypeCheck[types.Datetime](vec)
				veccol[i] = types.Datetime(val.Datetimeval)
			case *plan.Literal_Decimal64Val:
				cd64 := val.Decimal64Val
				d64 := types.Decimal64(cd64.A)
				veccol := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
				veccol[i] = d64
			case *plan.Literal_Decimal128Val:
				cd128 := val.Decimal128Val
				d128 := types.Decimal128{B0_63: uint64(cd128.A), B64_127: uint64(cd128.B)}
				veccol := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
				veccol[i] = d128
			case *plan.Literal_Timestampval:
				scale := expr.Typ.Scale
				if scale < 0 || scale > 6 {
					return nil, moerr.NewErrTooBigPrecision(proc.Ctx, int64(scale), "TIMESTAMP", 6)
				}
				veccol := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
				veccol[i] = types.Timestamp(val.Timestampval)
			case *plan.Literal_Sval:
				sval := val.Sval
				if expr.Typ.Id == int32(types.T_geometry) {
					err = vector.SetBytesAt(vec, i, []byte(sval), proc.Mp())
				} else {
					err = vector.SetStringAt(vec, i, sval, proc.Mp())
				}
				if err != nil {
					return nil, err
				}
			case *plan.Literal_Defaultval:
				defaultVal := val.Defaultval
				veccol := vector.MustFixedColNoTypeCheck[bool](vec)
				veccol[i] = defaultVal
			case *plan.Literal_EnumVal:
				veccol := vector.MustFixedColNoTypeCheck[types.Enum](vec)
				veccol[i] = types.Enum(val.EnumVal)
			case *plan.Literal_VecVal:
				sval := val.VecVal
				err = vector.SetStringAt(vec, i, sval, proc.Mp())
				if err != nil {
					return nil, err
				}
			default:
				return nil, moerr.NewNYI(proc.Ctx, fmt.Sprintf("const expression %v", t.GetValue()))
			}
		}
	}
	return vec, nil
}

func NewJoinBatch(bat *batch.Batch, mp *mpool.MPool) (*batch.Batch,
	[]func(*vector.Vector, *vector.Vector, int64, int) error) {
	rbat := batch.NewWithSize(bat.VectorCount())
	cfs := make([]func(*vector.Vector, *vector.Vector, int64, int) error, bat.VectorCount())
	for i, vec := range bat.Vecs {
		typ := *vec.GetType()
		rbat.Vecs[i] = vector.NewConstNull(typ, 0, mp)
		cfs[i] = vector.GetConstSetFunction(typ, mp)
	}
	return rbat, cfs
}

func SetJoinBatchValues(joinBat, bat *batch.Batch, sel int64, length int,
	cfs []func(*vector.Vector, *vector.Vector, int64, int) error) error {
	for i, vec := range bat.Vecs {
		if err := cfs[i](joinBat.Vecs[i], vec, sel, length); err != nil {
			return err
		}
	}
	joinBat.SetRowCount(length)
	return nil
}

func getConstZM(
	ctx context.Context,
	expr *plan.Expr,
	proc *process.Process,
) (zm index.ZM, err error) {
	c := expr.GetLit()
	typ := expr.Typ
	if c.GetIsnull() {
		zm = index.NewZM(types.T(typ.Id), typ.Scale)
		return
	}
	switch val := c.GetValue().(type) {
	case *plan.Literal_Bval:
		zm = index.NewZM(constBType.Oid, 0)
		v := val.Bval
		index.UpdateZM(zm, types.EncodeBool(&v))
	case *plan.Literal_I8Val:
		zm = index.NewZM(constI8Type.Oid, 0)
		v := int8(val.I8Val)
		index.UpdateZM(zm, types.EncodeInt8(&v))
	case *plan.Literal_I16Val:
		zm = index.NewZM(constI16Type.Oid, 0)
		v := int16(val.I16Val)
		index.UpdateZM(zm, types.EncodeInt16(&v))
	case *plan.Literal_I32Val:
		zm = index.NewZM(constI32Type.Oid, 0)
		v := val.I32Val
		index.UpdateZM(zm, types.EncodeInt32(&v))
	case *plan.Literal_I64Val:
		zm = index.NewZM(constI64Type.Oid, 0)
		v := val.I64Val
		index.UpdateZM(zm, types.EncodeInt64(&v))
	case *plan.Literal_U8Val:
		zm = index.NewZM(constU8Type.Oid, 0)
		v := uint8(val.U8Val)
		index.UpdateZM(zm, types.EncodeUint8(&v))
	case *plan.Literal_U16Val:
		zm = index.NewZM(constU16Type.Oid, 0)
		v := uint16(val.U16Val)
		index.UpdateZM(zm, types.EncodeUint16(&v))
	case *plan.Literal_U32Val:
		zm = index.NewZM(constU32Type.Oid, 0)
		v := val.U32Val
		index.UpdateZM(zm, types.EncodeUint32(&v))
	case *plan.Literal_U64Val:
		zm = index.NewZM(constU64Type.Oid, 0)
		v := val.U64Val
		index.UpdateZM(zm, types.EncodeUint64(&v))
	case *plan.Literal_Fval:
		zm = index.NewZM(constFType.Oid, 0)
		v := val.Fval
		index.UpdateZM(zm, types.EncodeFloat32(&v))
	case *plan.Literal_Dval:
		zm = index.NewZM(constDType.Oid, 0)
		v := val.Dval
		index.UpdateZM(zm, types.EncodeFloat64(&v))
	case *plan.Literal_Dateval:
		zm = index.NewZM(constDateType.Oid, 0)
		v := val.Dateval
		index.UpdateZM(zm, types.EncodeInt32(&v))
	case *plan.Literal_Timeval:
		zm = index.NewZM(constTimeType.Oid, 0)
		v := val.Timeval
		index.UpdateZM(zm, types.EncodeInt64(&v))
	case *plan.Literal_Datetimeval:
		zm = index.NewZM(constDatetimeType.Oid, 0)
		v := val.Datetimeval
		index.UpdateZM(zm, types.EncodeInt64(&v))
	case *plan.Literal_Decimal64Val:
		v := val.Decimal64Val
		zm = index.NewZM(types.T_decimal64, typ.Scale)
		d64 := types.Decimal64(v.A)
		index.UpdateZM(zm, types.EncodeDecimal64(&d64))
	case *plan.Literal_Decimal128Val:
		v := val.Decimal128Val
		zm = index.NewZM(types.T_decimal128, typ.Scale)
		d128 := types.Decimal128{B0_63: uint64(v.A), B64_127: uint64(v.B)}
		index.UpdateZM(zm, types.EncodeDecimal128(&d128))
	case *plan.Literal_Timestampval:
		v := val.Timestampval
		scale := typ.Scale
		if scale < 0 || scale > 6 {
			err = moerr.NewErrTooBigPrecision(proc.Ctx, int64(scale), "TIMESTAMP", 6)
			return
		}
		zm = index.NewZM(constTimestampTypes[0].Oid, scale)
		index.UpdateZM(zm, types.EncodeInt64(&v))
	case *plan.Literal_Sval:
		zm = index.NewZM(constSType.Oid, 0)
		v := val.Sval
		index.UpdateZM(zm, []byte(v))
	case *plan.Literal_Defaultval:
		zm = index.NewZM(constBType.Oid, 0)
		v := val.Defaultval
		index.UpdateZM(zm, types.EncodeBool(&v))
	case *plan.Literal_EnumVal:
		zm = index.NewZM(constEnumType.Oid, 0)
		v := types.Enum(val.EnumVal)
		index.UpdateZM(zm, types.EncodeEnum(&v))
	default:
		err = moerr.NewNYI(ctx, fmt.Sprintf("const expression %v", c.GetValue()))
	}
	return
}

func EvaluateFilterByZoneMap(
	ctx context.Context, // why we need a context here, to escape trace?
	proc *process.Process,
	expr *plan.Expr,
	meta objectio.ColumnMetaFetcher,
	columnMap map[int]int,
	zms []objectio.ZoneMap,
	vecs []*vector.Vector) (selected bool) {
	if expr == nil {
		selected = true
		return
	}

	if len(columnMap) == 0 {
		if fold := expr.GetFold(); fold != nil {
			if types.T(expr.Typ.Id) != types.T_bool {
				return true
			}
			data, available := foldedScalarBytes(expr)
			return !available || types.DecodeBool(data)
		}
		if !function.IsStatementConstant(expr) {
			return true
		}
		// A partially materialized subtree cannot be reconstructed from Fold IDs.
		hasFold := false
		_ = plan.VisitExprTree(expr, func(e *plan.Expr) error {
			hasFold = hasFold || e.GetFold() != nil
			return nil
		})
		if hasFold {
			return true
		}
		selected = true
		defer func() {
			if recover() != nil {
				selected = true
			}
		}()
		probe := &process.WarningProbe{}
		child := proc.NewNoContextChildProc(0)
		child.Ctx = proc.Ctx
		child.WarningSink = probe
		vec, free, err := GetReadonlyResultFromNoColumnExpression(child, expr)
		if err != nil {
			return true
		}
		defer free()
		if probe.Warned() || vec.GetType().Oid != types.T_bool || vec.IsConstNull() || vec.GetNulls().Any() {
			return true
		}
		cols := vector.MustFixedColWithTypeCheck[bool](vec)
		for _, isNeed := range cols {
			if isNeed {
				return true
			}
		}
		return false
	}

	zm := GetExprZoneMap(ctx, proc, expr, meta, columnMap, zms, vecs)
	if !zm.IsInited() || zm.GetType() != types.T_bool {
		// Unknown zonemap results are not proof that the block cannot match.
		selected = true
	} else {
		selected = types.DecodeBool(zm.GetMaxBuf())
	}

	// clean the vector.
	for i := range vecs {
		if vecs[i] != nil {
			vecs[i].Free(proc.Mp())
			vecs[i] = nil
		}
	}
	return
}

// zoneMapInVector decodes an IN / prefix_in payload for zone-map pruning and
// reports whether it may be used to prune.
//
// ZM.PrefixIn scans linearly, so prefix payload ordering does not affect
// correctness. ZM.AnyIn binary-searches, except when the payload carries NULLs,
// where it falls back to anyInNullableVec and order does not matter.
//
// For AnyIn, an out-of-order payload makes the search probe the wrong element
// and silently drop blocks that hold matching rows, so it must not prune at all:
// keeping a block is always safe.
//
// Normalizing here is not an option. EvaluateFilterByZoneMap frees its vector
// cache on every call, and disttae calls it once per object and again for each
// block, so sorting a private copy would clone and sort the payload per block.
// Decoding is therefore zero-copy and the payload is only ever inspected.
func zoneMapInVector(data []byte, prefixSearch bool) (*vector.Vector, bool) {
	// A nil pool makes a read-only reference to data.
	vec := vector.NewVec(types.T_any.ToType(), nil)
	if err := vec.UnmarshalBinary(data); err != nil {
		return nil, false
	}
	if !prefixSearch && vec.GetType().Oid == types.T_char {
		// IN dispatches on the decoded item type; SQL CHAR trims spaces,
		// whereas AnyIn searches persisted raw-byte metadata.
		return nil, false
	}
	if prefixSearch {
		// PrefixIn is defined on physical varlena bytes and does not require
		// producer ordering.
		if vec.GetType().Oid.IsArrayRelate() || !vec.GetType().IsVarlen() {
			return nil, false
		}
		return vec, true
	}
	if vec.IsConst() {
		return vec, true
	}
	if !prefixSearch && vec.GetNulls().Any() {
		// AnyIn scans linearly for these, so order does not matter.
		return vec, true
	}
	if zoneMapInVectorOrderIsKnown(vec) {
		return vec, true
	}
	return nil, false
}

// zoneMapInVectorOrderIsKnown reports whether the payload's ascending order can be
// relied on. It is not "is this sorted" -- an unflagged fixed-width payload may
// well be ordered, but nothing here can establish that, and the caller must treat
// unknown exactly as it treats unsorted.
//
// The sorted flag is authoritative when set: InplaceSortAndCompact sets it
// unconditionally and it is marshalled with the payload, so a folded IN list that
// went through it carries it. It is not a universal invariant, though: constant
// folding marshals a function result verbatim, and deliberately leaves a nullable
// IN list unsorted to keep its null bitmap aligned with its values (both in
// pkg/sql/plan/rule/constant_fold.go), so an unordered payload arrives with no flag.
//
// For byte-string varlen types the order is verified directly, in the byte order
// AnyIn and PrefixIn search, with a NULL slot's empty payload sorting first exactly
// as they see it. Array payloads use value comparators and are handled separately.
// A prefix search needs one condition more than order -- see the walk below --
// which is why the flag does not short-circuit it. Fixed-width types would need a
// per-type comparator, so absent the flag their order is unknown and the caller
// fails open.
//
// Failing open only costs pruning. Trusting an unverified order costs rows:
// needles [30,10] against a block zonemap [5,15] make AnyIn's binary search probe
// 30, answer false, and drop a block holding the matching needle 10.
func zoneMapInVectorOrderIsKnown(vec *vector.Vector) bool {
	oid := vec.GetType().Oid
	if oid.IsArrayRelate() {
		// AnyIn supports float32/float64 arrays with ArrayCompare, so only the
		// comparator-consistent flag produced by InplaceSort or
		// InplaceSortAndCompact proves
		// their order. Narrow arrays currently fail open in AnyIn and stay
		// conservative here regardless of their metadata.
		if vec.Length() < 2 {
			return true
		}
		switch oid {
		case types.T_array_float32, types.T_array_float64:
			return vec.GetSorted()
		default:
			return false
		}
	}
	if vec.Length() < 2 {
		return true
	}
	if !vec.GetType().IsVarlen() {
		// Fixed-width order can only come from the flag. PrefixIn never reaches
		// these -- it reads varlena slots directly.
		return vec.GetSorted()
	}
	switch oid {
	case types.T_char, types.T_varchar, types.T_json,
		types.T_binary, types.T_varbinary, types.T_blob,
		types.T_text, types.T_datalink:
	default:
		return false
	}

	checkOrder := !vec.GetSorted()
	if !checkOrder {
		// The producer's sorted flag is authoritative for AnyIn.
		return true
	}
	col, area := vector.MustVarlenaRawData(vec)
	prev := col[0].GetByteSlice(area)
	for i := 1; i < len(col); i++ {
		cur := col[i].GetByteSlice(area)
		if checkOrder && bytes.Compare(prev, cur) > 0 {
			return false
		}
		prev = cur
	}
	return true
}

// foldedScalarBytes accepts only the scalar encoding owned by EvalFoldExpr.
// Nil cannot distinguish NULL, an unavailable value, and an unsupported encoding.
func foldedScalarBytes(expr *plan.Expr) ([]byte, bool) {
	fold := expr.GetFold()
	if fold == nil || !fold.IsConst || fold.Data == nil {
		return nil, false
	}
	oid := types.T(expr.Typ.Id)
	if oid.IsRune() {
		// a RuneX constant folds to its fixed-width code points
		return fold.Data, len(fold.Data) == oid.TypeLen()
	}
	switch oid {
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary,
		types.T_text, types.T_blob, types.T_datalink:
		return fold.Data, true
	case types.T_bool, types.T_bit, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64, types.T_date, types.T_time, types.T_datetime,
		types.T_timestamp, types.T_decimal64, types.T_decimal128,
		types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
	default:
		return nil, false
	}
	if len(fold.Data) != oid.TypeLen() {
		return nil, false
	}
	switch oid {
	case types.T_bool:
		if fold.Data[0] > 1 {
			return nil, false
		}
	case types.T_float32:
		v := float64(types.DecodeFloat32(fold.Data))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, false
		}
	case types.T_float64:
		v := types.DecodeFloat64(fold.Data)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, false
		}
	case types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		var v float32
		switch oid {
		case types.T_bf16:
			v = types.DecodeFixed[types.BF16](fold.Data).ToFloat32()
		case types.T_float16:
			v = types.DecodeFixed[types.Float16](fold.Data).ToFloat32()
		case types.T_float8:
			v = types.DecodeFixed[types.Float8](fold.Data).ToFloat32()
		case types.T_float4:
			v = types.DecodeFixed[types.Float4](fold.Data).ToFloat32()
		default:
			return nil, false
		}
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, false
		}
	case types.T_timestamp, types.T_time, types.T_datetime:
		if expr.Typ.Scale < 0 || expr.Typ.Scale > 6 {
			return nil, false
		}
	case types.T_decimal64:
		if expr.Typ.Scale < 0 || expr.Typ.Scale > 18 {
			return nil, false
		}
	case types.T_decimal128:
		if expr.Typ.Scale < 0 || expr.Typ.Scale > 38 {
			return nil, false
		}
	}
	return fold.Data, true
}

// prefixBoundBytes preserves the complete byte bound rather than a truncated ZM.
func prefixBoundBytes(expr *plan.Expr) ([]byte, bool) {
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		if value, ok := lit.Value.(*plan.Literal_Sval); ok {
			return []byte(value.Sval), true
		}
	}
	switch types.T(expr.Typ.Id) {
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary,
		types.T_text, types.T_blob, types.T_datalink:
		return foldedScalarBytes(expr)
	}
	return nil, false
}

// zoneMapMembershipVector shares the existing checked, read-only payload decoder.
func zoneMapMembershipVector(expr *plan.Expr, prefix bool) (*vector.Vector, bool) {
	if data := expr.GetVec(); data != nil {
		return zoneMapInVector(data.Data, prefix)
	}
	fold := expr.GetFold()
	if fold == nil || fold.IsConst || len(fold.Data) == 0 {
		return nil, false
	}
	vec, ok := zoneMapInVector(fold.Data, prefix)
	if !ok {
		return nil, false
	}
	typ := vec.GetType()
	if int32(typ.Oid) != expr.Typ.Id || typ.Scale != expr.Typ.Scale ||
		(typ.Width != 0 && expr.Typ.Width != 0 && typ.Width != expr.Typ.Width) ||
		(typ.Charset != 0 && expr.Typ.Charset != 0 && uint32(typ.Charset) != expr.Typ.Charset) {
		return nil, false
	}
	return vec, true
}

func GetExprZoneMap(
	ctx context.Context,
	proc *process.Process,
	expr *plan.Expr,
	meta objectio.ColumnMetaFetcher,
	columnMap map[int]int,
	zms []objectio.ZoneMap,
	vecs []*vector.Vector) (v objectio.ZoneMap) {
	var err error

	switch t := expr.Expr.(type) {
	case *plan.Expr_Lit:
		if zms[expr.AuxId] == nil {
			if zms[expr.AuxId], err = getConstZM(ctx, expr, proc); err != nil {
				zms[expr.AuxId] = objectio.NewZM(types.T_bool, 0)
			}
		}

	case *plan.Expr_Fold:
		zm := zms[expr.AuxId]
		zm.Reset()
		if data, ok := foldedScalarBytes(expr); ok {
			typ := types.T(expr.Typ.Id)
			if zm == nil || zm.GetType() != typ || zm.GetScale() != expr.Typ.Scale {
				zm = index.NewZM(typ, expr.Typ.Scale)
			}
			index.UpdateZM(zm, data)
		}
		zms[expr.AuxId] = zm

	case *plan.Expr_Col:
		// columnMap has no entry for a column that could not be resolved. Its
		// zone map is unknown: position 0 would be another column.
		pos, ok := columnMap[int(t.Col.ColPos)]
		if !ok {
			zms[expr.AuxId] = objectio.NewZM(types.T_bool, 0)
			return zms[expr.AuxId]
		}
		zms[expr.AuxId] = meta.MustGetColumn(uint16(pos)).ZoneMap()

	case *plan.Expr_F:
		kind := function.GetZoneMapEvaluation(t.F)
		if kind == function.ZoneMapUnsupported {
			zms[expr.AuxId].Reset()
			return zms[expr.AuxId]
		}
		id := t.F.GetFunc().GetObj()
		if overload, errGetFunc := function.GetFunctionById(ctx, id); errGetFunc != nil {
			zms[expr.AuxId].Reset()

		} else {
			args := t.F.Args

			fid, _ := function.DecodeOverloadID(id)
			if (fid == function.PLUS || fid == function.MINUS || fid == function.MULTI) && expr.Typ.Id != args[0].Typ.Id {
				zms[expr.AuxId].Reset()
				return zms[expr.AuxId]
			}
			switch fid {
			case function.ISNULL:
				switch exprImpl := args[0].Expr.(type) {
				case *plan.Expr_Col:
					pos, ok := columnMap[int(exprImpl.Col.ColPos)]
					if !ok {
						zms[expr.AuxId].Reset()
						return zms[expr.AuxId]
					}
					nullCnt := meta.MustGetColumn(uint16(pos)).NullCnt()
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], nullCnt > 0)
					return zms[expr.AuxId]
				default:
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}
			case function.ISNOTNULL:
				switch exprImpl := args[0].Expr.(type) {
				case *plan.Expr_Col:
					pos, ok := columnMap[int(exprImpl.Col.ColPos)]
					if !ok {
						zms[expr.AuxId].Reset()
						return zms[expr.AuxId]
					}
					col := meta.MustGetColumn(uint16(pos))
					var hasValue bool
					if block, ok := meta.(objectio.BlockHeaderMeta); ok {
						hasValue = col.NullCnt() < block.BlockHeader().Rows()
					} else {
						hasValue = col.ZoneMap().IsInited()
					}
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], hasValue)
					return zms[expr.AuxId]
				default:
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}
			case function.IN:
				if list := args[1].GetList(); list != nil {
					return foldNativeInListZoneMap(ctx, proc, meta, columnMap, zms, vecs, args, expr.AuxId, false)
				}
				rid := args[1].AuxId
				if vecs[rid] == nil {
					vec, decoded := zoneMapMembershipVector(args[1], false)
					if !decoded {
						zms[expr.AuxId].Reset()
						vecs[rid] = vector.NewConstNull(types.T_any.ToType(), math.MaxInt, proc.Mp())
						return zms[expr.AuxId]
					}
					vecs[rid] = vec
				}

				if vecs[rid].IsConstNull() && vecs[rid].Length() == math.MaxInt {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				lhs := GetExprZoneMap(ctx, proc, args[0], meta, columnMap, zms, vecs)
				if !lhs.IsInited() {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], lhs.AnyIn(vecs[rid]))
				return zms[expr.AuxId]

			case function.NOT_IN:
				if list := args[1].GetList(); list != nil {
					return foldNativeInListZoneMap(ctx, proc, meta, columnMap, zms, vecs, args, expr.AuxId, true)
				}
				zms[expr.AuxId].Reset()
				return zms[expr.AuxId]

			case function.PREFIX_EQ:
				lhs := GetExprZoneMap(ctx, proc, args[0], meta, columnMap, zms, vecs)
				if !lhs.IsInited() {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				s, ok := prefixBoundBytes(args[1])
				if !ok {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], lhs.PrefixEq(s))
				return zms[expr.AuxId]

			case function.PREFIX_BETWEEN:
				lhs := GetExprZoneMap(ctx, proc, args[0], meta, columnMap, zms, vecs)
				if !lhs.IsInited() {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				lb, lowerOK := prefixBoundBytes(args[1])
				ub, upperOK := prefixBoundBytes(args[2])
				if !lowerOK || !upperOK {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], lhs.PrefixBetween(lb, ub))
				return zms[expr.AuxId]

			case function.IN_RANGE:
				if len(args) != 4 {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}
				lhs := GetExprZoneMap(ctx, proc, args[0], meta, columnMap, zms, vecs)
				bounds := [3][]byte{}
				valid := lhs.IsInited()
				for i, arg := range args[1:] {
					if arg.GetLit() == nil && arg.GetFold() == nil {
						valid = false
						break
					}
					bound := GetExprZoneMap(ctx, proc, arg, meta, columnMap, zms, vecs)
					if !bound.IsInited() || (!bound.IsString() && !isSingleValueZoneMap(bound)) {
						valid = false
						break
					}
					if i < 2 {
						if bound.GetType() != lhs.GetType() || bound.GetScale() != lhs.GetScale() {
							valid = false
							break
						}
						if bound.IsString() {
							bounds[i], valid = prefixBoundBytes(arg)
							if !valid {
								break
							}
						} else {
							bounds[i] = bound.GetMinBuf()
						}
					} else {
						valid = bound.GetType() == types.T_uint8
						bounds[i] = bound.GetMinBuf()
					}
				}
				if !valid || len(bounds[2]) != 1 {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], lhs.InRange(bounds[0], bounds[1], bounds[2][0]))
				}
				return zms[expr.AuxId]

			case function.PREFIX_IN_RANGE:
				lhs := GetExprZoneMap(ctx, proc, args[0], meta, columnMap, zms, vecs)
				if !lhs.IsInited() {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				lb, lowerOK := prefixBoundBytes(args[1])
				ub, upperOK := prefixBoundBytes(args[2])
				if !lowerOK || !upperOK {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], lhs.PrefixBetween(lb, ub))
				return zms[expr.AuxId]

			case function.PREFIX_IN:
				rid := args[1].AuxId
				if vecs[rid] == nil {
					vec, decoded := zoneMapMembershipVector(args[1], true)
					if !decoded {
						zms[expr.AuxId].Reset()
						vecs[rid] = vector.NewConstNull(types.T_any.ToType(), math.MaxInt, proc.Mp())
						return zms[expr.AuxId]
					}
					vecs[rid] = vec
				}

				if vecs[rid].IsConstNull() && vecs[rid].Length() == math.MaxInt {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				lhs := GetExprZoneMap(ctx, proc, args[0], meta, columnMap, zms, vecs)
				if !lhs.IsInited() {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}

				zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], lhs.PrefixIn(vecs[rid]))
				return zms[expr.AuxId]
			}

			f := func() bool {
				for _, arg := range args {
					zms[arg.AuxId] = GetExprZoneMap(ctx, proc, arg, meta, columnMap, zms, vecs)
					if !zms[arg.AuxId].IsInited() {
						zms[expr.AuxId].Reset()
						return true
					}
				}
				return false
			}

			var res, ok bool
			switch fid {
			case function.GREAT_THAN:
				if hasConstNullArg(args) {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], false)
					return zms[expr.AuxId]
				}
				if f() {
					return zms[expr.AuxId]
				}
				if foldTemporalComparisonZoneMap(proc, args, zms, expr.AuxId, ">") {
					return zms[expr.AuxId]
				}
				if res, ok = zms[args[0].AuxId].AnyGT(zms[args[1].AuxId]); !ok {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], res)
				}

			case function.LESS_THAN:
				if hasConstNullArg(args) {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], false)
					return zms[expr.AuxId]
				}
				if f() {
					return zms[expr.AuxId]
				}
				if foldTemporalComparisonZoneMap(proc, args, zms, expr.AuxId, "<") {
					return zms[expr.AuxId]
				}
				if res, ok = zms[args[0].AuxId].AnyLT(zms[args[1].AuxId]); !ok {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], res)
				}

			case function.GREAT_EQUAL:
				if hasConstNullArg(args) {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], false)
					return zms[expr.AuxId]
				}
				if f() {
					return zms[expr.AuxId]
				}
				if foldTemporalComparisonZoneMap(proc, args, zms, expr.AuxId, ">=") {
					return zms[expr.AuxId]
				}
				if res, ok = zms[args[0].AuxId].AnyGE(zms[args[1].AuxId]); !ok {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], res)
				}

			case function.LESS_EQUAL:
				if hasConstNullArg(args) {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], false)
					return zms[expr.AuxId]
				}
				if f() {
					return zms[expr.AuxId]
				}
				if foldTemporalComparisonZoneMap(proc, args, zms, expr.AuxId, "<=") {
					return zms[expr.AuxId]
				}
				if res, ok = zms[args[0].AuxId].AnyLE(zms[args[1].AuxId]); !ok {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], res)
				}

			case function.EQUAL:
				if hasConstNullArg(args) {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], false)
					return zms[expr.AuxId]
				}
				if f() {
					return zms[expr.AuxId]
				}
				if foldTemporalComparisonZoneMap(proc, args, zms, expr.AuxId, "=") {
					return zms[expr.AuxId]
				}
				if res, ok = zms[args[0].AuxId].Intersect(zms[args[1].AuxId]); !ok {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], res)
				}

			case function.NOT_EQUAL:
				if hasConstNullArg(args) {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], false)
					return zms[expr.AuxId]
				}
				if f() {
					return zms[expr.AuxId]
				}
				if foldTemporalComparisonZoneMap(proc, args, zms, expr.AuxId, "!=") {
					return zms[expr.AuxId]
				}
				if res, ok = anyNotEqualZoneMap(zms[args[0].AuxId], zms[args[1].AuxId]); !ok {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], res)
				}

			case function.BETWEEN:
				if hasConstNullArg(args) {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], false)
					return zms[expr.AuxId]
				}
				if f() {
					return zms[expr.AuxId]
				}
				if foldTemporalBetweenZoneMap(proc, args, zms, expr.AuxId) {
					return zms[expr.AuxId]
				}
				if res, ok = zms[args[0].AuxId].AnyBetween(zms[args[1].AuxId], zms[args[2].AuxId]); !ok {
					zms[expr.AuxId].Reset()
				} else {
					zms[expr.AuxId] = index.SetBool(zms[expr.AuxId], res)
				}

			case function.AND:
				if hasResult := foldAndZoneMap(ctx, proc, meta, columnMap, zms, vecs, args, expr.AuxId); hasResult {
					return zms[expr.AuxId]
				}

			case function.OR:
				if hasResult := foldOrZoneMap(ctx, proc, meta, columnMap, zms, vecs, args, expr.AuxId); hasResult {
					return zms[expr.AuxId]
				}

			case function.PLUS:
				if f() {
					return zms[expr.AuxId]
				}
				zms[expr.AuxId] = index.ZMPlus(zms[args[0].AuxId], zms[args[1].AuxId], zms[expr.AuxId])

			case function.MINUS:
				if f() {
					return zms[expr.AuxId]
				}
				zms[expr.AuxId] = index.ZMMinus(zms[args[0].AuxId], zms[args[1].AuxId], zms[expr.AuxId])

			case function.MULTI:
				if f() {
					return zms[expr.AuxId]
				}
				zms[expr.AuxId] = index.ZMMulti(zms[args[0].AuxId], zms[args[1].AuxId], zms[expr.AuxId])

			default:
				if kind == function.ZoneMapIndex {
					zms[expr.AuxId].Reset()
					return zms[expr.AuxId]
				}
				// Metadata is speculative. A failing argument or kernel cannot
				// prove rows are absent; every temporary keeps its cleanup owner.
				func() {
					defer func() {
						if recover() != nil {
							zms[expr.AuxId].Reset()
						}
					}()
					allConst := isAllConst(args)
					if !allConst {
						if f() {
							return
						}
						// Paired endpoints need a current point-valued divisor.
						if (fid == function.DIV || fid == function.INTEGER_DIV) && !isSingleValueZoneMap(zms[args[1].AuxId]) {
							zms[expr.AuxId].Reset()
							return
						}
					}
					probe := &process.WarningProbe{}
					child := proc.NewNoContextChildProc(0)
					child.Ctx = proc.Ctx
					child.WarningSink = probe
					ivecs := make([]*vector.Vector, len(args))
					if allConst { // constant fold
						defer func() {
							for _, v := range ivecs {
								if v != nil {
									v.Free(proc.Mp())
								}
							}
						}()
						for i, arg := range args {
							if arg.GetFold() != nil {
								// Fold payloads are interpreted by their checked adapter,
								// never by an executor reconstructed from a Fold ID.
								zms[expr.AuxId].Reset()
								return
							}
							input, evalErr := GetWritableResultFromNoColumnExpression(child, arg)
							if evalErr != nil {
								zms[expr.AuxId].Reset()
								return
							}
							ivecs[i] = input
						}
					} else {
						for i, arg := range args {
							constant := isConst(arg)
							if !finiteZoneMapEndpoints(zms[arg.AuxId]) {
								zms[expr.AuxId].Reset()
								return
							}
							// Registered kernels need exact constant bytes, never a
							// truncated string interval substituted for that value.
							if constant && zms[arg.AuxId].IsString() {
								data, exact := prefixBoundBytes(arg)
								if !exact || !bytes.Equal(data, zms[arg.AuxId].GetMinBuf()) || !bytes.Equal(data, zms[arg.AuxId].GetMaxBuf()) {
									zms[expr.AuxId].Reset()
									return
								}
							}
							if vecs[arg.AuxId] != nil {
								vecs[arg.AuxId].Free(proc.Mp())
							}
							if vecs[arg.AuxId], err = index.ZMToVector(zms[arg.AuxId], vecs[arg.AuxId], proc.Mp()); err != nil {
								zms[expr.AuxId].Reset()
								return
							}
							declaredType := types.MustTypeFromPlan(arg.Typ)
							argType := *vecs[arg.AuxId].GetType()
							argType.Width = declaredType.Width
							argType.Charset = declaredType.Charset
							argType.CollationVersion = declaredType.CollationVersion
							vecs[arg.AuxId].SetType(argType)
							// Class is provenance, not a property of a point column ZM.
							if constant && isSingleValueZoneMap(zms[arg.AuxId]) {
								vecs[arg.AuxId].ToConst()
							}
							ivecs[i] = vecs[arg.AuxId]
						}
					}
					fn, _, fnFree, _ := overload.GetExecuteMethod()
					typ := types.MustTypeFromPlan(expr.Typ)

					zms[expr.AuxId] = evaluateZoneMapFunction(child, typ, zms[expr.AuxId], func(result vector.FunctionResultWrapper) error {
						return fn(ivecs, result, child, 2)
					}, fnFree, func(output *vector.Vector) bool {
						return !probe.Warned() && (kind != function.ZoneMapTemporal || zoneMapTemporalEndpoints(proc, args, ivecs, output))
					})
				}()
			}
		}

	default:
		zms[expr.AuxId].Reset()
	}

	return zms[expr.AuxId]
}

// evaluateZoneMapFunction owns result cleanup and final publication. Its validator
// borrows the completed output; argument vectors remain owned by its caller.
func evaluateZoneMapFunction(proc *process.Process, typ types.Type, zm objectio.ZoneMap,
	eval func(vector.FunctionResultWrapper) error, fnFree func() error, validate func(*vector.Vector) bool) objectio.ZoneMap {
	if fnFree != nil {
		defer func() { _ = fnFree() }()
	}
	result := vector.NewFunctionResultWrapper(typ, proc.Mp())
	defer result.Free()
	if err := result.PreExtendAndReset(2); err != nil {
		zm.Reset()
		return zm
	}
	err := func() (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				if arithmeticErr, ok := recovered.(*moerr.Error); ok && arithmeticErr != nil && arithmeticErr.ErrorCode() == moerr.ErrOutOfRange {
					err = arithmeticErr
				} else {
					panic(recovered)
				}
			}
		}()
		return eval(result)
	}()
	if err != nil {
		zm.Reset()
		return zm
	}
	output := result.GetResultVector()
	if output.IsConstNull() || output.GetNulls().Any() || !finiteVectorEndpoints(output) || validate != nil && !validate(output) {
		zm.Reset()
		return zm
	}
	return index.VectorToZM(output, zm)
}

func finiteZoneMapEndpoints(zm objectio.ZoneMap) bool {
	if !zm.IsInited() {
		return false
	}
	switch zm.GetType() {
	case types.T_float32:
		for _, data := range [][]byte{zm.GetMinBuf(), zm.GetMaxBuf()} {
			v := float64(types.DecodeFloat32(data))
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return false
			}
		}
	case types.T_float64:
		for _, data := range [][]byte{zm.GetMinBuf(), zm.GetMaxBuf()} {
			v := types.DecodeFloat64(data)
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return false
			}
		}
	}
	return true
}

func finiteVectorEndpoints(v *vector.Vector) bool {
	switch v.GetType().Oid {
	case types.T_float32:
		for _, x := range vector.MustFixedColNoTypeCheck[float32](v) {
			if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
				return false
			}
		}
	case types.T_float64:
		for _, x := range vector.MustFixedColNoTypeCheck[float64](v) {
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return false
			}
		}
	}
	return true
}

func zoneMapTemporalEndpoints(proc *process.Process, args []*plan.Expr, inputs []*vector.Vector, output *vector.Vector) bool {
	zone := proc.GetSessionInfo().TimeZone
	if zone == nil {
		return false
	}
	if output.GetType().Oid == types.T_datetime {
		values := vector.GenerateFunctionFixedTypeParameter[types.Datetime](output)
		lo, _ := values.GetValue(0)
		hi, _ := values.GetValue(1)
		minTimestamp, maxTimestamp, ok := types.DatetimeRangeToTimestampRange(lo, hi, zone)
		if !ok || len(inputs) != 1 {
			return false
		}
		instant := func(row uint64) (types.Timestamp, bool) {
			switch inputs[0].GetType().Oid {
			case types.T_int64:
				v, null := vector.GenerateFunctionFixedTypeParameter[int64](inputs[0]).GetValue(row)
				return types.UnixToTimestamp(v), !null
			case types.T_uint64:
				v, null := vector.GenerateFunctionFixedTypeParameter[uint64](inputs[0]).GetValue(row)
				return types.UnixToTimestamp(int64(v)), !null
			case types.T_float64:
				v, null := vector.GenerateFunctionFixedTypeParameter[float64](inputs[0]).GetValue(row)
				sec, nsec, valid := function.FloatUnixTimeParts(v)
				return types.UnixToTimestamp(sec) + types.Timestamp(nsec/1000), valid && !null
			}
			return 0, false
		}
		left, leftOK := instant(0)
		right, rightOK := instant(1)
		return leftOK && rightOK && minTimestamp == left && maxTimestamp == right
	}
	if output.GetType().Oid != types.T_timestamp {
		return false
	}
	// Calendar shifts/truncation can extend below the original input. Certify
	// their complete local input/result envelope using the existing TZ owner.
	lo, hi := types.Datetime(math.MaxInt64), types.Datetime(math.MinInt64)
	include := func(v *vector.Vector) {
		values := vector.GenerateFunctionFixedTypeParameter[types.Timestamp](v)
		for i := uint64(0); i < 2; i++ {
			x, _ := values.GetValue(i)
			d := x.ToDatetime(zone)
			lo, hi = min(lo, d), max(hi, d)
		}
	}
	include(output)
	for i, arg := range args {
		if types.T(arg.Typ.Id) == types.T_timestamp {
			include(inputs[i])
		}
	}
	_, _, ok := types.DatetimeRangeToTimestampRange(lo, hi, zone)
	return ok
}

func hasConstNullArg(args []*plan.Expr) bool {
	for _, arg := range args {
		if isConstNullExpr(arg) {
			return true
		}
	}
	return false
}

func isConstNullExpr(expr *plan.Expr) bool {
	if lit := expr.GetLit(); lit != nil {
		return lit.GetIsnull()
	}
	if f := expr.GetF(); f != nil && f.Func.GetObjName() == "cast" && len(f.Args) >= 1 {
		return isConstNullExpr(f.Args[0])
	}
	return false
}

func foldNativeInListZoneMap(
	ctx context.Context,
	proc *process.Process,
	meta objectio.ColumnMetaFetcher,
	columnMap map[int]int,
	zms []objectio.ZoneMap,
	vecs []*vector.Vector,
	args []*plan.Expr,
	auxID int32,
	notIn bool,
) objectio.ZoneMap {
	list := args[1].GetList()
	if list == nil {
		zms[auxID].Reset()
		return zms[auxID]
	}

	for _, item := range list.List {
		if isConstNullExpr(item) {
			if notIn {
				zms[auxID] = index.SetBool(zms[auxID], false)
				return zms[auxID]
			}
			continue
		}
	}
	if notIn {
		zms[auxID].Reset()
		return zms[auxID]
	}

	lhs := GetExprZoneMap(ctx, proc, args[0], meta, columnMap, zms, vecs)
	if !lhs.IsInited() {
		zms[auxID].Reset()
		return zms[auxID]
	}

	hasUnknown := false
	for _, item := range list.List {
		rhs, isNull, ok := getConstExprZoneMap(proc, item)
		if isNull {
			continue
		}
		if !ok {
			hasUnknown = true
			continue
		}
		if res, ok := lhs.Intersect(rhs); !ok {
			hasUnknown = true
		} else if res {
			zms[auxID] = index.SetBool(zms[auxID], true)
			return zms[auxID]
		}
	}

	if hasUnknown {
		zms[auxID].Reset()
		return zms[auxID]
	}
	zms[auxID] = index.SetBool(zms[auxID], false)
	return zms[auxID]
}

func getConstExprZoneMap(proc *process.Process, expr *plan.Expr) (zm objectio.ZoneMap, isNull bool, ok bool) {
	vec, free, err := GetReadonlyResultFromNoColumnExpression(proc, expr)
	if err != nil {
		return nil, false, false
	}
	defer free()

	if vec.IsConstNull() || vec.GetNulls().Contains(0) {
		return objectio.NewZM(vec.GetType().Oid, vec.GetType().Scale), true, true
	}

	zm = objectio.NewZM(vec.GetType().Oid, vec.GetType().Scale)
	if err := index.BatchUpdateZM(zm, vec); err != nil || !zm.IsInited() {
		return nil, false, false
	}
	return zm, false, true
}

func anyNotEqualZoneMap(lhs, rhs objectio.ZoneMap) (bool, bool) {
	intersects, ok := lhs.Intersect(rhs)
	if !ok {
		return false, false
	}
	if !intersects {
		return true, true
	}
	if isSingleValueZoneMap(lhs) && isSingleValueZoneMap(rhs) && lhs.CompareMin(rhs) == 0 {
		return false, true
	}
	return true, true
}

// foldTemporalComparisonZoneMap evaluates a mixed DATETIME/TIMESTAMP
// comparison against min/max metadata without changing the logical predicate.
// DATETIME is interpreted in the session time zone, exactly like the execution
// comparator.  If that conversion is not order-preserving over a zonemap range
// (for example, the range intersects a DST fold or gap), the result is reset to
// unknown so the block is conservatively retained for residual evaluation.
func foldTemporalComparisonZoneMap(
	proc *process.Process,
	args []*plan.Expr,
	zms []objectio.ZoneMap,
	auxID int32,
	op string,
) bool {
	lhs := zms[args[0].AuxId]
	rhs := zms[args[1].AuxId]
	if !lhs.IsInited() || !rhs.IsInited() ||
		!isDatetimeTimestampZoneMapPair(lhs, rhs) {
		return false
	}

	result, ok := temporalZoneMapComparison(lhs, rhs, proc.GetSessionInfo().TimeZone, op)
	if !ok {
		zms[auxID].Reset()
		return true
	}
	zms[auxID] = index.SetBool(zms[auxID], result)
	return true
}

func temporalZoneMapComparison(
	lhs, rhs objectio.ZoneMap,
	zone *time.Location,
	op string,
) (bool, bool) {
	if !lhs.IsInited() || !rhs.IsInited() {
		return false, false
	}
	if lhs.GetType() == rhs.GetType() {
		switch op {
		case ">":
			return lhs.AnyGT(rhs)
		case ">=":
			return lhs.AnyGE(rhs)
		case "<":
			return lhs.AnyLT(rhs)
		case "<=":
			return lhs.AnyLE(rhs)
		case "=":
			return lhs.Intersect(rhs)
		case "!=":
			return anyNotEqualZoneMap(lhs, rhs)
		default:
			return false, false
		}
	}
	if !isDatetimeTimestampZoneMapPair(lhs, rhs) {
		return false, false
	}

	timestampScale := lhs.GetScale()
	if rhs.GetType() == types.T_timestamp {
		timestampScale = rhs.GetScale()
	}
	lhsTimestamp, lhsOK := temporalZoneMapAsTimestampRange(lhs, zone, timestampScale)
	rhsTimestamp, rhsOK := temporalZoneMapAsTimestampRange(rhs, zone, timestampScale)
	if !lhsOK || !rhsOK {
		return false, false
	}
	switch op {
	case ">":
		return lhsTimestamp.max > rhsTimestamp.min, true
	case ">=":
		return lhsTimestamp.max >= rhsTimestamp.min, true
	case "<":
		return lhsTimestamp.min < rhsTimestamp.max, true
	case "<=":
		return lhsTimestamp.min <= rhsTimestamp.max, true
	case "=":
		return lhsTimestamp.max >= rhsTimestamp.min && lhsTimestamp.min <= rhsTimestamp.max, true
	case "!=":
		return lhsTimestamp.min != lhsTimestamp.max ||
			rhsTimestamp.min != rhsTimestamp.max ||
			lhsTimestamp.min != rhsTimestamp.min, true
	default:
		return false, false
	}
}

func foldTemporalBetweenZoneMap(
	proc *process.Process,
	args []*plan.Expr,
	zms []objectio.ZoneMap,
	auxID int32,
) bool {
	if len(args) != 3 {
		return false
	}
	hasDatetime, hasTimestamp := false, false
	for _, arg := range args {
		zm := zms[arg.AuxId]
		if !zm.IsInited() {
			return false
		}
		switch zm.GetType() {
		case types.T_datetime:
			hasDatetime = true
		case types.T_timestamp:
			hasTimestamp = true
		default:
			return false
		}
	}
	if !hasDatetime || !hasTimestamp {
		return false
	}

	zone := proc.GetSessionInfo().TimeZone
	valueZM := zms[args[0].AuxId]
	lowerZM := zms[args[1].AuxId]
	upperZM := zms[args[2].AuxId]
	if valueZM.GetType() == types.T_datetime &&
		lowerZM.GetType() == types.T_timestamp &&
		upperZM.GetType() == types.T_timestamp {
		timestampScale := lowerZM.GetScale()
		valueRange, valueOK := temporalZoneMapAsTimestampRange(valueZM, zone, timestampScale)
		lowerRange, lowerOK := temporalZoneMapAsTimestampRange(lowerZM, zone, timestampScale)
		upperRange, upperOK := temporalZoneMapAsTimestampRange(upperZM, zone, timestampScale)
		if !valueOK || !lowerOK || !upperOK {
			zms[auxID].Reset()
		} else {
			result := valueRange.max >= lowerRange.min && valueRange.min <= upperRange.max
			zms[auxID] = index.SetBool(zms[auxID], result)
		}
		return true
	}

	lowerResult, lowerOK := temporalZoneMapComparison(
		valueZM, lowerZM, zone, ">=",
	)
	upperResult, upperOK := temporalZoneMapComparison(
		valueZM, upperZM, zone, "<=",
	)
	if lowerOK && !lowerResult || upperOK && !upperResult {
		zms[auxID] = index.SetBool(zms[auxID], false)
	} else if lowerOK && upperOK {
		zms[auxID] = index.SetBool(zms[auxID], true)
	} else {
		zms[auxID].Reset()
	}
	return true
}

func isDatetimeTimestampZoneMapPair(lhs, rhs objectio.ZoneMap) bool {
	return lhs.GetType() == types.T_datetime && rhs.GetType() == types.T_timestamp ||
		lhs.GetType() == types.T_timestamp && rhs.GetType() == types.T_datetime
}

type temporalTimestampRange struct {
	min types.Timestamp
	max types.Timestamp
}

func temporalZoneMapAsTimestampRange(
	zm objectio.ZoneMap,
	zone *time.Location,
	timestampScale int32,
) (temporalTimestampRange, bool) {
	if zm.GetType() == types.T_timestamp {
		minValue, minOK := zm.GetMin().(types.Timestamp)
		maxValue, maxOK := zm.GetMax().(types.Timestamp)
		return temporalTimestampRange{min: minValue, max: maxValue}, minOK && maxOK
	}
	if zm.GetType() != types.T_datetime {
		return temporalTimestampRange{}, false
	}

	minValue, minOK := zm.GetMin().(types.Datetime)
	maxValue, maxOK := zm.GetMax().(types.Datetime)
	if !minOK || !maxOK {
		return temporalTimestampRange{}, false
	}

	var minTimestamp, maxTimestamp types.Timestamp
	if isSingleValueZoneMap(zm) {
		minTimestamp = minValue.ToTimestamp(zone).TruncateToScale(timestampScale)
		maxTimestamp = minTimestamp
	} else {
		var ok bool
		minTimestamp, maxTimestamp, ok = types.DatetimeRangeToTimestampRange(minValue, maxValue, zone)
		if !ok {
			return temporalTimestampRange{}, false
		}
		minTimestamp = minTimestamp.TruncateToScale(timestampScale)
		maxTimestamp = maxTimestamp.TruncateToScale(timestampScale)
	}
	return temporalTimestampRange{min: minTimestamp, max: maxTimestamp}, true
}

func isSingleValueZoneMap(zm objectio.ZoneMap) bool {
	if !zm.IsInited() {
		return false
	}
	return types.CompareRaw(zm.GetMinBuf(), zm.GetMaxBuf(), zm.GetType(), zm.GetScale(), zm.GetScale()) == 0 && !zm.MayHaveUnboundedByteMax()
}

func foldAndZoneMap(
	ctx context.Context,
	proc *process.Process,
	meta objectio.ColumnMetaFetcher,
	columnMap map[int]int,
	zms []objectio.ZoneMap,
	vecs []*vector.Vector,
	args []*plan.Expr,
	auxID int32,
) bool {
	hasKnown := false
	hasUnknown := false

	for _, arg := range args {
		zms[arg.AuxId] = GetExprZoneMap(ctx, proc, arg, meta, columnMap, zms, vecs)
		if !zms[arg.AuxId].IsInited() || zms[arg.AuxId].GetType() != types.T_bool {
			hasUnknown = true
			continue
		}
		hasKnown = true
		if !types.DecodeBool(zms[arg.AuxId].GetMaxBuf()) {
			zms[auxID] = index.SetBool(zms[auxID], false)
			return true
		}
	}

	if hasUnknown || !hasKnown {
		zms[auxID].Reset()
		return false
	}
	zms[auxID] = index.SetBool(zms[auxID], true)
	return true
}

func foldOrZoneMap(
	ctx context.Context,
	proc *process.Process,
	meta objectio.ColumnMetaFetcher,
	columnMap map[int]int,
	zms []objectio.ZoneMap,
	vecs []*vector.Vector,
	args []*plan.Expr,
	auxID int32,
) bool {
	hasKnown := false
	hasUnknown := false

	for _, arg := range args {
		zms[arg.AuxId] = GetExprZoneMap(ctx, proc, arg, meta, columnMap, zms, vecs)
		if !zms[arg.AuxId].IsInited() || zms[arg.AuxId].GetType() != types.T_bool {
			hasUnknown = true
			continue
		}
		hasKnown = true
		if types.DecodeBool(zms[arg.AuxId].GetMaxBuf()) {
			zms[auxID] = index.SetBool(zms[auxID], true)
			return true
		}
	}

	if hasUnknown || !hasKnown {
		zms[auxID].Reset()
		return false
	}
	zms[auxID] = index.SetBool(zms[auxID], false)
	return true
}

// RewriteFilterExprList will convert an expression list to be an AndExpr
func RewriteFilterExprList(list []*plan.Expr) *plan.Expr {
	l := len(list)
	if l == 0 {
		return nil
	} else if l == 1 {
		return list[0]
	} else {
		left := list[0]
		right := RewriteFilterExprList(list[1:])
		return &plan.Expr{
			Typ:  left.Typ,
			Expr: makeAndExpr(left, right),
		}
	}
}

func SplitAndExprs(list []*plan.Expr) []*plan.Expr {
	exprs := make([]*plan.Expr, 0, len(list))
	for i := range list {
		exprs = append(exprs, splitAndExpr(list[i])...)
	}
	return exprs
}

func splitAndExpr(expr *plan.Expr) []*plan.Expr {
	if expr == nil {
		return nil
	}
	exprs := make([]*plan.Expr, 0, 1)
	if e, ok := expr.Expr.(*plan.Expr_F); ok {
		fid, _ := function.DecodeOverloadID(e.F.Func.GetObj())
		if fid == function.AND {
			exprs = append(exprs, splitAndExpr(e.F.Args[0])...)
			exprs = append(exprs, splitAndExpr(e.F.Args[1])...)
			return exprs
		}
	}
	exprs = append(exprs, expr)
	return exprs
}

func makeAndExpr(left, right *plan.Expr) *plan.Expr_F {
	return &plan.Expr_F{
		F: &plan.Function{
			Func: &plan.ObjectRef{
				Obj:     function.AndFunctionEncodedID,
				ObjName: function.AndFunctionName,
			},
			Args: []*plan.Expr{left, right},
		},
	}
}

func isAllConst(exprs []*plan.Expr) bool {
	for _, expr := range exprs {
		if !isConst(expr) {
			return false
		}
	}
	return true
}

func isConst(expr *plan.Expr) bool {
	return function.IsStatementConstant(expr)
}

type ExprEvalVector struct {
	Executor []ExpressionExecutor
	Vec      []*vector.Vector
	Typ      []types.Type
}

func MakeEvalVector(proc *process.Process, expressions []*plan.Expr) (ev ExprEvalVector, err error) {
	return MakeEvalVectorWithAllocation(proc, expressions, nil)
}

// MakeEvalVectorWithAllocation builds an evaluation vector whose expression-
// owned result storage has explicit physical allocation provenance. Borrowed
// column vectors retain their source ownership.
func MakeEvalVectorWithAllocation(
	proc *process.Process,
	expressions []*plan.Expr,
	selection *mpool.MPool,
) (ev ExprEvalVector, err error) {
	return MakeEvalVectorSharingValues(proc, expressions, selection, nil)
}

// MakeEvalVectorSharingValues is MakeEvalVectorWithAllocation for an owner's
// list whose value picks picks groups (BindValuePicks).
func MakeEvalVectorSharingValues(
	proc *process.Process,
	expressions []*plan.Expr,
	selection *mpool.MPool,
	picks *ValuePicks,
) (ev ExprEvalVector, err error) {
	if len(expressions) == 0 {
		return
	}

	ev.Executor, err = NewExpressionExecutorsSharingValues(proc, expressions, selection, picks)
	if err != nil {
		return
	}
	ev.Vec = make([]*vector.Vector, len(ev.Executor))
	ev.Typ = make([]types.Type, len(ev.Executor))
	for i, expr := range expressions {
		ev.Typ[i] = types.MustTypeFromPlan(expr.Typ)
	}
	return
}

func (ev *ExprEvalVector) Free() {
	for i := range ev.Executor {
		if ev.Executor[i] != nil {
			ev.Executor[i].Free()
		}
	}
	ev.Executor = nil
}

func (ev *ExprEvalVector) ResetForNextQuery() {
	for i := range ev.Executor {
		if ev.Executor[i] != nil {
			ev.Executor[i].ResetForNextQuery()
		}
	}
}
