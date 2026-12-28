// Copyright 2026 Matrix Origin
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
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func absorbingCol(typ types.Type, position int32) *plan.Expr {
	return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: position}}}
}

func absorbingInt64(value int64) *plan.Expr {
	return &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{
		Value: &plan.Literal_I64Val{I64Val: value},
	}}}
}

func absorbingBoolVector(t *testing.T, proc *process.Process, values []bool, nulls []bool) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(types.T_bool.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(vec, values, nulls, proc.Mp()))
	return vec
}

func absorbingInt64Vector(t *testing.T, proc *process.Process, values []int64, nulls []bool) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(vec, values, nulls, proc.Mp()))
	return vec
}

func absorbingStringVector(t *testing.T, proc *process.Process, values []string, nulls []bool) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	for i, value := range values {
		isNull := nulls != nil && nulls[i]
		require.NoError(t, vector.AppendBytes(vec, []byte(value), isNull, proc.Mp()))
	}
	return vec
}

func absorbingBatch(vecs ...*vector.Vector) *batch.Batch {
	input := batch.NewWithSize(len(vecs))
	copy(input.Vecs, vecs)
	input.SetRowCount(vecs[0].Length())
	return input
}

func absorbingExecutor(t *testing.T, proc *process.Process, expression *plan.Expr) *FunctionExpressionExecutor {
	t.Helper()
	executor, err := NewExpressionExecutor(proc, expression)
	require.NoError(t, err)
	t.Cleanup(executor.Free)
	root, ok := executor.(*FunctionExpressionExecutor)
	require.True(t, ok, "%T", executor)
	return root
}

func absorbingCountEval(root *FunctionExpressionExecutor) *int {
	calls := new(int)
	original := root.evalFn
	root.evalFn = func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
		*calls++
		return original(parameters, result, proc, length)
	}
	return calls
}

func absorbingCheckBool(t *testing.T, result *vector.Vector, values []bool, nulls []bool) {
	t.Helper()
	require.Equal(t, len(values), result.Length())
	for row, value := range values {
		isNull := nulls != nil && nulls[row]
		require.Equal(t, isNull, result.IsNull(uint64(row)), "row %d", row)
		if !isNull {
			require.Equal(t, value, vector.GetFixedAtNoTypeCheck[bool](result, row), "row %d", row)
		}
	}
}

func absorbingCheckStrings(t *testing.T, result *vector.Vector, values []string, nulls []bool) {
	t.Helper()
	require.Equal(t, len(values), result.Length())
	for row, value := range values {
		isNull := nulls != nil && nulls[row]
		require.Equal(t, isNull, result.IsNull(uint64(row)), "row %d", row)
		if !isNull {
			require.Equal(t, value, result.GetStringAt(row), "row %d", row)
		}
	}
}

func TestScalarAndSkipsSafeRHSWhenLHSIsAbsorbing(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	left := absorbingBoolVector(t, proc, []bool{false, false, false, false}, nil)
	right := absorbingStringVector(t, proc, []string{"a", "bb", "ccc", "dddd"}, nil)
	input := absorbingBatch(left, right)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	length := bindTestFunction(t, proc, "length", absorbingCol(types.T_varchar.ToType(), 1))
	rhs := bindTestFunction(t, proc, ">", length, absorbingInt64(0))
	root := absorbingExecutor(t, proc, bindTestFunction(t, proc, "and", absorbingCol(types.T_bool.ToType(), 0), rhs))
	calls := absorbingCountEval(root.parameterExecutor[1].(*FunctionExpressionExecutor))

	for iteration := range 2 {
		if iteration == 1 {
			require.Zero(t, *calls)
			root.ResetForNextQuery()
			// Reset rebinds kernels from the registry, so reinstall the test counter.
			calls = absorbingCountEval(root.parameterExecutor[1].(*FunctionExpressionExecutor))
		}
		result, err := root.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		absorbingCheckBool(t, result, []bool{false, false, false, false}, nil)
	}
	partial := boolSelection([]bool{false, true, true, false})
	result, err := root.Eval(proc, []*batch.Batch{input}, partial)
	require.NoError(t, err)
	absorbingCheckBool(t, result, []bool{false, false, false, false}, []bool{true, false, false, true})
	empty := boolSelection([]bool{false, false, false, false})
	result, err = root.Eval(proc, []*batch.Batch{input}, empty)
	require.NoError(t, err)
	absorbingCheckBool(t, result, make([]bool, 4), []bool{true, true, true, true})
	require.Zero(t, *calls, "the safe RHS must not be constructed on any absorbing evaluation")

	// A mixed LHS is not absorbing: the RHS runs, and changing between masked,
	// false, true, and NULL evaluations cannot reuse stale parameter state.
	vector.MustFixedColNoTypeCheck[bool](left)[0] = true
	result, err = root.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	absorbingCheckBool(t, result, []bool{true, false, false, false}, nil)
	left.SetNull(1)
	result, err = root.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	absorbingCheckBool(t, result, []bool{true, false, false, false}, []bool{false, true, false, false})
	require.Equal(t, 2, *calls)
}

func TestScalarAndNullTruthTable(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	leftValues := []bool{false, false, false, true, true, true, false, false, false}
	rightValues := []bool{false, true, false, false, true, false, false, true, false}
	left := absorbingBoolVector(t, proc, leftValues, []bool{false, false, true, false, false, true, true, true, true})
	right := absorbingBoolVector(t, proc, rightValues, []bool{false, false, true, false, false, true, false, true, true})
	input := absorbingBatch(left, right)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	root := absorbingExecutor(t, proc, bindTestFunction(t, proc, "and",
		absorbingCol(types.T_bool.ToType(), 0), absorbingCol(types.T_bool.ToType(), 1)))
	result, err := root.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	absorbingCheckBool(t, result,
		[]bool{false, false, false, false, true, false, false, false, false},
		[]bool{false, false, true, false, false, true, false, true, true})
}

type absorbingEffectExecutor struct {
	vec   *vector.Vector
	calls int
	name  string
	order *[]string
}

func (e *absorbingEffectExecutor) Eval(_ *process.Process, _ []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	e.calls++
	if e.order != nil {
		*e.order = append(*e.order, e.name)
	}
	return e.vec, nil
}
func (e *absorbingEffectExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, selection *bitmap.Bitmap) (*vector.Vector, error) {
	return e.Eval(proc, batches, selection)
}
func (e *absorbingEffectExecutor) ResetForNextQuery() {}
func (e *absorbingEffectExecutor) Free()              {}
func (e *absorbingEffectExecutor) IsColumnExpr() bool { return false }
func (e *absorbingEffectExecutor) TypeName() string   { return "absorbing effect" }

func TestScalarAndPreservesUnsafeRHSErrorsAndEffects(t *testing.T) {
	for _, withFailure := range []bool{false, true} {
		t.Run(map[bool]string{false: "effect", true: "failure"}[withFailure], func(t *testing.T) {
			proc := testutil.NewProcess(t)
			checkExpressionStorageAfterCleanup(t, proc)
			left := absorbingBoolVector(t, proc, []bool{false, false}, nil)
			right := absorbingBoolVector(t, proc, []bool{true, true}, nil)
			input := absorbingBatch(left, right)
			t.Cleanup(func() { input.Clean(proc.Mp()) })
			root := absorbingExecutor(t, proc, bindTestFunction(t, proc, "and",
				absorbingCol(types.T_bool.ToType(), 0), absorbingCol(types.T_bool.ToType(), 1)))
			root.parameterExecutor[1].Free()
			if withFailure {
				failure := &failingExpressionExecutor{}
				root.parameterExecutor[1] = failure
				_, err := root.Eval(proc, []*batch.Batch{input}, nil)
				require.Error(t, err)
				require.Equal(t, 1, failure.calls)
			} else {
				effect := &absorbingEffectExecutor{vec: right}
				root.parameterExecutor[1] = effect
				for range 2 {
					result, err := root.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
					absorbingCheckBool(t, result, []bool{false, false}, nil)
				}
				require.Equal(t, 2, effect.calls)
			}
		})
	}
}

func TestScalarAndDecimalComparisonAndCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	left := absorbingBoolVector(t, proc, []bool{false, false}, nil)
	whole := types.New(types.T_decimal256, 65, 0)
	fractional := types.New(types.T_decimal256, 65, 20)
	x, y := vector.NewVec(whole, proc.Mp()), vector.NewVec(fractional, proc.Mp())
	input := absorbingBatch(left, x, y)
	t.Cleanup(func() { input.Clean(proc.Mp()) })

	// 10^60 fits the source. It can be compared with zero, but converting
	// it to DECIMAL(65,20) would need 81 digits.
	big, err := types.ParseDecimal256("1"+strings.Repeat("0", 60), 65, 0)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixedList(x, []types.Decimal256{big, {}}, nil, proc.Mp()))
	require.NoError(t, vector.AppendFixedList(y, []types.Decimal256{{}, {}}, nil, proc.Mp()))

	build := func(operand *plan.Expr) *FunctionExpressionExecutor {
		equal := bindTestFunction(t, proc, "=", operand, absorbingCol(fractional, 2))
		return absorbingExecutor(t, proc, bindTestFunction(t, proc, "and", absorbingCol(types.T_bool.ToType(), 0), equal))
	}
	direct := build(absorbingCol(whole, 1))
	calls := absorbingCountEval(direct.parameterExecutor[1].(*FunctionExpressionExecutor))
	batches := []*batch.Batch{input}
	result, err := direct.Eval(proc, batches, nil)
	require.NoError(t, err)
	absorbingCheckBool(t, result, []bool{false, false}, nil)
	require.Zero(t, *calls)

	cast := build(bindTestCast(t, proc, 0, absorbingCol(whole, 1), fractional))
	rhs := cast.parameterExecutor[1]
	_, eagerErr := rhs.Eval(proc, batches, nil)
	require.True(t, moerr.IsMoErrCode(eagerErr, moerr.ErrInvalidInput), "%v", eagerErr)
	_, err = cast.Eval(proc, batches, nil)
	require.EqualError(t, err, eagerErr.Error())

	copy(vector.MustFixedColNoTypeCheck[bool](left), []bool{true, true})
	result, err = direct.Eval(proc, batches, nil)
	require.NoError(t, err)
	absorbingCheckBool(t, result, []bool{false, true}, nil)
	require.Equal(t, 1, *calls)
}

func absorbingNestedRepeatPlan(t *testing.T, proc *process.Process, source *plan.Expr, innerCount int64, outerCount *plan.Expr) *plan.Expr {
	t.Helper()
	inner := bindTestFunction(t, proc, "repeat", source, absorbingInt64(innerCount))
	return bindTestFunction(t, proc, "repeat", inner, outerCount)
}

func TestZeroCountRepeatSkipsOnlyProvenNonNullSource(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	values := absorbingInt64Vector(t, proc, []int64{1, 2, 3, 4}, nil)
	input := absorbingBatch(values)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	cast := bindTestFunction(t, proc, "cast", absorbingCol(types.T_int64.ToType(), 0),
		&plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
	root := absorbingExecutor(t, proc, absorbingNestedRepeatPlan(t, proc, cast, 4096, absorbingInt64(0)))
	inner := root.parameterExecutor[0].(*FunctionExpressionExecutor)
	calls := absorbingCountEval(inner)

	for iteration := range 2 {
		if iteration == 1 {
			require.Zero(t, *calls)
			root.ResetForNextQuery()
			// Reset rebinds kernels from the registry, so reinstall the test counter.
			calls = absorbingCountEval(inner)
		}
		result, err := root.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		absorbingCheckStrings(t, result, []string{"", "", "", ""}, nil)
	}
	result, err := root.Eval(proc, []*batch.Batch{input}, boolSelection([]bool{false, true, true, false}))
	require.NoError(t, err)
	absorbingCheckStrings(t, result, []string{"", "", "", ""}, []bool{true, false, false, true})
	result, err = root.Eval(proc, []*batch.Batch{input}, boolSelection([]bool{false, false, false, false}))
	require.NoError(t, err)
	absorbingCheckStrings(t, result, make([]string, 4), []bool{true, true, true, true})
	require.Zero(t, *calls, "the nested REPEAT payload must not be constructed")

	// A nullable nested source is not absorbing: REPEAT(NULL,0) stays NULL.
	values.SetNull(1)
	result, err = root.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	absorbingCheckStrings(t, result, []string{"", "", "", ""}, []bool{false, true, false, false})
	require.Equal(t, 1, *calls)

	// Overflow also makes the nested source NULL and must take the same path.
	values.GetNulls().Reset()
	oversizeCast := bindTestFunction(t, proc, "cast", absorbingCol(types.T_int64.ToType(), 0),
		&plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
	oversize := absorbingExecutor(t, proc, absorbingNestedRepeatPlan(t, proc, oversizeCast, math.MaxInt64, absorbingInt64(0)))
	oversizeCalls := absorbingCountEval(oversize.parameterExecutor[0].(*FunctionExpressionExecutor))
	result, err = oversize.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	absorbingCheckStrings(t, result, make([]string, 4), []bool{true, true, true, true})
	require.Equal(t, 1, *oversizeCalls)
}

func TestRepeatNonzeroVariableCountsAndNullSource(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	values := absorbingInt64Vector(t, proc, []int64{1, 1, 1, 1}, nil)
	counts := absorbingInt64Vector(t, proc, []int64{0, 1, 2, 0}, nil)
	input := absorbingBatch(values, counts)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	cast := bindTestFunction(t, proc, "cast", absorbingCol(types.T_int64.ToType(), 0),
		&plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
	root := absorbingExecutor(t, proc, absorbingNestedRepeatPlan(t, proc, cast, 2, absorbingCol(types.T_int64.ToType(), 1)))
	calls := absorbingCountEval(root.parameterExecutor[0].(*FunctionExpressionExecutor))
	result, err := root.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	absorbingCheckStrings(t, result, []string{"", "11", "1111", ""}, nil)
	require.Equal(t, 1, *calls)

	nullSource := &plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	nullRoot := absorbingExecutor(t, proc, bindTestFunction(t, proc, "repeat", nullSource, absorbingInt64(0)))
	result, err = nullRoot.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	absorbingCheckStrings(t, result, make([]string, 4), []bool{true, true, true, true})
}

func TestRepeatEvaluationOrderAndSingleEvaluation(t *testing.T) {
	for _, test := range []struct {
		name       string
		nullable   bool
		outerCount int64
		wantOrder  []string
		wantValues []string
		wantNulls  []bool
		innerCalls int
	}{
		{name: "fast zero", outerCount: 0, wantOrder: []string{"source", "count"}, wantValues: []string{"", ""}, innerCalls: 0},
		{name: "failed nullable proof", nullable: true, outerCount: 0, wantOrder: []string{"source", "inner", "count"}, wantValues: []string{"", ""}, wantNulls: []bool{true, false}, innerCalls: 1},
		{name: "nonzero", outerCount: 1, wantOrder: []string{"source", "count", "inner"}, wantValues: []string{"1", "2"}, innerCalls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			checkExpressionStorageAfterCleanup(t, proc)
			values := absorbingInt64Vector(t, proc, []int64{1, 2}, nil)
			if test.nullable {
				values.SetNull(0)
			}
			counts := absorbingInt64Vector(t, proc, []int64{test.outerCount, test.outerCount}, nil)
			input := absorbingBatch(values, counts)
			t.Cleanup(func() { input.Clean(proc.Mp()) })
			cast := bindTestFunction(t, proc, "cast", absorbingCol(types.T_int64.ToType(), 0),
				&plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
			root := absorbingExecutor(t, proc, absorbingNestedRepeatPlan(t, proc, cast, 1, absorbingCol(types.T_int64.ToType(), 1)))
			inner := root.parameterExecutor[0].(*FunctionExpressionExecutor)
			castExecutor := inner.parameterExecutor[0].(*FunctionExpressionExecutor)
			order := []string{}
			sourceCalls := 0
			castEval := castExecutor.evalFn
			castExecutor.evalFn = func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
				sourceCalls++
				order = append(order, "source")
				return castEval(parameters, result, proc, length)
			}
			innerCalls := 0
			innerEval := inner.evalFn
			inner.evalFn = func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
				innerCalls++
				order = append(order, "inner")
				return innerEval(parameters, result, proc, length)
			}
			root.parameterExecutor[1].Free()
			countEffect := &absorbingEffectExecutor{vec: counts, name: "count", order: &order}
			root.parameterExecutor[1] = countEffect
			result, err := root.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			absorbingCheckStrings(t, result, test.wantValues, test.wantNulls)
			require.Equal(t, test.wantOrder, order)
			require.Equal(t, 1, sourceCalls, "source arguments must be evaluated exactly once")
			require.Equal(t, test.innerCalls, innerCalls)
			require.Equal(t, 1, countEffect.calls)
		})
	}
}

func TestNestedRepeatReusesFoldedSource(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	counts := absorbingInt64Vector(t, proc, []int64{1, 0, 2}, nil)
	input := absorbingBatch(counts)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	source := &plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{
		Value: &plan.Literal_Sval{Sval: "x"},
	}}}
	root := absorbingExecutor(t, proc, absorbingNestedRepeatPlan(t, proc, source, 2, absorbingCol(types.T_int64.ToType(), 0)))
	inner := root.parameterExecutor[0].(*FunctionExpressionExecutor)
	calls := absorbingCountEval(inner)
	for range 2 {
		result, err := root.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		absorbingCheckStrings(t, result, []string{"xx", "", "xxxx"}, nil)
		require.True(t, inner.folded.canFold)
		require.Equal(t, 1, *calls, "a folded nested source must not be evaluated again")
	}
}

func TestAbsorbingCastSafetyRequiresLosslessIntegerText(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	for _, test := range []struct {
		name       string
		sourceType types.Type
		targetType types.Type
		want       bool
	}{
		{name: "int64 to default varchar", sourceType: types.T_int64.ToType(), targetType: types.T_varchar.ToType(), want: true},
		{name: "int64 to unbounded text", sourceType: types.T_int64.ToType(), targetType: types.T_text.ToType(), want: true},
		{name: "int64 to narrow varchar", sourceType: types.T_int64.ToType(), targetType: types.New(types.T_varchar, 1, 0), want: false},
		{name: "int64 to tiny text", sourceType: types.T_int64.ToType(), targetType: types.New(types.T_text, 1, 0), want: false},
		{name: "uint64 to wide char", sourceType: types.T_uint64.ToType(), targetType: types.New(types.T_char, 20, 0), want: true},
		{name: "float64 to wide varchar", sourceType: types.T_float64.ToType(), targetType: types.T_varchar.ToType(), want: false},
		{name: "decimal to wide varchar", sourceType: types.New(types.T_decimal64, 10, 2), targetType: types.T_varchar.ToType(), want: false},
		{name: "int64 to varbinary", sourceType: types.T_int64.ToType(), targetType: types.T_varbinary.ToType(), want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cast := bindTestFunction(t, proc, "cast", absorbingCol(test.sourceType, 0),
				&plan.Expr{Typ: test.targetType.PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
			root := absorbingExecutor(t, proc, cast)
			require.Equal(t, test.want, absorbingExpressionHasNoVisibleEffects(root))
		})
	}
}

func TestAbsorbingExpressionsPreserveFailureAndSharingContracts(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	left := absorbingBoolVector(t, proc, []bool{false, false}, nil)
	right := absorbingBoolVector(t, proc, []bool{true, true}, nil)
	input := absorbingBatch(left, right)
	t.Cleanup(func() { input.Clean(proc.Mp()) })

	t.Run("failure", func(t *testing.T) {
		cast := bindTestFunction(t, proc, "cast", absorbingCol(types.T_int64.ToType(), 0),
			&plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
		root := absorbingExecutor(t, proc, absorbingNestedRepeatPlan(t, proc, cast, 2, absorbingInt64(0)))
		inner := root.parameterExecutor[0].(*FunctionExpressionExecutor)
		inner.parameterExecutor[0].Free()
		failure := &failingExpressionExecutor{}
		inner.parameterExecutor[0] = failure
		_, err := root.Eval(proc, []*batch.Batch{input}, nil)
		require.Error(t, err)
		require.Equal(t, 1, failure.calls)
	})

	t.Run("common children are not memoized below absorbing parents", func(t *testing.T) {
		makeLength := func() *plan.Expr {
			length := bindTestFunction(t, proc, "length", absorbingCol(types.T_varchar.ToType(), 1))
			return bindTestFunction(t, proc, ">", length, absorbingInt64(0))
		}
		first := bindTestFunction(t, proc, "and", absorbingCol(types.T_bool.ToType(), 0), makeLength())
		second := bindTestFunction(t, proc, "and", absorbingCol(types.T_bool.ToType(), 2), makeLength())
		executors, slots := shareTestExecutors(t, proc, []*plan.Expr{first, second})
		shared := ShareCommonSubexpressions([]*plan.Expr{first, second}, slots)
		// Register only surviving slots even if sharing unexpectedly replaces a root.
		for _, executor := range executors {
			t.Cleanup(executor.Free)
		}
		require.Nil(t, shared)
	})

	t.Run("identical roots retain memoization", func(t *testing.T) {
		first := bindTestFunction(t, proc, "and", absorbingCol(types.T_bool.ToType(), 0), absorbingCol(types.T_bool.ToType(), 1))
		second := bindTestFunction(t, proc, "and", absorbingCol(types.T_bool.ToType(), 0), absorbingCol(types.T_bool.ToType(), 1))
		executors, slots := shareTestExecutors(t, proc, []*plan.Expr{first, second})
		shared := ShareCommonSubexpressions([]*plan.Expr{first, second}, slots)
		// Sharing frees replaced roots. Register only the surviving slots so
		// cleanup cannot free an original root a second time.
		for _, executor := range executors {
			t.Cleanup(executor.Free)
		}
		require.NotNil(t, shared)
		require.Len(t, shared.states, 1)
		for _, executor := range executors {
			result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			absorbingCheckBool(t, result, []bool{false, false}, nil)
		}
	})
}

func TestAbsorbingAndSharesEagerLHSAcrossAggregateArguments(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	strings := absorbingStringVector(t, proc, []string{"", "a", "", "bb"}, []bool{true, false, false, false})
	b1 := absorbingBoolVector(t, proc, []bool{true, false, false, true}, []bool{false, false, true, false})
	b2 := absorbingBoolVector(t, proc, []bool{false, true, true, false}, []bool{false, false, false, true})
	input := absorbingBatch(strings, b1, b2)
	t.Cleanup(func() { input.Clean(proc.Mp()) })

	makeLeft := func() *plan.Expr {
		repeat := bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), 0), absorbingInt64(32))
		length := bindTestFunction(t, proc, "length", repeat)
		return bindTestFunction(t, proc, ">", length, absorbingInt64(0))
	}
	makeArgument := func(right int32) *plan.Expr {
		and := bindTestFunction(t, proc, "and", makeLeft(), absorbingCol(types.T_bool.ToType(), right))
		return bindTestFunction(t, proc, "cast", and,
			&plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
	}
	exprs := []*plan.Expr{makeArgument(1), makeArgument(2)}
	executors, slots := shareTestExecutors(t, proc, exprs)
	repeatExecutor := func(root ExpressionExecutor) *FunctionExpressionExecutor {
		cast := root.(*FunctionExpressionExecutor)
		and := cast.parameterExecutor[0].(*FunctionExpressionExecutor)
		comparison := and.parameterExecutor[0].(*FunctionExpressionExecutor)
		length := comparison.parameterExecutor[0].(*FunctionExpressionExecutor)
		return length.parameterExecutor[0].(*FunctionExpressionExecutor)
	}
	calls := []*int{absorbingCountEval(repeatExecutor(executors[0])), absorbingCountEval(repeatExecutor(executors[1]))}
	shared := ShareCommonSubexpressions(exprs, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	// Match the aggregate consumer's rewrite order, including ineligible fusion.
	shared.Specialize(FuseDecimalAggregateArgument)
	for i, root := range exprs {
		executors[i] = FuseDecimalAggregateArgument(root, executors[i])
	}

	evaluate := func(input *batch.Batch, selection *bitmap.Bitmap) [][]string {
		out := make([][]string, len(executors))
		for i, executor := range executors {
			vec, err := executor.Eval(proc, []*batch.Batch{input}, selection)
			require.NoError(t, err)
			for row := 0; row < input.RowCount(); row++ {
				if vec.IsNull(uint64(row)) {
					out[i] = append(out[i], "NULL")
					continue
				}
				r := row
				if vec.IsConst() {
					r = 0
				}
				out[i] = append(out[i], vec.RowToString(r))
			}
		}
		return out
	}
	totalCalls := func() int { return *calls[0] + *calls[1] }
	mixedWant := [][]string{{"NULL", "0", "0", "1"}, {"0", "1", "0", "NULL"}}
	shared.NewBatch()
	require.Equal(t, mixedWant, evaluate(input, nil))
	require.Equal(t, 1, totalCalls(), "the eager LHS must be constructed once across both aggregate arguments")
	require.NotNil(t, shared)
	require.Len(t, shared.states, 1)

	// A second reader in the same batch reuses the memo; a new batch re-evaluates once.
	require.Equal(t, mixedWant, evaluate(input, nil))
	require.Equal(t, 1, totalCalls())
	falseInput := absorbingBatch(
		absorbingStringVector(t, proc, []string{"", "", "", ""}, nil),
		absorbingBoolVector(t, proc, []bool{true, true, true, true}, nil),
		absorbingBoolVector(t, proc, []bool{true, true, true, true}, nil),
	)
	t.Cleanup(func() { falseInput.Clean(proc.Mp()) })
	shared.NewBatch()
	require.Equal(t, [][]string{{"0", "0", "0", "0"}, {"0", "0", "0", "0"}}, evaluate(falseInput, nil))
	require.Equal(t, 2, totalCalls(), "all-false AND still evaluates its shared LHS once per batch")

	// Both roots use the same selection, as required by the sharing owner contract.
	shared.NewBatch()
	selection := boolSelection([]bool{false, false, true, false})
	require.Equal(t, [][]string{{"NULL", "NULL", "0", "NULL"}, {"NULL", "NULL", "0", "NULL"}}, evaluate(input, selection))
	require.Equal(t, 3, totalCalls())

	for _, executor := range executors {
		executor.ResetForNextQuery()
	}
	shared.ResetForNextQuery()
	shared.NewBatch()
	require.Equal(t, mixedWant, evaluate(input, nil))
}

func TestAbsorbingRepeatSharesEagerCountAcrossAggregateArguments(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	x := absorbingStringVector(t, proc, []string{"a", "b", "cc", "c"}, nil)
	y := absorbingStringVector(t, proc, []string{"dd", "ee", "fff", "ggg"}, nil)
	z := absorbingStringVector(t, proc, []string{"", "a", "", "bb"}, []bool{true, false, false, false})
	w := absorbingStringVector(t, proc, []string{"", "q", "", "s"}, nil)
	input := absorbingBatch(x, y, z, w)
	t.Cleanup(func() { input.Clean(proc.Mp()) })

	makeCount := func(source int32) *plan.Expr {
		repeat := bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), source), absorbingInt64(2))
		return bindTestFunction(t, proc, "length", repeat)
	}
	makeArgument := func(source int32) *plan.Expr {
		inner := bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), source), makeCount(3))
		outer := bindTestFunction(t, proc, "repeat", inner, makeCount(2))
		return bindTestFunction(t, proc, "length", outer)
	}
	exprs := []*plan.Expr{makeArgument(0), makeArgument(1)}
	executors, slots := shareTestExecutors(t, proc, exprs)
	outerCountRepeatExecutor := func(root ExpressionExecutor) *FunctionExpressionExecutor {
		length := root.(*FunctionExpressionExecutor)
		outer := length.parameterExecutor[0].(*FunctionExpressionExecutor)
		countLength := outer.parameterExecutor[1].(*FunctionExpressionExecutor)
		return countLength.parameterExecutor[0].(*FunctionExpressionExecutor)
	}
	innerCountRepeatExecutor := func(root ExpressionExecutor) *FunctionExpressionExecutor {
		length := root.(*FunctionExpressionExecutor)
		outer := length.parameterExecutor[0].(*FunctionExpressionExecutor)
		inner := outer.parameterExecutor[0].(*FunctionExpressionExecutor)
		countLength := inner.parameterExecutor[1].(*FunctionExpressionExecutor)
		return countLength.parameterExecutor[0].(*FunctionExpressionExecutor)
	}
	innerPayloadExecutor := func(root ExpressionExecutor) *FunctionExpressionExecutor {
		length := root.(*FunctionExpressionExecutor)
		outer := length.parameterExecutor[0].(*FunctionExpressionExecutor)
		return outer.parameterExecutor[0].(*FunctionExpressionExecutor)
	}
	outerCalls := []*int{absorbingCountEval(outerCountRepeatExecutor(executors[0])), absorbingCountEval(outerCountRepeatExecutor(executors[1]))}
	innerCalls := []*int{absorbingCountEval(innerCountRepeatExecutor(executors[0])), absorbingCountEval(innerCountRepeatExecutor(executors[1]))}
	payloadCalls := []*int{absorbingCountEval(innerPayloadExecutor(executors[0])), absorbingCountEval(innerPayloadExecutor(executors[1]))}
	shared := ShareCommonSubexpressions(exprs, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	shared.Specialize(FuseDecimalAggregateArgument)
	for i, root := range exprs {
		executors[i] = FuseDecimalAggregateArgument(root, executors[i])
		outer := executors[i].(*FunctionExpressionExecutor).parameterExecutor[0].(*FunctionExpressionExecutor)
		require.True(t, outer.canSkipRepeatSource(), "memoized proof inputs must preserve absorbing evaluation")
	}

	evaluate := func(input *batch.Batch, selection *bitmap.Bitmap) [][]string {
		out := make([][]string, len(executors))
		for i, executor := range executors {
			vec, err := executor.Eval(proc, []*batch.Batch{input}, selection)
			require.NoError(t, err)
			for row := 0; row < input.RowCount(); row++ {
				if vec.IsNull(uint64(row)) {
					out[i] = append(out[i], "NULL")
					continue
				}
				r := row
				if vec.IsConst() {
					r = 0
				}
				out[i] = append(out[i], vec.RowToString(r))
			}
		}
		return out
	}
	totalOuterCalls := func() int { return *outerCalls[0] + *outerCalls[1] }
	totalInnerCalls := func() int { return *innerCalls[0] + *innerCalls[1] }
	totalPayloadCalls := func() int { return *payloadCalls[0] + *payloadCalls[1] }
	mixedWant := [][]string{{"NULL", "4", "0", "8"}, {"NULL", "8", "0", "24"}}
	shared.NewBatch()
	require.Equal(t, mixedWant, evaluate(input, nil))
	require.Equal(t, 1, totalOuterCalls(), "the eager outer count must be constructed once across both aggregate arguments")
	require.Equal(t, 1, totalInnerCalls(), "the eager inner proof count must be constructed once across both aggregate arguments")
	require.Equal(t, 2, totalPayloadCalls(), "mixed counts still construct each distinct source payload")
	require.NotNil(t, shared)
	require.Len(t, shared.states, 2)

	// A second reader reuses both count memos; a new batch evaluates them once more.
	require.Equal(t, mixedWant, evaluate(input, nil))
	require.Equal(t, 1, totalOuterCalls())
	require.Equal(t, 1, totalInnerCalls())
	zeroInput := absorbingBatch(
		absorbingStringVector(t, proc, []string{"a", "b", "cc", "c"}, nil),
		absorbingStringVector(t, proc, []string{"dd", "ee", "fff", "ggg"}, nil),
		absorbingStringVector(t, proc, []string{"", "", "", ""}, nil),
		absorbingStringVector(t, proc, []string{"q", "q", "q", "q"}, nil),
	)
	t.Cleanup(func() { zeroInput.Clean(proc.Mp()) })
	payloadBefore := totalPayloadCalls()
	shared.NewBatch()
	require.Equal(t, [][]string{{"0", "0", "0", "0"}, {"0", "0", "0", "0"}}, evaluate(zeroInput, nil))
	require.Equal(t, 2, totalOuterCalls())
	require.Equal(t, 2, totalInnerCalls())
	require.Equal(t, payloadBefore, totalPayloadCalls(), "all-zero outer counts must still skip inner payload construction")

	shared.NewBatch()
	selection := boolSelection([]bool{false, false, true, false})
	require.Equal(t, [][]string{{"NULL", "NULL", "0", "NULL"}, {"NULL", "NULL", "0", "NULL"}}, evaluate(input, selection))
	require.Equal(t, 3, totalOuterCalls())
	require.Equal(t, 3, totalInnerCalls())
	require.Equal(t, payloadBefore, totalPayloadCalls(), "the selected zero count must not construct either payload")

	for _, executor := range executors {
		executor.ResetForNextQuery()
	}
	shared.ResetForNextQuery()
	shared.NewBatch()
	require.Equal(t, mixedWant, evaluate(input, nil))
}

func TestAbsorbingRepeatSharesDeepProofSourceWithoutSharingPayload(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	w := absorbingStringVector(t, proc, []string{"a", "b", "cc", "d"}, nil)
	v := absorbingStringVector(t, proc, []string{"q", "q", "q", "q"}, nil)
	outerA := absorbingInt64Vector(t, proc, []int64{1, 0, 2, 1}, nil)
	outerB := absorbingInt64Vector(t, proc, []int64{2, 1, 0, 1}, nil)
	input := absorbingBatch(w, v, outerA, outerB)
	t.Cleanup(func() { input.Clean(proc.Mp()) })

	makeMiddle := func() *plan.Expr {
		source := bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), 0), absorbingInt64(2))
		countWork := bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), 1), absorbingInt64(2))
		count := bindTestFunction(t, proc, "length", countWork)
		return bindTestFunction(t, proc, "repeat", source, count)
	}
	makeArgument := func(count int32) *plan.Expr {
		outer := bindTestFunction(t, proc, "repeat", makeMiddle(), absorbingCol(types.T_int64.ToType(), count))
		return bindTestFunction(t, proc, "length", outer)
	}
	exprs := []*plan.Expr{makeArgument(2), makeArgument(3)}
	executors, slots := shareTestExecutors(t, proc, exprs)
	middleExecutor := func(root ExpressionExecutor) *FunctionExpressionExecutor {
		length := root.(*FunctionExpressionExecutor)
		outer := length.parameterExecutor[0].(*FunctionExpressionExecutor)
		return outer.parameterExecutor[0].(*FunctionExpressionExecutor)
	}
	sourceCalls := []*int{
		absorbingCountEval(middleExecutor(executors[0]).parameterExecutor[0].(*FunctionExpressionExecutor)),
		absorbingCountEval(middleExecutor(executors[1]).parameterExecutor[0].(*FunctionExpressionExecutor)),
	}
	payloadCalls := []*int{absorbingCountEval(middleExecutor(executors[0])), absorbingCountEval(middleExecutor(executors[1]))}
	shared := ShareCommonSubexpressions(exprs, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	shared.Specialize(FuseDecimalAggregateArgument)
	for i, root := range exprs {
		executors[i] = FuseDecimalAggregateArgument(root, executors[i])
		outer := executors[i].(*FunctionExpressionExecutor).parameterExecutor[0].(*FunctionExpressionExecutor)
		require.True(t, outer.canSkipRepeatSource(), "deep memoized proof inputs must preserve absorbing evaluation")
	}

	evaluate := func(input *batch.Batch) [][]string {
		out := make([][]string, len(executors))
		for i, executor := range executors {
			vec, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			for row := 0; row < input.RowCount(); row++ {
				r := row
				if vec.IsConst() {
					r = 0
				}
				out[i] = append(out[i], vec.RowToString(r))
			}
		}
		return out
	}
	totalSourceCalls := func() int { return *sourceCalls[0] + *sourceCalls[1] }
	totalPayloadCalls := func() int { return *payloadCalls[0] + *payloadCalls[1] }
	shared.NewBatch()
	require.Equal(t, [][]string{{"4", "0", "16", "4"}, {"8", "4", "0", "4"}}, evaluate(input))
	require.Equal(t, 1, totalSourceCalls(), "the deep common source proof input must be constructed once")
	require.Equal(t, 2, totalPayloadCalls(), "the optional common middle payload must not be shared")
	require.NotNil(t, shared)
	require.Len(t, shared.states, 2)

	zeroInput := absorbingBatch(
		absorbingStringVector(t, proc, []string{"a", "b", "cc", "d"}, nil),
		absorbingStringVector(t, proc, []string{"q", "q", "q", "q"}, nil),
		absorbingInt64Vector(t, proc, []int64{0, 0, 0, 0}, nil),
		absorbingInt64Vector(t, proc, []int64{0, 0, 0, 0}, nil),
	)
	t.Cleanup(func() { zeroInput.Clean(proc.Mp()) })
	payloadBefore := totalPayloadCalls()
	shared.NewBatch()
	require.Equal(t, [][]string{{"0", "0", "0", "0"}, {"0", "0", "0", "0"}}, evaluate(zeroInput))
	require.Equal(t, 2, totalSourceCalls())
	require.Equal(t, payloadBefore, totalPayloadCalls(), "zero outer counts must still skip both middle payloads")
}

func TestAbsorbingRepeatDepth4KeepsOptionalPayloadLazy(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	newStrings := func() *vector.Vector {
		return absorbingStringVector(t, proc, []string{"x", "x", "x", "x"}, nil)
	}
	newCounts := func(a, b []int64, nulls []bool) (*vector.Vector, *vector.Vector) {
		return absorbingInt64Vector(t, proc, a, nulls), absorbingInt64Vector(t, proc, b, nulls)
	}
	newOuter := func() (*vector.Vector, *vector.Vector) {
		return absorbingInt64Vector(t, proc, []int64{1, 2, 1, 1}, nil),
			absorbingInt64Vector(t, proc, []int64{1, 1, 1, 3}, nil)
	}
	ka, kb := newCounts([]int64{0, 1, 0, 2}, []int64{0, 2, 0, 1}, nil)
	oa, ob := newOuter()
	input := absorbingBatch(newStrings(), ka, kb, oa, ob)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	za, zb := newCounts([]int64{0, 0, 0, 0}, []int64{0, 0, 0, 0}, nil)
	zoa, zob := newOuter()
	zeroInput := absorbingBatch(newStrings(), za, zb, zoa, zob)
	t.Cleanup(func() { zeroInput.Clean(proc.Mp()) })
	na, nb := newCounts([]int64{0, 0, 0, 0}, []int64{0, 0, 0, 0}, []bool{true, false, false, false})
	noa, nob := newOuter()
	nullInput := absorbingBatch(newStrings(), na, nb, noa, nob)
	t.Cleanup(func() { nullInput.Clean(proc.Mp()) })

	makeLevel1 := func(k, outer int32) *plan.Expr {
		level4 := bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), 0), absorbingInt64(32))
		level3 := bindTestFunction(t, proc, "repeat", level4, absorbingCol(types.T_int64.ToType(), k))
		level2 := bindTestFunction(t, proc, "repeat", level3, absorbingInt64(2))
		return bindTestFunction(t, proc, "repeat", level2, absorbingCol(types.T_int64.ToType(), outer))
	}
	makeArgument := func(k, outer int32) *plan.Expr {
		return bindTestFunction(t, proc, "length", makeLevel1(k, outer))
	}
	exprs := []*plan.Expr{makeArgument(1, 3), makeArgument(2, 4)}
	executors, slots := shareTestExecutors(t, proc, exprs)
	level4Executor := func(root ExpressionExecutor) *FunctionExpressionExecutor {
		length := root.(*FunctionExpressionExecutor)
		level1 := length.parameterExecutor[0].(*FunctionExpressionExecutor)
		level2 := level1.parameterExecutor[0].(*FunctionExpressionExecutor)
		level3 := level2.parameterExecutor[0].(*FunctionExpressionExecutor)
		return level3.parameterExecutor[0].(*FunctionExpressionExecutor)
	}
	calls := []*int{absorbingCountEval(level4Executor(executors[0])), absorbingCountEval(level4Executor(executors[1]))}
	shared := ShareCommonSubexpressions(exprs, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	shared.Specialize(FuseDecimalAggregateArgument)
	for i, root := range exprs {
		executors[i] = FuseDecimalAggregateArgument(root, executors[i])
	}

	evaluate := func(input *batch.Batch, selection *bitmap.Bitmap) [][]string {
		out := make([][]string, len(executors))
		for i, executor := range executors {
			vec, err := executor.Eval(proc, []*batch.Batch{input}, selection)
			require.NoError(t, err)
			for row := 0; row < input.RowCount(); row++ {
				if vec.IsNull(uint64(row)) {
					out[i] = append(out[i], "NULL")
					continue
				}
				r := row
				if vec.IsConst() {
					r = 0
				}
				out[i] = append(out[i], vec.RowToString(r))
			}
		}
		return out
	}
	totalCalls := func() int { return *calls[0] + *calls[1] }
	zeroWant := [][]string{{"0", "0", "0", "0"}, {"0", "0", "0", "0"}}
	shared.NewBatch()
	require.Equal(t, zeroWant, evaluate(zeroInput, nil))
	require.Zero(t, totalCalls(), "zero inner counts must not construct the innermost payload")
	require.Nil(t, shared, "the optional innermost payload must not be memoized")

	shared.NewBatch()
	require.Equal(t, [][]string{{"0", "128", "0", "128"}, {"0", "128", "0", "192"}}, evaluate(input, nil))
	require.Equal(t, 2, totalCalls(), "positive inner counts construct both ordinary payloads")

	shared.NewBatch()
	nullWant := [][]string{{"NULL", "0", "0", "0"}, {"NULL", "0", "0", "0"}}
	require.Equal(t, nullWant, evaluate(nullInput, nil))
	require.Equal(t, 4, totalCalls(), "a NULL proof input uses the ordinary fallback in both trees")

	shared.NewBatch()
	selection := boolSelection([]bool{true, false, true, false})
	selectedWant := [][]string{{"0", "NULL", "0", "NULL"}, {"0", "NULL", "0", "NULL"}}
	require.Equal(t, selectedWant, evaluate(zeroInput, selection))
	require.Equal(t, 4, totalCalls(), "selected zero counts must not construct either payload")

	for _, executor := range executors {
		executor.ResetForNextQuery()
	}
	shared.ResetForNextQuery()
	shared.NewBatch()
	require.Equal(t, zeroWant, evaluate(zeroInput, nil))

	// The same four-level expressions below conditional ancestors stay unshared.
	first := bindTestFunction(t, proc, "coalesce", absorbingCol(types.T_varchar.ToType(), 0), makeLevel1(1, 3))
	second := bindTestFunction(t, proc, "coalesce", absorbingCol(types.T_varchar.ToType(), 0), makeLevel1(2, 4))
	executors, slots = shareTestExecutors(t, proc, []*plan.Expr{first, second})
	shared = ShareCommonSubexpressions([]*plan.Expr{first, second}, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	require.Nil(t, shared)
}

func TestAbsorbingSharingKeepsConditionalDescendantsLazy(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkExpressionStorageAfterCleanup(t, proc)
	makeLeft := func() *plan.Expr {
		repeat := bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), 0), absorbingInt64(32))
		length := bindTestFunction(t, proc, "length", repeat)
		return bindTestFunction(t, proc, ">", length, absorbingInt64(0))
	}
	and := func(left, right *plan.Expr) *plan.Expr {
		return bindTestFunction(t, proc, "and", left, right)
	}
	boolCol := func(position int32) *plan.Expr { return absorbingCol(types.T_bool.ToType(), position) }

	// An absorbing AND below a conditional ancestor is not an eager occurrence.
	conditional := bindTestFunction(t, proc, "coalesce", boolCol(1), and(makeLeft(), boolCol(1)))
	eager := and(makeLeft(), boolCol(2))
	executors, slots := shareTestExecutors(t, proc, []*plan.Expr{conditional, eager})
	shared := ShareCommonSubexpressions([]*plan.Expr{conditional, eager}, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	require.Nil(t, shared)

	// The same expensive expression on two conditional RHSs must not be shared.
	first := and(boolCol(1), makeLeft())
	second := and(boolCol(2), makeLeft())
	executors, slots = shareTestExecutors(t, proc, []*plan.Expr{first, second})
	shared = ShareCommonSubexpressions([]*plan.Expr{first, second}, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	require.Nil(t, shared)

	// REPEAT's absorbing proof does not make its nested source an eager share.
	nested := func() *plan.Expr {
		return bindTestFunction(t, proc, "repeat", absorbingCol(types.T_varchar.ToType(), 0), absorbingInt64(32))
	}
	zero := bindTestFunction(t, proc, "repeat", nested(), absorbingInt64(0))
	one := bindTestFunction(t, proc, "repeat", nested(), absorbingInt64(1))
	executors, slots = shareTestExecutors(t, proc, []*plan.Expr{zero, one})
	shared = ShareCommonSubexpressions([]*plan.Expr{zero, one}, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	require.Nil(t, shared)

	// An outer count below a conditional ancestor is not an eager occurrence.
	makeOuter := func() *plan.Expr {
		count := bindTestFunction(t, proc, "length", nested())
		return bindTestFunction(t, proc, "repeat", nested(), count)
	}
	conditional = bindTestFunction(t, proc, "coalesce", absorbingCol(types.T_varchar.ToType(), 0), makeOuter())
	eager = makeOuter()
	executors, slots = shareTestExecutors(t, proc, []*plan.Expr{conditional, eager})
	shared = ShareCommonSubexpressions([]*plan.Expr{conditional, eager}, slots)
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
	require.Nil(t, shared)
}
