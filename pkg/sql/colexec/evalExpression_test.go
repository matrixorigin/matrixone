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
	"encoding/hex"
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type failingExpressionExecutor struct {
	calls int
}

func (e *failingExpressionExecutor) Eval(_ *process.Process, _ []*batch.Batch, _ []bool) (*vector.Vector, error) {
	e.calls++
	return nil, moerr.NewInvalidInputNoCtx("unexpected branch evaluation")
}

func (e *failingExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, selectList []bool) (*vector.Vector, error) {
	return e.Eval(proc, batches, selectList)
}

func (e *failingExpressionExecutor) ResetForNextQuery() {}
func (e *failingExpressionExecutor) Free()              {}
func (e *failingExpressionExecutor) IsColumnExpr() bool { return false }
func (e *failingExpressionExecutor) TypeName() string   { return "failing" }

type failAfterFirstExpressionExecutor struct {
	calls    int
	delegate ExpressionExecutor
}

func (e *failAfterFirstExpressionExecutor) Eval(proc *process.Process, batches []*batch.Batch, selectList []bool) (*vector.Vector, error) {
	e.calls++
	if e.calls > 1 {
		return nil, moerr.NewInvalidInputNoCtx("inactive branch evaluated after batch shrink")
	}
	return e.delegate.Eval(proc, batches, selectList)
}

func (e *failAfterFirstExpressionExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, selectList []bool) (*vector.Vector, error) {
	return e.Eval(proc, batches, selectList)
}

func (e *failAfterFirstExpressionExecutor) ResetForNextQuery() { e.delegate.ResetForNextQuery() }
func (e *failAfterFirstExpressionExecutor) Free()              { e.delegate.Free() }
func (e *failAfterFirstExpressionExecutor) IsColumnExpr() bool { return false }
func (e *failAfterFirstExpressionExecutor) TypeName() string   { return "failAfterFirst" }

func TestListExpressionExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)

	bat := testutil.NewBatch(
		[]types.Type{types.T_int64.ToType()},
		true, 10, proc.Mp())

	// build plan_list
	exprList := []*plan.Expr{
		makePlan2Int64ConstExprWithType(1),
		makePlan2Int64ConstExprWithType(2),
	}

	evalExpr := &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{
				List: exprList,
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_int64),
			NotNullable: true,
		},
	}
	curr := proc.Mp().CurrNB()

	listExprExecutor, err := NewExpressionExecutor(proc, evalExpr)
	require.NoError(t, err)
	tree, err := DebugShowExecutor(listExprExecutor)
	require.NoError(t, err)
	t.Log(tree)
	require.NoError(t, err)
	require.Equal(t, listExprExecutor.IsColumnExpr(), false)

	vec, err := listExprExecutor.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	vals := vector.MustFixedColNoTypeCheck[int64](vec)
	require.Equal(t, int64(1), vals[0])
	require.Equal(t, int64(2), vals[1])

	listExprExecutor.ResetForNextQuery()

	vec, err = listExprExecutor.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	tree, err = DebugShowExecutor(listExprExecutor)
	require.NoError(t, err)
	t.Log(tree)
	vals = vector.MustFixedColNoTypeCheck[int64](vec)
	require.Equal(t, int64(1), vals[0])
	require.Equal(t, int64(2), vals[1])

	vec, err = listExprExecutor.EvalWithoutResultReusing(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	vals = vector.MustFixedColNoTypeCheck[int64](vec)
	require.Equal(t, int64(1), vals[0])
	require.Equal(t, int64(2), vals[1])
	vec.Free(proc.GetMPool())

	listExprExecutor.Free()

	require.Equal(t, curr, proc.Mp().CurrNB())
}

func TestEvalIffSkipsUnselectedBranch(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.New(nil)
	bat.SetRowCount(3)

	condition, err := vector.NewConstFixed(types.T_bool.ToType(), false, 1, proc.Mp())
	require.NoError(t, err)
	elseValue, err := vector.NewConstFixed(types.T_int64.ToType(), int64(42), 1, proc.Mp())
	require.NoError(t, err)
	thenExecutor := &failingExpressionExecutor{}

	expr := &FunctionExpressionExecutor{}
	require.NoError(t, expr.Init(proc, 3, types.T_int64.ToType()))
	expr.SetParameter(0, NewFixedVectorExpressionExecutor(proc.Mp(), false, condition))
	expr.SetParameter(1, thenExecutor)
	expr.SetParameter(2, NewFixedVectorExpressionExecutor(proc.Mp(), false, elseValue))

	require.NoError(t, expr.EvalIff(proc, []*batch.Batch{bat}, nil))
	require.Zero(t, thenExecutor.calls)
	require.Equal(t, 3, expr.parameterResults[1].Length())
	require.True(t, expr.parameterResults[1].IsConstNull())
}

func TestEvalIffPropagatesSelectedBranchError(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.New(nil)
	bat.SetRowCount(3)

	condition, err := vector.NewConstFixed(types.T_bool.ToType(), true, 1, proc.Mp())
	require.NoError(t, err)
	thenExecutor := &failingExpressionExecutor{}
	elseValue, err := vector.NewConstFixed(types.T_int64.ToType(), int64(42), 1, proc.Mp())
	require.NoError(t, err)

	expr := &FunctionExpressionExecutor{}
	require.NoError(t, expr.Init(proc, 3, types.T_int64.ToType()))
	expr.SetParameter(0, NewFixedVectorExpressionExecutor(proc.Mp(), false, condition))
	expr.SetParameter(1, thenExecutor)
	expr.SetParameter(2, NewFixedVectorExpressionExecutor(proc.Mp(), false, elseValue))

	err = expr.EvalIff(proc, []*batch.Batch{bat}, nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	require.Equal(t, 1, thenExecutor.calls)
}

func TestEvalIffUsesStatementCompatibilityMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.New(nil)
	bat.SetRowCount(2)

	condition := testutil.MakeVarlenaVector(
		[][]byte{[]byte("1abc"), []byte("abc")}, nil, types.T_varchar.ToType(), proc.Mp())
	defer condition.Free(proc.Mp())
	thenValue, err := vector.NewConstFixed(types.T_int64.ToType(), int64(11), 2, proc.Mp())
	require.NoError(t, err)
	defer thenValue.Free(proc.Mp())
	elseValue, err := vector.NewConstFixed(types.T_int64.ToType(), int64(22), 2, proc.Mp())
	require.NoError(t, err)
	defer elseValue.Free(proc.Mp())

	expr := NewFunctionExpressionExecutor()
	require.NoError(t, expr.Init(proc, 3, types.T_int64.ToType()))
	defer expr.Free()
	expr.SetParameter(0, NewFixedVectorExpressionExecutor(proc.Mp(), false, condition))
	expr.SetParameter(1, NewFixedVectorExpressionExecutor(proc.Mp(), false, thenValue))
	expr.SetParameter(2, NewFixedVectorExpressionExecutor(proc.Mp(), false, elseValue))

	require.NoError(t, expr.EvalIff(proc, []*batch.Batch{bat}, nil))
	require.Equal(t, []bool{true, false}, expr.selectList1)
	require.Equal(t, []bool{false, true}, expr.selectList2)

	proc.GetSessionInfo().MatrixOneNativeMode = true
	err = expr.EvalIff(proc, []*batch.Batch{bat}, nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
}

func TestEvalIffShrinkingBatchDoesNotReuseStaleBranchSelection(t *testing.T) {
	proc := testutil.NewProcess(t)

	newConditionBatch := func(values []bool) *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_bool.ToType())
		require.NoError(t, vector.AppendFixedList(bat.Vecs[0], values, nil, proc.Mp()))
		bat.SetRowCount(len(values))
		return bat
	}
	largeBatch := newConditionBatch([]bool{true, true, true})
	smallBatch := newConditionBatch([]bool{false})
	defer largeBatch.Clean(proc.Mp())
	defer smallBatch.Clean(proc.Mp())

	conditionExecutor, err := NewExpressionExecutor(proc, plan.NewColExpr(plan.Type{Id: int32(types.T_bool), NotNullable: true}, 0, 0, ""))
	require.NoError(t, err)
	thenValue, err := vector.NewConstFixed(types.T_int64.ToType(), int64(11), 1, proc.Mp())
	require.NoError(t, err)
	elseValue, err := vector.NewConstFixed(types.T_int64.ToType(), int64(22), 1, proc.Mp())
	require.NoError(t, err)
	thenExecutor := &failAfterFirstExpressionExecutor{
		delegate: NewFixedVectorExpressionExecutor(proc.Mp(), false, thenValue),
	}

	expr := NewFunctionExpressionExecutor()
	require.NoError(t, expr.Init(proc, 3, types.T_int64.ToType()))
	defer expr.Free()
	expr.SetParameter(0, conditionExecutor)
	expr.SetParameter(1, thenExecutor)
	expr.SetParameter(2, NewFixedVectorExpressionExecutor(proc.Mp(), false, elseValue))

	require.NoError(t, expr.EvalIff(proc, []*batch.Batch{largeBatch}, nil))
	require.NoError(t, expr.EvalIff(proc, []*batch.Batch{smallBatch}, nil))
	require.Equal(t, 1, thenExecutor.calls)
}

func TestIffConstantFoldingSkipsUnselectedBranch(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.New(nil)
	bat.SetRowCount(1)

	condition, err := vector.NewConstFixed(types.T_bool.ToType(), false, 1, proc.Mp())
	require.NoError(t, err)
	elseValue, err := vector.NewConstFixed(types.T_int64.ToType(), int64(42), 1, proc.Mp())
	require.NoError(t, err)

	failingBranch := &FunctionExpressionExecutor{}
	require.NoError(t, failingBranch.Init(proc, 0, types.T_int64.ToType()))
	foldCalls := 0
	failingBranch.evalFn = func(_ []*vector.Vector, _ vector.FunctionResultWrapper, _ *process.Process, _ int, _ *function.FunctionSelectList) error {
		foldCalls++
		return moerr.NewInvalidInputNoCtx("unexpected constant-fold evaluation")
	}
	failingBranch.folded.needFoldingCheck = true

	expr := &FunctionExpressionExecutor{}
	require.NoError(t, expr.Init(proc, 3, types.T_int64.ToType()))
	expr.fid = function.IFF
	expr.evalFn = func(params []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, _ *function.FunctionSelectList) error {
		elseParam := vector.GenerateFunctionFixedTypeParameter[int64](params[2])
		rs := vector.MustFunctionResult[int64](result)
		for i := 0; i < length; i++ {
			if err := rs.Append(elseParam.GetValue(uint64(i))); err != nil {
				return err
			}
		}
		return nil
	}
	expr.folded.needFoldingCheck = true
	expr.SetParameter(0, NewFixedVectorExpressionExecutor(proc.Mp(), false, condition))
	expr.SetParameter(1, failingBranch)
	expr.SetParameter(2, NewFixedVectorExpressionExecutor(proc.Mp(), false, elseValue))

	vec, err := expr.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Zero(t, foldCalls)
	require.Equal(t, int64(42), vector.GetFixedAtNoTypeCheck[int64](vec, 0))

}

func TestParamExpressionExecutorPreservesProtocolMetadataPerParameter(t *testing.T) {
	proc := testutil.NewProcess(t)
	params := vector.NewVec(types.T_text.ToType())
	require.NoError(t, vector.AppendBytes(params, []byte("AB\x00\x00"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("5"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("5.5"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("5.9"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("true"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("text"), false, proc.Mp()))
	proc.SetPrepareParamsWithMeta(params, []bool{true, false, false, false, false, false}, []vector.PrepareParamKind{
		vector.PrepareParamNone,
		vector.PrepareParamInteger,
		vector.PrepareParamFloat,
		vector.PrepareParamDecimal,
		vector.PrepareParamBoolean,
		vector.PrepareParamNone,
	})
	t.Cleanup(func() { params.Free(proc.Mp()) })

	binaryExpr := NewParamExpressionExecutor(proc.Mp(), 0, types.T_text.ToType())
	integerExpr := NewParamExpressionExecutor(proc.Mp(), 1, types.T_text.ToType())
	floatExpr := NewParamExpressionExecutor(proc.Mp(), 2, types.T_text.ToType())
	decimalExpr := NewParamExpressionExecutor(proc.Mp(), 3, types.T_text.ToType())
	booleanExpr := NewParamExpressionExecutor(proc.Mp(), 4, types.T_text.ToType())
	textExpr := NewParamExpressionExecutor(proc.Mp(), 5, types.T_text.ToType())
	t.Cleanup(binaryExpr.Free)
	t.Cleanup(integerExpr.Free)
	t.Cleanup(floatExpr.Free)
	t.Cleanup(decimalExpr.Free)
	t.Cleanup(booleanExpr.Free)
	t.Cleanup(textExpr.Free)

	binaryVec, err := binaryExpr.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.True(t, binaryVec.GetIsBin())
	require.Equal(t, vector.PrepareParamNone, binaryVec.GetPrepareParamKind())
	require.Equal(t, "AB\x00\x00", binaryVec.GetStringAt(0))

	integerVec, err := integerExpr.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.False(t, integerVec.GetIsBin())
	require.Equal(t, vector.PrepareParamInteger, integerVec.GetPrepareParamKind())
	require.Equal(t, "5", integerVec.GetStringAt(0))

	floatVec, err := floatExpr.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.Equal(t, vector.PrepareParamFloat, floatVec.GetPrepareParamKind())
	require.Equal(t, "5.5", floatVec.GetStringAt(0))

	decimalVec, err := decimalExpr.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.Equal(t, vector.PrepareParamDecimal, decimalVec.GetPrepareParamKind())
	require.Equal(t, "5.9", decimalVec.GetStringAt(0))

	booleanVec, err := booleanExpr.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.Equal(t, vector.PrepareParamBoolean, booleanVec.GetPrepareParamKind())
	require.Equal(t, "true", booleanVec.GetStringAt(0))

	textVec, err := textExpr.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.False(t, textVec.GetIsBin())
	require.Equal(t, vector.PrepareParamNone, textVec.GetPrepareParamKind())
	require.Equal(t, "text", textVec.GetStringAt(0))
}

func TestFixedExpressionExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Expr_C
	con := makePlan2Int64ConstExprWithType(218311)
	conExprExecutor, err := NewExpressionExecutor(proc, con)
	require.NoError(t, err)
	tree, err := DebugShowExecutor(conExprExecutor)
	require.NoError(t, err)
	t.Log(tree)

	emptyBatch := &batch.Batch{}
	emptyBatch.SetRowCount(10)
	vec, err := conExprExecutor.Eval(proc, []*batch.Batch{emptyBatch}, nil)
	require.NoError(t, err)
	curr1 := proc.Mp().CurrNB()
	{
		require.Equal(t, 10, vec.Length())
		require.Equal(t, types.T_int64.ToType(), *vec.GetType())
		require.Equal(t, int64(218311), vector.MustFixedColWithTypeCheck[int64](vec)[0])
		require.Equal(t, false, vec.GetNulls().Contains(0))
	}
	_, err = conExprExecutor.Eval(proc, []*batch.Batch{emptyBatch}, nil)
	require.NoError(t, err)
	tree, err = DebugShowExecutor(conExprExecutor)
	require.NoError(t, err)
	t.Log(tree)
	require.Equal(t, curr1, proc.Mp().CurrNB()) // check memory reuse
	conExprExecutor.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())

	// Expr_T
	ety := &plan.Expr{
		Expr: &plan.Expr_T{T: &plan.TargetType{}},
		Typ: plan.Type{
			Id:          int32(types.T_decimal128),
			Width:       30,
			Scale:       6,
			NotNullable: true,
		},
	}
	curr2 := proc.Mp().CurrNB()
	typExpressionExecutor, err := NewExpressionExecutor(proc, ety)
	require.NoError(t, err)

	emptyBatch.SetRowCount(5)
	vec, err = typExpressionExecutor.Eval(proc, []*batch.Batch{emptyBatch}, nil)
	require.NoError(t, err)
	tree, err = DebugShowExecutor(typExpressionExecutor)
	require.NoError(t, err)
	t.Log(tree)
	{
		require.Equal(t, 5, vec.Length())
		require.Equal(t, types.T_decimal128, vec.GetType().Oid)
		require.Equal(t, int32(30), vec.GetType().Width)
		require.Equal(t, int32(6), vec.GetType().Scale)
	}
	typExpressionExecutor.Free()
	require.Equal(t, curr2, proc.Mp().CurrNB())
}

func TestFloatLiteralKeepsDeclaredTypeAndSign(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	zero := math.Copysign(0, -1)
	for _, tc := range []struct {
		typ types.Type
		lit *plan.Literal
	}{
		{types.New(types.T_float32, 0, -1), &plan.Literal{Value: &plan.Literal_Fval{Fval: float32(zero)}}},
		{types.New(types.T_float64, 10, 2), &plan.Literal{Value: &plan.Literal_Dval{Dval: zero}}},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			exec, err := NewExpressionExecutor(proc,
				plan.NewLiteralExpr(plan.Type{Id: int32(tc.typ.Oid), Width: tc.typ.Width, Scale: tc.typ.Scale}, tc.lit),
			)
			require.NoError(t, err)
			defer exec.Free()
			v, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.typ, *v.GetType())
			if tc.typ.Oid == types.T_float32 {
				require.True(t, math.Signbit(float64(vector.GetFixedAtWithTypeCheck[float32](v, 0))))
			} else {
				require.True(t, math.Signbit(vector.GetFixedAtWithTypeCheck[float64](v, 0)))
			}
		})
	}
}

func TestGeometryLiteralExpressionExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)

	expr := plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_geometry), NotNullable: true},
		&plan.Literal{Isnull: false, Value: &plan.Literal_Sval{Sval: "POINT(1 1)"}},
	)

	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer executor.Free()

	emptyBatch := &batch.Batch{}
	emptyBatch.SetRowCount(3)
	vec, err := executor.Eval(proc, []*batch.Batch{emptyBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_geometry, vec.GetType().Oid)
	require.Equal(t, 3, vec.Length())
	require.Equal(t, "POINT(1 1)", vec.GetStringAt(0))
}

func TestVarExpressionExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	var value any = int64(12345)

	// Create a variable expression
	varExpr := &plan.Expr{
		Expr: &plan.Expr_V{
			V: &plan.VarRef{
				Name:   "test_var",
				System: false,
				Global: false,
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_int64),
			NotNullable: true,
		},
	}

	// Mock the variable resolution function
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		if name == "test_var" {
			return value, nil
		}
		return nil, moerr.NewInternalErrorNoCtx("variable not found")
	})

	varExprExecutor, err := NewExpressionExecutor(proc, varExpr)
	require.NoError(t, err)
	defer func() {
		if varExprExecutor != nil {
			varExprExecutor.Free()
		}
	}()
	input := batch.New(nil)
	input.SetRowCount(64)
	vec, err := varExprExecutor.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.True(t, vec.IsConst())
	require.Equal(t, 64, vec.Length())
	require.Equal(t, int64(12345), vector.GetFixedAtNoTypeCheck[int64](vec, 0))
	allocated := proc.Mp().CurrNB()

	value = int64(678)
	reused, err := varExprExecutor.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Same(t, vec, reused)
	require.Equal(t, int64(678), vector.GetFixedAtNoTypeCheck[int64](reused, 0))
	require.Equal(t, allocated, proc.Mp().CurrNB())

	value = nil
	result, err := varExprExecutor.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.True(t, result.IsConstNull())
	value = int64(9)
	result, err = varExprExecutor.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Equal(t, int64(9), vector.GetFixedAtNoTypeCheck[int64](result, 0))
	varExprExecutor.Free()
	varExprExecutor = nil
	require.Equal(t, before, proc.Mp().CurrNB())
}

func TestVarExpressionExecutorPreservesProtocolMetadataOnReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	var value any = "AB\x00\x00"
	isBin := true
	prepareParamKind := vector.PrepareParamNone
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return value, nil
	})
	proc.SetResolveVariableIsBinFunc(func(string, bool, bool) (bool, error) {
		return isBin, nil
	})
	proc.SetResolveVariablePrepareParamKindFunc(func(string, bool, bool) (vector.PrepareParamKind, error) {
		return prepareParamKind, nil
	})
	expr := &plan.Expr{
		Expr: &plan.Expr_V{V: &plan.VarRef{Name: "copied_var"}},
		Typ:  plan.Type{Id: int32(types.T_text)},
	}
	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	t.Cleanup(executor.Free)

	vec, err := executor.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.True(t, vec.GetIsBin())
	require.Equal(t, 1, vec.Length())
	require.Equal(t, vector.PrepareParamNone, vec.GetPrepareParamKind())
	require.Equal(t, "AB\x00\x00", vec.GetStringAt(0))

	input := batch.New(nil)
	input.SetRowCount(DefaultBatchSize)
	batches := []*batch.Batch{input}
	value, isBin, prepareParamKind = "5.0", false, vector.PrepareParamFloat
	vec, err = executor.Eval(proc, batches, nil)
	require.NoError(t, err)
	require.False(t, vec.GetIsBin())
	require.Equal(t, vector.PrepareParamFloat, vec.GetPrepareParamKind())
	require.True(t, vec.IsConst())
	require.Equal(t, input.RowCount(), vec.Length())
	require.Equal(t, "5.0", vec.GetStringAt(input.RowCount()-1))
	capacity := vec.Capacity()

	input.SetRowCount(2)
	value, prepareParamKind = "text", vector.PrepareParamNone
	vec, err = executor.Eval(proc, batches, nil)
	require.NoError(t, err)
	require.False(t, vec.GetIsBin())
	require.Equal(t, vector.PrepareParamNone, vec.GetPrepareParamKind())
	require.Equal(t, 2, vec.Length())
	require.Equal(t, "text", vec.GetStringAt(1))
	require.Equal(t, capacity, vec.Capacity(), "overwriting a scalar must not allocate a descriptor per previous row")

	masked, err := executor.Eval(proc, batches, []bool{false, false})
	require.NoError(t, err)
	require.True(t, masked.IsConstNull())
	require.Equal(t, 2, masked.Length())

	value, isBin = "CD\x00\x00", true
	vec, err = executor.Eval(proc, batches, nil)
	require.NoError(t, err)
	require.True(t, vec.GetIsBin())
	require.Equal(t, vector.PrepareParamNone, vec.GetPrepareParamKind())
	require.Equal(t, 2, vec.Length())
	require.Equal(t, "CD\x00\x00", vec.GetStringAt(1))

	value = nil
	input.SetRowCount(4)
	vec, err = executor.Eval(proc, batches, nil)
	require.NoError(t, err)
	require.True(t, vec.IsConstNull())
	require.Equal(t, 4, vec.Length())
}

func TestVarExpressionExecutorWithoutResolveVariableFunc(t *testing.T) {
	proc := testutil.NewProcess(t)
	varExpr := &plan.Expr{
		Expr: &plan.Expr_V{
			V: &plan.VarRef{
				Name:   "test_var",
				System: true,
			},
		},
		Typ: plan.Type{
			Id: int32(types.T_text),
		},
	}

	varExprExecutor, err := NewExpressionExecutor(proc, varExpr)
	require.NoError(t, err)
	_, err = varExprExecutor.Eval(proc, nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "resolve variable function is not set")
}

func TestColumnExpressionExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)

	col := plan.NewColExpr(plan.Type{Id: int32(types.T_int32), NotNullable: true}, 0, 2, "")
	colExprExecutor, err := NewExpressionExecutor(proc, col)
	require.NoError(t, err)
	tree, err := DebugShowExecutor(colExprExecutor)
	require.NoError(t, err)
	t.Log(tree)

	bat := testutil.NewBatch(
		[]types.Type{types.T_int8.ToType(), types.T_int16.ToType(), types.T_int32.ToType(), types.T_int64.ToType()},
		true, 10, proc.Mp())
	curr := proc.Mp().CurrNB()
	vec, err := colExprExecutor.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	tree, err = DebugShowExecutor(colExprExecutor)
	require.NoError(t, err)
	t.Log(tree)
	{
		require.Equal(t, types.T_int32.ToType(), *vec.GetType())
		require.Equal(t, 10, vec.Length())
	}
	colExprExecutor.Free() // cannot free the vec of batch
	require.Equal(t, curr, proc.Mp().CurrNB())
}

// TestColumnExpressionExecutor_RelIndexOutOfRange verifies that Eval returns
// an error instead of panicking when relIndex >= len(batches).
// This reproduces the crash seen when IVF-Flat entries table contains NULL
// vectors and L2_DISTANCE + ORDER BY LIMIT triggers the Top operator.
func TestColumnExpressionExecutor_RelIndexOutOfRange(t *testing.T) {
	proc := testutil.NewProcess(t)

	// relIndex=2 but we will only pass 2 batches (valid indices: 0, 1).
	col := plan.NewColExpr(plan.Type{Id: int32(types.T_int32), NotNullable: true}, 2, 0, "")
	executor, err := NewExpressionExecutor(proc, col)
	require.NoError(t, err)
	defer executor.Free()

	bat := testutil.NewBatch(
		[]types.Type{types.T_int32.ToType()},
		true, 5, proc.Mp())

	// Two batches → relIndex 2 is out of range.
	_, err = executor.Eval(proc, []*batch.Batch{bat, bat}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "relIndex 2 out of range")

	// Single batch → the existing len==1 hack forces relIndex to 0, should succeed.
	vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Equal(t, 5, vec.Length())
}

func TestFunctionExpressionExecutor(t *testing.T) {
	{
		proc := testutil.NewProcess(t)

		bat := testutil.NewBatchWithVectors(
			[]*vector.Vector{
				testutil.NewVector(2, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2}),
			}, make([]int64, 2))

		currStart := proc.Mp().CurrNB()
		fExprExecutor := &FunctionExpressionExecutor{}
		err := fExprExecutor.Init(proc, 2, types.T_int64.ToType())
		fExprExecutor.evalFn = func(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *function.FunctionSelectList) error {
			v1 := vector.GenerateFunctionFixedTypeParameter[int64](params[0])
			v2 := vector.GenerateFunctionFixedTypeParameter[int64](params[1])
			rs := vector.MustFunctionResult[int64](result)
			for i := 0; i < length; i++ {
				v11, null11 := v1.GetValue(uint64(i))
				v22, null22 := v2.GetValue(uint64(i))
				if null11 || null22 {
					err := rs.Append(0, true)
					if err != nil {
						return err
					}
				} else {
					err := rs.Append(v11+v22, false)
					if err != nil {
						return err
					}
				}
			}
			return nil
		}
		fExprExecutor.freeFn = nil
		require.NoError(t, err)

		col1 := plan.NewColExpr(plan.Type{Id: int32(types.T_int64), NotNullable: true}, 0, 0, "")
		col2 := makePlan2Int64ConstExprWithType(100)
		executor1, err := NewExpressionExecutor(proc, col1)
		require.NoError(t, err)
		executor2, err := NewExpressionExecutor(proc, col2)
		require.NoError(t, err)
		fExprExecutor.SetParameter(0, executor1)
		fExprExecutor.SetParameter(1, executor2)

		tree, err := DebugShowExecutor(fExprExecutor)
		require.NoError(t, err)
		t.Log(tree)

		vec, err := fExprExecutor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		tree, err = DebugShowExecutor(fExprExecutor)
		require.NoError(t, err)
		t.Log(tree)

		curr3 := proc.Mp().CurrNB()
		{
			require.Equal(t, 2, vec.Length())
			require.Equal(t, types.T_int64.ToType(), *vec.GetType())
			require.Equal(t, int64(101), vector.MustFixedColWithTypeCheck[int64](vec)[0]) // 1+100
			require.Equal(t, int64(102), vector.MustFixedColWithTypeCheck[int64](vec)[1]) // 2+100
		}
		_, err = fExprExecutor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		require.Equal(t, curr3, proc.Mp().CurrNB())
		fExprExecutor.Free()
		proc.Free()
		require.Equal(t, currStart, proc.Mp().CurrNB())
	}

	// test memory leak if constant fold happens
	{
		proc := testutil.NewProcess(t)

		col1 := makePlan2BoolConstExprWithType(true)
		col2 := makePlan2BoolConstExprWithType(true)
		fExpr := plan.NewFuncExpr(
			plan.Type{Id: int32(types.T_bool), NotNullable: true},
			&plan.ObjectRef{
				ObjName: function.AndFunctionName,
				Obj:     function.AndFunctionEncodedID,
			},
			col1,
			col2,
		)
		currNb := proc.Mp().CurrNB()
		executor, err := NewExpressionExecutor(proc, fExpr)
		require.NoError(t, err)
		result, err := executor.Eval(proc, nil, nil)
		require.NoError(t, err)
		require.Equal(t, true, result != nil && result.IsConst())
		executor.Free()
		proc.Free()
		require.Equal(t, currNb, proc.Mp().CurrNB())
	}
}

func TestRandomBytesExpressionIsEvaluatedPerRow(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	fn, err := function.GetFunctionByName(proc.Ctx, "random_bytes", []types.Type{types.T_int64.ToType()})
	require.NoError(t, err)
	expr := plan.NewFuncExpr(
		plan.Type{Id: int32(types.T_blob)},
		&plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "random_bytes"},
		makePlan2Int64ConstExprWithType(1),
	)
	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(3)
	defer input.Clean(proc.Mp())
	result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.False(t, result.IsConst())
	require.Equal(t, 3, result.Length())
	for i := 0; i < 3; i++ {
		require.Len(t, result.GetBytesAt(i), 1)
	}
}

func TestGeoHashKeepsNullableRowsAligned(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	point, prec := types.T_geometry.ToType(), types.T_int64.ToType()
	fn, err := function.GetFunctionByName(proc.Ctx, "st_geohash", []types.Type{point, prec})
	require.NoError(t, err)
	col := func(pos int32, typ types.Type) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(typ.Oid)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}},
		}
	}
	exec, err := NewExpressionExecutor(proc, &plan.Expr{
		Typ: plan.Type{Id: int32(fn.GetReturnType().Oid)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "st_geohash", Obj: fn.GetEncodedOverloadID()},
			Args: []*plan.Expr{col(0, point), col(1, prec)},
		}},
	})
	require.NoError(t, err)
	defer exec.Free()

	const wkt = "POINT(-5.603 42.605)"
	bat := testutil.NewBatchWithVectors([]*vector.Vector{
		testutil.NewVector(4, point, proc.Mp(), false, []string{wkt, wkt, wkt, wkt}),
		testutil.NewVectorWithNulls(4, prec, proc.Mp(), false, []bool{false, true, false, false}, []int64{3, 4, 5, 2}),
	}, nil)
	defer bat.Clean(proc.Mp())
	// A selected NULL must occupy a slot in both the dense result and
	// the compact batch that gets scattered back into the original rows.
	for _, selected := range [][]bool{nil, {true, true, true, false}} {
		got, err := exec.Eval(proc, []*batch.Batch{bat}, selected)
		require.NoError(t, err)
		require.Equal(t, 4, got.Length())
		require.Equal(t, "ezs", got.GetStringAt(0))
		require.True(t, got.IsNull(1))
		require.False(t, got.IsNull(2))
		require.Equal(t, "ezs42", got.GetStringAt(2))
		require.Equal(t, selected != nil, got.IsNull(3))
		if selected == nil {
			require.Equal(t, "ez", got.GetStringAt(3))
		}
	}
}

func TestFunctionExpressionExecutorShrinkingSelectList(t *testing.T) {
	for _, tc := range []struct {
		op   string
		want float64
	}{
		{op: "/", want: 2.5},
		{op: "+", want: 7},
		{op: "*", want: 10},
	} {
		t.Run(tc.op, func(t *testing.T) {
			testFunctionExpressionExecutorShrinkingSelectList(t, tc.op, tc.want)
		})
	}
}

func testFunctionExpressionExecutorShrinkingSelectList(t *testing.T, op string, want float64) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	floatType := types.T_float64.ToType()
	fn, err := function.GetFunctionByName(proc.Ctx, op, []types.Type{floatType, floatType})
	require.NoError(t, err)
	resultType := fn.GetReturnType()

	column := plan.NewColExpr(plan.Type{Id: int32(types.T_float64), NotNullable: true}, 0, 0, "")
	constant := plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_float64), NotNullable: true},
		&plan.Literal{Value: &plan.Literal_Dval{Dval: 2}},
	)
	expr := &plan.Expr{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: op, Obj: fn.GetEncodedOverloadID()},
			Args: []*plan.Expr{column, constant},
		}},
		Typ: plan.Type{Id: int32(resultType.Oid), Width: resultType.Width, Scale: resultType.Scale},
	}

	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer executor.Free()

	largeBatch := testutil.NewBatchWithVectors(
		[]*vector.Vector{testutil.NewVector(3, floatType, proc.Mp(), false, []float64{5, 5, 5})},
		make([]int64, 3))
	defer largeBatch.Clean(proc.Mp())
	_, err = executor.Eval(proc, []*batch.Batch{largeBatch}, []bool{true, true, false})
	require.NoError(t, err)

	smallBatch := testutil.NewBatchWithVectors(
		[]*vector.Vector{testutil.NewVector(2, floatType, proc.Mp(), false, []float64{5, 5})},
		make([]int64, 2))
	defer smallBatch.Clean(proc.Mp())
	result, err := executor.Eval(proc, []*batch.Batch{smallBatch}, []bool{true, false})
	require.NoError(t, err)
	require.Equal(t, 2, result.Length())
	require.Equal(t, want, vector.MustFixedColWithTypeCheck[float64](result)[0])
	require.False(t, result.GetNulls().Contains(0))
	require.True(t, result.GetNulls().Contains(1))
	require.False(t, result.GetNulls().Contains(2))
}

func TestFlowControlShortCircuitInvalidCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	stringConst := func(value string) *plan.Expr {
		return plan.NewLiteralExpr(
			plan.Type{Id: int32(types.T_varchar), NotNullable: true},
			&plan.Literal{Value: &plan.Literal_Sval{Sval: value}},
		)
	}
	uint8Const := func(value uint8) *plan.Expr {
		return plan.NewLiteralExpr(
			plan.Type{Id: int32(types.T_uint8), NotNullable: true},
			&plan.Literal{Value: &plan.Literal_U8Val{U8Val: uint32(value)}},
		)
	}
	bindFunction := func(name string, args ...*plan.Expr) *plan.Expr {
		argTypes := make([]types.Type, len(args))
		for i := range args {
			argTypes[i] = types.New(types.T(args[i].Typ.Id), args[i].Typ.Width, args[i].Typ.Scale)
		}
		fn, err := function.GetFunctionByName(proc.Ctx, name, argTypes)
		require.NoError(t, err)
		retType := fn.GetReturnType()
		return plan.NewFuncExpr(
			plan.Type{Id: int32(retType.Oid), Width: retType.Width, Scale: retType.Scale},
			&plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: name},
			args...,
		)
	}
	invalidCast := func() *plan.Expr {
		target := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
			Expr: &plan.Expr_T{T: &plan.TargetType{}},
		}
		return bindFunction("cast", stringConst("bad"), target)
	}

	tests := []struct {
		name string
		expr *plan.Expr
		want int64
	}{
		{
			name: "if skips true branch",
			expr: bindFunction("if", makePlan2BoolConstExprWithType(false), invalidCast(), makePlan2Int64ConstExprWithType(7)),
			want: 7,
		},
		{
			name: "case skips then branch",
			expr: bindFunction("case", makePlan2BoolConstExprWithType(false), invalidCast(), makePlan2Int64ConstExprWithType(7)),
			want: 7,
		},
		{
			name: "coalesce skips later argument",
			expr: bindFunction("coalesce", makePlan2Int64ConstExprWithType(5), invalidCast()),
			want: 5,
		},
		{
			name: "ifnull rewrite skips second argument",
			expr: bindFunction("case",
				bindFunction("isnull", makePlan2Int64ConstExprWithType(5)),
				invalidCast(),
				makePlan2Int64ConstExprWithType(5)),
			want: 5,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			executor, err := NewExpressionExecutor(proc, test.expr)
			require.NoError(t, err)
			defer executor.Free()

			result, err := executor.Eval(proc, nil, nil)
			require.NoError(t, err)
			require.Equal(t, test.want, vector.MustFixedColWithTypeCheck[int64](result)[0])
			require.True(t, executor.(*FunctionExpressionExecutor).folded.canFold)
		})
	}

	t.Run("if evaluates selected branch", func(t *testing.T) {
		expr := bindFunction("if", makePlan2BoolConstExprWithType(true), invalidCast(), makePlan2Int64ConstExprWithType(7))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		_, err = executor.Eval(proc, nil, nil)
		require.ErrorContains(t, err, "invalid argument cast to int")
	})

	t.Run("coalesce evaluates remaining argument", func(t *testing.T) {
		nullInt64 := plan.NewLiteralExpr(plan.Type{Id: int32(types.T_int64)}, &plan.Literal{Isnull: true})
		expr := bindFunction("coalesce", nullInt64, invalidCast())
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		_, err = executor.Eval(proc, nil, nil)
		require.ErrorContains(t, err, "invalid argument cast to int")
	})

	t.Run("skipped varlen function preserves batch length", func(t *testing.T) {
		input := batch.New(nil)
		input.SetRowCount(2)
		expr := bindFunction("concat", stringConst("a"), stringConst("b"))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		result, err := executor.Eval(proc, []*batch.Batch{input}, []bool{false, false})
		require.NoError(t, err)
		require.Equal(t, 2, result.Length())
		require.True(t, result.GetNulls().Contains(0))
		require.True(t, result.GetNulls().Contains(1))
	})

	column := func(pos int32, typ types.Type) *plan.Expr {
		return plan.NewColExpr(plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale}, 0, pos, "")
	}
	castTo := func(source *plan.Expr, typ types.Type) *plan.Expr {
		target := &plan.Expr{
			Typ:  plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale, NotNullable: true},
			Expr: &plan.Expr_T{T: &plan.TargetType{}},
		}
		return bindFunction("cast", source, target)
	}
	castToInt64 := func(source *plan.Expr) *plan.Expr {
		return castTo(source, types.T_int64.ToType())
	}
	typedNull := func(typ types.Type) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
	}

	t.Run("case first condition respects selection length across reuse", func(t *testing.T) {
		conv := castToInt64(column(0, types.T_varchar.ToType()))
		conv.GetF().SyntaxExplicitCast = true
		expr := bindFunction("case", bindFunction("isnull", conv),
			makePlan2Int64ConstExprWithType(1), makePlan2Int64ConstExprWithType(2))
		exec, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer exec.Free()

		eval := func(second string, mask []bool) (*vector.Vector, error) {
			input := testutil.NewBatchWithVectors([]*vector.Vector{
				testutil.MakeVarcharVector([]string{"3", second}, nil, proc.Mp()),
			}, nil)
			defer input.Clean(proc.Mp())
			return exec.Eval(proc, []*batch.Batch{input}, mask)
		}
		for _, mask := range [][]bool{nil, {true, true}} {
			result, err := eval("4", mask)
			require.NoError(t, err)
			require.Equal(t, []int64{2, 2}, vector.MustFixedColWithTypeCheck[int64](result))
		}
		for _, mask := range [][]bool{{true}, {}, {true, false}, {true, false, true}} {
			result, err := eval("bad", mask)
			require.NoError(t, err)
			require.Equal(t, len(mask) == 0, result.IsNull(0))
			require.True(t, result.IsNull(1))
		}
		_, err = eval("bad", nil)
		require.ErrorContains(t, err, "invalid argument cast to int")
	})

	t.Run("if skips unresolved variable leaf across reuse", func(t *testing.T) {
		leafProc := testutil.NewProcess(t)
		defer leafProc.Free()
		resolveCalls := 0
		leafProc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			resolveCalls++
			return nil, moerr.NewInternalErrorNoCtx("missing variable")
		})

		variable := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_V{V: &plan.VarRef{
				Name: "missing_user_variable",
			}},
		}
		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			variable,
			stringConst("ok"))
		executor, err := NewExpressionExecutor(leafProc, expr)
		require.NoError(t, err)
		defer executor.Free()

		eval := func(condition bool) (*vector.Vector, error) {
			input := testutil.NewBatchWithVectors([]*vector.Vector{
				testutil.NewVector(1, types.T_bool.ToType(), leafProc.Mp(), false, []bool{condition}),
			}, nil)
			defer input.Clean(leafProc.Mp())
			return executor.Eval(leafProc, []*batch.Batch{input}, nil)
		}

		result, err := eval(false)
		require.NoError(t, err)
		require.Equal(t, "ok", result.GetStringAt(0))
		require.Zero(t, resolveCalls)

		_, err = eval(true)
		require.ErrorContains(t, err, "missing variable")
		require.Equal(t, 1, resolveCalls)

		result, err = eval(false)
		require.NoError(t, err)
		require.Equal(t, "ok", result.GetStringAt(0))
		require.Equal(t, 1, resolveCalls)
	})

	t.Run("case and coalesce skip unresolved variable leaves", func(t *testing.T) {
		leafProc := testutil.NewProcess(t)
		defer leafProc.Free()
		resolveCalls := 0
		leafProc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			resolveCalls++
			return nil, moerr.NewInternalErrorNoCtx("missing variable")
		})

		variable := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_V{V: &plan.VarRef{
				Name: "missing_user_variable",
			}},
		}
		tests := []struct {
			name  string
			expr  *plan.Expr
			input *vector.Vector
		}{
			{
				name: "case",
				expr: bindFunction("case",
					column(0, types.T_bool.ToType()),
					variable,
					stringConst("ok")),
				input: testutil.NewVector(1, types.T_bool.ToType(), leafProc.Mp(), false, []bool{false}),
			},
			{
				name: "coalesce",
				expr: bindFunction("coalesce",
					column(0, types.T_varchar.ToType()),
					variable),
				input: testutil.NewVector(1, types.T_varchar.ToType(), leafProc.Mp(), false, []string{"ok"}),
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				input := testutil.NewBatchWithVectors([]*vector.Vector{test.input}, nil)
				defer input.Clean(leafProc.Mp())
				executor, err := NewExpressionExecutor(leafProc, test.expr)
				require.NoError(t, err)
				defer executor.Free()

				result, err := executor.Eval(leafProc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				require.Equal(t, "ok", result.GetStringAt(0))
			})
		}
		require.Zero(t, resolveCalls)
	})

	t.Run("if skips missing parameter leaf", func(t *testing.T) {
		leafProc := testutil.NewProcess(t)
		defer leafProc.Free()
		params := vector.NewVec(types.T_text.ToType())
		defer params.Free(leafProc.Mp())
		leafProc.SetPrepareParams(params)

		parameter := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
		}
		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			parameter,
			stringConst("ok"))
		executor, err := NewExpressionExecutor(leafProc, expr)
		require.NoError(t, err)
		defer executor.Free()

		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(1, types.T_bool.ToType(), leafProc.Mp(), false, []bool{false}),
		}, nil)
		defer input.Clean(leafProc.Mp())
		result, err := executor.Eval(leafProc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, "ok", result.GetStringAt(0))
	})

	t.Run("parameter leaf remains valid after a skipped generation", func(t *testing.T) {
		leafProc := testutil.NewProcess(t)
		defer leafProc.Free()
		params := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(params, []byte("parameter"), false, leafProc.Mp()))
		defer params.Free(leafProc.Mp())
		leafProc.SetPrepareParams(params)

		parameter := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
		}
		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			parameter,
			stringConst("fallback"))
		executor, err := NewExpressionExecutor(leafProc, expr)
		require.NoError(t, err)
		defer executor.Free()

		eval := func(condition bool) string {
			t.Helper()
			input := testutil.NewBatchWithVectors([]*vector.Vector{
				testutil.NewVector(1, types.T_bool.ToType(), leafProc.Mp(), false, []bool{condition}),
			}, nil)
			defer input.Clean(leafProc.Mp())
			result, err := executor.Eval(leafProc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			return result.GetStringAt(0)
		}

		require.Equal(t, "fallback", eval(false))
		require.Equal(t, "parameter", eval(true))
		require.Equal(t, "parameter", eval(true))
	})

	t.Run("runtime parameter folding follows prepared statement reset", func(t *testing.T) {
		leafProc := testutil.NewProcess(t)
		defer leafProc.Free()
		leafProc.SetBaseProcessRunningStatus(true)

		parameter := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
		}
		expr := bindFunction("if",
			makePlan2BoolConstExprWithType(true),
			parameter,
			stringConst("fallback"))
		executor, err := NewExpressionExecutor(leafProc, expr)
		require.NoError(t, err)
		defer executor.Free()

		eval := func(value string) string {
			t.Helper()
			params := vector.NewVec(types.T_text.ToType())
			require.NoError(t, vector.AppendBytes(params, []byte(value), false, leafProc.Mp()))
			leafProc.SetPrepareParams(params)
			defer func() {
				leafProc.SetPrepareParams(nil)
				params.Free(leafProc.Mp())
			}()

			result, evalErr := executor.Eval(leafProc, nil, nil)
			require.NoError(t, evalErr)
			require.True(t, executor.(*FunctionExpressionExecutor).folded.canFold)
			return result.GetStringAt(0)
		}

		require.Equal(t, "first", eval("first"))
		executor.ResetForNextQuery()
		require.Equal(t, "second", eval("second"))
	})

	t.Run("case without else and coalesce all null still fold", func(t *testing.T) {
		nullInt64 := typedNull(types.T_int64.ToType())
		expressions := []*plan.Expr{
			bindFunction("case", makePlan2BoolConstExprWithType(false), makePlan2Int64ConstExprWithType(7)),
			bindFunction("coalesce", nullInt64, typedNull(types.T_int64.ToType())),
		}
		for _, expr := range expressions {
			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)

			result, err := executor.Eval(proc, nil, nil)
			require.NoError(t, err)
			require.True(t, result.IsConstNull())
			require.True(t, executor.(*FunctionExpressionExecutor).folded.canFold)
			executor.Free()
		}
	})

	t.Run("constant flow control stays allocation-free after folding", func(t *testing.T) {
		expr := bindFunction("if",
			makePlan2BoolConstExprWithType(true),
			makePlan2Int64ConstExprWithType(7),
			makePlan2Int64ConstExprWithType(9))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		input := batch.New(nil)
		input.SetRowCount(8192)
		batches := []*batch.Batch{input}
		result, err := executor.Eval(proc, batches, nil)
		require.NoError(t, err)
		require.True(t, result.IsConst())
		require.Equal(t, 8192, result.Length())
		require.Equal(t, int64(7), vector.MustFixedColWithTypeCheck[int64](result)[0])
		require.True(t, executor.(*FunctionExpressionExecutor).folded.canFold)

		var evalErr error
		allocations := testing.AllocsPerRun(100, func() {
			_, evalErr = executor.Eval(proc, batches, nil)
		})
		require.NoError(t, evalErr)
		require.LessOrEqual(t, allocations, 1.0)
	})

	t.Run("partial evaluation preserves runtime result type", func(t *testing.T) {
		sourceType := types.New(types.T_float32, 10, 2)
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(2, sourceType, proc.Mp(), false, []float32{1.25, 2.5}),
		}, nil)
		defer input.Clean(proc.Mp())

		expr := castTo(column(0, sourceType), types.T_float64.ToType())
		evalType := func(selectList []bool) types.Type {
			t.Helper()
			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()

			result, err := executor.Eval(proc, []*batch.Batch{input}, selectList)
			require.NoError(t, err)
			return *result.GetType()
		}

		fullType := evalType(nil)
		partialType := evalType([]bool{false, true})
		require.Equal(t, fullType, partialType)
		require.Equal(t, int32(10), partialType.Width)
		require.Equal(t, int32(2), partialType.Scale)
	})

	t.Run("partial runtime result type updates across reuse", func(t *testing.T) {
		expr := bindFunction("sysdate", column(0, types.T_int64.ToType()))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		evalScale := func(scale int64) {
			t.Helper()
			input := testutil.NewBatchWithVectors([]*vector.Vector{
				testutil.NewVector(2, types.T_int64.ToType(), proc.Mp(), false, []int64{6, scale}),
			}, nil)
			defer input.Clean(proc.Mp())

			result, err := executor.Eval(proc, []*batch.Batch{input}, []bool{false, true})
			require.NoError(t, err)
			require.Equal(t, int32(scale), result.GetType().Scale)
		}

		evalScale(3)
		evalScale(1)
		evalScale(5)
	})

	t.Run("nested consumer observes partial runtime result type", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{false, true}),
		}, nil)
		defer input.Clean(proc.Mp())

		sysdate := bindFunction("sysdate", makePlan2Int64ConstExprWithType(3))
		asChar := castTo(sysdate, types.New(types.T_char, 64, 0))
		directExecutor, err := NewExpressionExecutor(proc, asChar)
		require.NoError(t, err)
		defer directExecutor.Free()
		direct, err := directExecutor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)

		ifExpr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			asChar,
			stringConst("fallback"))
		ifExecutor, err := NewExpressionExecutor(proc, ifExpr)
		require.NoError(t, err)
		defer ifExecutor.Free()
		partial, err := ifExecutor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)

		require.Equal(t, 23, len(direct.GetStringAt(0)))
		require.Equal(t, "fallback", partial.GetStringAt(0))
		require.Equal(t, len(direct.GetStringAt(0)), len(partial.GetStringAt(1)))
	})

	t.Run("if skips invalid rows within a batch", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{false, true}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"bad", "9"}),
		}, nil)
		defer input.Clean(proc.Mp())

		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			castToInt64(column(1, types.T_varchar.ToType())),
			makePlan2Int64ConstExprWithType(7))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []int64{7, 9}, vector.MustFixedColWithTypeCheck[int64](result))
	})

	t.Run("if skips invalid regexp rows within a batch", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{false, true}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"x", "a"}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"[", "a"}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"c", "c"}),
		}, nil)
		defer input.Clean(proc.Mp())

		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			bindFunction("regexp_like",
				column(1, types.T_varchar.ToType()),
				column(2, types.T_varchar.ToType()),
				column(3, types.T_varchar.ToType())),
			makePlan2BoolConstExprWithType(false))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{false, true}, vector.MustFixedColWithTypeCheck[bool](result))
	})

	t.Run("if still evaluates invalid selected regexp row", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{true, false}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"x", "a"}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"[", "a"}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"c", "c"}),
		}, nil)
		defer input.Clean(proc.Mp())

		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			bindFunction("regexp_like",
				column(1, types.T_varchar.ToType()),
				column(2, types.T_varchar.ToType()),
				column(3, types.T_varchar.ToType())),
			makePlan2BoolConstExprWithType(false))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		_, err = executor.Eval(proc, []*batch.Batch{input}, nil)
		require.Error(t, err)
	})

	t.Run("if does not execute sleep on unselected rows", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{false, true}),
			testutil.NewVector(2, types.T_float64.ToType(), proc.Mp(), false, []float64{-1, 0}),
		}, nil)
		defer input.Clean(proc.Mp())

		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			bindFunction("sleep", column(1, types.T_float64.ToType())),
			uint8Const(0))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []uint8{0, 0}, vector.MustFixedColWithTypeCheck[uint8](result))
	})

	t.Run("if preserves non-row-aligned in-list parameters", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(3, types.T_bool.ToType(), proc.Mp(), false, []bool{false, true, false}),
			testutil.NewVector(3, types.T_varchar.ToType(), proc.Mp(), false, []string{"x", "a", "b"}),
		}, nil)
		defer input.Clean(proc.Mp())

		list := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
				stringConst("a"),
				stringConst("b"),
			}}},
		}
		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			bindFunction("in", column(1, types.T_varchar.ToType()), list),
			makePlan2BoolConstExprWithType(false))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{false, true, false}, vector.MustFixedColWithTypeCheck[bool](result))
	})

	t.Run("case preserves first match across multiple when clauses and reuse", func(t *testing.T) {
		expr := bindFunction("case",
			column(0, types.T_bool.ToType()),
			makePlan2Int64ConstExprWithType(1),
			column(1, types.T_bool.ToType()),
			castToInt64(column(2, types.T_varchar.ToType())),
			makePlan2Int64ConstExprWithType(7))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		tests := []struct {
			name            string
			firstCondition  []bool
			firstNulls      []bool
			secondCondition []bool
			secondNulls     []bool
			values          []string
			parentSelect    []bool
			want            []int64
		}{
			{
				name:            "multiple rows choose first later else and null conditions",
				firstCondition:  []bool{true, false, false, false, true},
				firstNulls:      []bool{false, false, true, true, false},
				secondCondition: []bool{true, true, false, true, true},
				secondNulls:     []bool{false, false, true, false, false},
				values:          []string{"bad", "9", "bad", "11", "bad"},
				want:            []int64{1, 9, 7, 11, 1},
			},
			{
				name:            "changing and shrinking batch selects later branch",
				firstCondition:  []bool{false, true},
				secondCondition: []bool{true, true},
				values:          []string{"13", "bad"},
				want:            []int64{13, 1},
			},
			{
				name:            "subsequent reuse keeps first match state",
				firstCondition:  []bool{true, false, false},
				secondCondition: []bool{true, false, true},
				values:          []string{"bad", "bad", "17"},
				want:            []int64{1, 7, 17},
			},
			{
				name:            "parent partial selection cannot be reselected",
				firstCondition:  []bool{true, false, false, true},
				secondCondition: []bool{true, true, true, true},
				values:          []string{"bad", "19", "bad", "bad"},
				parentSelect:    []bool{true, true, false, false},
				want:            []int64{1, 19, 0, 0},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				require.Len(t, test.secondCondition, len(test.firstCondition))
				require.Len(t, test.values, len(test.firstCondition))
				input := testutil.NewBatchWithVectors([]*vector.Vector{
					testutil.NewVectorWithNulls(len(test.firstCondition), types.T_bool.ToType(), proc.Mp(), false, test.firstNulls, test.firstCondition),
					testutil.NewVectorWithNulls(len(test.secondCondition), types.T_bool.ToType(), proc.Mp(), false, test.secondNulls, test.secondCondition),
					testutil.NewVector(len(test.values), types.T_varchar.ToType(), proc.Mp(), false, test.values),
				}, nil)
				defer input.Clean(proc.Mp())

				result, err := executor.Eval(proc, []*batch.Batch{input}, test.parentSelect)
				require.NoError(t, err)
				values := vector.MustFixedColWithTypeCheck[int64](result)
				require.Len(t, values, len(test.want))
				for row := range test.want {
					if test.parentSelect != nil && !test.parentSelect[row] {
						continue
					}
					require.False(t, result.IsNull(uint64(row)), "row %d", row)
					require.Equal(t, test.want[row], values[row], "row %d", row)
				}
			})
		}
	})

	for _, test := range []struct {
		name       string
		targetType types.Type
		validValue string
		fallback   *plan.Expr
	}{
		{
			name:       "bool",
			targetType: types.T_bool.ToType(),
			validValue: "true",
			fallback:   makePlan2BoolConstExprWithType(false),
		},
		{
			name:       "uuid",
			targetType: types.T_uuid.ToType(),
			validValue: "00000000-0000-0000-0000-000000000001",
			fallback:   typedNull(types.T_uuid.ToType()),
		},
		{
			name:       "json",
			targetType: types.T_json.ToType(),
			validValue: `{"ok":true}`,
			fallback:   typedNull(types.T_json.ToType()),
		},
	} {
		t.Run("if skips unselected "+test.name+" cast rows", func(t *testing.T) {
			input := testutil.NewBatchWithVectors([]*vector.Vector{
				testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{false, true}),
				testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"bad", test.validValue}),
			}, nil)
			defer input.Clean(proc.Mp())

			expr := bindFunction("if",
				column(0, types.T_bool.ToType()),
				castTo(column(1, types.T_varchar.ToType()), test.targetType),
				test.fallback)
			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()

			result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.False(t, result.IsNull(1))
			if test.targetType.Oid == types.T_bool {
				require.Equal(t, []bool{false, true}, vector.MustFixedColWithTypeCheck[bool](result))
			} else {
				require.True(t, result.IsNull(0))
			}
		})
	}

	t.Run("if still evaluates invalid selected bool cast row", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{true, false}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"bad", "true"}),
		}, nil)
		defer input.Clean(proc.Mp())

		expr := bindFunction("if",
			column(0, types.T_bool.ToType()),
			castTo(column(1, types.T_varchar.ToType()), types.T_bool.ToType()),
			makePlan2BoolConstExprWithType(false))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		_, err = executor.Eval(proc, []*batch.Batch{input}, nil)
		require.ErrorContains(t, err, "not a valid bool expression")
	})

	t.Run("coalesce skips invalid rows within a batch", func(t *testing.T) {
		input := testutil.NewBatchWithVectors([]*vector.Vector{
			testutil.NewVectorWithNulls(2, types.T_int64.ToType(), proc.Mp(), false, []bool{false, true}, []int64{5, 0}),
			testutil.NewVector(2, types.T_varchar.ToType(), proc.Mp(), false, []string{"bad", "9"}),
		}, nil)
		defer input.Clean(proc.Mp())

		expr := bindFunction("coalesce",
			column(0, types.T_int64.ToType()),
			castToInt64(column(1, types.T_varchar.ToType())))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []int64{5, 9}, vector.MustFixedColWithTypeCheck[int64](result))
	})

	for _, test := range []struct {
		name string
		expr *plan.Expr
	}{
		{
			name: "if",
			expr: bindFunction("if",
				column(0, types.T_bool.ToType()),
				castToInt64(column(1, types.T_varchar.ToType())),
				makePlan2Int64ConstExprWithType(7)),
		},
		{
			name: "case",
			expr: bindFunction("case",
				column(0, types.T_bool.ToType()),
				castToInt64(column(1, types.T_varchar.ToType())),
				makePlan2Int64ConstExprWithType(7)),
		},
	} {
		t.Run(test.name+" reuses executor across shrinking batches", func(t *testing.T) {
			executor, err := NewExpressionExecutor(proc, test.expr)
			require.NoError(t, err)
			defer executor.Free()

			eval := func(conditions []bool, values []string, expected []int64) {
				t.Helper()
				require.Len(t, values, len(conditions))
				input := testutil.NewBatchWithVectors([]*vector.Vector{
					testutil.NewVector(len(conditions), types.T_bool.ToType(), proc.Mp(), false, conditions),
					testutil.NewVector(len(values), types.T_varchar.ToType(), proc.Mp(), false, values),
				}, nil)
				defer input.Clean(proc.Mp())

				result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				require.Equal(t, expected, vector.MustFixedColWithTypeCheck[int64](result))
			}

			eval(
				[]bool{false, false, false, false, false},
				[]string{"bad", "bad", "bad", "bad", "bad"},
				[]int64{7, 7, 7, 7, 7},
			)
			eval(
				[]bool{true, true},
				[]string{"8", "9"},
				[]int64{8, 9},
			)
			eval(
				[]bool{true, false, true},
				[]string{"10", "bad", "12"},
				[]int64{10, 7, 12},
			)
		})
	}
}

func BenchmarkConstantFlowControlExpression(b *testing.B) {
	proc := testutil.NewProcess(b)
	defer proc.Free()

	fn, err := function.GetFunctionByName(proc.Ctx, "if", []types.Type{
		types.T_bool.ToType(),
		types.T_int64.ToType(),
		types.T_int64.ToType(),
	})
	require.NoError(b, err)
	expr := plan.NewFuncExpr(
		plan.Type{Id: int32(types.T_int64)},
		&plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "if"},
		makePlan2BoolConstExprWithType(true),
		makePlan2Int64ConstExprWithType(7),
		makePlan2Int64ConstExprWithType(9),
	)
	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(b, err)
	defer executor.Free()
	input := batch.New(nil)
	input.SetRowCount(8192)
	batches := []*batch.Batch{input}
	_, err = executor.Eval(proc, batches, nil)
	require.NoError(b, err)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err = executor.Eval(proc, batches, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func TestExpressionReset(t *testing.T) {
	proc := testutil.NewProcess(t)

	// functions will be folded.
	{
		col1 := makePlan2BoolConstExprWithType(true)
		col2 := makePlan2BoolConstExprWithType(true)
		fExpr := plan.NewFuncExpr(
			plan.Type{Id: int32(types.T_bool), NotNullable: true},
			&plan.ObjectRef{
				ObjName: function.AndFunctionName,
				Obj:     function.AndFunctionEncodedID,
			},
			col1,
			col2,
		)

		originNb := proc.Mp().CurrNB()

		executor, err := NewExpressionExecutor(proc, fExpr)
		require.NoError(t, err)

		tree, err := DebugShowExecutor(executor)
		require.NoError(t, err)
		t.Log(tree)

		result, err := executor.Eval(proc, nil, nil)
		require.NoError(t, err)
		require.Equal(t, true, result != nil && result.IsConst() && result.Length() == 1)

		tree, err = DebugShowExecutor(executor)
		require.NoError(t, err)
		t.Log(tree)

		inputs := []*batch.Batch{
			batch.New(nil),
		}
		inputs[0].SetRowCount(100)
		result, err = executor.Eval(proc, inputs, nil)
		require.NoError(t, err)
		require.Equal(t, true, result != nil && result.IsConst() && result.Length() == 100)

		executor.ResetForNextQuery()

		result, err = executor.Eval(proc, nil, nil)
		require.NoError(t, err)
		require.Equal(t, true, result != nil && result.IsConst() && result.Length() == 1)

		executor.Free()
		proc.Free()
		require.Equal(t, originNb, proc.Mp().CurrNB())
	}
}

func TestStoredAndFreshExplicitIntegerCast(t *testing.T) {
	// CAST('5x' AS SIGNED) marshaled by v4.2.9's plan.Expr with CAST 21:1.
	data, err := hex.DecodeString("0a0208173a230a0d2081808080d002420463617374120a0a02083d12045a02357812060a0208175a00")
	require.NoError(t, err)
	var expr plan.Expr
	require.NoError(t, expr.Unmarshal(data))
	require.False(t, expr.GetF().SyntaxExplicitCast)
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
	proc.Base.SessionInfo.SqlMode = "STRICT_TRANS_TABLES"
	legacy, free, err := GetReadonlyResultFromNoColumnExpression(proc, &expr)
	require.NoError(t, err)
	defer free()
	require.EqualValues(t, 5, vector.GetFixedAtNoTypeCheck[int64](legacy, 0))

	// Preserve the same ordinal on the wire, including across executor reuse.
	expr.GetF().SyntaxExplicitCast = true
	data, err = expr.Marshal()
	require.NoError(t, err)
	var fresh plan.Expr
	require.NoError(t, fresh.Unmarshal(data))
	require.Equal(t, expr.GetF().Func.Obj, fresh.GetF().Func.Obj)
	exec, err := NewExpressionExecutor(proc, &fresh)
	require.NoError(t, err)
	defer exec.Free()
	proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
	warnings := process.NewWarningDiagnosticBatch(1, true, process.NewWarningDiagnosticBudget(4096))
	defer warnings.Discard()
	proc.SetWarningDiagnosticBatch(warnings)
	result, err := exec.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, 5, vector.GetFixedAtNoTypeCheck[int64](result, 0))
	count, records, budget, charge, _ := warnings.Take()
	budget.Release(charge)
	require.EqualValues(t, 1, count)
	require.Len(t, records, 1)
	require.EqualValues(t, 1292, records[0].Code)
	proc.SetWarningDiagnosticBatch(nil)
	exec.ResetForNextQuery()
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
	_, err = exec.Eval(proc, nil, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTruncatedWrongValue), "%v", err)
}

func TestVolatileStringAssignmentCastReset(t *testing.T) {
	targets := []struct {
		name string
		typ  types.Type
	}{
		{name: "char", typ: types.New(types.T_char, 20, 0)},
		{name: "varchar", typ: types.New(types.T_varchar, 20, 0)},
		{name: "tinytext", typ: types.New(types.T_text, 255, 0)},
	}
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetBaseProcessRunningStatus(true)
			proc.Base.SessionInfo.SqlMode = "STRICT_TRANS_TABLES"

			sourceType := types.T_text.ToType()
			fn, err := function.GetFunctionByName(proc.Ctx, "cast_assign", []types.Type{sourceType, target.typ})
			require.NoError(t, err)
			expr := plan.NewFuncExpr(
				plan.Type{Id: int32(target.typ.Oid), Width: target.typ.Width, Scale: target.typ.Scale},
				&plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "cast_assign"},
				&plan.Expr{
					Typ:  plan.Type{Id: int32(sourceType.Oid), Width: sourceType.Width, Scale: sourceType.Scale},
					Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
				},
				&plan.Expr{
					Typ:  plan.Type{Id: int32(target.typ.Oid), Width: target.typ.Width, Scale: target.typ.Scale},
					Expr: &plan.Expr_T{T: &plan.TargetType{}},
				},
			)
			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()

			eval := func(value *string, kind vector.PrepareParamKind) *vector.Vector {
				t.Helper()
				params := vector.NewVec(sourceType)
				if value == nil {
					require.NoError(t, vector.AppendBytes(params, nil, true, proc.Mp()))
				} else {
					require.NoError(t, vector.AppendBytes(params, []byte(*value), false, proc.Mp()))
					params.SetPrepareParamKind(kind)
				}
				proc.SetPrepareParams(params)
				result, evalErr := executor.Eval(proc, nil, nil)
				require.NoError(t, evalErr)
				require.False(t, executor.(*FunctionExpressionExecutor).folded.canFold)
				proc.SetPrepareParams(nil)
				params.Free(proc.Mp())
				return result
			}

			first := "before"
			result := eval(&first, vector.PrepareParamNone)
			require.False(t, result.IsNull(0))
			require.Equal(t, first, result.GetStringAt(0))

			executor.ResetForNextQuery()
			result = eval(nil, vector.PrepareParamNone)
			require.True(t, result.IsNull(0))

			executor.ResetForNextQuery()
			after := "after"
			result = eval(&after, vector.PrepareParamNone)
			require.False(t, result.IsNull(0))
			require.Equal(t, after, result.GetStringAt(0))

			executor.ResetForNextQuery()
			result = eval(nil, vector.PrepareParamNone)
			require.True(t, result.IsNull(0))

			executor.ResetForNextQuery()
			integer := "7"
			result = eval(&integer, vector.PrepareParamInteger)
			require.False(t, result.IsNull(0))
			require.Equal(t, integer, result.GetStringAt(0))
		})
	}
}

func TestParamExpressionExecutorDoesNotCacheLookupFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	executor := NewParamExpressionExecutor(proc.Mp(), 0, types.T_varchar.ToType())
	defer executor.Free()

	var (
		result *vector.Vector
		err    error
	)
	func() {
		emptyParams := vector.NewVec(types.T_varchar.ToType())
		proc.SetPrepareParams(emptyParams)
		defer func() {
			proc.SetPrepareParams(nil)
			emptyParams.Free(proc.Mp())
		}()

		input := batch.New(nil)
		input.SetRowCount(2)
		result, err = executor.Eval(proc, []*batch.Batch{input}, []bool{false, false})
		require.NoError(t, err)
		require.True(t, result.IsConstNull())
		require.Equal(t, 2, result.Length())

		result, err = executor.Eval(proc, nil, nil)
		require.Error(t, err)
		require.Nil(t, result)
		require.False(t, executor.folded)
	}()

	params := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(params, []byte("recovered"), false, proc.Mp()))
	proc.SetPrepareParams(params)
	defer func() {
		proc.SetPrepareParams(nil)
		params.Free(proc.Mp())
	}()

	result, err = executor.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.True(t, executor.folded)
	require.False(t, executor.foldedNull)
	require.Equal(t, "recovered", result.GetStringAt(0))
}

func TestParamExpressionExecutorReevaluatesAfterResultTransfer(t *testing.T) {
	tests := []struct {
		name  string
		null  bool
		value string
	}{
		{name: "non-null", value: "repeated"},
		{name: "null", null: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()

			params := vector.NewVec(types.T_varchar.ToType())
			require.NoError(t, vector.AppendBytes(params, []byte(test.value), test.null, proc.Mp()))
			proc.SetPrepareParams(params)
			defer func() {
				proc.SetPrepareParams(nil)
				params.Free(proc.Mp())
			}()

			executor := NewParamExpressionExecutor(proc.Mp(), 0, types.T_varchar.ToType())
			defer executor.Free()

			for i := 0; i < 2; i++ {
				result, err := executor.EvalWithoutResultReusing(proc, nil, nil)
				require.NoError(t, err)
				require.NotNil(t, result)
				require.Equal(t, test.null, result.IsNull(0))
				if !test.null {
					require.Equal(t, test.value, result.GetStringAt(0))
				}
				result.Free(proc.Mp())
			}
		})
	}
}

func TestJsonOrderingWithTextPrepareParamExact(t *testing.T) {
	tests := []struct {
		name       string
		op         string
		jsonOnLeft bool
		jsonValue  string
		paramValue string
		paramNull  bool
		want       bool
		wantNull   bool
		wantErr    bool
	}{
		{name: "adjacent integers json left", op: "<", jsonOnLeft: true, jsonValue: "9007199254740992", paramValue: "9007199254740993", want: true},
		{name: "adjacent integers json right", op: ">", jsonOnLeft: false, jsonValue: "9007199254740992", paramValue: "9007199254740993", want: true},
		{name: "maximum uint64", op: "<", jsonOnLeft: true, jsonValue: "18446744073709551614", paramValue: "18446744073709551615", want: true},
		{name: "precise decimals", op: "<", jsonOnLeft: true, jsonValue: "0.123456789123456788", paramValue: "0.123456789123456789", want: true},
		{name: "null parameter", op: "<", jsonOnLeft: true, jsonValue: "1", paramNull: true, wantNull: true},
		{name: "invalid string parameter", op: "<", jsonOnLeft: true, jsonValue: "1", paramValue: "not-json", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			params := vector.NewVec(types.T_text.ToType())
			require.NoError(t, vector.AppendBytes(params, []byte(test.paramValue), test.paramNull, proc.Mp()))
			proc.SetPrepareParams(params)

			jsonType := types.T_json.ToType()
			textType := types.T_text.ToType()
			normalizeFn, err := function.GetFunctionByName(proc.Ctx, function.JsonOrderingParamFunctionName, []types.Type{textType})
			require.NoError(t, err)
			paramExpr := plan.NewFuncExpr(
				plan.Type{Id: int32(types.T_json)},
				&plan.ObjectRef{ObjName: function.JsonOrderingParamFunctionName, Obj: normalizeFn.GetEncodedOverloadID()},
				&plan.Expr{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}},
			)
			jsonExpr := plan.NewColExpr(plan.Type{Id: int32(types.T_json)}, 0, 0, "")
			args := []*plan.Expr{jsonExpr, paramExpr}
			if !test.jsonOnLeft {
				args[0], args[1] = args[1], args[0]
			}
			compareFn, err := function.GetFunctionByName(proc.Ctx, test.op, []types.Type{jsonType, jsonType})
			require.NoError(t, err)
			expr := plan.NewFuncExpr(
				plan.Type{Id: int32(types.T_bool)},
				&plan.ObjectRef{ObjName: test.op, Obj: compareFn.GetEncodedOverloadID()},
				args...,
			)

			json, err := types.ParseStringToByteJson(test.jsonValue)
			require.NoError(t, err)
			encoded, err := types.EncodeJson(json)
			require.NoError(t, err)
			jsonVec := vector.NewVec(jsonType)
			require.NoError(t, vector.AppendBytes(jsonVec, encoded, false, proc.Mp()))
			input := batch.NewWithSize(1)
			input.Vecs[0] = jsonVec
			input.SetRowCount(1)

			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, test.wantNull, result.GetNulls().Contains(0))
				if !test.wantNull {
					require.Equal(t, test.want, vector.MustFixedColWithTypeCheck[bool](result)[0])
				}
			}

			executor.Free()
			input.Clean(proc.Mp())
			proc.SetPrepareParams(nil)
			params.Free(proc.Mp())
			proc.Free()
		})
	}
}

func TestModifyResultOwnerToOuter(t *testing.T) {
	// we cannot modify the column expression's memory owner.
	// because its owner is never own to executor.
	columnExecutor := &ColumnExpressionExecutor{}
	require.False(t, modifyResultOwnerToOuter(columnExecutor))
}

// some util code copied from package `plan`.
func makePlan2Int64ConstExprWithType(v int64) *plan.Expr {
	return &plan.Expr{
		Expr: makePlan2Int64ConstExpr(v),
		Typ: plan.Type{
			Id:          int32(types.T_int64),
			NotNullable: true,
		},
	}
}

func makePlan2Int64ConstExpr(v int64) *plan.Expr_Lit {
	return &plan.Expr_Lit{Lit: &plan.Literal{
		Isnull: false,
		Value: &plan.Literal_I64Val{
			I64Val: v,
		},
	}}
}

func makePlan2BoolConstExprWithType(b bool) *plan.Expr {
	return &plan.Expr{
		Expr: makePlan2BoolConstExpr(b),
		Typ: plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: true,
		},
	}
}

func makePlan2BoolConstExpr(b bool) *plan.Expr_Lit {
	return &plan.Expr_Lit{Lit: &plan.Literal{
		Isnull: false,
		Value: &plan.Literal_Bval{
			Bval: b,
		},
	}}
}

func makePlan2TimestampConstExprWithType(v int64, scale int32) *plan.Expr {
	return plan.NewLiteralExpr(
		plan.Type{Id: int32(types.T_timestamp), Scale: scale, NotNullable: true},
		&plan.Literal{Isnull: false, Value: &plan.Literal_Timestampval{Timestampval: v}},
	)
}

// TestTimestampLiteral_ScaleValidation tests scale validation for TIMESTAMP literals
func TestTimestampLiteral_ScaleValidation(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test valid scales (0-6)
	for scale := int32(0); scale <= 6; scale++ {
		t.Run(fmt.Sprintf("valid_scale_%d", scale), func(t *testing.T) {
			expr := makePlan2TimestampConstExprWithType(1609459200000000, scale) // 2021-01-01 00:00:00
			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)

			emptyBatch := &batch.Batch{}
			emptyBatch.SetRowCount(1)
			vec, err := executor.Eval(proc, []*batch.Batch{emptyBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, 1, vec.Length())
			require.Equal(t, types.T_timestamp, vec.GetType().Oid)
			require.Equal(t, scale, vec.GetType().Scale)

			executor.Free()
		})
	}

	// Test invalid scale: negative
	// Note: Scale validation happens during NewExpressionExecutor creation,
	// not during Eval, because generateConstExpressionExecutor validates scale
	t.Run("invalid_scale_negative", func(t *testing.T) {
		expr := makePlan2TimestampConstExprWithType(1609459200000000, -1)
		executor, err := NewExpressionExecutor(proc, expr)
		require.Error(t, err) // Executor creation should fail due to invalid scale
		require.Nil(t, executor)
		require.Contains(t, err.Error(), "Too-big precision")
		require.Contains(t, err.Error(), "TIMESTAMP")
		require.Contains(t, err.Error(), "Maximum is 6")
	})

	// Test invalid scale: greater than 6
	// Note: Scale validation happens during NewExpressionExecutor creation,
	// not during Eval, because generateConstExpressionExecutor validates scale
	t.Run("invalid_scale_too_large", func(t *testing.T) {
		expr := makePlan2TimestampConstExprWithType(1609459200000000, 7)
		executor, err := NewExpressionExecutor(proc, expr)
		require.Error(t, err) // Executor creation should fail due to invalid scale
		require.Nil(t, executor)
		require.Contains(t, err.Error(), "Too-big precision")
		require.Contains(t, err.Error(), "TIMESTAMP")
		require.Contains(t, err.Error(), "Maximum is 6")
	})
}

func TestGetExprZoneMapConstantFold(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	// Build abs(-42): a function in the "default" case with all-constant args.
	// This exercises the constant-fold path and the defer cleanup for ivecs.
	argExpr := &plan.Expr{
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Isnull: false,
			Value:  &plan.Literal_I64Val{I64Val: -42},
		}},
		Typ:   plan.Type{Id: int32(types.T_int64), NotNullable: true},
		AuxId: 0,
	}

	// Resolve the "abs" function for int64
	fGet, err := function.GetFunctionByName(ctx, "abs", []types.Type{types.T_int64.ToType()})
	require.NoError(t, err)
	funcID := fGet.GetEncodedOverloadID()
	retType := fGet.GetReturnType()

	funcExpr := &plan.Expr{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				Obj:     funcID,
				ObjName: "abs",
			},
			Args: []*plan.Expr{argExpr},
		}},
		Typ:   plan.Type{Id: int32(retType.Oid), Width: retType.Width, Scale: retType.Scale},
		AuxId: 1,
	}

	// Allocate ZM and vec arrays (size = max AuxId + 1)
	zms := make([]index.ZM, 2)
	vecs := make([]*vector.Vector, 2)

	zm := GetExprZoneMap(ctx, proc, funcExpr, nil, nil, zms, vecs)
	require.True(t, zm.IsInited(), "result zone map should be initialized")

	// Clean up any vecs allocated during evaluation
	for _, v := range vecs {
		if v != nil {
			v.Free(proc.Mp())
		}
	}
	proc.Free()
}

func newStringIntegerCast(t *testing.T, proc *process.Process, target types.T, explicit bool) *FunctionExpressionExecutor {
	t.Helper()
	typ := plan.Type{Id: int32(target)}
	expr := &plan.Expr{Typ: typ, Expr: &plan.Expr_F{F: &plan.Function{
		Func:               &plan.ObjectRef{Obj: function.EncodeOverloadID(function.CAST, 1), ObjName: "cast"},
		SyntaxExplicitCast: explicit,
		Args: []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1}}},
			{Typ: typ, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		},
	}}}
	exec, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	return exec.(*FunctionExpressionExecutor)
}

func TestIntegerCastMaskedRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	b := batch.NewWithSize(1)
	b.Vecs[0] = testutil.MakeVarcharVector([]string{"bad", "7", "5tail", "3"}, []uint64{3}, proc.Mp())
	b.SetRowCount(4)
	defer b.Clean(proc.Mp())
	for _, target := range []types.T{types.T_int64, types.T_uint64} {
		for _, explicit := range []bool{true, false} {
			exec := newStringIntegerCast(t, proc, target, explicit)
			result, err := exec.Eval(proc, []*batch.Batch{b}, []bool{false, true, false, true})
			require.NoError(t, err)
			require.Equal(t, 4, result.Length())
			for _, i := range []uint64{0, 2, 3} {
				require.True(t, result.IsNull(i))
			}
			require.False(t, result.IsNull(1))
			if target == types.T_int64 {
				require.EqualValues(t, 7, vector.GetFixedAtNoTypeCheck[int64](result, 1))
			} else {
				require.EqualValues(t, 7, vector.GetFixedAtNoTypeCheck[uint64](result, 1))
			}
			require.Equal(t, explicit, exec.selectedResult == nil)
			_, err = exec.Eval(proc, []*batch.Batch{b}, []bool{true, false, false, false})
			require.Error(t, err)
			exec.Free()
		}
	}
}

func TestLoopJoinBuildCastReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	before := proc.Mp().CurrNB()
	makeBuild := func(s string) *batch.Batch {
		b := batch.NewWithSize(1)
		b.Vecs[0] = testutil.MakeVarcharVector([]string{"1", s}, nil, proc.Mp())
		b.SetRowCount(2)
		return b
	}
	build := makeBuild("2")
	input := []*batch.Batch{build, build}
	exec := newStringIntegerCast(t, proc, types.T_int64, true)
	BindLoopJoinBuild(exec)
	calls := 0
	cast := exec.evalFn
	exec.evalFn = func(args []*vector.Vector, result vector.FunctionResultWrapper, p *process.Process, n int, mask *function.FunctionSelectList) error {
		calls++
		return cast(args, result, p, n, mask)
	}
	full := func(want int64) {
		t.Helper()
		v, err := exec.Eval(proc, input, []bool{true, true})
		require.NoError(t, err)
		require.False(t, v.IsNull(1))
		require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int64](v, 1))
	}
	full(2)
	full(2)
	require.Equal(t, 1, calls)
	for _, mask := range [][]bool{{true, false}, {false, false}} {
		v, err := exec.Eval(proc, input, mask)
		require.NoError(t, err)
		require.True(t, v.IsNull(1))
		full(2)
		full(2)
	}
	require.Equal(t, 4, calls)

	replacement := makeBuild("23")
	input[1] = replacement
	full(23)
	exec.ResetForNextQuery()
	input[1] = build
	full(2)
	exec.Free()
	build.Clean(proc.Mp())
	replacement.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

func TestLoopJoinBuildCastPreservesWarnings(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	warnings := process.NewWarningDiagnosticBatch(4, true, process.NewWarningDiagnosticBudget(4096))
	defer warnings.Discard()
	proc.SetWarningDiagnosticBatch(warnings)
	b := batch.NewWithSize(1)
	b.Vecs[0] = testutil.MakeVarcharVector([]string{"5tail", "7"}, nil, proc.Mp())
	b.SetRowCount(2)
	defer b.Clean(proc.Mp())
	exec := newStringIntegerCast(t, proc, types.T_int64, true)
	defer exec.Free()
	BindLoopJoinBuild(exec)
	for _, mask := range [][]bool{{false, true}, nil, nil} {
		_, err := exec.Eval(proc, []*batch.Batch{b, b}, mask)
		require.NoError(t, err)
	}
	count, _, budget, charge, _ := warnings.Take()
	budget.Release(charge)
	require.EqualValues(t, 2, count)
}

func TestIntegerAssignment15345SelectedRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	source, target := types.T_int64.ToType(), types.T_uint8.ToType()
	fn, err := function.GetFunctionByName(proc.Ctx, "cast_ignore", []types.Type{source, target})
	require.NoError(t, err)
	targetType := plan.Type{Id: int32(target.Oid)}
	expr := plan.NewFuncExpr(targetType, &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "cast_ignore"},
		&plan.Expr{Typ: plan.Type{Id: int32(source.Oid)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
		&plan.Expr{Typ: targetType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
	)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(source)
	defer bat.Clean(proc.Mp())
	for _, v := range []int64{1, 300, 300, 1, 300} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], v, false, proc.Mp()))
	}
	bat.SetRowCount(5)
	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer executor.Free()
	warnings := process.NewWarningDiagnosticBatch(10, true, process.NewWarningDiagnosticBudget(4096))
	proc.SetWarningDiagnosticBatch(warnings)
	defer warnings.Discard()
	proc.WarningRowOffset = 10
	out, err := executor.Eval(proc, []*batch.Batch{bat}, []bool{false, true, false, false, true})
	require.NoError(t, err)
	for _, row := range []uint64{0, 2, 3} {
		require.True(t, out.IsNull(row))
	}
	for _, row := range []uint64{1, 4} {
		require.False(t, out.IsNull(row))
		require.EqualValues(t, 255, vector.GetFixedAtNoTypeCheck[uint8](out, int(row)))
	}
	total, records, budget, charge, _ := warnings.Take()
	defer budget.Release(charge)
	require.EqualValues(t, 2, total)
	require.Len(t, records, 2)
	require.Contains(t, records[0].Message, "at row 12")
	require.Contains(t, records[1].Message, "at row 15")
	require.EqualValues(t, 10, proc.WarningRowOffset)
}

func TestLogicalShortCircuitFallibleOperands(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	t.Cleanup(func() {
		proc.Free()
		require.Zero(t, mp.CurrNB())
	})

	bindCall := func(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
		t.Helper()
		argTypes := make([]types.Type, len(args))
		for i, a := range args {
			argTypes[i] = types.T(a.Typ.Id).ToType()
		}
		fn, err := function.GetFunctionByName(proc.Ctx, name, argTypes)
		require.NoError(t, err)
		ret := fn.GetReturnType()
		return plan.NewFuncExpr(
			plan.Type{Id: int32(ret.Oid), Width: ret.Width, Scale: ret.Scale},
			&plan.ObjectRef{ObjName: name, Obj: fn.GetEncodedOverloadID()},
			args...,
		)
	}

	makeExplicitCast := func(colPos int32, target types.T) *plan.Expr {
		castID := function.EncodeOverloadID(function.CAST, 1)
		targetTyp := plan.Type{Id: int32(target)}
		if target == types.T_decimal64 {
			targetTyp.Width = 10
			targetTyp.Scale = 2
		}
		return &plan.Expr{
			Typ: targetTyp,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func:               &plan.ObjectRef{ObjName: "cast", Obj: castID},
				SyntaxExplicitCast: true,
				Args: []*plan.Expr{
					{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: colPos}}},
					{Typ: targetTyp, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
				},
			}},
		}
	}

	colK := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
	lit2 := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 2}}}}
	lit0 := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}}}

	checkGuard := func(t *testing.T, values *vector.Vector, rhs *plan.Expr) {
		t.Helper()
		bat := batch.NewWithSize(2)
		defer bat.Clean(proc.Mp())
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp())
		bat.Vecs[1] = values
		bat.SetRowCount(2)

		guard := bindCall(t, "<", colK, lit2)
		exec, err := NewExpressionExecutor(proc, bindCall(t, "and", guard, rhs))
		require.NoError(t, err)
		defer exec.Free()
		out, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{true, false}, vector.MustFixedColNoTypeCheck[bool](out))

		vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])[1] = 1
		_, err = exec.Eval(proc, []*batch.Batch{bat}, nil)
		require.Error(t, err)
	}

	t.Run("AND guards signed ABS overflow only on excluded rows", func(t *testing.T) {
		colV := &plan.Expr{Typ: colK.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
		rhs := bindCall(t, ">", bindCall(t, "abs", colV), lit0)
		checkGuard(t, testutil.MakeInt64Vector([]int64{-1, math.MinInt64}, nil, proc.Mp()), rhs)
	})

	t.Run("AND guards string to DATE conversion", func(t *testing.T) {
		colV := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
		rhs := bindCall(t, "isnotnull", bindCall(t, "date", colV))
		checkGuard(t, testutil.MakeVarcharVector([]string{"2026-01-01", "invalid"}, nil, proc.Mp()), rhs)
	})

	t.Run("AND skips invalid explicit signed cast on false and NULL keys", func(t *testing.T) {
		guard := bindCall(t, "istrue", bindCall(t, "<", colK, lit2))
		castExpr := makeExplicitCast(1, types.T_int64)
		rhs := bindCall(t, "istrue", bindCall(t, ">", castExpr, lit0))
		andExpr := bindCall(t, "and", guard, rhs)

		exec, err := NewExpressionExecutor(proc, andExpr)
		require.NoError(t, err)
		defer exec.Free()

		bat := batch.NewWithSize(2)
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2, 0}, []uint64{2}, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{"1", "bad", "bad"}, nil, proc.Mp())
		bat.SetRowCount(3)
		defer bat.Clean(proc.Mp())

		warnings := process.NewWarningDiagnosticBatch(4, true, process.NewWarningDiagnosticBudget(4096))
		proc.SetWarningDiagnosticBatch(warnings)
		defer func() {
			proc.SetWarningDiagnosticBatch(nil)
			warnings.Discard()
		}()

		out, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{true, false, false}, vector.MustFixedColNoTypeCheck[bool](out))
		total, _, budget, charge, _ := warnings.Take()
		budget.Release(charge)
		require.Zero(t, total)

		// When the guarded row actually matches (k=1 < 2), invalid CAST must still raise 20203.
		batFail := batch.NewWithSize(2)
		batFail.Vecs[0] = testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp())
		batFail.Vecs[1] = testutil.MakeVarcharVector([]string{"bad"}, nil, proc.Mp())
		batFail.SetRowCount(1)
		defer batFail.Clean(proc.Mp())
		_, err = exec.Eval(proc, []*batch.Batch{batFail}, nil)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), "got %v", err)
	})

	t.Run("AND skips invalid explicit decimal cast on excluded rows", func(t *testing.T) {
		guard := bindCall(t, "istrue", bindCall(t, "<", colK, lit2))
		castExpr := makeExplicitCast(1, types.T_decimal64)
		zeroDec := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2, NotNullable: true},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Decimal64Val{Decimal64Val: &plan.Decimal64{A: 0}}}},
		}
		rhs := bindCall(t, "istrue", bindCall(t, ">", castExpr, zeroDec))
		andExpr := bindCall(t, "and", guard, rhs)

		exec, err := NewExpressionExecutor(proc, andExpr)
		require.NoError(t, err)
		defer exec.Free()

		bat := batch.NewWithSize(2)
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{"1.5", "bad"}, nil, proc.Mp())
		bat.SetRowCount(2)
		defer bat.Clean(proc.Mp())

		out, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{true, false}, vector.MustFixedColNoTypeCheck[bool](out))
	})

	t.Run("OR skips invalid explicit signed cast on true rows", func(t *testing.T) {
		guard := bindCall(t, "istrue", bindCall(t, "=", colK, lit2))
		rhs := bindCall(t, "istrue", bindCall(t, ">", makeExplicitCast(1, types.T_int64), lit0))
		orExpr := bindCall(t, "or", guard, rhs)

		exec, err := NewExpressionExecutor(proc, orExpr)
		require.NoError(t, err)
		defer exec.Free()

		bat := batch.NewWithSize(2)
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{2, 1}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{"bad", "1"}, nil, proc.Mp())
		bat.SetRowCount(2)
		defer bat.Clean(proc.Mp())

		out, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{true, true}, vector.MustFixedColNoTypeCheck[bool](out))
	})
}
