// Copyright 2024 Matrix Origin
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

package filter

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type filterTestCase struct {
	arg         *Filter
	proc        *process.Process
	getRowCount int
}

func makeTestCases(t testing.TB) []filterTestCase {
	boolType := types.T_bool.ToType()
	int32Type := types.T_int32.ToType()

	fr1, _ := function.GetFunctionByName(context.TODO(), ">", []types.Type{int32Type, int32Type})
	fid1 := fr1.GetEncodedOverloadID()

	fr2, _ := function.GetFunctionByName(context.TODO(), "<", []types.Type{int32Type, int32Type})
	fid2 := fr2.GetEncodedOverloadID()

	return []filterTestCase{
		// case1: Contains one conditional expression
		{
			proc: testutil.NewProcess(t),
			arg: &Filter{
				FilterExprs: []*plan.Expr{
					{
						Typ: plan2.MakePlan2Type(&boolType),
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{
									ObjName: ">",
									Obj:     fid1,
								},

								Args: []*plan.Expr{
									{
										Typ: plan2.MakePlan2Type(&int32Type),
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{
												RelPos: 0,
												ColPos: 0,
												Name:   "a",
											},
										},
									},
									makePlan2Int32ConstExprWithType(10),
								},
							},
						},
					},
				},
			},
			getRowCount: 20,
		},
		// case2: Contains two conditional expressions
		{
			proc: testutil.NewProcess(t),
			arg: &Filter{
				FilterExprs: []*plan.Expr{
					{
						Typ: plan2.MakePlan2Type(&boolType),
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{
									ObjName: ">",
									Obj:     fid1,
								},

								Args: []*plan.Expr{
									{
										Typ: plan2.MakePlan2Type(&int32Type),
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{
												RelPos: 0,
												ColPos: 0,
												Name:   "a",
											},
										},
									},
									makePlan2Int32ConstExprWithType(10),
								},
							},
						},
					},
					{
						Typ: plan2.MakePlan2Type(&boolType),
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{
									ObjName: "<",
									Obj:     fid2,
								},

								Args: []*plan.Expr{
									{
										Typ: plan2.MakePlan2Type(&int32Type),
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{
												RelPos: 0,
												ColPos: 1,
												Name:   "b",
											},
										},
									},
									makePlan2Int32ConstExprWithType(40),
								},
							},
						},
					},
				},
			},
			getRowCount: 10,
		},
	}
}

func BenchmarkCheckConstraintFilter(b *testing.B) {
	for conditionCount := 1; conditionCount <= 2; conditionCount++ {
		for _, assertFastPath := range []bool{false, true} {
			mode := "filter_lowering"
			if assertFastPath {
				mode = "assert_fast_path"
			}
			b.Run(fmt.Sprintf("conditions_%d/%s", conditionCount, mode), func(b *testing.B) {
				tcs := makeTestCases(b)
				tc := tcs[conditionCount-1]
				for idx := range tcs {
					if idx != conditionCount-1 {
						tcs[idx].proc.Free()
					}
				}
				// Keep every row valid so the benchmark measures the successful
				// assertion path rather than fail-fast error construction.
				for idx, condition := range tc.arg.FilterExprs {
					threshold := int32(0)
					if idx == 1 {
						threshold = 100
					}
					condition.GetF().Args[1].GetLit().Value = &plan.Literal_I32Val{I32Val: threshold}
				}
				tc.arg.FilterExprs = makeCheckConstraintAssertExprs(b, tc.arg.FilterExprs)
				tc.arg.IsAssert = assertFastPath
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					resetChildren(tc.arg, tc.proc)
					require.NoError(b, tc.arg.Prepare(tc.proc))
					result, err := vm.Exec(tc.arg, tc.proc)
					require.NoError(b, err)
					require.NotNil(b, result.Batch)
					tc.arg.Reset(tc.proc, false, nil)
				}
				b.StopTimer()
				for _, child := range tc.arg.Children {
					child.Free(tc.proc, false, nil)
				}
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(b, tc.proc.Mp().CurrNB())
			})
		}
	}
}

func makeCheckConstraintAssertExprs(t testing.TB, conditions []*plan.Expr) []*plan.Expr {
	t.Helper()
	assertions := make([]*plan.Expr, len(conditions))
	for i, condition := range conditions {
		message := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_Sval{Sval: "check failed"},
			}},
		}
		var err error
		assertions[i], err = plan2.BindFuncExprImplByPlanExpr(
			context.Background(), "_check_constraint_assert", []*plan.Expr{condition, message})
		require.NoError(t, err)
	}
	return assertions
}

func TestFilter(t *testing.T) {
	tcs := makeTestCases(t)
	for _, tc := range tcs {
		resetChildren(tc.arg, tc.proc)
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		// 1. First call
		res, _ := vm.Exec(tc.arg, tc.proc)
		if tc.getRowCount > 0 {
			require.Equal(t, tc.getRowCount, res.Batch.RowCount())
		} else {
			require.Equal(t, res.Batch == nil, true)
		}

		// 2. Second call
		for {
			res, _ = vm.Exec(tc.arg, tc.proc)
			if res.Batch == nil {
				break
			}
			if tc.getRowCount > 0 {
				require.Equal(t, tc.getRowCount, res.Batch.RowCount())
			} else {
				require.Equal(t, res.Batch == nil, true)
			}
		}
		tc.arg.Reset(tc.proc, false, nil)

		//--------------------------------------------------------
		// Re enable the operator after reset
		resetChildren(tc.arg, tc.proc)
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		res, _ = vm.Exec(tc.arg, tc.proc)
		if tc.getRowCount > 0 {
			require.Equal(t, res.Batch.RowCount(), tc.getRowCount)
		} else {
			require.Equal(t, res.Batch == nil, true)
		}
		for _, child := range tc.arg.Children {
			child.Reset(tc.proc, false, nil)
			child.Free(tc.proc, false, nil)
		}
		tc.arg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)

		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

type rejectAllPrunableMockOperator struct {
	*colexec.MockOperator
	canPrune bool
}

func (op *rejectAllPrunableMockOperator) CanPruneInputForRejectAll() bool {
	return op.canPrune
}

func TestFilterLiteralFalseSkipsChild(t *testing.T) {
	nullPredicate := plan2.MakePlan2BoolConstExprWithType(false)
	nullPredicate.Expr.(*plan.Expr_Lit).Lit.Isnull = true
	nullPredicate.Typ.NotNullable = false

	tests := []struct {
		name               string
		filterExprs        []*plan.Expr
		runtimeFilterExprs []*plan.Expr
		isAssert           bool
		recursiveInput     bool
		wantChildCalls     int
		wantStop           bool
		wantEmpty          bool
	}{
		{
			name:           "literal false skips child",
			filterExprs:    []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false)},
			wantChildCalls: 0,
			wantStop:       true,
		},
		{
			name:           "literal null skips child",
			filterExprs:    []*plan.Expr{nullPredicate},
			wantChildCalls: 0,
			wantStop:       true,
		},
		{
			name:           "literal true consumes child",
			filterExprs:    []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)},
			wantChildCalls: 1,
		},
		{
			name:               "runtime filter consumes child",
			filterExprs:        []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false)},
			runtimeFilterExprs: []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false)},
			wantChildCalls:     1,
			wantEmpty:          true,
		},
		{
			name:           "recursive input preserves Last",
			filterExprs:    []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false)},
			recursiveInput: true,
			wantChildCalls: 1,
		},
		{
			name:           "assert consumes child",
			filterExprs:    []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false)},
			isAssert:       true,
			wantChildCalls: 1,
		},
		{
			name: "later literal false consumes child",
			filterExprs: []*plan.Expr{
				plan2.MakePlan2BoolConstExprWithType(true),
				plan2.MakePlan2BoolConstExprWithType(false),
			},
			wantChildCalls: 1,
			wantEmpty:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			childCalls := 0
			input := MakeFilterMockBatchs(proc.Mp())
			if tt.recursiveInput {
				input.SetLast()
			}
			child := &rejectAllPrunableMockOperator{
				MockOperator: colexec.NewMockOperator().
					WithBatchs([]*batch.Batch{input}).
					WithBatchCallback(func(int) { childCalls++ }).
					WithEndOfDataCallback(func() { childCalls++ }),
				canPrune: !tt.recursiveInput,
			}
			arg := &Filter{
				FilterExprs:        tt.filterExprs,
				RuntimeFilterExprs: tt.runtimeFilterExprs,
				IsAssert:           tt.isAssert,
			}
			arg.AppendChild(child)
			require.NoError(t, arg.Prepare(proc))

			result, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.Equal(t, tt.wantChildCalls, childCalls)
			if tt.wantStop {
				require.Equal(t, vm.ExecNext, result.Status)
				require.NotNil(t, result.Batch)
				require.Zero(t, result.Batch.RowCount())
				result, err = vm.Exec(arg, proc)
				require.NoError(t, err)
				require.Equal(t, vm.ExecStop, result.Status)
				require.Nil(t, result.Batch)
				require.Equal(t, tt.wantChildCalls, childCalls)

				arg.Reset(proc, false, nil)
				child.Reset(proc, false, nil)
				require.NoError(t, arg.Prepare(proc))
				result, err = vm.Exec(arg, proc)
				require.NoError(t, err)
				require.Equal(t, vm.ExecNext, result.Status)
				require.NotNil(t, result.Batch)
				require.Zero(t, result.Batch.RowCount())
				result, err = vm.Exec(arg, proc)
				require.NoError(t, err)
				require.Equal(t, vm.ExecStop, result.Status)
				require.Nil(t, result.Batch)
				require.Equal(t, tt.wantChildCalls, childCalls)
			} else {
				require.Equal(t, vm.ExecNext, result.Status)
				require.NotNil(t, result.Batch)
				if tt.wantEmpty {
					require.Zero(t, result.Batch.RowCount())
				} else {
					require.NotZero(t, result.Batch.RowCount())
				}
				if tt.recursiveInput {
					require.True(t, result.Batch.Last())
				}
			}

			child.Free(proc, false, nil)
			arg.Free(proc, false, nil)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestAssertFilterFastPath(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	message := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Sval{Sval: "check failed"},
		}},
	}
	assertExpr, err := plan2.BindFuncExprImplByPlanExpr(
		t.Context(),
		"_check_constraint_assert",
		[]*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false), message},
	)
	require.NoError(t, err)

	arg := &Filter{FilterExprs: []*plan.Expr{assertExpr}, IsAssert: true}
	resetChildren(arg, proc)
	require.NoError(t, arg.Prepare(proc))
	_, err = vm.Exec(arg, proc)
	require.ErrorContains(t, err, "check failed")

	for _, child := range arg.Children {
		child.Free(proc, true, err)
	}
	arg.Free(proc, true, err)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestFilterReturnsSelectionOnLaterExecutorError(t *testing.T) {
	tcs := makeTestCases(t)
	tc := tcs[0]
	tcs[1].proc.Free()
	message := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Sval{Sval: "later check failed"},
		}},
	}
	assertExpr, err := plan2.BindFuncExprImplByPlanExpr(
		t.Context(),
		"_check_constraint_assert",
		[]*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false), message},
	)
	require.NoError(t, err)
	tc.arg.FilterExprs = append(tc.arg.FilterExprs, assertExpr)

	for i := 0; i < 100; i++ {
		resetChildren(tc.arg, tc.proc)
		require.NoError(t, tc.arg.Prepare(tc.proc))
		_, err = vm.Exec(tc.arg, tc.proc)
		require.ErrorContains(t, err, "later check failed")
		tc.arg.Reset(tc.proc, true, err)
	}

	for _, child := range tc.arg.Children {
		child.Free(tc.proc, true, err)
	}
	tc.arg.Free(tc.proc, true, err)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestAssertFilterStillAppliesRuntimeFilter(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	assertions := makeCheckConstraintAssertExprs(
		t,
		[]*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)},
	)
	arg := &Filter{
		FilterExprs:        assertions,
		RuntimeFilterExprs: []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false)},
		IsAssert:           true,
	}
	resetChildren(arg, proc)
	require.NoError(t, arg.Prepare(proc))
	result, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Zero(t, result.Batch.RowCount(),
		"runtime filters remain cardinality-changing on ASSERT operators")

	for _, child := range arg.Children {
		child.Free(proc, false, nil)
	}
	arg.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func resetChildren(arg *Filter, proc *process.Process) {
	for _, child := range arg.Children {
		child.Reset(proc, false, nil)
		child.Free(proc, false, nil)
	}
	bat0 := MakeFilterMockBatchs(proc.Mp())
	bat1 := MakeFilterMockBatchs(proc.Mp())
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat0, bat1})
	arg.Children = nil
	arg.AppendChild(op)
}

func makePlan2Int32ConstExprWithType(v int32) *plan.Expr {
	return &plan.Expr{
		Expr: makePlan2Int32ConstExpr(v),
		Typ: plan.Type{
			Id:          int32(types.T_int32),
			NotNullable: true,
		},
	}
}

func makePlan2Int32ConstExpr(v int32) *plan.Expr_Lit {
	return &plan.Expr_Lit{Lit: &plan.Literal{
		Isnull: false,
		Value: &plan.Literal_I32Val{
			I32Val: v,
		},
	}}
}

// new batchs with schema : (a int, b uuid, c varchar, d json, e datetime)
func MakeFilterMockBatchs(mp *mpool.MPool) *batch.Batch {
	bat := batch.NewWithSize(3)

	vecs := make([]*vector.Vector, 3)
	vecs[0] = testutil.MakeInt32Vector([]int32{
		1,
		2,
		3,
		4,
		5,
		6,
		7,
		8,
		9,
		10,
		11,
		12,
		13,
		14,
		15,
		16,
		17,
		18,
		19,
		20,
		21,
		22,
		23,
		24,
		25,
		26,
		27,
		28,
		29,
		30,
	}, nil, mp)
	vecs[1] = testutil.MakeInt32Vector([]int32{
		20,
		21,
		22,
		23,
		24,
		25,
		26,
		27,
		28,
		29,
		30,
		31,
		32,
		33,
		34,
		35,
		36,
		37,
		38,
		39,
		40,
		41,
		42,
		43,
		44,
		45,
		46,
		47,
		48,
		49,
	}, nil, mp)

	vecs[2] = testutil.MakeVarcharVector([]string{
		"xfgj",
		"xasj",
		"xasj",
		"xrtx",
		"xrtx",
		"xghx",
		"xghx",
		"cwhx",
		"cwmn",
		"cwhx",
		"cwmn",
		"cwmn",
		"xgmn",
		"pkhx",
		"prtx",
		"prtx",
		"prtx",
		"xrtx",
		"xrtx",
		"xghx",
		"xghx",
		"xgmn",
		"pkmn",
		"okmn",
		"okmn",
		"pkhx",
		"prtx",
		"prtx",
		"prtx",
		"xrtx",
	},
		nil, mp)
	bat.Vecs = vecs
	bat.SetRowCount(vecs[0].Length())
	return bat
}

func TestIssue18454(t *testing.T) {
	mp := mpool.MustNew("")
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	proc.SetBaseProcessRunningStatus(true)
	newParamForFoldCase2(proc)
	expr := generateFoldCase2()

	executor, err := colexec.NewExpressionExecutorsFromPlanExpressions(proc, colexec.SplitAndExprs([]*plan.Expr{expr}))
	require.NoError(t, err)

	tree, err := colexec.DebugShowExecutor(executor[0])
	require.NoError(t, err)
	t.Log(tree)

	_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
	require.NoError(t, err)

	tree, err = colexec.DebugShowExecutor(executor[0])
	require.NoError(t, err)
	t.Log(tree)

	executor[0].ResetForNextQuery()
	tree, err = colexec.DebugShowExecutor(executor[0])
	require.NoError(t, err)
	t.Log(tree)

	// _, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
	// require.NoError(t, err)
	// executor[0].ResetForNextQuery()

	// tree, err = colexec.DebugShowExecutor(executor[0])
	// require.NoError(t, err)
	// t.Log(tree)
}

func BenchmarkPlanConstandFold1(b *testing.B) {
	mp := mpool.MustNew("test")
	proc := testutil.NewProcessWithOwnedMPool(b, "", mp)
	expr := generateFoldCase1()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filterExpr, err := plan2.ConstantFold(batch.EmptyForConstFoldBatch, plan2.DeepCopyExpr(expr), proc, true, true)
		require.NoError(b, err)
		executor, err := colexec.NewExpressionExecutorsFromPlanExpressions(proc, colexec.SplitAndExprs([]*plan.Expr{filterExpr}))
		require.NoError(b, err)
		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)
	}
}

func BenchmarkExecutorConstandFold1(b *testing.B) {
	mp := mpool.MustNew("")
	proc := testutil.NewProcessWithOwnedMPool(b, "", mp)
	expr := generateFoldCase1()
	proc.SetBaseProcessRunningStatus(true)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		executor, err := colexec.NewExpressionExecutorsFromPlanExpressions(proc, colexec.SplitAndExprs([]*plan.Expr{expr}))
		require.NoError(b, err)
		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)
	}
}

func BenchmarkExecutorConstandFold2_Reuse(b *testing.B) {
	mp := mpool.MustNew("test")
	proc := testutil.NewProcessWithOwnedMPool(b, "", mp)
	proc.SetBaseProcessRunningStatus(true)
	newParamForFoldCase2(proc)
	expr := generateFoldCase2()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		executor, err := colexec.NewExpressionExecutorsFromPlanExpressions(proc, colexec.SplitAndExprs([]*plan.Expr{expr}))
		require.NoError(b, err)
		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)
		executor[0].ResetForNextQuery()

		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)
		executor[0].ResetForNextQuery()

		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)
		executor[0].Free()
	}
}

func BenchmarkExecutorConstandFold2_NoFree(b *testing.B) {
	mp := mpool.MustNew("test")
	proc := testutil.NewProcessWithOwnedMPool(b, "", mp)
	newParamForFoldCase2(proc)
	expr := generateFoldCase2()
	proc.SetBaseProcessRunningStatus(true)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		executor, err := colexec.NewExpressionExecutorsFromPlanExpressions(proc, colexec.SplitAndExprs([]*plan.Expr{expr}))
		require.NoError(b, err)
		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)

		executor, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, colexec.SplitAndExprs([]*plan.Expr{expr}))
		require.NoError(b, err)
		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)

		executor, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, colexec.SplitAndExprs([]*plan.Expr{expr}))
		require.NoError(b, err)
		_, err = executor[0].Eval(proc, newBatch(proc, 1), nil)
		require.NoError(b, err)
	}
}

func newBatch(proc *process.Process, rows int64) []*batch.Batch {
	ts := []types.Type{types.New(types.T_varchar, 65535, 0), types.New(types.T_varchar, 65535, 0)}
	bat := testutil.NewBatch(ts, false, int(rows), proc.Mp())
	pkAttr := make([]string, 2)
	pkAttr[0] = "compound_key_col"
	pkAttr[1] = "val"
	return []*batch.Batch{bat, nil}
}

func newParamForFoldCase2(proc *process.Process) {
	values := []string{"3", "3"}
	rowCount := len(values)
	prepareParams := testutil.NewVector(rowCount, types.New(types.T_text, types.MaxVarcharLen, 0), proc.GetMPool(), false, values)
	proc.SetPrepareParams(prepareParams)
}

// util function to generate expr to test constand fold performance
func generateFoldCase1() *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_bool),
		},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "=",
					Obj:     function.EQUAL,
				},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 65535,
						},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: 0,
								ColPos: 1,
								Name:   "compound_key_col",
							},
						},
					},
					{
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 65535,
						},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{
									ObjName: "serial",
									Obj:     function.SerialFunctionEncodeID,
								},
								Args: []*plan.Expr{
									{
										Typ: plan.Type{
											Id: int32(types.T_int64),
										},
										Expr: &plan.Expr_Lit{
											Lit: &plan.Literal{
												Isnull: false,
												Value: &plan.Literal_I64Val{
													I64Val: 1,
												},
											},
										},
									},
									{
										Typ: plan.Type{
											Id: int32(types.T_int64),
										},
										Expr: &plan.Expr_Lit{
											Lit: &plan.Literal{
												Isnull: false,
												Value: &plan.Literal_I64Val{
													I64Val: 1,
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

// Expr_F(
//
//	Func["="](nargs=2)
//	Expr_Col(bmsql_district.__mo_cpkey_col)	Expr_Selectivity(0)
//	Expr_F(
//		Func["serial"](nargs=2)
//		Expr_F(
//			Func["cast"](nargs=2)
//			Expr_P(1)			Expr_Selectivity(0)
//			Expr_T()			Expr_Selectivity(0)
//		)		Expr_Selectivity(0)
//		Expr_F(
//			Func["cast"](nargs=2)
//			Expr_P(2)			Expr_Selectivity(0)
//			Expr_T()			Expr_Selectivity(0)
//		)		Expr_Selectivity(0)
//	)	Expr_Selectivity(0)
//
// )Expr_Selectivity(0.01)
func generateFoldCase2() *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_bool),
		},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "=",
				},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 65535,
						},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: 0,
								ColPos: 1,
								Name:   "compound_key_col",
							},
						},
					},
					{
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 65535,
						},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{
									ObjName: "serial",
									Obj:     function.SerialFunctionEncodeID,
								},
								Args: []*plan.Expr{
									{
										Typ: plan.Type{
											Id:    int32(types.T_int32),
											Width: 32,
											Scale: -1,
										},
										Expr: &plan.Expr_F{
											F: &plan.Function{
												Func: &plan.ObjectRef{
													ObjName: "cast",
													Obj:     function.CastFunctionEncodeID,
												},
												Args: []*plan.Expr{
													{
														Typ: plan.Type{
															Id: int32(types.T_text),
														},
														Expr: &plan.Expr_P{
															P: &plan.ParamRef{
																Pos: 0,
															},
														},
													},
													{
														Typ: plan.Type{
															Id:    int32(types.T_int32),
															Width: 32,
															Scale: -1,
														},
														Expr: &plan.Expr_T{},
													},
												},
											},
										},
									},
									{
										Typ: plan.Type{
											Id:    int32(types.T_int32),
											Width: 32,
											Scale: -1,
										},
										Expr: &plan.Expr_F{
											F: &plan.Function{
												Func: &plan.ObjectRef{
													ObjName: "cast",
													Obj:     function.CastFunctionEncodeID,
												},
												Args: []*plan.Expr{
													{
														Typ: plan.Type{
															Id: int32(types.T_text),
														},
														Expr: &plan.Expr_P{
															P: &plan.ParamRef{
																Pos: 1,
															},
														},
													},
													{
														Typ: plan.Type{
															Id:    int32(types.T_int32),
															Width: 32,
															Scale: -1,
														},
														Expr: &plan.Expr_T{},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

func TestConstantTranspose(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Equal(t, int64(0), mp.CurrNB()) }()

	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	int32Type := types.T_int32.ToType()
	boolType := types.T_bool.ToType()

	fr, _ := function.GetFunctionByName(proc.Ctx, "=", []types.Type{int32Type, int32Type})
	fid := fr.GetEncodedOverloadID()

	makeConstExpr := func(val int32) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{
				Id:          int32(types.T_int32),
				NotNullable: true,
			},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Isnull: false,
					Value:  &plan.Literal_I32Val{I32Val: val},
				},
			},
		}
	}

	makeAddExpr := func(left, right *plan.Expr) *plan.Expr {
		expr, _ := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "+", []*plan.Expr{left, right})
		return expr
	}

	makeSubExpr := func(left, right *plan.Expr) *plan.Expr {
		expr, _ := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "-", []*plan.Expr{left, right})
		return expr
	}

	colExpr := &plan.Expr{
		Typ: plan2.MakePlan2Type(&int32Type),
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0},
		},
	}

	tests := []struct {
		name   string
		input  *plan.Expr
		expect *plan.Expr
	}{
		{
			name: "simple-const-right",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeConstExpr(42),
						},
					},
				},
			},
			expect: nil,
		},
		{
			name: "complex-expr",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							makeAddExpr(
								colExpr,
								makeConstExpr(10),
							),
							makeConstExpr(42),
						},
					},
				},
			},
			expect: nil,
		},
		{
			name: "only-swap-already-simple",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							makeConstExpr(100),
							colExpr,
						},
					},
				},
			},
			expect: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeConstExpr(100),
						},
					},
				},
			},
		},
		{
			name: "complex-expression-with-multiple-ops",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							makeConstExpr(-1),
							makeAddExpr(
								makeAddExpr(
									makeAddExpr(
										makeAddExpr(
											makeConstExpr(-8),
											makeConstExpr(2),
										),
										colExpr,
									),
									makeConstExpr(-1),
								),
								makeConstExpr(5),
							),
						},
					},
				},
			},
			expect: nil,
		},
		{
			name: "multiple-constants-in-both-sides",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							makeAddExpr(
								colExpr,
								makeConstExpr(10),
							),
							makeAddExpr(
								makeConstExpr(5),
								makeConstExpr(5),
							),
						},
					},
				},
			},
			expect: nil,
		},
		{
			name: "nested-expressions",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							makeAddExpr(
								makeAddExpr(
									makeConstExpr(100),
									colExpr,
								),
								makeConstExpr(50),
							),
							makeConstExpr(200),
						},
					},
				},
			},
			expect: nil,
		},
		{
			name: "unsupported-expression",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "*", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeConstExpr(5),
						},
					},
				},
			},
			expect: nil,
		},
		{
			name: "more-complex-expression-with-multiple-operations",
			input: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							makeConstExpr(2),
							makeAddExpr(
								makeSubExpr(
									makeAddExpr(
										makeAddExpr(
											makeAddExpr(
												makeSubExpr(
													makeAddExpr(
														makeConstExpr(-9),
														makeConstExpr(8),
													),
													makeConstExpr(7),
												),
												makeConstExpr(6),
											),
											makeConstExpr(2),
										),
										colExpr,
									),
									makeConstExpr(1),
								),
								makeConstExpr(5),
							),
						},
					},
				},
			},
			expect: nil,
		},
	}

	bind := func(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
		t.Helper()
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, name, args)
		require.NoError(t, err)
		return expr
	}
	param := &plan.Expr{Typ: colExpr.Typ, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	for _, tc := range []struct{ op, inverse string }{{"<", ">"}, {"<=", ">="}, {">", "<"}, {">=", "<="}} {
		t.Run("native_range_"+tc.op, func(t *testing.T) {
			input := bind(t, tc.op, param, colExpr)
			result, err := plan2.ConstantTranspose(input, proc)
			require.NoError(t, err)
			require.Equal(t, bind(t, tc.inverse, colExpr, param), result)
			require.Equal(t, tc.op, input.GetF().Func.ObjName, "input must stay unchanged")
			again, err := plan2.ConstantTranspose(result, proc)
			require.NoError(t, err)
			require.Same(t, result, again, "normal form needs no replacement")
		})
	}
	t.Run("native_range_nested_boolean", func(t *testing.T) {
		equality := bind(t, "=", colExpr, makeConstExpr(42))
		input := bind(t, "or", equality, bind(t, "and", bind(t, "<=", param, colExpr), equality))
		before := plan2.DeepCopyExpr(input)
		result, err := plan2.ConstantTranspose(input, proc)
		require.NoError(t, err)
		require.Equal(t, bind(t, "or", equality, bind(t, "and", bind(t, ">=", colExpr, param), equality)), result)
		require.Equal(t, before, input, "Boolean children may be shared")
	})
	t.Run("boolean_direction_preserves_float_arithmetic", func(t *testing.T) {
		floatType := types.T_float64.ToType()
		col := &plan.Expr{Typ: plan2.MakePlan2Type(&floatType), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
		one := plan2.MakePlan2Float64ConstExprWithType(1)
		two := plan2.MakePlan2Float64ConstExprWithType(2)
		input := bind(t, "or", bind(t, "=", bind(t, "+", col, one), one), bind(t, "<=", two, col))
		before := plan2.DeepCopyExpr(input)
		result, err := plan2.ConstantTranspose(input, proc)
		require.NoError(t, err)
		require.Equal(t, before, input)
		require.Equal(t, ">=", result.GetF().Args[1].GetF().Func.ObjName)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(floatType, mp)
		defer bat.Clean(mp)
		for i, value := range []float64{1e-17, 2, 0, 0} {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, i == 3, mp))
		}
		bat.SetRowCount(4)
		for _, expr := range []*plan.Expr{before, result} {
			func() {
				executor, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer executor.Free()
				values, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
				require.NoError(t, err)
				require.Equal(t, []bool{true, true, true}, vector.MustFixedColWithTypeCheck[bool](values)[:3])
				require.True(t, values.GetNulls().Contains(3))
			}()
		}
	})
	target := &plan.Expr{Typ: colExpr.Typ, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
	wideParam := plan2.DeepCopyExpr(param)
	wideParam.Typ.Id = int32(types.T_int64)
	for _, peer := range []*plan.Expr{makeConstExpr(42), bind(t, "cast", makeAddExpr(makeConstExpr(40), makeConstExpr(2)), target), bind(t, "cast", wideParam, target)} {
		input := bind(t, "<=", peer, colExpr)
		result, err := plan2.ConstantTranspose(input, proc)
		require.NoError(t, err)
		require.Equal(t, bind(t, ">=", colExpr, peer), result, "peer domain must stay executable")
	}
	t.Run("widened_arithmetic_keeps_column_cast", func(t *testing.T) {
		peer := makeAddExpr(makeConstExpr(40), makeConstExpr(2))
		require.Equal(t, int32(types.T_int64), peer.Typ.Id)
		input := bind(t, "<=", peer, colExpr)
		require.Equal(t, "cast", input.GetF().Args[1].GetF().Func.ObjName)
		before := plan2.DeepCopyExpr(input)
		result, err := plan2.ConstantTranspose(input, proc)
		require.NoError(t, err)
		require.Same(t, input, result, "a widened comparison has no bare column to transpose")
		require.Equal(t, before, input)
	})

	// Equality direction must preserve typed NULL and executable parameter/cast domains.
	nullPeer := makeConstExpr(0)
	nullPeer.GetLit().Isnull = true
	for _, peer := range []*plan.Expr{param, nullPeer, bind(t, "cast", wideParam, target)} {
		input := bind(t, "=", peer, colExpr)
		before := plan2.DeepCopyExpr(input)
		result, err := plan2.ConstantTranspose(input, proc)
		require.NoError(t, err)
		require.Equal(t, bind(t, "=", colExpr, peer), result)
		require.Equal(t, before, input)
		again, err := plan2.ConstantTranspose(result, proc)
		require.NoError(t, err)
		require.Same(t, result, again)
	}
	volatile := bind(t, "cast", bind(t, "rand"), target)
	wrappedCol := bind(t, "cast", colExpr, &plan.Expr{Typ: wideParam.Typ, Expr: &plan.Expr_T{T: &plan.TargetType{}}})
	for _, input := range []*plan.Expr{bind(t, "<=", volatile, colExpr), bind(t, "<=", colExpr, colExpr), bind(t, "<=", wideParam, wrappedCol)} {
		result, err := plan2.ConstantTranspose(input, proc)
		require.NoError(t, err)
		require.Same(t, input, result, "only scan-invariant peers beside bare columns qualify")
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := plan2.DeepCopyExpr(tt.input)

			result, err := plan2.ConstantTranspose(input, proc)
			require.NoError(t, err)

			if tt.expect == nil {
				require.Equal(t, tt.input.ExprString(), result.ExprString())
			} else {
				require.Equal(t, tt.expect.ExprString(), result.ExprString())
			}
		})
	}
}
