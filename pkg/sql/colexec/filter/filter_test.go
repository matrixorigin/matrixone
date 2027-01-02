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

func TestFilter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bounded bool
		rows    int
	}{
		{"a > 10", false, 20},
		{"a > 10 and b < 40", true, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { mpool.DeleteMPool(mp) })
			proc := testutil.NewProcessWithMPool(t, "", mp)
			arg := &Filter{}
			defer func() {
				for _, child := range arg.Children {
					child.Reset(proc, false, nil)
					child.Free(proc, false, nil)
				}
				arg.Reset(proc, false, nil)
				arg.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, mp.CurrNB())
				require.Zero(t, mp.OnHeapCurrNB())
			}()
			comparison := func(op, name string, pos, value int32) *plan.Expr {
				integer := types.T_int32.ToType()
				boolean := types.T_bool.ToType()
				fn, err := function.GetFunctionByName(proc.Ctx, op, []types.Type{integer, integer})
				require.NoError(t, err)
				return plan.NewFuncExpr(plan2.MakePlan2Type(&boolean), &plan.ObjectRef{ObjName: op, Obj: fn.GetEncodedOverloadID()},
					plan.NewColExpr(plan2.MakePlan2Type(&integer), 0, pos, name), plan2.MakePlan2Int32ConstExprWithType(value))
			}
			arg.FilterExprs = []*plan.Expr{comparison(">", "a", 0, 10)}
			if tc.bounded {
				arg.FilterExprs = append(arg.FilterExprs, comparison("<", "b", 1, 40))
			}
			checkBatch := func() {
				t.Helper()
				res, err := vm.Exec(arg, proc)
				require.NoError(t, err)
				require.NotNil(t, res.Batch)
				require.Equal(t, tc.rows, res.Batch.RowCount())
				for i := 0; i < tc.rows; i++ {
					require.Equal(t, int32(i+11), vector.GetFixedAtWithTypeCheck[int32](res.Batch.Vecs[0], i))
					require.Equal(t, int32(i+30), vector.GetFixedAtWithTypeCheck[int32](res.Batch.Vecs[1], i))
				}
			}
			resetChildren(arg, proc)
			require.NoError(t, arg.Prepare(proc))
			checkBatch()
			checkBatch()
			end, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.Nil(t, end.Batch)

			arg.Reset(proc, false, nil)
			resetChildren(arg, proc)
			require.NoError(t, arg.Prepare(proc))
			checkBatch()
		})
	}
}

func resetChildren(arg *Filter, proc *process.Process) {
	for _, child := range arg.Children {
		child.Reset(proc, false, nil)
		child.Free(proc, false, nil)
	}
	bat0 := makeFilterBatch(proc.Mp())
	bat1 := makeFilterBatch(proc.Mp())
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat0, bat1})
	arg.Children = nil
	arg.AppendChild(op)
}

func makeFilterBatch(mp *mpool.MPool) *batch.Batch {
	bat := batch.New([]string{"a", "b", "c"})
	a, b := make([]int32, 30), make([]int32, 30)
	for i := range a {
		a[i], b[i] = int32(i+1), int32(i+20)
	}
	bat.Vecs[0] = testutil.MakeInt32Vector(a, nil, mp)
	bat.Vecs[1] = testutil.MakeInt32Vector(b, nil, mp)
	bat.Vecs[2] = testutil.MakeVarcharVector([]string{
		"xfgj", "xasj", "xasj", "xrtx", "xrtx", "xghx", "xghx", "cwhx", "cwmn", "cwhx",
		"cwmn", "cwmn", "xgmn", "pkhx", "prtx", "prtx", "prtx", "xrtx", "xrtx", "xghx",
		"xghx", "xgmn", "pkmn", "okmn", "okmn", "pkhx", "prtx", "prtx", "prtx", "xrtx",
	}, nil, mp)
	bat.SetRowCount(len(a))
	return bat
}

func TestIssue18454(t *testing.T) {
	mp := mpool.MustNew("")
	proc := testutil.NewProcessWithMPool(t, "", mp)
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
	proc := testutil.NewProcessWithMPool(b, "", mp)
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
	proc := testutil.NewProcessWithMPool(b, "", mp)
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
	proc := testutil.NewProcessWithMPool(b, "", mp)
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
	proc := testutil.NewProcessWithMPool(b, "", mp)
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
	bat.SetAttributes(pkAttr)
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
	return plan.NewFuncExpr(plan.Type{Id: int32(types.T_bool)}, &plan.ObjectRef{ObjName: "=", Obj: function.EQUAL},
		plan.NewColExpr(plan.Type{Id: int32(types.T_varchar), Width: 65535}, 0, 1, "compound_key_col"),
		plan.NewFuncExpr(
			plan.Type{Id: int32(types.T_varchar), Width: 65535},
			&plan.ObjectRef{ObjName: "serial", Obj: function.SerialFunctionEncodeID},
			plan.NewLiteralExpr(
				plan.Type{Id: int32(types.T_int64)},
				&plan.Literal{Isnull: false, Value: &plan.Literal_I64Val{I64Val: 1}},
			),
			plan.NewLiteralExpr(
				plan.Type{Id: int32(types.T_int64)},
				&plan.Literal{Isnull: false, Value: &plan.Literal_I64Val{I64Val: 1}},
			),
		),
	)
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
	return plan.NewFuncExpr(plan.Type{Id: int32(types.T_bool)}, &plan.ObjectRef{ObjName: "="},
		plan.NewColExpr(plan.Type{Id: int32(types.T_varchar), Width: 65535}, 0, 1, "compound_key_col"),
		plan.NewFuncExpr(
			plan.Type{Id: int32(types.T_varchar), Width: 65535},
			&plan.ObjectRef{ObjName: "serial", Obj: function.SerialFunctionEncodeID},
			plan.NewFuncExpr(
				plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1},
				&plan.ObjectRef{ObjName: "cast", Obj: function.CastFunctionEncodeID},
				&plan.Expr{
					Typ: plan.Type{
						Id: int32(types.T_text),
					},
					Expr: &plan.Expr_P{
						P: &plan.ParamRef{
							Pos: 0,
						},
					},
				},
				&plan.Expr{
					Typ: plan.Type{
						Id:    int32(types.T_int32),
						Width: 32,
						Scale: -1,
					},
					Expr: &plan.Expr_T{},
				},
			),
			plan.NewFuncExpr(
				plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1},
				&plan.ObjectRef{ObjName: "cast", Obj: function.CastFunctionEncodeID},
				&plan.Expr{
					Typ: plan.Type{
						Id: int32(types.T_text),
					},
					Expr: &plan.Expr_P{
						P: &plan.ParamRef{
							Pos: 1,
						},
					},
				},
				&plan.Expr{
					Typ: plan.Type{
						Id:    int32(types.T_int32),
						Width: 32,
						Scale: -1,
					},
					Expr: &plan.Expr_T{},
				},
			),
		),
	)
}

func TestConstantTranspose(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	defer func() { require.Equal(t, int64(0), mp.CurrNB()) }()

	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	int32Type := types.T_int32.ToType()
	boolType := types.T_bool.ToType()

	fr, err := function.GetFunctionByName(proc.Ctx, "=", []types.Type{int32Type, int32Type})
	require.NoError(t, err)
	fid := fr.GetEncodedOverloadID()

	makeConstExpr := plan2.MakePlan2Int32ConstExprWithType
	makeAddExpr := func(left, right *plan.Expr) *plan.Expr {
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "+", []*plan.Expr{left, right})
		require.NoError(t, err)
		return expr
	}

	makeSubExpr := func(left, right *plan.Expr) *plan.Expr {
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "-", []*plan.Expr{left, right})
		require.NoError(t, err)
		return expr
	}

	colExpr := plan.NewColExpr(plan2.MakePlan2Type(&int32Type), 0, 0, "")

	tests := []struct {
		name   string
		input  *plan.Expr
		expect *plan.Expr
	}{
		{
			name: "simple-const-right",
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "=", Obj: fid},
				colExpr,
				makeConstExpr(42),
			),
			expect: nil,
		},
		{
			name: "complex-expr",
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "=", Obj: fid},
				makeAddExpr(colExpr, makeConstExpr(10)),
				makeConstExpr(42),
			),
			expect: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeSubExpr(
								makeConstExpr(42),
								makeConstExpr(10),
							),
						},
					},
				},
			},
		},
		{
			name: "only-swap-already-simple",
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "=", Obj: fid},
				makeConstExpr(100),
				colExpr,
			),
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
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "=", Obj: fid},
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
			),
			expect: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeSubExpr(
								makeSubExpr(
									makeSubExpr(
										makeConstExpr(-1),
										makeConstExpr(5),
									),
									makeConstExpr(-1),
								),
								makeAddExpr(
									makeConstExpr(-8),
									makeConstExpr(2),
								),
							),
						},
					},
				},
			},
		},
		{
			name: "multiple-constants-in-both-sides",
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "=", Obj: fid},
				makeAddExpr(colExpr, makeConstExpr(10)),
				makeAddExpr(makeConstExpr(5), makeConstExpr(5)),
			),
			expect: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeSubExpr(
								makeAddExpr(
									makeConstExpr(5),
									makeConstExpr(5),
								),
								makeConstExpr(10),
							),
						},
					},
				},
			},
		},
		{
			name: "nested-expressions",
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "=", Obj: fid},
				makeAddExpr(makeAddExpr(makeConstExpr(100), colExpr), makeConstExpr(50)),
				makeConstExpr(200),
			),
			expect: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeSubExpr(
								makeSubExpr(
									makeConstExpr(200),
									makeConstExpr(50),
								),
								makeConstExpr(100),
							),
						},
					},
				},
			},
		},
		{
			name: "unsupported-expression",
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "*", Obj: fid},
				colExpr,
				makeConstExpr(5),
			),
			expect: nil,
		},
		{
			name: "more-complex-expression-with-multiple-operations",
			input: plan.NewFuncExpr(plan2.MakePlan2Type(&boolType), &plan.ObjectRef{ObjName: "=", Obj: fid},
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
			),
			expect: &plan.Expr{
				Typ: plan2.MakePlan2Type(&boolType),
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "=", Obj: fid},
						Args: []*plan.Expr{
							colExpr,
							makeSubExpr(
								makeAddExpr(
									makeSubExpr(
										makeConstExpr(2),
										makeConstExpr(5),
									),
									makeConstExpr(1),
								),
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
							),
						},
					},
				},
			},
		},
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
