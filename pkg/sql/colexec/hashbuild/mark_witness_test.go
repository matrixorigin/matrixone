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

package hashbuild

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func makeMarkWitnessInt64Batch(t *testing.T, mp *mpool.MPool, vals []int64, nulls []bool) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	for i, v := range vals {
		isNull := len(nulls) > i && nulls[i]
		require.NoError(t, vector.AppendFixed(vec, v, isNull, mp))
	}
	bat.Vecs[0] = vec
	bat.SetRowCount(len(vals))
	return bat
}

func makeMarkWitnessEqExpr(t *testing.T, target int64) *plan.Expr {
	t.Helper()
	colExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0},
		},
	}
	constExpr := plan2.MakePlan2Int64ConstExprWithType(target)
	expr, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "=", []*plan.Expr{constExpr, colExpr})
	require.NoError(t, err)
	return expr
}

func TestHashBuildMarkWitnessEarlyStopAndThreeValuedLogic(t *testing.T) {
	t.Run("stops on first TRUE batch and skips remaining batches", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		proc.SetMessageBoard(message.NewMessageBoard())

		b1 := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{1, 2}, []bool{true, false})
		b2 := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{3}, nil)
		b3 := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{4}, nil)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b1, b2, b3})

		hb := NewArgument()
		defer hb.Release()
		hb.NeedBatches = true
		hb.NeedHashMap = false
		hb.JoinMapTag = 1
		hb.JoinMapRefCnt = 1
		hb.MarkWitnessCond = makeMarkWitnessEqExpr(t, 3)
		require.NoError(t, hb.SetAllocationAccount(newTestAllocationAccount(t)))
		hb.AppendChild(child)

		require.NoError(t, hb.Prepare(proc))
		res, err := vm.Exec(hb, proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecStop, res.Status)

		// b1 (NULL, 2 -> false) and b2 (3 -> TRUE) were read; b3 was never pulled.
		require.Equal(t, int64(3), int64(hb.ctr.hashmapBuilder.InputBatchRowCount))

		jm, err := message.ReceiveJoinMap(1, false, 0, proc.GetMessageBoard(), proc.Ctx)
		require.NoError(t, err)
		require.NotNil(t, jm)
		jm.Free()

		hb.Reset(proc, false, nil)
		hb.Free(proc, false, nil)
		colexec.FreeMockChildren(hb)
	})

	t.Run("continues through FALSE and NULL to EOF when no TRUE exists", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		proc.SetMessageBoard(message.NewMessageBoard())

		b1 := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{0, 2}, []bool{true, false})
		b2 := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{5}, nil)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b1, b2})

		hb := NewArgument()
		defer hb.Release()
		hb.NeedBatches = true
		hb.NeedHashMap = false
		hb.JoinMapTag = 2
		hb.JoinMapRefCnt = 1
		hb.MarkWitnessCond = makeMarkWitnessEqExpr(t, 99)
		require.NoError(t, hb.SetAllocationAccount(newTestAllocationAccount(t)))
		hb.AppendChild(child)

		// Run twice to verify Reset/Prepare reuse.
		for run := 0; run < 2; run++ {
			require.NoError(t, hb.Prepare(proc))
			res, err := vm.Exec(hb, proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, res.Status)
			require.Equal(t, 3, hb.ctr.hashmapBuilder.InputBatchRowCount)

			jm, err := message.ReceiveJoinMap(2, false, 0, proc.GetMessageBoard(), proc.Ctx)
			require.NoError(t, err)
			require.NotNil(t, jm)
			jm.Free()

			hb.Reset(proc, false, nil)
			proc.GetMessageBoard().Reset()
			child.WithBatchs([]*batch.Batch{
				makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{0, 2}, []bool{true, false}),
				makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{5}, nil),
			})
		}

		hb.Free(proc, false, nil)
		colexec.FreeMockChildren(hb)
	})

	t.Run("evaluateMarkWitness handles const bool, const null, empty batch, and eval error fallback", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		proc.SetMessageBoard(message.NewMessageBoard())

		b := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{1}, nil)
		defer b.Clean(proc.Mp())

		// Const TRUE
		trueExec, err := colexec.NewExpressionExecutor(proc, plan2.MakePlan2BoolConstExprWithType(true))
		require.NoError(t, err)
		found, err := evaluateMarkWitness(proc, trueExec, b)
		require.NoError(t, err)
		require.True(t, found)
		trueExec.Free()

		// Const FALSE
		falseExec, err := colexec.NewExpressionExecutor(proc, plan2.MakePlan2BoolConstExprWithType(false))
		require.NoError(t, err)
		found, err = evaluateMarkWitness(proc, falseExec, b)
		require.NoError(t, err)
		require.False(t, found)
		falseExec.Free()

		// Const NULL
		nullExec, err := colexec.NewExpressionExecutor(proc, &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		})
		require.NoError(t, err)
		found, err = evaluateMarkWitness(proc, nullExec, b)
		require.NoError(t, err)
		require.False(t, found)
		nullExec.Free()

		// Empty batch
		found, err = evaluateMarkWitness(proc, nil, batch.EmptyBatch)
		require.NoError(t, err)
		require.False(t, found)

		// Eval error fallback in build() when not canceled: abandons early stop without erroring
		colExpr := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}},
		}
		badStr := plan2.MakePlan2StringConstExprWithType("not_an_int")
		castBad, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "cast", []*plan.Expr{
			badStr,
			{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		})
		require.NoError(t, err)
		eqBad, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "=", []*plan.Expr{colExpr, castBad})
		require.NoError(t, err)

		b1 := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{1}, nil)
		b2 := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{2}, nil)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b1, b2})

		hb := NewArgument()
		defer hb.Release()
		hb.NeedBatches = true
		hb.NeedHashMap = false
		hb.JoinMapTag = 3
		hb.JoinMapRefCnt = 1
		hb.MarkWitnessCond = eqBad
		require.NoError(t, hb.SetAllocationAccount(newTestAllocationAccount(t)))
		hb.AppendChild(child)
		require.NoError(t, hb.Prepare(proc))

		res, err := vm.Exec(hb, proc)
		require.NoError(t, err, "eval error when not canceled must fall back to full build")
		require.Equal(t, vm.ExecStop, res.Status)
		require.Equal(t, 2, hb.ctr.hashmapBuilder.InputBatchRowCount)

		jm, err := message.ReceiveJoinMap(3, false, 0, proc.GetMessageBoard(), proc.Ctx)
		require.NoError(t, err)
		require.NotNil(t, jm)
		jm.Free()
		hb.Reset(proc, false, nil)
		hb.Free(proc, false, nil)
		colexec.FreeMockChildren(hb)

		// Eval error when canceled still propagates cancellation error
		procCancel := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		procCancel.SetMessageBoard(message.NewMessageBoard())
		procCancel.BuildPipelineContext(procCancel.GetTopContext())
		cancelChild := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			makeMarkWitnessInt64Batch(t, procCancel.Mp(), []int64{1}, nil),
		})
		hbCancel := NewArgument()
		defer hbCancel.Release()
		hbCancel.NeedBatches = true
		hbCancel.NeedHashMap = false
		hbCancel.JoinMapTag = 4
		hbCancel.JoinMapRefCnt = 1
		hbCancel.MarkWitnessCond = eqBad
		require.NoError(t, hbCancel.SetAllocationAccount(newTestAllocationAccount(t)))
		hbCancel.AppendChild(cancelChild)
		require.NoError(t, hbCancel.Prepare(procCancel))
		procCancel.Cancel(context.Canceled)
		_, cancelErr := vm.Exec(hbCancel, procCancel)
		require.Error(t, cancelErr)
		hbCancel.Reset(procCancel, true, cancelErr)
		hbCancel.Free(procCancel, true, cancelErr)
		colexec.FreeMockChildren(hbCancel)
	})
}

// Only LoopJoin owns diagnostics for rows that actually reach the probe.
// Evaluating the same predicate while building must not issue warnings,
// even if there are no probe rows at all.
func TestMarkWitnessDoesNotPublishWarnings(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
	proc.SetBaseProcessRunningStatus(true)
	proc.GetSessionInfo().SqlMode = "ERROR_FOR_DIVISION_BY_ZERO"
	sink := &process.WarningProbe{}
	proc.WarningSink = sink
	one := plan2.MakePlan2Int64ConstExprWithType(1)
	col := &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	div, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "div", []*plan.Expr{one, col})
	require.NoError(t, err)
	cond, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "=", []*plan.Expr{one, div})
	require.NoError(t, err)
	bat := makeMarkWitnessInt64Batch(t, proc.Mp(), []int64{0, 1}, nil)
	hb := NewArgument()
	defer hb.Release()
	hb.NeedBatches = true
	hb.JoinMapTag, hb.JoinMapRefCnt = 1, 1
	hb.MarkWitnessCond = cond
	hb.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	defer colexec.FreeMockChildren(hb)
	require.NoError(t, hb.SetAllocationAccount(newTestAllocationAccount(t)))
	require.NoError(t, hb.Prepare(proc))
	defer hb.Free(proc, false, nil)
	defer hb.Reset(proc, false, nil)
	_, err = vm.Exec(hb, proc)
	require.NoError(t, err)
	jm, err := message.ReceiveJoinMap(1, false, 0, proc.GetMessageBoard(), proc.Ctx)
	require.NoError(t, err)
	require.NotNil(t, jm)
	jm.Free()
	require.False(t, sink.Warned(), "speculative evaluation leaked a statement warning")
	exec, err := colexec.NewExpressionExecutor(proc, cond)
	require.NoError(t, err)
	defer exec.Free()
	_, err = exec.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.True(t, sink.Warned(), "the same expression must warn when actually evaluated")
}
