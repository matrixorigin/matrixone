// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dependent

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// The same comparison must produce the same rows under batch demand and
// single-row demand. NULL filters reject, NULL payloads survive projection.
func TestDependentProjectionDemand(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, t.Name(), mpool.MustNewZero())
	defer proc.Free()
	mp := proc.Mp()
	typ := types.T_int32.ToType()
	arg := vector.NewVec(typ, mp)
	defer arg.Free(mp)
	require.NoError(t, vector.AppendFixed(arg, int32(2), false, mp))
	child, err := proc.NewDependentProcess(1, []*vector.Vector{arg}, 1)
	require.NoError(t, err)
	defer child.CloseDependentProcess()
	budget, err := child.GetExecutionResourceBudget()
	require.NoError(t, err)
	input := batch.NewWithSize(2)
	defer input.Clean(mp)
	for i := range input.Vecs {
		input.Vecs[i] = vector.NewVec(typ, mp)
	}
	require.NoError(t, vector.AppendFixedList(input.Vecs[0], []int32{1, 3, 4, 5}, []bool{false, false, true, false}, mp))
	require.NoError(t, vector.AppendFixedList(input.Vecs[1], []int32{10, 30, 40, 50}, []bool{false, false, false, true}, mp))
	input.SetRowCount(4)
	pt := plan.Type{Id: int32(types.T_int32)}
	col := func(i int32) *plan.Expr {
		return &plan.Expr{Typ: pt, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: i}}}
	}
	slot := &plan.Expr{Typ: pt, Expr: &plan.Expr_Slot{Slot: &plan.CorrelationSlot{ProgramId: 1}}}
	fn, err := function.GetFunctionByName(proc.Ctx, ">", []types.Type{typ, typ})
	require.NoError(t, err)
	pred := &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: ">"}, Args: []*plan.Expr{col(0), slot}}}}
	nt := &nodeTemplate{node: &plan.Node{NodeType: plan.Node_FILTER, FilterList: []*plan.Expr{pred}, ProjectList: []*plan.Expr{col(1)}}}
	require.NoError(t, nt.compileExpressions(proc.Ctx, []*plan.Expr{pred, nt.node.ProjectList[0]}))
	before := budget.Used()
	for _, limit := range []int{1, 8192} {
		r := &region{template: &regionTemplate{owner: 1}, execution: &Execution{allocation: mp}, proc: child, budget: budget}
		c := &cursor{region: r, template: nt, input: input, eof: true}
		r.cursors = []*cursor{c}
		var rows []int32
		for {
			task := &pullTask{cursor: c, maxRows: limit}
			require.NoError(t, vm.RunContinuation(child.Ctx, budget, task, nil))
			if task.result == nil {
				break
			}
			require.LessOrEqual(t, task.result.RowCount(), limit)
			v := task.result.Vecs[0]
			for i := 0; i < v.Length(); i++ {
				if v.IsNull(uint64(i)) {
					rows = append(rows, -1)
				} else {
					rows = append(rows, vector.GetFixedAtNoTypeCheck[int32](v, i))
				}
			}
		}
		require.Equal(t, []int32{30, -1}, rows)
		require.NoError(t, r.close(nil))
		require.Equal(t, before, budget.Used())
	}
}
