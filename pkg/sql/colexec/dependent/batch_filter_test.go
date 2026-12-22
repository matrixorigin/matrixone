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

func filterType(oid types.T) plan.Type { return plan.Type{Id: int32(oid)} }

func filterCol(oid types.T, pos int32) *plan.Expr {
	return &plan.Expr{Typ: filterType(oid), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
}

func filterSlot(oid types.T) *plan.Expr {
	return &plan.Expr{Typ: filterType(oid), Expr: &plan.Expr_Slot{Slot: &plan.CorrelationSlot{ProgramId: 1}}}
}

func filterInt64(v int64) *plan.Expr {
	return &plan.Expr{Typ: filterType(types.T_int64), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}}}
}

func filterFunc(t *testing.T, name string, ret types.T, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	argTypes := make([]types.Type, len(args))
	for i, arg := range args {
		argTypes[i] = types.T(arg.Typ.Id).ToType()
	}
	fn, err := function.GetFunctionByName(t.Context(), name, argTypes)
	require.NoError(t, err)
	return &plan.Expr{Typ: filterType(ret), Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: name}, Args: args}}}
}

func filterCast(t *testing.T, expr *plan.Expr, to types.T) *plan.Expr {
	return filterFunc(t, "cast", to, expr, &plan.Expr{Typ: filterType(to), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
}

func TestCanFilterBatch(t *testing.T) {
	col, slot := filterCol(types.T_int64, 0), filterSlot(types.T_int64)
	narrow := filterCol(types.T_int32, 1)
	compare := func(name string, args ...*plan.Expr) *plan.Expr { return filterFunc(t, name, types.T_bool, args...) }
	memo := compare("<=", col, filterInt64(1))
	memo.AuxId = -1
	other := filterCol(types.T_int64, 0)
	other.GetCol().RelPos = 1
	for _, tc := range []struct {
		name   string
		filter *plan.Expr
		want   bool
	}{
		{"column and captured value", compare("<=", col, slot), true},
		{"captured value first", compare(">", slot, col), true},
		{"column and constant", compare("=", col, filterInt64(1)), true},
		{"two columns", compare("<", col, filterCol(types.T_int64, 2)), true},
		{"widening cast", compare("<=", filterCast(t, narrow, types.T_int64), slot), true},
		{"conjunction", compare("and", compare(">=", col, slot), compare("<=", col, filterInt64(9))), true},
		{"narrowing cast", compare("=", filterCast(t, col, types.T_int32), filterCol(types.T_int32, 1)), false},
		{"signed to unsigned", compare("=", filterCast(t, narrow, types.T_uint64), filterCol(types.T_uint64, 2)), false},
		{"arithmetic", compare("<=", col, filterFunc(t, "+", types.T_int64, slot, filterInt64(5))), false},
		{"conjunction with arithmetic", compare("and", compare(">=", col, slot), compare("<=", col, filterFunc(t, "+", types.T_int64, slot, filterInt64(5)))), false},
		{"disjunction", compare("or", compare(">=", col, slot), compare("<=", col, filterInt64(9))), false},
		{"no input column", compare("=", slot, filterInt64(1)), false},
		{"shared result", memo, false},
		{"other relation", compare("=", other, slot), false},
		{"strings", compare("=", filterCol(types.T_varchar, 0), filterCol(types.T_varchar, 1)), false},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, canFilterBatch(tc.filter)) })
	}
	require.True(t, integerContains(types.T_int64, types.T_uint32))
	require.False(t, integerContains(types.T_int64, types.T_uint64))
	require.False(t, integerContains(types.T_uint64, types.T_int32))
}

// Filters must keep the same rows for whole batches and for single rows, in
// the outer query and in a subprogram.
func TestBatchFiltersMatchRowFilters(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, t.Name(), mpool.MustNewZero())
	defer proc.Free()
	mp := proc.Mp()
	arg := vector.NewVec(types.T_int64.ToType(), mp)
	defer arg.Free(mp)
	require.NoError(t, vector.AppendFixed(arg, int64(3), false, mp))
	child, err := proc.NewDependentProcess(1, []*vector.Vector{arg}, 1)
	require.NoError(t, err)
	defer child.CloseDependentProcess()
	budget, err := child.GetExecutionResourceBudget()
	require.NoError(t, err)

	input := batch.NewWithSize(3)
	defer input.Clean(mp)
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(input.Vecs[0], []int64{1, 2, 3, 4, 5, 6}, []bool{false, false, false, true, false, false}, mp))
	input.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(input.Vecs[1], []int32{6, 5, 4, 3, 2, 1}, []bool{false, false, false, false, true, false}, mp))
	input.Vecs[2], err = vector.NewConstFixed(types.T_int64.ToType(), int64(7), 6, mp)
	require.NoError(t, err)
	input.SetRowCount(6)

	col, slot := filterCol(types.T_int64, 0), filterSlot(types.T_int64)
	wide := filterCast(t, filterCol(types.T_int32, 1), types.T_int64)
	compare := func(name string, args ...*plan.Expr) *plan.Expr { return filterFunc(t, name, types.T_bool, args...) }
	for _, tc := range []struct {
		name    string
		filters []*plan.Expr
		want    []int64
	}{
		{"none", nil, []int64{1, 2, 3, -1, 5, 6}},
		{"constant", []*plan.Expr{compare(">", col, filterInt64(2))}, []int64{3, 5, 6}},
		{"cast", []*plan.Expr{compare("<=", wide, slot)}, []int64{-1, 6}},
		{"two filters", []*plan.Expr{compare(">=", col, slot), compare("<", col, filterInt64(6))}, []int64{3, 5}},
		{"conjunction", []*plan.Expr{compare("and", compare(">=", col, slot), compare("<=", wide, filterInt64(4)))}, []int64{3, 6}},
		{"first keeps nothing", []*plan.Expr{compare(">", col, filterInt64(9)), compare(">=", col, slot)}, nil},
		{"second keeps nothing", []*plan.Expr{compare(">=", col, slot), compare(">", col, filterInt64(9))}, nil},
		{"constant input", []*plan.Expr{compare("=", filterCol(types.T_int64, 2), filterInt64(7)), compare("<", col, slot)}, []int64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &plan.Node{NodeType: plan.Node_FILTER, FilterList: tc.filters, ProjectList: []*plan.Expr{col}}
			nt := &nodeTemplate{node: node}
			require.NoError(t, nt.compileExpressions(proc.Ctx, append(append([]*plan.Expr(nil), tc.filters...), col)))
			require.NotNil(t, nt.direct)
			before := budget.Used()
			for _, owner := range []uint32{0, 1} {
				for _, limit := range []int{1, 8192} {
					r := &region{template: &regionTemplate{owner: owner}, execution: &Execution{allocation: mp}, proc: child, budget: budget}
					c := &cursor{region: r, template: nt, input: input, eof: true}
					r.cursors = []*cursor{c}
					var rows []int64
					for {
						task := &pullTask{cursor: c, maxRows: limit}
						require.NoError(t, vm.RunContinuation(child.Ctx, budget, task, nil))
						if task.result == nil {
							break
						}
						require.LessOrEqual(t, task.result.RowCount(), limit)
						v := task.result.Vecs[0]
						for i := range v.Length() {
							if v.IsNull(uint64(i)) {
								rows = append(rows, -1)
							} else {
								rows = append(rows, vector.GetFixedAtNoTypeCheck[int64](v, i))
							}
						}
					}
					require.Equal(t, tc.want, rows, "owner %d, limit %d", owner, limit)
					require.NoError(t, r.close(nil))
					require.Equal(t, before, budget.Used())
				}
			}
		})
	}
}

// Filtering a large batch in parts must keep the same rows as filtering single
// rows, and must not need more memory: a query that fits its memory limit row
// by row must fit it here too.
func TestLargeBatchFilters(t *testing.T) {
	const rows = 8192
	proc := testutil.NewProcessWithOwnedMPool(t, t.Name(), mpool.MustNewZero())
	defer proc.Free()
	mp := proc.Mp()
	arg := vector.NewVec(types.T_int64.ToType(), mp)
	defer arg.Free(mp)
	require.NoError(t, vector.AppendFixed(arg, int64(4), false, mp))
	input := batch.NewWithSize(4)
	defer input.Clean(mp)
	var err error
	for i, oid := range []types.T{types.T_int64, types.T_int32, types.T_int64, types.T_varchar} {
		input.Vecs[i] = vector.NewVec(oid.ToType(), mp)
	}
	input.Vecs[2], err = vector.NewConstFixed(types.T_int64.ToType(), int64(7), rows, mp)
	require.NoError(t, err)
	for i := range rows {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), i%5 == 0, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int32(rows-i), i%7 == 0, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[3], []byte("payload longer than an inline value"), false, mp))
	}
	input.SetRowCount(rows)

	col, slot := filterCol(types.T_int64, 0), filterSlot(types.T_int64)
	wide := filterCast(t, filterCol(types.T_int32, 1), types.T_int64)
	compare := func(name string, args ...*plan.Expr) *plan.Expr { return filterFunc(t, name, types.T_bool, args...) }
	for _, tc := range []struct {
		name    string
		filters []*plan.Expr
	}{
		{"constant keeps few", []*plan.Expr{compare("<", col, filterInt64(4))}},
		{"cast keeps none", []*plan.Expr{compare("<", wide, filterInt64(0))}},
		{"cast keeps few", []*plan.Expr{compare("<", wide, slot)}},
		{"cast keeps most", []*plan.Expr{compare(">", wide, slot)}},
		{"few rows left for a cast", []*plan.Expr{compare("<", col, slot), compare(">", wide, filterInt64(0))}},
		{"conjunction of casts", []*plan.Expr{compare("and", compare("<", wide, slot), compare(">", wide, filterInt64(1)))}},
		{"constant input", []*plan.Expr{compare("=", filterCol(types.T_int64, 2), filterInt64(7)), compare(">", col, filterInt64(8000))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := filterCol(types.T_varchar, 3)
			node := &plan.Node{NodeType: plan.Node_FILTER, FilterList: tc.filters, ProjectList: []*plan.Expr{col, payload}}
			run := func(batched bool) (kept []int64, peak uint64) {
				// The budget keeps its peak, so every run needs its own.
				proc := testutil.NewProcessWithOwnedMPool(t, t.Name(), mpool.MustNewZero())
				defer proc.Free()
				child, err := proc.NewDependentProcess(1, []*vector.Vector{arg}, 1)
				require.NoError(t, err)
				defer child.CloseDependentProcess()
				budget, err := child.GetExecutionResourceBudget()
				require.NoError(t, err)
				registry, err := mpool.NewAllocationAccountRegistry(1, 1<<12)
				require.NoError(t, err)
				account, err := registry.OpenWithController(1<<30, budget)
				require.NoError(t, err)
				defer func() {
					account.Seal()
					_, err := registry.Finalize(account)
					require.NoError(t, err)
				}()
				allocation, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerDependent, 64, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				nt := &nodeTemplate{node: node}
				require.NoError(t, nt.compileExpressions(proc.Ctx, append(append([]*plan.Expr(nil), tc.filters...), col, payload)))
				require.NotNil(t, nt.direct)
				if !batched {
					nt.direct = nil
				}
				r := &region{template: &regionTemplate{owner: 1}, execution: &Execution{allocation: allocation}, proc: child, budget: budget}
				c := &cursor{region: r, template: nt, input: input, eof: true}
				r.cursors = []*cursor{c}
				before := budget.Used()
				task := &pullTask{cursor: c, maxRows: rows}
				require.NoError(t, vm.RunContinuation(child.Ctx, budget, task, nil))
				if task.result != nil {
					for i := range task.result.RowCount() {
						require.Equal(t, "payload longer than an inline value", string(task.result.Vecs[1].GetBytesAt(i)))
						if task.result.Vecs[0].IsNull(uint64(i)) {
							kept = append(kept, -1)
						} else {
							kept = append(kept, vector.GetFixedAtNoTypeCheck[int64](task.result.Vecs[0], i))
						}
					}
				}
				require.NoError(t, r.close(nil))
				require.Equal(t, before, budget.Used())
				return kept, budget.Peak() - before
			}
			want, rowPeak := run(false)
			got, batchPeak := run(true)
			require.Equal(t, want, got)
			require.LessOrEqual(t, batchPeak, rowPeak)
		})
	}
}
