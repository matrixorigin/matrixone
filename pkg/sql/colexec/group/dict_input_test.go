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

package group

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func dictTestCol(pos int32, t types.T, width, scale int32) *plan.Expr {
	return &plan.Expr{Typ: plan.Type{Id: int32(t), Width: width, Scale: scale, NotNullable: true},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
}

func dictTestCall(fid int, typ plan.Type, args ...*plan.Expr) *plan.Expr {
	return &plan.Expr{Typ: typ, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(int32(fid), 0)}, Args: args}}}
}

func dictTestDecLit(t types.T, width int32) *plan.Expr {
	return &plan.Expr{Typ: plan.Type{Id: int32(t), Width: width}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}}
}

// q1Group is TPC-H Q1's group: keys l_returnflag, l_linestatus (Rune1);
// SUM/AVG of decimal64 columns and decimal arithmetic; COUNT(*).
func q1Group() *Group {
	dec := func(pos int32) *plan.Expr { return dictTestCol(pos, types.T_decimal64, 15, 2) }
	d128 := plan.Type{Id: int32(types.T_decimal128), Width: 15, Scale: 2}
	cast := func(e *plan.Expr) *plan.Expr {
		return dictTestCall(function.CAST, d128, e, &plan.Expr{Typ: d128, Expr: &plan.Expr_T{T: &plan.TargetType{}}})
	}
	disc := dictTestCall(function.MULTI, plan.Type{Id: int32(types.T_decimal128), Width: 37, Scale: 4},
		cast(dec(1)), dictTestCall(function.MINUS, plan.Type{Id: int32(types.T_decimal128), Width: 22, Scale: 2},
			dictTestDecLit(types.T_decimal128, 19), cast(dec(2))))
	return &Group{
		GroupBy: []*plan.Expr{dictTestCol(4, types.T_rune1, 1, 1), dictTestCol(5, types.T_rune1, 1, 1)},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(aggexec.AggIdOfSum, false, []*plan.Expr{dec(0)}, nil),
			aggexec.MakeAggFunctionExpression(aggexec.AggIdOfSum, false, []*plan.Expr{disc}, nil),
			aggexec.MakeAggFunctionExpression(aggexec.AggIdOfAvg, false, []*plan.Expr{dec(2)}, nil),
			aggexec.MakeAggFunctionExpression(aggexec.AggIdOfCountStar, false,
				[]*plan.Expr{{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}}}, nil),
		},
	}
}

func TestGroupReadsDictInput(t *testing.T) {
	require.True(t, q1Group().ReadsDictInput())
	// The planner marks every key of a plain group active.
	g := q1Group()
	g.GroupingFlag = []bool{true, true}
	require.True(t, g.ReadsDictInput())

	// One CHAR(1) key takes the compact lookup too.
	g = q1Group()
	g.GroupBy = g.GroupBy[:1]
	require.True(t, g.ReadsDictInput())
	// A coded column as a hash key, or under MIN, flattens.
	g = q1Group()
	g.GroupBy = []*plan.Expr{dictTestCol(0, types.T_decimal64, 15, 2)}
	require.False(t, g.ReadsDictInput())
	g = q1Group()
	g.Aggs = append(g.Aggs, aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMin, false,
		[]*plan.Expr{dictTestCol(1, types.T_decimal64, 15, 2)}, nil))
	require.False(t, g.ReadsDictInput())
	// A narrow column never is coded.
	g = q1Group()
	g.Aggs = append(g.Aggs, aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMin, false,
		[]*plan.Expr{dictTestCol(7, types.T_int16, 0, 0)}, nil))
	require.True(t, g.ReadsDictInput())
	// DISTINCT does not take the SUM kernel.
	g = q1Group()
	g.Aggs[0] = aggexec.MakeAggFunctionExpression(aggexec.AggIdOfSum, true, []*plan.Expr{dictTestCol(0, types.T_decimal64, 15, 2)}, nil)
	require.False(t, g.ReadsDictInput())
	// A one-column function is evaluated per entry; one mixing two columns
	// outside decimal arithmetic is not.
	v := plan.Type{Id: int32(types.T_varchar), Width: 10}
	g = q1Group()
	g.Aggs = append(g.Aggs, aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMin, false,
		[]*plan.Expr{dictTestCall(function.LENGTH, plan.Type{Id: int32(types.T_int64)}, dictTestCol(8, types.T_varchar, 10, 0))}, nil))
	require.True(t, g.ReadsDictInput())
	g.Aggs = append(g.Aggs, aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMin, false,
		[]*plan.Expr{dictTestCall(function.CONCAT, v, dictTestCol(8, types.T_varchar, 10, 0), dictTestCol(9, types.T_varchar, 10, 0))}, nil))
	require.False(t, g.ReadsDictInput())
	// Grouping sets are not read this way.
	g = q1Group()
	g.GroupingFlag = []bool{true, false}
	require.False(t, g.ReadsDictInput())
}
