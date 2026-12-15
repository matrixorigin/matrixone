// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// namedCall is a call whose ObjName and id are chosen separately, so a test
// can build a call that looks like a builtin by name and is not one.
func namedCall(name string, fid int32, typ types.T, args ...*plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(typ), NotNullable: true},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name, Obj: function.EncodeOverloadID(fid, 0)},
			Args: args,
		}},
	}
}

func TestBuiltinFunctionID(t *testing.T) {
	sum := namedCall("sum", function.SUM, types.T_int64).GetF()
	fid, ok := BuiltinFunctionID(sum)
	require.True(t, ok)
	require.Equal(t, int32(function.SUM), fid)
	require.True(t, IsBuiltinFunction(sum, function.SUM))
	require.True(t, IsBuiltinFunction(sum, function.MIN, function.SUM))
	require.False(t, IsBuiltinFunction(sum, function.AVG))

	// DISTINCT and the overload do not change the id.
	distinct := namedCall("count", function.COUNT, types.T_int64).GetF()
	distinct.Func.Obj = int64(uint64(function.EncodeOverloadID(function.COUNT, 3)) | function.Distinct)
	require.True(t, IsBuiltinFunction(distinct, function.COUNT))

	// The name never decides.
	require.False(t, IsBuiltinFunction(namedCall("sum", function.AVG, types.T_int64).GetF(), function.SUM))
	require.True(t, IsBuiltinFunction(namedCall("my_sum", function.SUM, types.T_int64).GetF(), function.SUM))

	// A routine call is not a builtin, whatever its name and id.
	routine := namedCall("sum", function.SUM, types.T_int64).GetF()
	routine.RoutineCall = &plan.RoutineCall{}
	_, ok = BuiltinFunctionID(routine)
	require.False(t, ok)
	require.False(t, IsBuiltinFunction(routine, function.SUM))

	_, ok = BuiltinFunctionID(nil)
	require.False(t, ok)
	_, ok = BuiltinFunctionID(&plan.Function{})
	require.False(t, ok)
}

func TestGetAggregateFunctionIdByName(t *testing.T) {
	for name, want := range map[string]int32{
		"sum":       function.SUM,
		"std":       function.STDDEV_POP,
		"variance":  function.VAR_POP,
		"array_agg": function.JSON_ARRAYAGG,
	} {
		fid, ok := function.GetAggregateFunctionIdByName(name)
		require.True(t, ok, name)
		require.Equal(t, want, fid, name)
	}
	// A scalar function and an unknown name are not aggregates.
	for _, name := range []string{"abs", "no_such_function", ""} {
		_, ok := function.GetAggregateFunctionIdByName(name)
		require.False(t, ok, name)
	}
}

// TestAggregateRulesKeyOnID runs rules that recognise one builtin aggregate
// against calls that carry the builtin's name but another id, and the other
// way round.
func TestAggregateRulesKeyOnID(t *testing.T) {
	col := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}},
	}
	aggNode := func(agg *plan.Expr) *plan.Node {
		return &plan.Node{NodeType: plan.Node_AGG, AggList: []*plan.Expr{agg}}
	}

	t.Run("count star consumer", func(t *testing.T) {
		require.True(t, isSingleCountStarConsumer(aggNode(namedCall("starcount", function.STARCOUNT, types.T_int64, col))))
		require.False(t, isSingleCountStarConsumer(aggNode(namedCall("starcount", function.COUNT, types.T_int64, col))))
		require.True(t, isSingleCountStarConsumer(aggNode(namedCall("anything", function.STARCOUNT, types.T_int64, col))))
	})

	t.Run("left join count", func(t *testing.T) {
		typ := plan.Type{Id: int32(types.T_int64), NotNullable: true}
		one := makePlan2Int64ConstExprWithType(1)
		require.True(t, leftJoinCountCanonicalStarcount(namedCall("starcount", function.STARCOUNT, types.T_int64, one), typ))
		require.False(t, leftJoinCountCanonicalStarcount(namedCall("starcount", function.COUNT, types.T_int64, one), typ))
	})

	t.Run("derived distinct max", func(t *testing.T) {
		require.NotNil(t, ordinaryBigintMax(namedCall("max", function.MAX, types.T_int64, col)))
		require.Nil(t, ordinaryBigintMax(namedCall("max", function.MIN, types.T_int64, col)))
	})

	t.Run("null on no match", func(t *testing.T) {
		require.True(t, scalarWrappedAggregateArgIsNullOnNoMatch(namedCall("avg", function.AVG, types.T_float64, col)))
		require.False(t, scalarWrappedAggregateArgIsNullOnNoMatch(namedCall("avg", function.GROUP_CONCAT, types.T_float64, col)))
		require.True(t, scalarWrappedAggregateArgIsNullOnNoMatch(namedCall("starcount", function.STARCOUNT, types.T_int64)))
		require.False(t, scalarWrappedAggregateArgIsNullOnNoMatch(namedCall("starcount", function.MEDIAN, types.T_int64)))
	})

	t.Run("row carrier cost", func(t *testing.T) {
		cost := func(expr *plan.Expr) float64 { return float64(getRowCarrierCost(expr, true).aggregateCost) }
		require.Zero(t, cost(namedCall("starcount", function.STARCOUNT, types.T_int64, col)))
		require.Equal(t, float64(100), cost(namedCall("starcount", function.GROUP_CONCAT, types.T_varchar, col)))
		require.Equal(t, float64(10), cost(namedCall("group_concat", function.MEDIAN, types.T_float64, col)))
	})

	t.Run("routine named like a builtin", func(t *testing.T) {
		routine := namedCall("starcount", function.STARCOUNT, types.T_int64, col)
		routine.GetF().RoutineCall = &plan.RoutineCall{}
		require.False(t, isSingleCountStarConsumer(aggNode(routine)))
	})
}

// aggObjectRef names a builtin aggregate the way the binder does: with its
// name and its id, which the planner rules read.
func aggObjectRef(name string) *plan.ObjectRef {
	fid, _ := function.GetAggregateFunctionIdByName(name)
	return &plan.ObjectRef{ObjName: name, Obj: function.EncodeOverloadID(fid, 0)}
}
