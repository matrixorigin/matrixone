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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

func graphPlanBuilder(t *testing.T, joinType planpb.Node_JoinType, rows, ndv float64) *QueryBuilder {
	ctx := &statsCacheCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), statsCache: NewStatsCache()}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
	typ := planpb.Type{Id: int32(types.T_int64)}
	table := &planpb.TableDef{TblId: graphTableID, Cols: []*planpb.ColDef{{Name: "a", Typ: typ}, {Name: "b", Typ: typ}}}
	setGraphNDV(builder, rows, ndv)
	col := func(tag, pos int32) *planpb.Expr {
		expr := GetColExpr(typ, tag, pos)
		expr.GetCol().Name = table.Cols[pos].Name
		return expr
	}
	bind := func(op string, left, right *planpb.Expr) *planpb.Expr {
		expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), op, []*planpb.Expr{left, right})
		require.NoError(t, err)
		return expr
	}
	scan := func(id, tag int32) *planpb.Node {
		builder.tag2Table[tag] = table
		return &planpb.Node{NodeId: id, NodeType: planpb.Node_TABLE_SCAN, TableDef: table, BindingTags: []int32{tag},
			Stats: &planpb.Stats{Outcnt: rows, Selectivity: 1, HashmapStats: &planpb.HashMapStats{}}}
	}
	builder.qry.Nodes = []*planpb.Node{
		scan(0, 1), scan(1, 2),
		{NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER, Children: []int32{0, 1},
			OnList: []*planpb.Expr{bind("=", col(1, 1), col(2, 0))}},
		{NodeId: 3, NodeType: planpb.Node_FILTER, Children: []int32{2},
			FilterList: []*planpb.Expr{bind("<>", col(1, 0), col(2, 1))}},
		scan(4, 3),
		{NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: joinType, Children: []int32{3, 4},
			OnList: []*planpb.Expr{bind("=", col(1, 0), col(3, 0)), bind("=", col(2, 1), col(3, 1))}},
	}
	recalcGraphPlan(builder)
	return builder
}

const graphTableID = 987654

func setGraphNDV(builder *QueryBuilder, rows, ndv float64) {
	if ndv > 0 {
		builder.compCtx.GetStatsCache().Set(graphTableID, &statsinfo.StatsInfo{
			TableCnt: rows, AccurateObjectNumber: 1, NdvMap: map[string]float64{"a": ndv, "b": ndv}})
	}
}

func recalcGraphPlan(builder *QueryBuilder) {
	for _, id := range []int32{2, 3, 5} {
		ReCalcNodeStats(id, builder, false, false, false)
	}
}

func TestRightJoinBuildSideCountsFanout(t *testing.T) {
	for _, joinType := range []planpb.Node_JoinType{
		planpb.Node_LEFT, planpb.Node_SEMI, planpb.Node_ANTI, planpb.Node_SINGLE,
	} {
		for _, tc := range []struct {
			name      string
			rows, ndv float64
			right     bool
		}{
			{"many to many", 450_000, 10_000, false}, // 20 million two-hop rows against 450 thousand
			{"unique key", 450_000, 450_000, true},
			{"unknown statistics", 450_000, 0, true},
		} {
			t.Run(joinType.String()+"/"+tc.name, func(t *testing.T) {
				builder := graphPlanBuilder(t, joinType, tc.rows, tc.ndv)
				builder.determineBuildAndProbeSide(5, false)
				require.Equal(t, tc.right, builder.qry.Nodes[5].IsRightJoin)
			})
		}
	}
}

// The planner decides the hash side again after the estimates change. The
// fan-out check uses the estimates of each pass: it removes a right-sided
// choice made on an earlier pass once the left input becomes a many-to-many
// product, and it does not block the choice once that product is gone.
func TestRightJoinBuildSideFanoutUsesLatestEstimates(t *testing.T) {
	for _, joinType := range []planpb.Node_JoinType{
		planpb.Node_LEFT, planpb.Node_SEMI, planpb.Node_ANTI, planpb.Node_SINGLE,
	} {
		for _, tc := range []struct {
			name                 string
			firstNDV, secondNDV  float64
			firstWant, finalWant bool
		}{
			{"left input becomes many to many", 450_000, 10_000, true, false},
			{"left input becomes unique", 10_000, 450_000, false, true},
		} {
			t.Run(joinType.String()+"/"+tc.name, func(t *testing.T) {
				builder := graphPlanBuilder(t, joinType, 450_000, tc.firstNDV)
				builder.determineBuildAndProbeSide(5, false)
				require.Equal(t, tc.firstWant, builder.qry.Nodes[5].IsRightJoin)

				setGraphNDV(builder, 450_000, tc.secondNDV)
				recalcGraphPlan(builder)
				builder.determineBuildAndProbeSide(5, false)
				require.Equal(t, tc.finalWant, builder.qry.Nodes[5].IsRightJoin)
			})
		}
	}
}

// Fan-out on the right input never makes a right-sided choice: the ordinary
// comparison alone decides to build on the left input.
func TestRightJoinBuildSideFanoutNeverChoosesRight(t *testing.T) {
	for _, joinType := range []planpb.Node_JoinType{
		planpb.Node_LEFT, planpb.Node_SEMI, planpb.Node_ANTI, planpb.Node_SINGLE,
	} {
		t.Run(joinType.String(), func(t *testing.T) {
			builder := graphPlanBuilder(t, joinType, 450_000, 10_000)
			join := builder.qry.Nodes[5]
			join.Children[0], join.Children[1] = join.Children[1], join.Children[0]
			ReCalcNodeStats(5, builder, false, false, false)
			left, right := builder.qry.Nodes[join.Children[0]], join.Children[1]
			require.GreaterOrEqual(t, left.Stats.Outcnt*1.2, builder.qry.Nodes[right].Stats.Outcnt,
				"the ordinary comparison keeps the right input as the hash side")
			require.Less(t, left.Stats.Outcnt*1.2, builder.fanoutAwareRows(right),
				"counting fan-out, the left input is the smaller one")

			builder.determineBuildAndProbeSide(5, false)
			require.False(t, join.IsRightJoin)
		})
	}
}

func TestFanoutAwareRows(t *testing.T) {
	builder := graphPlanBuilder(t, planpb.Node_ANTI, 450_000, 10_000)
	require.Equal(t, 450_000.0, builder.fanoutAwareRows(0), "a scan keeps its estimate")
	require.InDelta(t, 450_000.0*45, builder.fanoutAwareRows(2), 1)
	require.InDelta(t, 450_000.0*45*0.9, builder.fanoutAwareRows(3), 1, "<> keeps most rows")
	ordinary, fanout := builder.qry.Nodes[2].Stats.Outcnt, builder.fanoutAwareRows(2)
	require.Less(t, ordinary, 1_000_000.0)
	for _, tc := range []struct {
		name  string
		limit uint64
		want  float64
	}{
		{"below the ordinary estimate", 10, 10},
		{"between the two estimates", 1_000_000, 1_000_000},
		{"above the fan-out estimate", 100_000_000, fanout},
	} {
		t.Run("LIMIT "+tc.name, func(t *testing.T) {
			builder.qry.Nodes[2].Limit = makePlan2Uint64ConstExprWithType(tc.limit)
			ReCalcNodeStats(2, builder, false, false, false)
			require.Equal(t, min(ordinary, float64(tc.limit)), builder.qry.Nodes[2].Stats.Outcnt)
			require.InDelta(t, tc.want, builder.fanoutAwareRows(2), 1)
		})
	}
	builder.qry.Nodes[2].Limit = nil
	ReCalcNodeStats(2, builder, false, false, false)

	builder = graphPlanBuilder(t, planpb.Node_ANTI, 450_000, 450_000)
	require.Equal(t, builder.qry.Nodes[3].Stats.Outcnt, builder.fanoutAwareRows(3), "no fan-out, no change")
}
