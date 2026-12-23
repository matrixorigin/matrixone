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

package plan

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// LDBC BI 14: EXISTS over a small join of person pairs becomes a SEMI join on
// top of a message-to-reply join. The pairs are a join, whose selectivity is
// 1, so the SEMI join stayed above the 18 million row join instead of
// filtering the message scan.
func semiOverJoinBuilder(t *testing.T, creatorNdv float64) *QueryBuilder {
	statsCache := NewStatsCache()
	ndv := map[string]float64{"id": 3_600_000}
	if creatorNdv > 0 {
		ndv["creator"] = creatorNdv
	}
	statsCache.Set(1, &statsinfo.StatsInfo{TableCnt: 3_600_000, NdvMap: ndv})
	statsCache.Set(2, &statsinfo.StatsInfo{TableCnt: 3_600_000, NdvMap: map[string]float64{"reply_of": 3_000_000}})
	statsCache.Set(3, &statsinfo.StatsInfo{TableCnt: 68_000, NdvMap: map[string]float64{"pid": 68_000}})
	ctx := &statsCacheCompilerContext{
		MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
		statsCache:          statsCache,
	}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	message := &plan.TableDef{TblId: 1, Cols: []*plan.ColDef{{Name: "id"}, {Name: "creator"}}}
	reply := &plan.TableDef{TblId: 2, Cols: []*plan.ColDef{{Name: "reply_of"}}}
	person := &plan.TableDef{TblId: 3, Cols: []*plan.ColDef{{Name: "pid"}}}
	builder.tag2Table[0] = message
	builder.tag2Table[1] = reply
	builder.tag2Table[3] = person
	builder.tag2Table[4] = person
	eq := func(leftTag, leftCol, rightTag, rightCol int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "="},
			Args: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: leftTag, ColPos: leftCol}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rightTag, ColPos: rightCol}}},
			},
		}}}
	}
	builder.qry.Nodes = []*plan.Node{
		{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{0}, TableDef: message,
			Stats: &plan.Stats{Outcnt: 3_600_000, Selectivity: 1}},
		{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}, TableDef: reply,
			Stats: &plan.Stats{Outcnt: 3_600_000, Selectivity: 1}},
		{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1},
			OnList: []*plan.Expr{eq(0, 0, 1, 0)},
			Stats:  &plan.Stats{Outcnt: 18_000_000, Selectivity: 1}},
		{NodeId: 3, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{3}, TableDef: person,
			Stats: &plan.Stats{Outcnt: 200, Selectivity: 1}},
		{NodeId: 4, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{4}, TableDef: person,
			Stats: &plan.Stats{Outcnt: 200, Selectivity: 1}},
		{NodeId: 5, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{3, 4},
			OnList: []*plan.Expr{eq(3, 0, 4, 0)},
			Stats:  &plan.Stats{Outcnt: 200, Selectivity: 1}},
		{NodeId: 6, NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, Children: []int32{2, 5},
			OnList: []*plan.Expr{eq(0, 1, 3, 0)},
			Stats:  &plan.Stats{Outcnt: 9_000_000, Selectivity: 0.5}},
	}
	return builder
}

func TestSemiJoinOverJoinUsesKeepFraction(t *testing.T) {
	builder := semiOverJoinBuilder(t, 68_000)
	keep, ok := builder.semiJoinKeepFraction(builder.qry.Nodes[6])
	require.True(t, ok)
	require.InDelta(t, 200.0/68_000, keep, 1e-12)

	root := builder.pushdownSemiAntiJoins(6)
	require.Equal(t, int32(2), root, "the SEMI join moves below the message-to-reply join")
	require.Equal(t, []int32{6, 1}, builder.qry.Nodes[2].Children)
	require.Equal(t, []int32{0, 5}, builder.qry.Nodes[6].Children)
}

func TestSemiJoinKeepFractionNeedsStatistics(t *testing.T) {
	t.Run("unknown key NDV", func(t *testing.T) {
		builder := semiOverJoinBuilder(t, 0)
		_, ok := builder.semiJoinKeepFraction(builder.qry.Nodes[6])
		require.False(t, ok)
		require.Equal(t, int32(6), builder.pushdownSemiAntiJoins(6))
	})
	t.Run("ANTI keeps the rows a SEMI drops", func(t *testing.T) {
		builder := semiOverJoinBuilder(t, 68_000)
		builder.qry.Nodes[6].JoinType = plan.Node_ANTI
		_, ok := builder.semiJoinKeepFraction(builder.qry.Nodes[6])
		require.False(t, ok)
		require.Equal(t, int32(6), builder.pushdownSemiAntiJoins(6))
	})
	t.Run("unknown build rows", func(t *testing.T) {
		builder := semiOverJoinBuilder(t, 68_000)
		builder.qry.Nodes[5].Stats.Outcnt = 0
		_, ok := builder.semiJoinKeepFraction(builder.qry.Nodes[6])
		require.False(t, ok)
	})
	t.Run("no equality", func(t *testing.T) {
		builder := semiOverJoinBuilder(t, 68_000)
		builder.qry.Nodes[6].OnList[0].GetF().Func = &plan.ObjectRef{ObjName: "<", Obj: int64(function.LESS_THAN) << 32}
		_, ok := builder.semiJoinKeepFraction(builder.qry.Nodes[6])
		require.False(t, ok)
	})
}

// A FULL OUTER or RIGHT join outputs the right rows without a match. A SEMI or
// ANTI join moved to its left input removes left rows, which adds such output
// rows, and no longer rejects them. However selective it is, it stays above.
func TestSemiAntiPushdownNeedsLeftDrivenJoin(t *testing.T) {
	leftDriven := map[plan.Node_JoinType]bool{
		plan.Node_INNER: true, plan.Node_LEFT: true, plan.Node_SEMI: true, plan.Node_ANTI: true,
		plan.Node_SINGLE: true, plan.Node_MARK: true, plan.Node_ASOF: true, plan.Node_ASOF_LEFT: true,
	}
	for value, name := range plan.Node_JoinType_name {
		joinType := plan.Node_JoinType(value)
		for _, filter := range []plan.Node_JoinType{plan.Node_SEMI, plan.Node_ANTI} {
			t.Run(filter.String()+" over "+name, func(t *testing.T) {
				builder := semiOverJoinBuilder(t, 68_000)
				builder.qry.Nodes[2].JoinType = joinType
				builder.qry.Nodes[6].JoinType = filter
				// Selective by its build input alone, so the join type is all
				// that decides, for ANTI too.
				builder.qry.Nodes[5].Stats.Selectivity = 0.001

				root := builder.pushdownSemiAntiJoins(6)
				if leftDriven[joinType] {
					require.Equal(t, int32(2), root)
					require.Equal(t, []int32{6, 1}, builder.qry.Nodes[2].Children)
					require.Equal(t, []int32{0, 5}, builder.qry.Nodes[6].Children)
					return
				}
				require.Equal(t, int32(6), root)
				require.Equal(t, []int32{2, 5}, builder.qry.Nodes[6].Children)
				require.Equal(t, []int32{0, 1}, builder.qry.Nodes[2].Children)
			})
		}
	}

	t.Run("stops above a FULL OUTER join below an INNER join", func(t *testing.T) {
		builder := semiOverJoinBuilder(t, 68_000)
		inner := builder.qry.Nodes[2]
		builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
			NodeId: 7, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{7},
			Stats: &plan.Stats{Outcnt: 100, Selectivity: 1},
		}, &plan.Node{
			NodeId: 8, NodeType: plan.Node_JOIN, JoinType: plan.Node_OUTER, Children: []int32{0, 7},
			Stats: &plan.Stats{Outcnt: 3_600_000, Selectivity: 1},
		})
		inner.Children[0] = 8

		require.Equal(t, int32(2), builder.pushdownSemiAntiJoins(6))
		require.Equal(t, []int32{6, 1}, inner.Children)
		require.Equal(t, []int32{8, 5}, builder.qry.Nodes[6].Children)
		require.Equal(t, []int32{0, 7}, builder.qry.Nodes[8].Children)
	})
}
