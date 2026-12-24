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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestKeyedLookupAfterSum(t *testing.T) {
	for _, ndv := range []float64{5, 10000} {
		b, root := groupedSumTestBuilder(t)
		fact, join, agg := b.qry.Nodes[0], b.qry.Nodes[2], b.qry.Nodes[3]
		fk, pk := join.OnList[0].GetF().Args[0], join.OnList[0].GetF().Args[1]
		b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}}
		fk.Ndv = ndv
		agg.GroupBy[0] = DeepCopyExpr(pk)
		b.qry.Nodes[root].ProjectList[0].Typ = pk.Typ
		join.Stats = &plan.Stats{Outcnt: fact.Stats.Outcnt}
		agg.Stats = &plan.Stats{Outcnt: ndv}
		b.pushDownGroupedMeasures(root)
		if ndv == fact.Stats.Outcnt {
			require.Same(t, fact, b.qry.Nodes[join.Children[0]], "no savings from a full-width unique key")
			continue
		}
		project := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
		require.Equal(t, plan.Node_PROJECT, project.NodeType)
		require.Same(t, join, b.qry.Nodes[project.Children[0]], "the join still rejects orphans")
		group := b.qry.Nodes[join.Children[0]]
		require.Equal(t, plan.Node_AGG, group.NodeType)
		require.Equal(t, fact.BindingTags[0], group.GroupBy[0].GetCol().RelPos)
		require.Equal(t, group.BindingTags[1], project.ProjectList[1].GetCol().RelPos)
		require.Equal(t, agg.AggList[0].Typ, project.ProjectList[1].Typ)
	}
}

func TestKeyedLookupAfterCount(t *testing.T) {
	for _, tc := range []struct {
		name       string
		primaryKey bool
		oldGroups  float64
		want       bool
	}{
		{"key-identifies-label", true, 10000, true},
		{"labels-can-collide", false, 10000, false},
		{"tiny-pre-having-state", true, 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, root := groupedSumTestBuilder(t)
			dim, join, agg := b.qry.Nodes[1], b.qry.Nodes[2], b.qry.Nodes[3]
			m, err := BindFuncExprImplByPlanExpr(b.GetContext(), "starcount", []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
			require.NoError(t, err)
			agg.AggList = []*plan.Expr{m}
			join.Stats = &plan.Stats{Outcnt: 10000}
			agg.Stats = &plan.Stats{Outcnt: 1, HashmapStats: &plan.HashMapStats{HashmapSize: tc.oldGroups}}
			b.qry.Nodes[root].ProjectList[1].Typ = m.Typ
			if tc.primaryKey {
				agg.GroupBy = append(agg.GroupBy, GetColExpr(dim.TableDef.Cols[0].Typ, dim.BindingTags[0], 0))
				agg.GroupingFlag = append(agg.GroupingFlag, true)
			}
			b.pushDownGroupedMeasures(root)
			top := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
			if !tc.want {
				require.Same(t, agg, top)
				return
			}
			require.Equal(t, plan.Node_PROJECT, top.NodeType)
			require.Same(t, join, b.qry.Nodes[top.Children[0]], "the dimension lookup must still reject missing and NULL foreign keys")
			count := b.qry.Nodes[join.Children[0]]
			require.Equal(t, plan.Node_AGG, count.NodeType)
			require.Len(t, count.GroupBy, 1)
			require.Equal(t, b.qry.Nodes[0].BindingTags[0], count.GroupBy[0].GetCol().RelPos)
			require.Equal(t, m.Typ, top.ProjectList[len(agg.GroupBy)].Typ)
		})
	}
}

// TestKeyedLookupAfterCountGeneralRewrite repeats the shapes the keyed lookup
// rejects with a known fact join-key NDV. The general rewrite then keeps the
// final grouping and merges partial counts with SUM.
func TestKeyedLookupAfterCountGeneralRewrite(t *testing.T) {
	for _, tc := range []struct {
		name       string
		primaryKey bool
		oldGroups  float64
	}{
		{"labels-can-collide", false, 10000},
		{"tiny-pre-having-state", true, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, root := groupedSumTestBuilder(t)
			fact, dim, join, agg := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2], b.qry.Nodes[3]
			b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}}
			join.OnList[0].GetF().Args[0].Ndv = 5
			m, err := BindFuncExprImplByPlanExpr(b.GetContext(), "starcount", []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
			require.NoError(t, err)
			agg.AggList = []*plan.Expr{m}
			join.Stats = &plan.Stats{Outcnt: 10000}
			agg.Stats = &plan.Stats{Outcnt: 1, HashmapStats: &plan.HashMapStats{HashmapSize: tc.oldGroups}}
			b.qry.Nodes[root].ProjectList[1].Typ = m.Typ
			if tc.primaryKey {
				agg.GroupBy = append(agg.GroupBy, GetColExpr(dim.TableDef.Cols[0].Typ, dim.BindingTags[0], 0))
				agg.GroupingFlag = append(agg.GroupingFlag, true)
			}
			b.pushDownGroupedMeasures(root)
			top := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
			require.Equal(t, plan.Node_PROJECT, top.NodeType)
			require.Same(t, agg, b.qry.Nodes[top.Children[0]])
			require.Equal(t, "sum", agg.AggList[0].GetF().Func.ObjName)
			partial := b.qry.Nodes[join.Children[0]]
			require.Equal(t, plan.Node_AGG, partial.NodeType)
			require.Equal(t, "starcount", partial.AggList[0].GetF().Func.ObjName)
			require.Same(t, fact, b.qry.Nodes[partial.Children[0]])
			require.Len(t, partial.GroupBy, 1, "group facts by the join key")
			require.Equal(t, m.Typ, top.ProjectList[len(agg.GroupBy)].Typ)
		})
	}
}
