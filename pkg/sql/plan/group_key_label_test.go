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
	"maps"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func groupLabelTestBuilder(t *testing.T) (*QueryBuilder, int32) {
	t.Helper()
	b, root := groupedSumTestBuilder(t)
	fact, dim, agg := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[3]
	b.qry.Steps = []int32{root}
	dim.ObjRef = &plan.ObjectRef{}
	dim.TableDef.TableType = catalog.SystemOrdinaryRel
	b.tag2Table[dim.BindingTags[0]] = dim.TableDef
	dim.Stats.Outcnt = 10
	typ := plan.Type{Id: int32(types.T_decimal128), Width: 38, Scale: 4}
	fact.TableDef.Cols[1].Typ = typ
	agg.AggList[0] = mustBindFunction(t, b.GetContext(), "sum", []*plan.Expr{GetColExpr(typ, fact.BindingTags[0], 1)})
	b.qry.Nodes[root].ProjectList[1].Typ = agg.AggList[0].Typ
	// Only this extra join distinguishes the shape from ordinary grouped pushdown.
	other := DeepCopyNode(fact)
	other.BindingTags = []int32{b.genNewBindTag()}
	id := b.appendNode(other, nil)
	top := b.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{agg.Children[0], id}}, nil)
	b.qry.Nodes[top].Stats.Outcnt = 20e6
	agg.Children = []int32{top}
	agg.SpillMem = 123456
	return b, root
}

func TestGroupLabelSplit(t *testing.T) {
	b, root := groupLabelTestBuilder(t)
	dim, agg := b.qry.Nodes[1], b.qry.Nodes[3]
	label := agg.GroupBy[0]
	extra := *dim.TableDef.Cols[1]
	extra.Name = "other"
	extra.Typ.Id = int32(types.T_char)
	dim.TableDef.Cols = append(dim.TableDef.Cols, &extra)
	agg.GroupBy = append(agg.GroupBy, GetColExpr(extra.Typ, dim.BindingTags[0], 2))
	agg.GroupingFlag = []bool{true, true}
	oldGroup := agg.GroupBy
	sum := agg.AggList[0]
	for _, name := range []string{"min", "max"} {
		agg.AggList = append(agg.AggList, mustBindFunction(t, b.GetContext(), name, []*plan.Expr{DeepCopyExpr(sum.GetF().Args[0])}))
	}
	agg.FilterList = []*plan.Expr{mustBindFunction(t, b.GetContext(), "isnotnull", []*plan.Expr{DeepCopyExpr(b.qry.Nodes[root].ProjectList[1])})}
	input := agg.Children[0]
	before := len(b.qry.Nodes)
	b.groupByLabelKey(root)
	require.Len(t, b.qry.Nodes, before+4)
	restore := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
	require.Equal(t, plan.Node_PROJECT, restore.NodeType)
	require.Equal(t, []int32{agg.NodeId}, restore.Children)
	require.Equal(t, sum.Typ, restore.ProjectList[2].Typ)
	require.Equal(t, agg.BindingTags[1], agg.FilterList[0].GetF().Args[0].GetCol().RelPos)
	require.Equal(t, restore.BindingTags[0], b.qry.Nodes[root].ProjectList[1].GetCol().RelPos)
	join := b.qry.Nodes[agg.Children[0]]
	fetch, partial := b.qry.Nodes[join.Children[0]], b.qry.Nodes[join.Children[1]]
	require.True(t, fetch.LateGroupFetch)
	require.False(t, dim.LateGroupFetch)
	require.Equal(t, []int32{input}, partial.Children)
	require.Equal(t, agg.SpillMem, partial.SpillMem)
	require.Len(t, partial.GroupBy, 1)
	require.Equal(t, int32(0), partial.GroupBy[0].GetCol().ColPos)
	require.Equal(t, dim.BindingTags[0], label.GetCol().RelPos)
	for i, g := range oldGroup {
		want := DeepCopyExpr(g)
		want.GetCol().RelPos = fetch.BindingTags[0]
		require.Equal(t, want, agg.GroupBy[i])
	}
	for i, e := range agg.AggList {
		require.Equal(t, partial.BindingTags[1], e.GetF().Args[0].GetCol().RelPos)
		require.Equal(t, partial.AggList[i].GetF().Func.ObjName, e.GetF().Func.ObjName)
	}
	for _, n := range b.qry.Nodes {
		for _, e := range n.ProjectList {
			require.NotNil(t, e.GetCol())
		}
	}
}

func TestGroupLabelCost(t *testing.T) {
	const rows = 1 << 24
	require.True(t, groupLabelPays(rows, rows/16, rows/16, 16))
	require.False(t, groupLabelPays(2*rows, 1, 1, 15))
	require.False(t, groupLabelPays(rows-1, 1, 1, 16))
	require.False(t, groupLabelPays(rows, rows/16+1, 1, 16))
	require.False(t, groupLabelPays(rows, 1, rows/16+1, 16))
	for _, unknown := range []float64{0, -1, math.Inf(1), math.NaN()} {
		require.False(t, groupLabelPays(unknown, 1, 1, 16))
		require.False(t, groupLabelPays(rows, unknown, 1, 16))
		require.False(t, groupLabelPays(rows, 1, unknown, 16))
	}
}

func TestGroupLabelRefusals(t *testing.T) {
	check := func(name string, change func(b *QueryBuilder, dim, agg *plan.Node)) {
		t.Run(name, func(t *testing.T) {
			b, root := groupLabelTestBuilder(t)
			change(b, b.qry.Nodes[1], b.qry.Nodes[3])
			before, tag, ids := b.qry.String(), b.nextBindTag, maps.Clone(b.tag2NodeID)
			b.groupByLabelKey(root)
			require.Equal(t, before, b.qry.String())
			require.Equal(t, tag, b.nextBindTag)
			require.Equal(t, ids, b.tag2NodeID)
		})
	}
	check("direct", func(b *QueryBuilder, d, a *plan.Node) { a.Children[0] = 2 })
	check("hint", func(b *QueryBuilder, d, a *plan.Node) { b.optimizerHints = &OptimizerHints{lateGroupFetch: 1} })
	check("aggregate hint", func(b *QueryBuilder, d, a *plan.Node) { b.optimizerHints = &OptimizerHints{aggPushDown: 1} })
	check("rollup", func(b *QueryBuilder, d, a *plan.Node) { a.RollupFilter = true })
	check("grouping set", func(b *QueryBuilder, d, a *plan.Node) { a.GroupingFlag[0] = false })
	check("extra", func(b *QueryBuilder, d, a *plan.Node) { a.ExtraOptions = "rollup" })
	check("physical equality", func(b *QueryBuilder, d, a *plan.Node) { a.PhysicalEqualityKeyList = a.GroupBy })
	check("group hash", func(b *QueryBuilder, d, a *plan.Node) { a.GroupByHashKey = []int32{0} })
	check("shuffle", func(b *QueryBuilder, d, a *plan.Node) { a.Stats.HashmapStats = &plan.HashMapStats{Shuffle: true} })
	check("filter", func(b *QueryBuilder, d, a *plan.Node) { d.FilterList = a.GroupBy })
	check("block filter", func(b *QueryBuilder, d, a *plan.Node) { d.BlockFilterList = a.GroupBy })
	check("runtime filter", func(b *QueryBuilder, d, a *plan.Node) { d.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{}} })
	check("no PK", func(b *QueryBuilder, d, a *plan.Node) { d.TableDef.Pkey = nil })
	check("non integer", func(b *QueryBuilder, d, a *plan.Node) { d.TableDef.Cols[0].Typ.Id = int32(types.T_date) })
	check("grouped PK", func(b *QueryBuilder, d, a *plan.Node) {
		a.GroupBy = append(a.GroupBy, GetColExpr(d.TableDef.Cols[0].Typ, d.BindingTags[0], 0))
	})
	check("unknown NDV", func(b *QueryBuilder, d, a *plan.Node) {
		a.GroupBy = append(a.GroupBy, makePlan2Int64ConstExprWithType(1))
	})
	check("label read", func(b *QueryBuilder, d, a *plan.Node) {
		b.qry.Nodes[2].OnList = append(b.qry.Nodes[2].OnList, a.GroupBy[0])
	})
	check("retyped", func(b *QueryBuilder, d, a *plan.Node) { a.GroupBy[0].Typ.Width++ })
	for _, jt := range []plan.Node_JoinType{plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI} {
		check(jt.String(), func(b *QueryBuilder, d, a *plan.Node) { b.qry.Nodes[2].JoinType = jt })
	}
	check("distinct", func(b *QueryBuilder, d, a *plan.Node) {
		f := a.AggList[0].GetF()
		f.Func.Obj = int64(uint64(f.Func.Obj) | function.Distinct)
	})
	check("config", func(b *QueryBuilder, d, a *plan.Node) { a.AggList[0].GetF().AggConfig = &plan.AggregateConfig{} })
	check("computed min", func(b *QueryBuilder, d, a *plan.Node) {
		e := a.AggList[0].GetF().Args[0]
		a.AggList[0] = mustBindFunction(t, b.GetContext(), "min", []*plan.Expr{mustBindFunction(t, b.GetContext(), "abs", []*plan.Expr{e})})
	})
	for _, tc := range []struct {
		name, fn string
		typ      plan.Type
	}{
		{"sum quantity", "sum", plan.Type{Id: int32(types.T_decimal64), Width: 15, Scale: 2}},
		{"float sum", "sum", plan.Type{Id: int32(types.T_float64)}},
		{"float max", "max", plan.Type{Id: int32(types.T_float64)}},
		{"avg", "avg", plan.Type{Id: int32(types.T_int32)}},
		{"count", "count", plan.Type{Id: int32(types.T_int32)}},
		{"concat", "group_concat", plan.Type{Id: int32(types.T_varchar), Width: 5}},
	} {
		check(tc.name, func(b *QueryBuilder, d, a *plan.Node) {
			arg := GetColExpr(tc.typ, b.qry.Nodes[0].BindingTags[0], 1)
			a.AggList = append(a.AggList, mustBindFunction(t, b.GetContext(), tc.fn, []*plan.Expr{arg}))
		})
	}
}

func TestGroupLabelTPCH(t *testing.T) {
	for _, n := range []int{5, 9} {
		sql := lateGroupFetchTPCHQuery(t, n)
		q := lateGroupFetchTPCHPlan(t, sql, 100, "")
		control := lateGroupFetchTPCHPlan(t, sql, 100, lateGroupFetchOff)
		require.Equal(t, GetResultColumnsFromPlan(&plan.Plan{Plan: &plan.Plan_Query{Query: control}}), GetResultColumnsFromPlan(&plan.Plan{Plan: &plan.Plan_Query{Query: q}}))
		require.Equal(t, lateGroupFetchColNames(control.Nodes[control.Steps[0]].ProjectList), lateGroupFetchColNames(q.Nodes[q.Steps[0]].ProjectList))
		// The extra scan is first in the postorder numbering. Every old
		// source and target shifts by one, including join-build sources.
		require.NotEmpty(t, control.LocalRuntimeFilterDomains)
		for _, d := range control.LocalRuntimeFilterDomains {
			d.SourceScanNodeId++
			for _, target := range d.Targets {
				target.ScanNodeId++
			}
		}
		require.Equal(t, control.LocalRuntimeFilterDomains, q.LocalRuntimeFilterDomains)
		belowSort := func(q *plan.Query) *plan.Node {
			root := q.Nodes[q.Steps[0]]
			sort := q.Nodes[root.Children[0]]
			require.Equal(t, plan.Node_SORT, sort.NodeType)
			return q.Nodes[sort.Children[0]]
		}
		restore := belowSort(q)
		require.Equal(t, plan.Node_PROJECT, restore.NodeType)
		for _, e := range restore.ProjectList {
			require.NotNil(t, e.GetCol())
		}
		final := q.Nodes[restore.Children[0]]
		join := q.Nodes[final.Children[0]]
		require.Equal(t, plan.Node_JOIN, join.NodeType)
		require.True(t, q.Nodes[join.Children[0]].LateGroupFetch)
		partial := q.Nodes[join.Children[1]]
		require.Equal(t, plan.Node_AGG, partial.NodeType)
		require.Equal(t, "nation.n_nationkey", partial.GroupBy[0].GetCol().Name)
		require.Equal(t, "nation.n_name", final.GroupBy[0].GetCol().Name)
		original := belowSort(control)
		require.Equal(t, original.GroupBy[0].Typ, final.GroupBy[0].Typ)
		require.Equal(t, original.ProjectList[len(original.ProjectList)-1].Typ, restore.ProjectList[len(restore.ProjectList)-1].Typ)
		q.Steps = partial.Children
		control.Steps = original.Children
		require.Equal(t, lateGroupFetchPlanText(control), lateGroupFetchPlanText(q))
	}
}

// With 25 nations, 5 regions and 1.5M orders the input has 187.5M
// rows. Grouping by region adds only five values per nation. Pricing a
// difference by its first argument alone would give the same estimate,
// even though the order keys produce at least 1.5M values per nation.
func TestGroupLabelOtherKeyCardinality(t *testing.T) {
	for _, key := range []string{"r_regionkey", "r_regionkey - o_orderkey", "o_orderkey"} {
		sql := "select n_name, min(o_orderkey) from nation cross join region cross join orders group by n_name, " + key
		q := lateGroupFetchTPCHPlan(t, sql, 1, "joinOrdering=1")
		control := lateGroupFetchTPCHPlan(t, sql, 1, "joinOrdering=1,lateGroupFetch=1")
		if key == "r_regionkey" {
			require.NotEqual(t, lateGroupFetchPlanText(control), lateGroupFetchPlanText(q), key)
		} else {
			require.Equal(t, lateGroupFetchPlanText(control), lateGroupFetchPlanText(q), key)
		}
	}
}
