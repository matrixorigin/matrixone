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
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// groupedCountContext models customer -> nation (a small dimension) and
// lineitem -> orders, where the dimension is as large as the fact table but
// the fact join key has far fewer distinct values.
func groupedCountContext(t *testing.T) *fixedStatsCompilerContext {
	t.Helper()
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), statsCache: NewStatsCache(),
	}}
	for name, table := range map[string]struct {
		rows float64
		ndv  map[string]float64
	}{
		"customer": {15000, map[string]float64{"c_custkey": 15000, "c_nationkey": 25, "c_acctbal": 10000, "c_name": 15000}},
		"nation":   {25, map[string]float64{"n_nationkey": 25, "n_regionkey": 5, "n_name": 25, "n_comment": 25}},
		"lineitem": {100000, map[string]float64{"l_orderkey": 25000, "l_linenumber": 7, "l_comment": 1000}},
		"orders":   {100000, map[string]float64{"o_orderkey": 100000, "o_shippriority": 3}},
	} {
		def := ctx.tables[name]
		require.NotNil(t, def)
		s := &statsinfo.StatsInfo{TableCnt: table.rows, BlockNumber: 1, TableName: name,
			NdvMap: table.ndv, SizeMap: map[string]uint64{}, DataTypeMap: map[string]uint64{}}
		for _, col := range def.Cols {
			s.SizeMap[col.Name], s.DataTypeMap[col.Name] = uint64(table.rows*8), uint64(col.Typ.Id)
		}
		ctx.statsCache.Set(def.TblId, s)
	}
	return ctx
}

func buildGroupedCountPlan(t *testing.T, sql string) *plan.Query {
	t.Helper()
	ctx := groupedCountContext(t)
	stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	return p.GetQuery()
}

type groupedCountShape struct {
	project, final, join, partial, scan *plan.Node
}

// findGroupedCountShape finds PROJECT <- final AGG <- JOIN <- partial AGG <- scan.
func findGroupedCountShape(q *plan.Query, fact string) (groupedCountShape, bool) {
	for _, n := range reachableNodes(q) {
		if n.NodeType != plan.Node_PROJECT || len(n.Children) != 1 {
			continue
		}
		final := q.Nodes[n.Children[0]]
		if final.NodeType != plan.Node_AGG || len(final.Children) != 1 {
			continue
		}
		join := q.Nodes[final.Children[0]]
		if join.NodeType != plan.Node_JOIN {
			continue
		}
		for _, child := range join.Children {
			partial := q.Nodes[child]
			if partial.NodeType != plan.Node_AGG || len(partial.Children) != 1 {
				continue
			}
			scan := q.Nodes[partial.Children[0]]
			if scan.NodeType == plan.Node_TABLE_SCAN && scan.TableDef.Name == fact {
				return groupedCountShape{n, final, join, partial, scan}, true
			}
		}
	}
	return groupedCountShape{}, false
}

func hasPartialAggOver(q *plan.Query, fact string) bool {
	return reachablePlanHasNode(q, func(n *plan.Node) bool {
		if n.NodeType != plan.Node_AGG || len(n.Children) != 1 {
			return false
		}
		child := q.Nodes[n.Children[0]]
		return child.NodeType == plan.Node_TABLE_SCAN && child.TableDef.Name == fact
	})
}

// requireNotNullCount checks COUNT's restored value, coalesce(v, 0), and
// returns v.
func requireNotNullCount(t *testing.T, restored *plan.Expr) *plan.Expr {
	t.Helper()
	require.Equal(t, int32(types.T_int64), restored.Typ.Id, "consumers keep observing COUNT's type")
	require.True(t, restored.Typ.NotNullable, "COUNT stays NOT NULL")
	fn := restored.GetF()
	require.Equal(t, "coalesce", fn.Func.ObjName)
	require.Len(t, fn.Args, 2)
	require.Equal(t, int64(0), fn.Args[1].GetLit().GetI64Val())
	return fn.Args[0]
}

// The finished plan uses positional column references, so match by name.
func requireRestoredCount(t *testing.T, s groupedCountShape, measure int, partialName, factKey string) {
	t.Helper()
	partial := s.partial.AggList[measure].GetF()
	require.Equal(t, partialName, partial.Func.ObjName)
	require.Len(t, s.partial.GroupBy, 1, "group facts by the complete join key")
	require.Contains(t, s.partial.GroupBy[0].GetCol().GetName(), factKey)
	merge := s.final.AggList[measure].GetF()
	require.Equal(t, "sum", merge.Func.ObjName)
	require.NotNil(t, merge.Args[0].GetCol(), "merge the partial count directly")
	value := requireNotNullCount(t, s.project.ProjectList[len(s.final.GroupBy)+measure])
	require.Equal(t, "cast", value.GetF().Func.ObjName)
	require.Equal(t, int32(types.T_int64), value.Typ.Id)
	require.NotNil(t, value.GetF().Args[0].GetCol(), "restore the merged sum")
}

// requireRootCount checks the finished plan's published output column.
func requireRootCount(t *testing.T, q *plan.Query, pos int) {
	t.Helper()
	root := q.Nodes[q.Steps[len(q.Steps)-1]]
	require.Greater(t, len(root.ProjectList), pos)
	typ := root.ProjectList[pos].Typ
	require.Equal(t, int32(types.T_int64), typ.Id)
	require.True(t, typ.NotNullable, "the published COUNT column is NOT NULL")
}

func TestGroupedCountPushdownSQL(t *testing.T) {
	t.Run("count star over a small dimension", func(t *testing.T) {
		q := buildGroupedCountPlan(t, `select n_name, count(*) from customer join nation
			on c_nationkey = n_nationkey group by n_name`)
		s, ok := findGroupedCountShape(q, "customer")
		require.True(t, ok)
		requireRestoredCount(t, s, 0, "starcount", "c_nationkey")
		requireRootCount(t, q, 1)
	})
	t.Run("dimension as large as the fact table", func(t *testing.T) {
		// The fact join-key NDV, not the dimension size, estimates the partial
		// groups; equal-width keys pay because the join then sees fewer rows.
		q := buildGroupedCountPlan(t, `select o_shippriority, count(*) from lineitem join orders
			on l_orderkey = o_orderkey group by o_shippriority`)
		s, ok := findGroupedCountShape(q, "lineitem")
		require.True(t, ok)
		requireRestoredCount(t, s, 0, "starcount", "l_orderkey")
		requireRootCount(t, q, 1)
	})
	t.Run("count of a fact column with other measures", func(t *testing.T) {
		q := buildGroupedCountPlan(t, `select n_name, count(c_acctbal), sum(c_acctbal), count(*)
			from customer join nation on c_nationkey = n_nationkey group by n_name`)
		s, ok := findGroupedCountShape(q, "customer")
		require.True(t, ok)
		requireRestoredCount(t, s, 0, "count", "c_nationkey")
		requireRestoredCount(t, s, 2, "starcount", "c_nationkey")
		require.Equal(t, "sum", s.partial.AggList[1].GetF().Func.ObjName)
		require.Equal(t, "sum", s.final.AggList[1].GetF().Func.ObjName)
		requireRootCount(t, q, 1)
		requireRootCount(t, q, 3)
	})
	for name, measure := range map[string]string{"count star": "count(*)", "count column": "count(c_acctbal)"} {
		t.Run("having sees the restored "+name, func(t *testing.T) {
			q := buildGroupedCountPlan(t, `select n_name, `+measure+` c from customer join nation
				on c_nationkey = n_nationkey group by n_name having `+measure+` > 1`)
			s, ok := findGroupedCountShape(q, "customer")
			require.True(t, ok)
			require.Empty(t, s.partial.FilterList, "HAVING must not filter partial counts")
			require.Len(t, s.final.FilterList, 1)
			cmp := s.final.FilterList[0].GetF()
			require.Equal(t, ">", cmp.Func.ObjName)
			value := requireNotNullCount(t, cmp.Args[0])
			require.Equal(t, "cast", value.GetF().Func.ObjName)
			require.NotNil(t, value.GetF().Args[0].GetCol(), "compare the restored merged count")
			requireRootCount(t, q, 1)
		})
		t.Run("outer query sees the restored "+name, func(t *testing.T) {
			q := buildGroupedCountPlan(t, `select x.c, x.c + 1 from (select n_name, `+measure+` c
				from customer join nation on c_nationkey = n_nationkey group by n_name) x where x.c > 0`)
			_, ok := findGroupedCountShape(q, "customer")
			require.True(t, ok)
			requireRootCount(t, q, 0)
			requireRootCount(t, q, 1)
		})
	}
	t.Run("legacy rule admits count over a filtered dimension", func(t *testing.T) {
		// The join-aware rule skips a filtered dimension; the legacy rule
		// admits because 25 fact keys group 15000 rows under a wide n_name.
		q := buildGroupedCountPlan(t, `select n_name, count(*) from customer join nation
			on c_nationkey = n_nationkey where n_regionkey = 1 group by n_name`)
		s, ok := findGroupedCountShape(q, "customer")
		require.True(t, ok)
		requireRestoredCount(t, s, 0, "starcount", "c_nationkey")
		dim := q.Nodes[s.join.Children[0]]
		if dim == s.partial {
			dim = q.Nodes[s.join.Children[1]]
		}
		require.Equal(t, "nation", dim.TableDef.Name)
		require.False(t, groupedDimensionUnfiltered(dim), "only the legacy rule can admit")
		requireRootCount(t, q, 1)
	})
	t.Run("sum over a unique fact key keeps the legacy decision", func(t *testing.T) {
		// SUM/MIN/MAX still price partial groups with the dimension bound.
		q := buildGroupedCountPlan(t, `select c2.c_name, sum(c1.c_acctbal) from customer c1 join customer c2
			on c1.c_custkey = c2.c_custkey where c2.c_acctbal < 0 group by c2.c_name`)
		s, ok := findGroupedCountShape(q, "customer")
		require.True(t, ok)
		require.Equal(t, "sum", s.partial.AggList[0].GetF().Func.ObjName)
		require.Empty(t, s.scan.FilterList, "the partial aggregate reads the unfiltered c1")
	})
	t.Run("count grouped by the join key needs no merge", func(t *testing.T) {
		q := buildGroupedCountPlan(t, `select n_nationkey, count(*) from customer join nation
			on c_nationkey = n_nationkey group by n_nationkey`)
		_, ok := findGroupedCountShape(q, "customer")
		require.False(t, ok, "the partial count is already final")
		require.True(t, hasPartialAggOver(q, "customer"))
		require.False(t, reachablePlanHasNode(q, func(n *plan.Node) bool {
			return n.NodeType == plan.Node_AGG && len(n.AggList) == 1 && n.AggList[0].GetF().Func.ObjName == "sum"
		}))
		requireRootCount(t, q, 1)
	})
	for _, tc := range []struct{ name, fact, sql string }{
		{"count distinct", "customer", `select n_name, count(distinct c_custkey) from customer join nation
			on c_nationkey = n_nationkey group by n_name`},
		{"count of a dimension column", "customer", `select n_name, count(n_comment) from customer join nation
			on c_nationkey = n_nationkey group by n_name`},
		{"count of an expression", "customer", `select n_name, count(c_custkey + 1) from customer join nation
			on c_nationkey = n_nationkey group by n_name`},
		{"left join", "customer", `select n_name, count(*) from customer left join nation
			on c_nationkey = n_nationkey group by n_name`},
		{"rollup", "customer", `select n_name, count(*) from customer join nation
			on c_nationkey = n_nationkey group by n_name with rollup`},
		{"inadmissible second measure", "customer", `select n_name, count(*), max(c_name) from customer join nation
			on c_nationkey = n_nationkey group by n_name`},
		{"non-key dimension column", "customer", `select n_name, count(*) from customer join nation
			on c_nationkey = n_regionkey group by n_name`},
		{"incomplete composite key", "lineitem", `select ps_comment, count(*) from lineitem join partsupp
			on l_partkey = ps_partkey group by ps_comment`},
		{"residual join predicate", "lineitem", `select o_shippriority, count(*) from lineitem join orders
			on l_orderkey = o_orderkey and l_linenumber < o_shippriority group by o_shippriority`},
		// A unique fact key gives no partial reduction, and the filtered
		// dimension would prune fact rows before aggregation.
		{"unique fact key count", "customer", `select c2.c_nationkey, count(*) from customer c1 join customer c2
			on c1.c_custkey = c2.c_custkey where c2.c_acctbal < 0 group by c2.c_nationkey`},
		{"unique fact key sum", "customer", `select c2.c_nationkey, sum(c1.c_acctbal) from customer c1 join customer c2
			on c1.c_custkey = c2.c_custkey where c2.c_acctbal < 0 group by c2.c_nationkey`},
		{"unique fact key max", "customer", `select c2.c_nationkey, max(c1.c_custkey) from customer c1 join customer c2
			on c1.c_custkey = c2.c_custkey where c2.c_acctbal < 0 group by c2.c_nationkey`},
		// A wide group key passes the legacy gate with the filtered dimension's
		// size, but the unique fact key keeps every row in a partial group.
		{"unique fact key count with a wide group", "customer", `select c2.c_name, count(*) from customer c1
			join customer c2 on c1.c_custkey = c2.c_custkey where c2.c_acctbal < 0 group by c2.c_name`},
		{"unique fact key column count with a wide group", "customer", `select c2.c_name, count(c1.c_acctbal)
			from customer c1 join customer c2 on c1.c_custkey = c2.c_custkey where c2.c_acctbal < 0 group by c2.c_name`},
		// The legacy gate rejects equal-width keys, and the join-aware gate
		// does not apply to a filtered dimension.
		{"filtered dimension", "lineitem", `select o_shippriority, count(*) from lineitem join orders
			on l_orderkey = o_orderkey where o_shippriority <> 1 group by o_shippriority`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := buildGroupedCountPlan(t, tc.sql)
			require.False(t, hasPartialAggOver(q, tc.fact), "no partial aggregate over %s", tc.fact)
		})
	}
}

func TestGroupedCountMergeAndAdmission(t *testing.T) {
	b, root := groupedSumTestBuilder(t)
	agg, join := b.qry.Nodes[3], b.qry.Nodes[2]
	fact, dim := b.qry.Nodes[join.Children[0]], b.qry.Nodes[join.Children[1]]
	tags := map[int32]bool{fact.BindingTags[0]: true}
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		m, err := BindFuncExprImplByPlanExpr(b.GetContext(), name, args)
		require.NoError(t, err)
		return m
	}
	star := bind("starcount", makePlan2Int64ConstExprWithType(1))
	count := bind("count", GetColExpr(fact.TableDef.Cols[1].Typ, fact.BindingTags[0], 1))
	require.True(t, b.canPreaggregateMeasure(star, tags))
	require.True(t, b.canPreaggregateMeasure(count, tags))
	for _, m := range []*plan.Expr{star, count} {
		name, isCount := groupedMeasureMergeName(m)
		require.Equal(t, "sum", name)
		require.True(t, isCount)
	}
	name, isCount := groupedMeasureMergeName(agg.AggList[0])
	require.Equal(t, "sum", name)
	require.False(t, isCount)
	name, isCount = groupedMeasureMergeName(bind("max", GetColExpr(fact.TableDef.Cols[0].Typ, fact.BindingTags[0], 0)))
	require.Equal(t, "max", name)
	require.False(t, isCount)

	reject := map[string]*plan.Expr{
		"dimension column": bind("count", GetColExpr(dim.TableDef.Cols[1].Typ, dim.BindingTags[0], 1)),
		"expression":       bind("count", bind("unary_plus", GetColExpr(fact.TableDef.Cols[1].Typ, fact.BindingTags[0], 1))),
		"null marker":      bind("starcount", makePlan2NullConstExprWithType()),
	}
	distinct := DeepCopyExpr(count)
	distinct.GetF().Func.Obj = int64(uint64(distinct.GetF().Func.Obj) | function.Distinct)
	reject["distinct"] = distinct
	prepared := DeepCopyExpr(count)
	prepared.GetF().Args[0].AuxId = -1
	reject["prepared argument"] = prepared
	wrongType := DeepCopyExpr(star)
	wrongType.Typ.Id = int32(types.T_int32)
	reject["result type"] = wrongType
	paramMarker := DeepCopyExpr(star)
	paramMarker.GetF().Args[0].GetLit().Src = &plan.Expr{}
	reject["literal source"] = paramMarker
	columnMarker := DeepCopyExpr(star)
	columnMarker.GetF().Args[0] = GetColExpr(fact.TableDef.Cols[0].Typ, fact.BindingTags[0], 0)
	reject["column marker"] = columnMarker
	for name, m := range reject {
		require.False(t, b.canPreaggregateMeasure(m, tags), name)
	}

	// The partial COUNT merges with SUM and the restored output keeps COUNT's
	// type. COUNT needs a known fact join-key NDV to be admitted.
	b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}}
	join.OnList[0].GetF().Args[0].Ndv = 5
	agg.AggList = []*plan.Expr{star}
	b.qry.Nodes[root].ProjectList[1].Typ = star.Typ
	b.pushDownGroupedMeasures(root)
	restore := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
	require.Equal(t, plan.Node_PROJECT, restore.NodeType)
	require.Equal(t, star.Typ, restore.ProjectList[1].Typ)
	requireNotNullCount(t, restore.ProjectList[1])
	partial := b.qry.Nodes[join.Children[0]]
	require.Equal(t, plan.Node_AGG, partial.NodeType)
	require.Equal(t, "starcount", partial.AggList[0].GetF().Func.ObjName)
	require.Equal(t, "sum", agg.AggList[0].GetF().Func.ObjName)
	require.Equal(t, partial.BindingTags[1], agg.AggList[0].GetF().Args[0].GetCol().RelPos)
}

func TestGroupedCountWithGuardedSumKeepsJoin(t *testing.T) {
	b, root := groupedSumTestBuilder(t)
	agg, join := b.qry.Nodes[3], b.qry.Nodes[2]
	fact := b.qry.Nodes[join.Children[0]].TableDef
	fact.Cols = append(fact.Cols, &plan.ColDef{Name: "txn", Typ: fact.Cols[0].Typ})
	fact.Name2ColIndex = map[string]int32{"key": 0, "value": 1, "txn": 2}
	fact.Pkey = &plan.PrimaryKeyDef{Names: []string{"txn"}, PkeyColName: "txn"}
	key := join.OnList[0].GetF().Args[0]
	c := key.GetCol()
	b.syntheticNDVCols = map[[2]int32]struct{}{{c.RelPos, c.ColPos}: {}}
	key.Ndv = 5
	bind := func(s string, args ...*plan.Expr) *plan.Expr {
		x, err := BindFuncExprImplByPlanExpr(b.GetContext(), s, args)
		require.NoError(t, err)
		return x
	}
	val, label := agg.AggList[0].GetF().Args[0], agg.GroupBy[0]
	agg.AggList = nil
	for _, name := range []string{"cash", "credit"} {
		cond := bind("=", DeepCopyExpr(label), makePlan2StringConstExprWithType(name))
		agg.AggList = append(agg.AggList, bind("sum", bind("case", cond, DeepCopyExpr(val), makePlan2NullConstExprWithType())))
	}
	// Guarded SUM factoring accepts SUM measures only; adding COUNT keeps the
	// original plan.
	agg.AggList = append(agg.AggList, bind("starcount", makePlan2Int64ConstExprWithType(1)))
	n := len(b.qry.Nodes)
	require.Equal(t, root, b.pushDownGroupedMeasures(root))
	require.Len(t, b.qry.Nodes, n)
	require.Same(t, b.qry.Nodes[0], b.qry.Nodes[join.Children[0]])
}

func TestGroupedCountKeyLookup(t *testing.T) {
	b, root := groupedSumTestBuilder(t)
	fact, join, agg := b.qry.Nodes[0], b.qry.Nodes[2], b.qry.Nodes[3]
	fk, pk := join.OnList[0].GetF().Args[0], join.OnList[0].GetF().Args[1]
	b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}}
	fk.Ndv = 5
	star, err := BindFuncExprImplByPlanExpr(b.GetContext(), "starcount", []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
	require.NoError(t, err)
	agg.AggList = []*plan.Expr{star}
	agg.GroupBy[0] = DeepCopyExpr(pk)
	b.qry.Nodes[root].ProjectList[0].Typ = pk.Typ
	b.qry.Nodes[root].ProjectList[1].Typ = star.Typ
	join.Stats = &plan.Stats{Outcnt: fact.Stats.Outcnt}
	agg.Stats = &plan.Stats{Outcnt: 5}
	b.pushDownGroupedMeasures(root)
	project := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
	require.Equal(t, plan.Node_PROJECT, project.NodeType)
	require.Same(t, join, b.qry.Nodes[project.Children[0]], "the join still rejects orphans and NULL keys")
	group := b.qry.Nodes[join.Children[0]]
	require.Equal(t, plan.Node_AGG, group.NodeType)
	require.Equal(t, "starcount", group.AggList[0].GetF().Func.ObjName)
	require.Equal(t, fact.BindingTags[0], group.GroupBy[0].GetCol().RelPos)
	require.Equal(t, group.BindingTags[1], project.ProjectList[1].GetCol().RelPos)
	require.Equal(t, star.Typ, project.ProjectList[1].Typ)
}

func TestGroupedPreaggregationPays(t *testing.T) {
	inf, nan := math.Inf(1), math.NaN()
	for _, tc := range []struct {
		name                       string
		rows, groups, wide, narrow float64
		want                       bool
	}{
		{"wide groups", 10000, 10, 66, 4, true},
		// (F-G)*w == F*n is not a saving.
		{"break even", 100, 50, 8, 4, false},
		{"just past break even", 100, 49, 8, 4, true},
		{"equal widths never pay", 8192, 258, 8, 8, false},
		{"groups equal rows", 100, 100, 64, 4, false},
		{"groups above rows", 100, 101, 64, 4, false},
		{"zero groups", 100, 0, 64, 4, false},
		{"negative groups", 100, -1, 64, 4, false},
		{"nan groups", 100, nan, 64, 4, false},
		{"infinite groups", 100, inf, 64, 4, false},
	} {
		require.Equal(t, tc.want, groupedPreaggregationPays(tc.rows, tc.groups, tc.wide, tc.narrow), tc.name)
	}
}

func TestGroupedJoinAwarePreaggregationPays(t *testing.T) {
	inf, nan := math.Inf(1), math.NaN()
	for _, tc := range []struct {
		name                             string
		rows, groups, join, wide, narrow float64
		want                             bool
	}{
		{"few fact keys", 8192, 258, 8192, 8, 8, true},
		{"narrower groups than keys", 100000, 25000, 100000, 4, 8, true},
		// (J-Gp)*w == Gp*n is not a saving.
		{"break even", 100, 50, 100, 8, 8, false},
		{"just past break even", 100, 49, 100, 8, 8, true},
		{"join drops most rows", 100, 10, 21, 8, 8, true},
		{"join drops too many rows", 100, 10, 20, 4, 8, false},
		// J is clamped to F: (min(1000,100)-50)*8 == 50*8.
		{"join rows above fact rows are clamped", 100, 50, 1000, 8, 8, false},
		{"clamped join rows still pay", 100, 49, 1000, 8, 8, true},
		{"unique fact key", 100, 100, 100, 64, 4, false},
		{"groups above rows", 100, 101, 100, 64, 4, false},
		{"zero groups", 100, 0, 100, 64, 4, false},
		{"negative groups", 100, -1, 100, 64, 4, false},
		{"nan groups", 100, nan, 100, 64, 4, false},
		{"infinite groups", 100, inf, 100, 64, 4, false},
		{"zero rows", 0, 0, 100, 64, 4, false},
		{"infinite rows", inf, 10, 100, 64, 4, false},
		{"nan rows", nan, 10, 100, 64, 4, false},
		{"zero join rows", 100, 10, 0, 64, 4, false},
		{"nan join rows", 100, 10, nan, 64, 4, false},
		{"infinite join rows", 100, 10, inf, 64, 4, false},
		{"unknown wide", 100, 10, 100, 0, 4, false},
		{"unknown narrow", 100, 10, 100, 64, 0, false},
		{"nan wide", 100, 10, 100, nan, 4, false},
		{"infinite narrow", 100, 10, 100, 64, inf, false},
	} {
		require.Equal(t, tc.want,
			groupedJoinAwarePreaggregationPays(tc.rows, tc.groups, tc.join, tc.wide, tc.narrow), tc.name)
	}
}

func TestGroupedDimensionUnfiltered(t *testing.T) {
	filter := makePlan2BoolConstExprWithType(true)
	for _, tc := range []struct {
		name string
		dim  *plan.Node
		want bool
	}{
		{"unfiltered", &plan.Node{Stats: &plan.Stats{Selectivity: 1}}, true},
		{"filter", &plan.Node{Stats: &plan.Stats{Selectivity: 1}, FilterList: []*plan.Expr{filter}}, false},
		{"block filter", &plan.Node{Stats: &plan.Stats{Selectivity: 1}, BlockFilterList: []*plan.Expr{filter}}, false},
		{"selective", &plan.Node{Stats: &plan.Stats{Selectivity: 0.5}}, false},
		{"unknown selectivity", &plan.Node{Stats: &plan.Stats{}}, false},
		{"no stats", &plan.Node{}, false},
	} {
		require.Equal(t, tc.want, groupedDimensionUnfiltered(tc.dim), tc.name)
	}
}

// TestGroupedPreaggregationRules drives both admission rules through the
// rewrite with an equal-width group key, which the legacy rule rejects.
func TestGroupedPreaggregationRules(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		fkNdv, dimSel, joinRows float64
		dimFilter               bool
		want                    bool
	}{
		{"join-aware admits few fact keys", 5, 1, 10000, false, true},
		{"unique fact key", 10000, 1, 10000, false, false},
		{"filtered dimension", 5, 1, 10000, true, false},
		{"selective dimension", 5, 0.5, 10000, false, false},
		{"unknown dimension selectivity", 5, 0, 10000, false, false},
		{"unknown fact key ndv", 0, 1, 10000, false, false},
		{"join output below the partial groups", 5, 1, 5, false, false},
		{"unknown join rows", 5, 1, 0, false, false},
		// J is clamped to the 10000 fact rows: (10000-5000)*w == 5000*w.
		{"join rows above fact rows are clamped", 5000, 1, 20000, false, false},
		{"clamped join rows still pay", 4999, 1, 20000, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, root := groupedSumTestBuilder(t)
			fact, dim, join, agg := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2], b.qry.Nodes[3]
			// Group by an int32 dimension attribute: wide == narrow.
			attr := &plan.ColDef{Name: "attr", Typ: fact.TableDef.Cols[0].Typ}
			dim.TableDef.Cols = append(dim.TableDef.Cols, attr)
			dim.TableDef.Name2ColIndex["attr"] = 2
			agg.GroupBy[0] = GetColExpr(attr.Typ, dim.BindingTags[0], 2)
			b.qry.Nodes[root].ProjectList[0].Typ = attr.Typ
			dim.Stats.Outcnt, dim.Stats.Selectivity = 100, tc.dimSel
			if tc.dimFilter {
				dim.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
			}
			if tc.fkNdv > 0 {
				b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}}
				join.OnList[0].GetF().Args[0].Ndv = tc.fkNdv
			}
			join.Stats = &plan.Stats{Outcnt: tc.joinRows}
			b.pushDownGroupedMeasures(root)
			partial := b.qry.Nodes[join.Children[0]]
			if !tc.want {
				require.Same(t, fact, partial)
				return
			}
			require.Equal(t, plan.Node_AGG, partial.NodeType)
			require.Same(t, fact, b.qry.Nodes[partial.Children[0]])
		})
	}
	t.Run("legacy rule is kept for a filtered dimension", func(t *testing.T) {
		b, root := groupedSumTestBuilder(t)
		fact, dim, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
		dim.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
		b.pushDownGroupedMeasures(root)
		require.Equal(t, plan.Node_AGG, b.qry.Nodes[join.Children[0]].NodeType)
		require.Same(t, fact, b.qry.Nodes[b.qry.Nodes[join.Children[0]].Children[0]])
	})
}

func TestGroupedLegacyGroups(t *testing.T) {
	b, _ := groupedSumTestBuilder(t)
	fact := b.qry.Nodes[0]
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		m, err := BindFuncExprImplByPlanExpr(b.GetContext(), name, args)
		require.NoError(t, err)
		return m
	}
	value := GetColExpr(fact.TableDef.Cols[1].Typ, fact.BindingTags[0], 1)
	sum, maxv := bind("sum", value), bind("max", DeepCopyExpr(value))
	star, count := bind("starcount", makePlan2Int64ConstExprWithType(1)), bind("count", DeepCopyExpr(value))
	nan := math.NaN()
	for _, tc := range []struct {
		name                  string
		measures              []*plan.Expr
		groups, partial, want float64
		partialOK             bool
	}{
		{"sum keeps the dimension bound", []*plan.Expr{sum}, 10, 10000, 10, true},
		{"min max keep the dimension bound", []*plan.Expr{maxv}, 10, 10000, 10, true},
		{"count star takes larger fact-key groups", []*plan.Expr{star}, 10, 10000, 10000, true},
		{"count column takes larger fact-key groups", []*plan.Expr{sum, count}, 10, 10000, 10000, true},
		{"count keeps a larger dimension bound", []*plan.Expr{star}, 100, 25, 100, true},
		{"count with equal estimates", []*plan.Expr{star}, 25, 25, 25, true},
		{"sum without a fact-key estimate", []*plan.Expr{sum}, 10, 0, 10, false},
	} {
		agg := &plan.Node{AggList: tc.measures}
		got, ok := groupedLegacyGroups(agg, tc.groups, tc.partial, tc.partialOK)
		require.True(t, ok, tc.name)
		require.Equal(t, tc.want, got, tc.name)
	}
	// COUNT without a fact-key estimate fails closed.
	for _, measures := range [][]*plan.Expr{{star}, {sum, count}} {
		_, ok := groupedLegacyGroups(&plan.Node{AggList: measures}, 10, 0, false)
		require.False(t, ok)
	}
	// A NaN fact-key estimate stays NaN, which the legacy gate rejects.
	got, ok := groupedLegacyGroups(&plan.Node{AggList: []*plan.Expr{star}}, 10, nan, true)
	require.True(t, ok)
	require.True(t, math.IsNaN(got))
	require.False(t, groupedPreaggregationPays(10000, got, 64, 4))
}

// TestGroupedCountLegacyRule drives the legacy rule through the rewrite with
// a filtered dimension, so the join-aware rule does not apply.
func TestGroupedCountLegacyRule(t *testing.T) {
	for _, tc := range []struct {
		name    string
		measure string
		fkNdv   float64
		want    bool
	}{
		{"count with few fact keys", "starcount", 100, true},
		{"count with unknown fact keys is not rewritten", "starcount", 0, false},
		{"sum with unknown fact keys keeps the dimension bound", "sum", 0, true},
		{"count with a unique fact key", "starcount", 10000, false},
		{"count with too many fact keys to pay", "starcount", 9900, false},
		{"sum with a unique fact key keeps the dimension bound", "sum", 10000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, root := groupedSumTestBuilder(t)
			fact, dim, join, agg := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2], b.qry.Nodes[3]
			dim.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
			if tc.measure == "starcount" {
				star, err := BindFuncExprImplByPlanExpr(b.GetContext(), "starcount",
					[]*plan.Expr{makePlan2Int64ConstExprWithType(1)})
				require.NoError(t, err)
				agg.AggList = []*plan.Expr{star}
				b.qry.Nodes[root].ProjectList[1].Typ = star.Typ
			}
			if tc.fkNdv > 0 {
				b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}}
				join.OnList[0].GetF().Args[0].Ndv = tc.fkNdv
			}
			join.Stats = &plan.Stats{Outcnt: fact.Stats.Outcnt}
			b.pushDownGroupedMeasures(root)
			partial := b.qry.Nodes[join.Children[0]]
			if !tc.want {
				require.Same(t, fact, partial)
				return
			}
			require.Equal(t, plan.Node_AGG, partial.NodeType)
			require.Equal(t, tc.measure, partial.AggList[0].GetF().Func.ObjName)
		})
	}
}

// TestGroupedCountRequiresFactKeyNdv checks that COUNT is never rewritten
// without a fact join-key NDV, under either rule, while SUM keeps the legacy
// decision.
func TestGroupedCountRequiresFactKeyNdv(t *testing.T) {
	for _, shape := range []struct {
		name string
		// joinAware groups by an int32 attribute of an unfiltered dimension,
		// which the legacy rule rejects; otherwise the group is a varchar.
		joinAware, dimFilter bool
	}{
		{"legacy rule with a filtered dimension", false, true},
		{"legacy rule with an unfiltered dimension", false, false},
		{"join-aware rule", true, false},
	} {
		for _, measure := range []string{"starcount", "count", "sum"} {
			for _, fkNdv := range []float64{0, 5} {
				want := fkNdv > 0 || (measure == "sum" && !shape.joinAware)
				t.Run(fmt.Sprintf("%s/%s/ndv=%v", shape.name, measure, fkNdv), func(t *testing.T) {
					b, root := groupedSumTestBuilder(t)
					fact, dim, join, agg := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2], b.qry.Nodes[3]
					value := GetColExpr(fact.TableDef.Cols[1].Typ, fact.BindingTags[0], 1)
					var m *plan.Expr
					var err error
					switch measure {
					case "starcount":
						m, err = BindFuncExprImplByPlanExpr(b.GetContext(), measure, []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
					case "count":
						m, err = BindFuncExprImplByPlanExpr(b.GetContext(), measure, []*plan.Expr{value})
					default:
						m = agg.AggList[0]
					}
					require.NoError(t, err)
					agg.AggList = []*plan.Expr{m}
					b.qry.Nodes[root].ProjectList[1].Typ = m.Typ
					if shape.joinAware {
						attr := &plan.ColDef{Name: "attr", Typ: fact.TableDef.Cols[0].Typ}
						dim.TableDef.Cols = append(dim.TableDef.Cols, attr)
						dim.TableDef.Name2ColIndex["attr"] = 2
						agg.GroupBy[0] = GetColExpr(attr.Typ, dim.BindingTags[0], 2)
						b.qry.Nodes[root].ProjectList[0].Typ = attr.Typ
						dim.Stats.Outcnt = 100
					}
					dim.Stats.Selectivity = 1
					if shape.dimFilter {
						dim.Stats.Selectivity = 0.5
						dim.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
					}
					if fkNdv > 0 {
						b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}}
						join.OnList[0].GetF().Args[0].Ndv = fkNdv
					}
					join.Stats = &plan.Stats{Outcnt: fact.Stats.Outcnt}
					b.pushDownGroupedMeasures(root)
					partial := b.qry.Nodes[join.Children[0]]
					if !want {
						require.Same(t, fact, partial)
						return
					}
					require.Equal(t, plan.Node_AGG, partial.NodeType)
					require.Equal(t, measure, partial.AggList[0].GetF().Func.ObjName)
					require.Same(t, fact, b.qry.Nodes[partial.Children[0]])
				})
			}
		}
	}
}

func TestGroupedJoinKeyTupleNdv(t *testing.T) {
	b, _ := groupedSumTestBuilder(t)
	fact := b.qry.Nodes[0]
	key := GetColExpr(fact.TableDef.Cols[0].Typ, fact.BindingTags[0], 0)
	other := GetColExpr(fact.TableDef.Cols[0].Typ, fact.BindingTags[0], 1)
	b.syntheticNDVCols = map[[2]int32]struct{}{{fact.BindingTags[0], 0}: {}, {fact.BindingTags[0], 1}: {}}

	_, ok := b.groupedJoinKeyTupleNdv(nil)
	require.False(t, ok)
	key.Ndv, other.Ndv = 4, 5
	ndv, ok := b.groupedJoinKeyTupleNdv([]*plan.Expr{key, other})
	require.True(t, ok)
	require.Equal(t, 20.0, ndv)
	for _, bad := range []float64{0, -1, math.NaN(), math.Inf(1)} {
		other.Ndv = bad
		_, ok = b.groupedJoinKeyTupleNdv([]*plan.Expr{key, other})
		require.False(t, ok, "ndv %v", bad)
	}
	key.Ndv, other.Ndv = math.MaxFloat64, math.MaxFloat64
	_, ok = b.groupedJoinKeyTupleNdv([]*plan.Expr{key, other})
	require.False(t, ok, "an overflowing product gives no bound")
}
