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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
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
		// The estimate of this filter, 5%, makes the ordinary comparison build on
		// the left.
		{NodeId: 3, NodeType: planpb.Node_FILTER, Children: []int32{2},
			FilterList: []*planpb.Expr{bind(">", col(1, 0), col(2, 1))}},
		scan(4, 3),
		{NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: joinType, Children: []int32{3, 4},
			OnList: []*planpb.Expr{bind("=", col(1, 0), col(3, 0)), bind("=", col(2, 1), col(3, 1))}},
	}
	builder.qry.Steps = []int32{5}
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

// When the check removes a right-sided choice, the right input becomes the hash
// side. The left input here is always a product of 2,500 rows that its ordinary
// estimate puts at 500, and the ordinary estimate of the right input is larger,
// so main builds on the left. Only a right input whose size is known, and which
// is still the smaller one, may change that.
func TestRightJoinBuildSideNeedsKnownRightInput(t *testing.T) {
	const left, right = graphTableID, graphTableID + 1
	typ := planpb.Type{Id: int32(types.T_int64)}
	stats := func(rows, ndvA, ndvB float64) *statsinfo.StatsInfo {
		info := &statsinfo.StatsInfo{TableCnt: rows, AccurateObjectNumber: 1, NdvMap: map[string]float64{}}
		for name, ndv := range map[string]float64{"a": ndvA, "b": ndvB} {
			if ndv > 0 {
				info.NdvMap[name] = ndv
			}
		}
		return info
	}
	col := func(tag, pos int32) *planpb.Expr {
		expr := GetColExpr(typ, tag, pos)
		expr.GetCol().Name = []string{"a", "b"}[pos]
		return expr
	}
	for _, tc := range []struct {
		name  string
		stats *statsinfo.StatsInfo // of both 1,000-row tables on the right; nil is none
		build func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32
		rows  float64 // what the check must assume for the right input
		right bool
	}{
		// The right input joins its two tables on b = a.
		{"no key has an NDV", stats(1000, 0, 0), joinScans(planpb.Node_INNER), math.Inf(1), true},
		{"one key has an NDV", stats(1000, 1, 0), joinScans(planpb.Node_INNER), math.Inf(1), true},
		{"known to be larger", stats(1000, 1, 1), joinScans(planpb.Node_INNER), 1_000_000, true},
		{"known to be smaller", stats(1000, 1000, 1000), joinScans(planpb.Node_INNER), 1000, false},
		{"LEFT join without NDVs", stats(1000, 0, 0), joinScans(planpb.Node_LEFT), math.Inf(1), true},
		{"LEFT join known to be larger", stats(1000, 1, 1), joinScans(planpb.Node_LEFT), 1_001_000, true},
		{"LEFT join known to be smaller", stats(1000, 1000, 1000), joinScans(planpb.Node_LEFT), 2000, false},
		// A quarter of the rows match 10 rows each, and the others still count:
		// 2,500 + 750 rows.
		{"LEFT join adds unmatched rows", stats(1000, 100, 400), joinScans(planpb.Node_LEFT), 3500, true},
		// An outer join keeps the 10,000 rows of a known product, however few
		// of them match the single row on its other side.
		{"LEFT join keeps a product", stats(1000, 100, 100), outerJoinOfProduct(planpb.Node_LEFT), 10_100, true},
		{"RIGHT join keeps a product", stats(1000, 100, 100), outerJoinOfProduct(planpb.Node_RIGHT), 10_100, true},
		{"FULL join keeps a product", stats(1000, 100, 100), outerJoinOfProduct(planpb.Node_OUTER), 10_101, true},
		// The unmatched rows are NULL on the other side of the outer join, which
		// the statistics of that table do not show. No filter above the join may
		// hide the 25,000 rows of the product.
		{"LEFT join below IS NULL", stats(20_000, 16_000, 16_000), filteredOuterJoinOfProduct(false), 25_001.5625, true},
		{"LEFT join below a projection and IS NULL", stats(20_000, 16_000, 16_000), filteredOuterJoinOfProduct(true), 25_001.5625, true},
		// The outer joins add a NULL to the 7 values of each key: 8^4 groups,
		// not 7^4.
		{"groups of optional columns", stats(1000, 7, 7), groupsOfOuterJoins, 4096, true},
		// A million pairs (a, b) form a million groups a * 1000 + b. The DISTINCT
		// rewrite turns that key into a column with the 1000 values of a.
		{"DISTINCT by an expression", stats(1_000_000, 1000, 1000), distinctGroups(true), 1_000_000, true},
		{"DISTINCT by a column", stats(1_000_000, 1000, 1000), distinctGroups(false), 1001, false},
		{"correlated key columns", stats(1000, 100, 100),
			func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
				second := DeepCopyExpr(on[0])
				for _, arg := range second.GetF().Args {
					arg.GetCol().ColPos = 1 - arg.GetCol().ColPos
					arg.GetCol().Name = []string{"a", "b"}[arg.GetCol().ColPos]
				}
				return joinScans(planpb.Node_INNER)(b, scan, add, append(on, second))
			}, 10_000, true},
		{"grouping sets", stats(1000, 1000, 1000),
			func(_ *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, _ []*planpb.Expr) int32 {
				return add(&planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{scan()},
					ExtraOptions: groupingSetExpandOptionPrefix + "4"})
			}, 4000, true},
		{"UNION ALL", stats(1000, 1000, 1000),
			func(_ *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, _ []*planpb.Expr) int32 {
				return add(&planpb.Node{NodeType: planpb.Node_UNION_ALL, Children: []int32{scan(), scan()}})
			}, 2000, false},
		{"unknown product below a SINGLE join", stats(1000, 0, 0),
			func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
				return add(&planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_SINGLE, OnList: on,
					Children: []int32{joinScans(planpb.Node_INNER)(b, scan, add, on), scan()}})
			}, math.Inf(1), true},
		{"unknown product below a LIMIT", stats(1000, 0, 0),
			func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
				id := joinScans(planpb.Node_INNER)(b, scan, add, on)
				return add(&planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{id},
					Limit: makePlan2Uint64ConstExprWithType(2000)})
			}, 2000, false},
		{"scan", stats(1000, 0, 0),
			func(_ *QueryBuilder, scan func() int32, _ func(*planpb.Node) int32, _ []*planpb.Expr) int32 {
				return scan()
			}, 1000, false},
		{"scan without statistics", nil,
			func(b *QueryBuilder, scan func() int32, _ func(*planpb.Node) int32, _ []*planpb.Expr) int32 {
				id := scan()
				b.qry.Nodes[id].Stats = DefaultStats()
				return id
			}, math.Inf(1), true},
		{"shared CTE", stats(1000, 1000, 1000),
			func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, _ []*planpb.Expr) int32 {
				id := scan()
				b.qry.Steps = append(b.qry.Steps, id)
				return add(&planpb.Node{NodeType: planpb.Node_SINK_SCAN, SourceStep: []int32{0},
					BindingTags: b.qry.Nodes[id].BindingTags})
			}, math.Inf(1), true},
	} {
		for _, joinType := range []planpb.Node_JoinType{
			planpb.Node_LEFT, planpb.Node_SEMI, planpb.Node_ANTI, planpb.Node_SINGLE,
		} {
			t.Run(joinType.String()+"/"+tc.name, func(t *testing.T) {
				ctx := &statsCacheCompilerContext{
					MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), statsCache: NewStatsCache()}
				builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
				ctx.statsCache.Set(left, stats(500, 100, 100))
				if tc.stats != nil {
					ctx.statsCache.Set(right, tc.stats)
				}
				add := func(node *planpb.Node) int32 {
					node.NodeId = int32(len(builder.qry.Nodes))
					builder.qry.Nodes = append(builder.qry.Nodes, node)
					ReCalcNodeStats(node.NodeId, builder, false, false, false)
					return node.NodeId
				}
				scan := func(tableID uint64, rows float64) int32 {
					tag := int32(len(builder.qry.Nodes) + 1)
					table := &planpb.TableDef{TblId: tableID, Cols: []*planpb.ColDef{{Name: "a", Typ: typ}, {Name: "b", Typ: typ}}}
					builder.tag2Table[tag] = table
					return add(&planpb.Node{NodeType: planpb.Node_TABLE_SCAN, TableDef: table, BindingTags: []int32{tag},
						Stats: &planpb.Stats{Outcnt: rows, Selectivity: 1, HashmapStats: &planpb.HashMapStats{}}})
				}
				// A scan's tag is its node ID plus one.
				equal := func(leftTag, leftPos, rightTag, rightPos int32) []*planpb.Expr {
					expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=",
						[]*planpb.Expr{col(leftTag, leftPos), col(rightTag, rightPos)})
					require.NoError(t, err)
					return []*planpb.Expr{expr}
				}

				product := add(&planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER,
					Children: []int32{scan(left, 500), scan(left, 500)}, OnList: equal(1, 1, 2, 0)})
				first := int32(len(builder.qry.Nodes) + 1)
				input := tc.build(builder, func() int32 { return scan(right, 1000) }, add, equal(first, 1, first+1, 0))
				join := builder.qry.Nodes[add(&planpb.Node{NodeType: planpb.Node_JOIN, JoinType: joinType,
					Children: []int32{product, input}, OnList: equal(1, 0, first, 0)})]

				builder.qry.Steps = append(builder.qry.Steps, join.NodeId)

				require.Equal(t, 500.0, builder.qry.Nodes[product].Stats.Outcnt)
				require.Equal(t, 2500.0, builder.fanoutAwareRows(product))
				require.Less(t, 500*1.2, builder.qry.Nodes[input].Stats.Outcnt, "main builds on the left")
				require.Equal(t, tc.rows, builder.fanoutCeilingRows(input))
				builder.determineBuildAndProbeSide(join.NodeId, false)
				require.Equal(t, tc.right, join.IsRightJoin)
			})
		}
	}
}

func joinScans(joinType planpb.Node_JoinType) func(
	*QueryBuilder, func() int32, func(*planpb.Node) int32, []*planpb.Expr) int32 {
	return func(_ *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
		return add(&planpb.Node{NodeType: planpb.Node_JOIN, JoinType: joinType,
			Children: []int32{scan(), scan()}, OnList: on})
	}
}

func TestFanoutAwareRows(t *testing.T) {
	builder := graphPlanBuilder(t, planpb.Node_ANTI, 450_000, 10_000)
	require.Equal(t, 450_000.0, builder.fanoutAwareRows(0), "a scan keeps its estimate")
	require.InDelta(t, 450_000.0*45, builder.fanoutAwareRows(2), 1)
	require.InDelta(t, 450_000.0*45*0.1, builder.fanoutAwareRows(3), 1, "a filter applies to the fan-out")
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

	// A key counts as unique when its NDV exceeds 95% of the table's rows, as
	// in join ordering. Just below that bound the key repeats and the fan-out
	// estimate applies; just above it the join keeps Outcnt.
	for _, tc := range []struct {
		name   string
		ndv    float64
		raised bool
	}{
		{"just below the unique bound", 450_000 * 0.94, true},
		{"just above the unique bound", 450_000 * 0.96, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := graphPlanBuilder(t, planpb.Node_ANTI, 450_000, tc.ndv)
			ordinary, formula := builder.qry.Nodes[2].Stats.Outcnt, 450_000.0*450_000/tc.ndv
			require.Less(t, ordinary, formula, "the formula alone would raise the estimate")
			want := ordinary
			if tc.raised {
				want = formula
			}
			require.InDelta(t, want, builder.fanoutAwareRows(2), 1)
		})
	}
}

// Through the whole planner, on SF100 statistics: a LEFT join whose left input
// is a filtered INNER join, against a filtered part input. On the first pass
// the left input is estimated well below the part input, so main builds the
// hash table on it (a RIGHT join). The fan-out check must keep that choice when
// one key of the INNER join is unique, and override it only when the key
// repeats on both sides.
func TestRightJoinBuildSideFanoutThroughPlanner(t *testing.T) {
	const outer = ") x left join (select p_partkey, p_name from part where p_size = 1) p on p.p_partkey = x.l_partkey"
	for _, tc := range []struct {
		name     string
		inner    string
		partRows float64 // p_size = 1 keeps 20M / NDV(p_size) parts
		want     planpb.Node_JoinType
	}{
		{
			// s_suppkey is unique: each lineitem row meets at most one
			// supplier. With both inputs filtered, the fan-out formula
			// exceeds the ordinary estimate only because it leaves out the
			// join selectivity, not because rows repeat.
			name: "unique supplier key",
			inner: "select s_suppkey, l_partkey from supplier join lineitem on s_suppkey = l_suppkey " +
				"where s_nationkey = 1 and l_shipdate = date '1995-03-15'",
			partRows: 10_000,
			want:     planpb.Node_RIGHT,
		},
		{
			// ps_suppkey and l_suppkey both repeat: each supplier has 80
			// partsupp rows and 600 lineitem rows.
			name: "many-to-many supplier key",
			inner: "select ps_partkey, l_partkey from partsupp join lineitem on ps_suppkey = l_suppkey " +
				"where ps_availqty < 10 and l_shipdate = date '1995-03-15'",
			partRows: 100_000,
			want:     planpb.Node_LEFT,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := optimizeTPCHWithStats(t, "select p.p_name, x.l_partkey from ("+tc.inner+outer,
				map[string]float64{"p_size": 20e6 / tc.partRows})
			var joins []planpb.Node_JoinType
			for _, n := range query.Nodes {
				if n.NodeType == planpb.Node_JOIN && n.JoinType != planpb.Node_INNER {
					joins = append(joins, n.JoinType)
				}
			}
			require.Equal(t, []planpb.Node_JoinType{tc.want}, joins)
		})
	}
}

// outerJoinOfProduct joins the product of two scans with one row.
func outerJoinOfProduct(joinType planpb.Node_JoinType) func(
	*QueryBuilder, func() int32, func(*planpb.Node) int32, []*planpb.Expr) int32 {
	return func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
		children := []int32{joinScans(planpb.Node_INNER)(b, scan, add, on), scan()}
		b.qry.Nodes[children[1]].Stats.Outcnt = 1
		outer := DeepCopyExpr(on[0])
		outer.GetF().Args[1].GetCol().RelPos = b.qry.Nodes[children[1]].BindingTags[0]
		if joinType == planpb.Node_RIGHT {
			children[0], children[1] = children[1], children[0]
		}
		return add(&planpb.Node{NodeType: planpb.Node_JOIN, JoinType: joinType, Children: children, OnList: []*planpb.Expr{outer}})
	}
}

// groupsOfOuterJoins joins two optional inputs to a scan and groups by both
// columns of each.
func groupsOfOuterJoins(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
	id := scan()
	keys := make([]*planpb.Expr, 0, 4)
	for range 2 {
		optional := scan()
		cond := DeepCopyExpr(on[0])
		key := cond.GetF().Args[1]
		key.GetCol().RelPos = b.qry.Nodes[optional].BindingTags[0]
		second := DeepCopyExpr(key)
		second.GetCol().ColPos, second.GetCol().Name = 1, "b"
		keys = append(keys, DeepCopyExpr(key), second)
		id = add(&planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT,
			Children: []int32{id, optional}, OnList: []*planpb.Expr{cond}})
	}
	return add(&planpb.Node{NodeType: planpb.Node_AGG, Children: []int32{id}, GroupBy: keys})
}

// distinctGroups counts the distinct values of b in a scan of a million rows,
// by a * 1000 + b or by a, after the DISTINCT rewrite.
func distinctGroups(expression bool) func(
	*QueryBuilder, func() int32, func(*planpb.Node) int32, []*planpb.Expr) int32 {
	return func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
		bind := func(name string, args ...*planpb.Expr) *planpb.Expr {
			expr, err := BindFuncExprImplByPlanExpr(b.GetContext(), name, args)
			if err != nil {
				panic(err)
			}
			return expr
		}
		id := scan()
		b.qry.Nodes[id].Stats.Outcnt = 1_000_000
		key := DeepCopyExpr(on[0].GetF().Args[1])
		key.GetCol().RelPos = b.qry.Nodes[id].BindingTags[0]
		value := DeepCopyExpr(key)
		value.GetCol().ColPos, value.GetCol().Name = 1, "b"
		count := bind("count", DeepCopyExpr(value))
		count.GetF().Func.Obj = int64(uint64(count.GetF().Func.Obj) | function.Distinct)
		if expression {
			key = bind("+", bind("*", key, makePlan2Int64ConstExprWithType(1000)), value)
		}
		id = add(&planpb.Node{NodeType: planpb.Node_AGG, Children: []int32{id},
			GroupBy: []*planpb.Expr{key}, AggList: []*planpb.Expr{count}})
		// The rewrite creates nodes and tags itself.
		b.ctxByNode, b.nextBindTag = make([]*BindContext, len(b.qry.Nodes)), 1000
		if err := b.optimizeDistinctAgg(id); err != nil {
			panic(err)
		}
		pairs := b.qry.Nodes[id].Children[0]
		if b.qry.Nodes[pairs].NodeType != planpb.Node_AGG {
			panic("the aggregate was not rewritten")
		}
		ReCalcNodeStats(pairs, b, false, false, false)
		ReCalcNodeStats(id, b, false, false, false)
		return id
	}
}

// filteredOuterJoinOfProduct joins the product of two 20,000-row scans with one
// row and keeps the rows without a match.
func filteredOuterJoinOfProduct(project bool) func(
	*QueryBuilder, func() int32, func(*planpb.Node) int32, []*planpb.Expr) int32 {
	return func(b *QueryBuilder, scan func() int32, add func(*planpb.Node) int32, on []*planpb.Expr) int32 {
		id := outerJoinOfProduct(planpb.Node_LEFT)(b, func() int32 {
			id := scan()
			b.qry.Nodes[id].Stats.Outcnt = 20_000
			return id
		}, add, on)
		column := DeepCopyExpr(b.qry.Nodes[id].OnList[0].GetF().Args[1])
		filter, err := BindFuncExprImplByPlanExpr(b.GetContext(), "isnull", []*planpb.Expr{column})
		if err != nil {
			panic(err)
		}
		if project {
			id = add(&planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{id}})
		}
		return add(&planpb.Node{NodeType: planpb.Node_FILTER, Children: []int32{id}, FilterList: []*planpb.Expr{filter}})
	}
}

// Through the whole planner, on SF100 statistics: the left input is the
// many-to-many product of the previous test, the right input joins two filtered
// part inputs on p_retailprice. The ordinary estimates favour the left input as
// the hash side. Only when the NDV of p_retailprice shows the right input to be
// the smaller one may the fan-out check change that.
func TestRightJoinBuildSideNeedsKnownRightInputThroughPlanner(t *testing.T) {
	const (
		product = "select p.*, x.l_partkey from (" +
			"select l_partkey from partsupp join lineitem on ps_suppkey = l_suppkey " +
			"where ps_availqty < 10 and l_shipdate = date '1995-03-15') x left join ("
		parts = "select p1.p_partkey, p2.p_name%s from part p1 join part p2 on p1.p_retailprice = p2.p_retailprice%s " +
			"where p1.p_size = 1 and p2.p_size = 1) p on p.p_partkey = x.l_partkey"
		// Keeps every row of the parts product and joins one customer to it.
		outer = " left join (select c_custkey, c_name from customer where c_custkey = 7) c on c.c_custkey = p2.p_partkey"
	)
	plain, nested := product+fmt.Sprintf(parts, "", ""), product+fmt.Sprintf(parts, ", c.c_name", outer)
	// Almost every row of the parts product has no customer. Projecting c_name
	// keeps the filter above the join, instead of turning it into an ANTI join.
	unmatched := strings.Replace(nested, "p2.p_size = 1", "p2.p_size = 1 and c.c_name is null", 1)
	for _, tc := range []struct {
		name string
		sql  string
		size float64 // NDV of p_size: each side keeps 20M / size parts
		ndv  float64 // of p_retailprice
		want []planpb.Node_JoinType
	}{
		{"no NDV", plain, 20, 0, []planpb.Node_JoinType{planpb.Node_RIGHT}},
		{"known to be larger", plain, 20, 1000, []planpb.Node_JoinType{planpb.Node_RIGHT}},
		{"known to be smaller", plain, 20, 20e6, []planpb.Node_JoinType{planpb.Node_LEFT}},
		{"outer join known to be larger", nested, 20, 1000, []planpb.Node_JoinType{planpb.Node_LEFT, planpb.Node_RIGHT}},
		{"outer join known to be smaller", nested, 20, 20e6, []planpb.Node_JoinType{planpb.Node_LEFT, planpb.Node_LEFT}},
		{"IS NULL above an outer join", unmatched, 3, 4.4e6, []planpb.Node_JoinType{planpb.Node_LEFT, planpb.Node_RIGHT}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := optimizeTPCHWithStats(t, tc.sql, map[string]float64{"p_size": tc.size, "p_retailprice": tc.ndv})
			var joins []planpb.Node_JoinType
			for _, n := range query.Nodes {
				if n.NodeType == planpb.Node_JOIN && n.JoinType != planpb.Node_INNER {
					joins = append(joins, n.JoinType)
				}
			}
			require.Equal(t, tc.want, joins)
		})
	}
}

// wideProduct makes the left product of the planner tests wide. The check then
// depends on the rows of the right input only, not on its memory.
var wideProduct = map[string]float64{"l_comment": 1000}

// Through the whole planner, on SF100 statistics: the right input groups by
// seven columns of two optional tables, with 8 values each. Their NDVs allow
// 8^7 = 2.1 million groups, a little less than the left product of the previous
// tests times 1.2. With the NULLs of the outer joins there can be 9^7 = 4.8
// million, so the hash table must stay on the left input.
func TestRightJoinBuildSideCountsNullGroupsThroughPlanner(t *testing.T) {
	const keys = "c_nationkey, c_mktsegment, c_phone, o_orderstatus, o_orderpriority, o_clerk, o_shippriority"
	for _, tc := range []struct {
		name string
		ndv  float64
		want planpb.Node_JoinType
	}{
		{"only with NULLs larger", 8, planpb.Node_RIGHT},
		{"smaller with NULLs", 7, planpb.Node_LEFT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ndv := make(map[string]float64)
			for _, key := range strings.Split(keys, ", ") {
				ndv[key] = tc.ndv
			}
			query := optimizeTPCHWithStats(t, "select g.*, x.* from ("+
				"select l_partkey, l_comment from partsupp join lineitem on ps_suppkey = l_suppkey "+
				"where ps_availqty < 10 and l_shipdate = date '1995-03-15') x left join ("+
				"select "+keys+", count(*) from part left join customer on c_custkey = p_partkey "+
				"left join orders on o_orderkey = p_partkey group by "+keys+
				") g on g.c_nationkey = x.l_partkey", ndv, wideProduct)
			top := query.Nodes[query.Steps[len(query.Steps)-1]]
			for top.NodeType != planpb.Node_JOIN {
				top = query.Nodes[top.Children[0]]
			}
			require.Equal(t, tc.want, top.JoinType)
		})
	}
}

// Through the whole planner, on SF100 statistics: the right input groups the
// 150 million orders and counts distinct values, against the left product of
// the previous tests. The planner rewrites the DISTINCT into nested aggregates,
// where the group keys are columns of the inner one. The estimate is always 1.5
// million groups, which is the smaller input, and columns have no more. But it
// takes an expression for its first column, and that can have a value for each
// order.
func TestRightJoinBuildSideOfDistinctGroupsThroughPlanner(t *testing.T) {
	ndv := map[string]float64{"o_custkey": 1.5e6,
		"o_shippriority": 35, "o_orderstatus": 35, "o_orderpriority": 35, "o_clerk": 35}
	const more = ", o_orderstatus, o_orderpriority, o_clerk"
	for _, tc := range []struct {
		name, key, more, distinct string
		aggs                      int
		want                      planpb.Node_JoinType
	}{
		{"column", "o_custkey", "", "o_orderdate", 2, planpb.Node_LEFT},
		{"expression", "o_custkey * 100 + o_shippriority", "", "o_orderdate", 2, planpb.Node_RIGHT},
		{"columns and tuple", "o_shippriority", more, "o_orderkey, o_custkey", 3, planpb.Node_LEFT},
		{"expression and tuple", "o_shippriority + o_custkey * 100", more, "o_orderkey, o_custkey", 3, planpb.Node_RIGHT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := optimizeTPCHWithStats(t, "select g.*, x.* from ("+
				"select l_partkey, l_comment from partsupp join lineitem on ps_suppkey = l_suppkey "+
				"where ps_availqty < 10 and l_shipdate = date '1995-03-15') x left join ("+
				"select "+tc.key+" as k, count(distinct "+tc.distinct+") from orders group by "+tc.key+tc.more+
				") g on g.k = x.l_partkey", ndv, wideProduct)
			aggs := 0
			for _, node := range query.Nodes {
				if node.NodeType == planpb.Node_AGG {
					aggs++
				}
			}
			require.Equal(t, tc.aggs, aggs, "the DISTINCT was rewritten")
			top := query.Nodes[query.Steps[len(query.Steps)-1]]
			for top.NodeType != planpb.Node_JOIN {
				top = query.Nodes[top.Children[0]]
			}
			require.Equal(t, tc.want, top.JoinType)
		})
	}
}

// Through the whole planner, on SF100 statistics: the right input has half a
// million rows, the left product of the previous tests 1.9 million. The hash
// table must only move to the right input if it also needs less memory there,
// with all the columns that are read from that side.
func TestRightJoinBuildSideCountsWidthThroughPlanner(t *testing.T) {
	const narrow, wide = "x.l_partkey", "x.l_partkey, x.l_comment"
	for _, tc := range []struct {
		name  string
		left  string  // columns read from the product
		right string  // and from part
		on    string  // join condition besides the key
		bytes float64 // average size of p_comment
		want  planpb.Node_JoinType
	}{
		{"wide payload not read", narrow, "p.p_size", "", 1000, planpb.Node_LEFT},
		{"small payload", narrow, "p.p_comment", "", 24, planpb.Node_LEFT},
		{"wide payload", narrow, "p.p_comment", "", 1000, planpb.Node_RIGHT},
		{"wide payload in the join condition", narrow, "p.p_size", " and p.p_comment > cast(x.l_partkey as char)", 1000, planpb.Node_RIGHT},
		{"wide payload on both sides", wide, "p.p_comment", "", 1000, planpb.Node_LEFT},
		{"payload of unknown size", narrow, "p.p_comment", "", 0, planpb.Node_RIGHT},
		{"computed payload", narrow, "p.note", "", 24, planpb.Node_RIGHT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := optimizeTPCHWithStats(t, "select "+tc.left+", "+tc.right+" from ("+
				"select l_partkey, l_comment from partsupp join lineitem on ps_suppkey = l_suppkey "+
				"where ps_availqty < 10 and l_shipdate = date '1995-03-15') x left join ("+
				"select p_partkey, p_size, p_comment, repeat(p_comment, 100) as note from part where p_size = 1) p "+
				"on p.p_partkey = x.l_partkey"+tc.on, map[string]float64{"p_size": 40},
				wideProduct, map[string]float64{"p_comment": tc.bytes})
			var joins []planpb.Node_JoinType
			for _, n := range query.Nodes {
				if n.NodeType == planpb.Node_JOIN && n.JoinType != planpb.Node_INNER {
					joins = append(joins, n.JoinType)
				}
			}
			require.Equal(t, []planpb.Node_JoinType{tc.want}, joins)
		})
	}
}

// Through the whole planner: the shape of LSQB query 9, which the check is
// for. It counts the friends of friends that are not friends, with a product of
// two hops and the interests of the last person. partsupp stands in for the
// friendships and lineitem for the interests. The hash table must be on the
// friendships, of which only the two keys are read.
func TestRightJoinBuildSideOfTwoHopsThroughPlanner(t *testing.T) {
	query := optimizeTPCHWithStats(t, "select count(*) from partsupp k1 "+
		"join partsupp k2 on k1.ps_suppkey = k2.ps_partkey join lineitem i on i.l_partkey = k2.ps_suppkey "+
		"where k1.ps_partkey <> k2.ps_suppkey and not exists (select 1 from partsupp k3 "+
		"where k3.ps_partkey = k1.ps_partkey and k3.ps_suppkey = k2.ps_suppkey)",
		map[string]float64{"ps_partkey": 1e6, "ps_suppkey": 1e6, "l_partkey": 1e6},
		map[string]float64{"ps_comment": 1000})
	anti := 0
	for _, n := range query.Nodes {
		if n.NodeType == planpb.Node_JOIN && n.JoinType == planpb.Node_ANTI {
			anti++
			require.False(t, n.IsRightJoin)
		}
	}
	require.Equal(t, 1, anti)
}

// The memory of a hash side depends on the columns that are read above the
// join. When these are not known, the ordinary choice stands.
func TestRightJoinBuildSideNeedsKnownReaders(t *testing.T) {
	for _, tc := range []struct {
		name  string
		above []planpb.Node_NodeType // from the join to the root of the step
		step  bool
		right bool
	}{
		{"projection", []planpb.Node_NodeType{planpb.Node_PROJECT}, true, false},
		{"filter below a projection", []planpb.Node_NodeType{planpb.Node_FILTER, planpb.Node_PROJECT}, true, false},
		{"lock", []planpb.Node_NodeType{planpb.Node_LOCK_OP}, true, true},
		{"filter below a lock", []planpb.Node_NodeType{planpb.Node_FILTER, planpb.Node_LOCK_OP}, true, true},
		{"projection hides the join from a lock", []planpb.Node_NodeType{planpb.Node_PROJECT, planpb.Node_LOCK_OP}, true, false},
		{"not part of a step", []planpb.Node_NodeType{planpb.Node_PROJECT}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := graphPlanBuilder(t, planpb.Node_LEFT, 450_000, 10_000)
			builder.qry.Steps = nil
			root := int32(5)
			for _, nodeType := range tc.above {
				node := &planpb.Node{NodeId: root + 1, NodeType: nodeType, Children: []int32{root}}
				builder.qry.Nodes = append(builder.qry.Nodes, node)
				root = node.NodeId
			}
			if tc.step {
				builder.qry.Steps = []int32{root}
			}
			builder.determineBuildAndProbeSide(5, false)
			require.Equal(t, tc.right, builder.qry.Nodes[5].IsRightJoin)
		})
	}
}

// Groups never outnumber the input rows or the combinations of their keys,
// where NULL is one more value that the NDV of a column does not count. The
// ordinary estimate can be below both, so it does not count. A residual filter
// can keep all of its input, not only the 5% of the ordinary estimate.
func TestFanoutCeilingRowsOfGroupsAndFilters(t *testing.T) {
	const rows = 450_000
	for _, tc := range []struct {
		name   string
		ndv    float64
		input  float64 // rows the scan's own filter keeps
		having bool
		key    string // function of the key column, if any
		want   float64
	}{
		{"known groups", 10_000, rows, false, "", 10_001},
		{"no NDV for the group key", 0, rows, false, "", rows},
		{"HAVING", 10_000, rows, true, "", 10_001},
		{"more keys than filtered rows", 10_000, 9000, false, "", 9000},
		{"expression key", 10_000, rows, false, "abs", rows},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := graphPlanBuilder(t, planpb.Node_ANTI, rows, tc.ndv)
			filter, scan := builder.qry.Nodes[3], builder.qry.Nodes[4]
			scan.Stats.Outcnt, scan.Stats.Selectivity = tc.input, tc.input/rows
			key := DeepCopyExpr(builder.qry.Nodes[5].OnList[0].GetF().Args[1])
			if tc.key != "" {
				var err error
				key, err = BindFuncExprImplByPlanExpr(builder.GetContext(), tc.key, []*planpb.Expr{key})
				require.NoError(t, err)
			}
			agg := &planpb.Node{NodeId: 6, NodeType: planpb.Node_AGG, Children: []int32{4}, GroupBy: []*planpb.Expr{key}}
			if tc.having {
				agg.FilterList = filter.FilterList
			}
			builder.qry.Nodes = append(builder.qry.Nodes, agg)
			ReCalcNodeStats(6, builder, false, false, false)
			require.Equal(t, tc.want, builder.fanoutCeilingRows(6))
			require.LessOrEqual(t, agg.Stats.Outcnt, tc.want)

			// The ordinary estimate of a difference of equal inputs is 0 rows.
			builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{NodeId: 7, NodeType: planpb.Node_MINUS, Children: []int32{4, 4}})
			ReCalcNodeStats(7, builder, false, false, false)
			require.Zero(t, builder.qry.Nodes[7].Stats.Outcnt)
			require.Equal(t, tc.input, builder.fanoutCeilingRows(7))

			filter.Children[0] = 4
			ReCalcNodeStats(3, builder, false, false, false)
			require.InDelta(t, tc.input*0.05, filter.Stats.Outcnt, 1)
			require.Equal(t, tc.input, builder.fanoutCeilingRows(3))
		})
	}
}
