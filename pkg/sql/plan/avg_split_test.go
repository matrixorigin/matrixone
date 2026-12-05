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
	"sort"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/stretchr/testify/require"
)

// planAggregatesAndFinalizers returns the aggregate names of every AGG node,
// sorted, and the number of _avg_from_sum calls anywhere in the plan.
func planAggregatesAndFinalizers(query *planpb.Query) ([]string, int) {
	var aggs []string
	finalizers := 0
	var count func(*planpb.Expr)
	count = func(expr *planpb.Expr) {
		if f := expr.GetF(); f != nil {
			if f.Func.ObjName == "_avg_from_sum" {
				finalizers++
			}
			for _, arg := range f.Args {
				count(arg)
			}
		}
	}
	for nodeID := range cteReachablePlanNodes(query) {
		node := query.Nodes[nodeID]
		if node.NodeType == planpb.Node_AGG {
			for _, agg := range node.AggList {
				aggs = append(aggs, agg.GetF().Func.ObjName)
			}
		}
		for _, list := range [][]*planpb.Expr{node.ProjectList, node.FilterList} {
			for _, expr := range list {
				count(expr)
			}
		}
		for _, order := range node.OrderBy {
			count(order.Expr)
		}
	}
	sort.Strings(aggs)
	return aggs, finalizers
}

func TestSplitAvgAggregatesPlan(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sql        string
		aggs       []string
		finalizers int
	}{
		{"tpch q1", `select l_returnflag, l_linestatus,
			sum(l_quantity), sum(l_extendedprice),
			sum(l_extendedprice * (1 - l_discount)),
			avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*)
			from lineitem where l_shipdate <= date '1998-09-02'
			group by l_returnflag, l_linestatus order by l_returnflag, l_linestatus`,
			// avg(l_discount) gets a sum(l_discount); count(*) serves all three.
			[]string{"starcount", "sum", "sum", "sum", "sum"}, 3},
		{"scalar aggregate", `select sum(l_quantity), avg(l_quantity), count(*) from lineitem`,
			[]string{"starcount", "sum"}, 1},
		// AVG(BIGINT) divides exactly, but the split would add or reuse a
		// SUM(BIGINT), which the Sirius export declines.
		{"bigint column", `select sum(l_orderkey), avg(l_orderkey), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
		// One reader takes the call; more readers share one in a PROJECT.
		{"avg in having", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1`,
			[]string{"starcount", "sum"}, 1},
		{"avg in order by", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag order by avg(l_quantity)`,
			[]string{"starcount", "sum"}, 1},
		{"avg in having and order by", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1 order by avg(l_quantity)`,
			[]string{"starcount", "sum"}, 1},
		{"avg in select and having", `select l_returnflag, avg(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1`,
			[]string{"starcount", "sum"}, 1},
		// The sort reads the slot itself, not the projected column.
		{"avg in select and order by", `select l_returnflag, avg(l_quantity), count(*) from lineitem
			group by l_returnflag order by avg(l_quantity)`,
			[]string{"starcount", "sum"}, 1},
		{"avg twice in select", `select avg(l_quantity), avg(l_quantity) + 1, count(*) from lineitem`,
			[]string{"starcount", "sum"}, 1},
		{"nullable column with its count", `select sum(sal), avg(sal), count(sal) from constraint_test.emp`,
			[]string{"count", "sum"}, 1},
		{"sum added beside a reused count", `select avg(l_quantity), count(*) from lineitem`,
			[]string{"starcount", "sum"}, 1},
		{"different column", `select sum(l_tax), avg(l_quantity), count(*) from lineitem`,
			[]string{"starcount", "sum", "sum"}, 1},
		// AVG(INT32) keeps a native int64 sum, not one exact division of SUM's
		// result by the count: it stays whole, even beside its SUM.
		{"int32 with its sum", `select sum(l_partkey), avg(l_partkey), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
		{"int32 without its sum", `select avg(l_partkey), count(*) from lineitem`,
			[]string{"avg", "starcount"}, 0},
		// Adding a count would turn one executor into two.
		{"missing count", `select sum(l_quantity), avg(l_quantity) from lineitem`,
			[]string{"avg", "sum"}, 0},
		{"standalone avg", `select l_returnflag, avg(l_quantity) from lineitem group by l_returnflag`,
			[]string{"avg"}, 0},
		// count(*) also counts the rows where a nullable column is NULL.
		{"nullable column with count star", `select sum(sal), avg(sal), count(*) from constraint_test.emp`,
			[]string{"avg", "starcount", "sum"}, 0},
		// A left join can make a NOT NULL column NULL in the aggregate input.
		{"outer join input", `select sum(l_quantity), avg(l_quantity), count(*)
			from orders left join lineitem on o_orderkey = l_orderkey`,
			[]string{"avg", "starcount", "sum"}, 0},
		{"distinct avg", `select sum(l_quantity), avg(distinct l_quantity), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
		// Sharing an expression's sum would evaluate the expression twice.
		{"expression argument", `select sum(l_quantity + 1), avg(l_quantity + 1), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			aggs, finalizers := planAggregatesAndFinalizers(p.GetQuery())
			require.Equal(t, tc.aggs, aggs)
			require.Equal(t, tc.finalizers, finalizers)
		})
	}
}

// TestSharedAvgFinalizerPlan: an AVG that several expressions read is
// finalized once, in a PROJECT directly above its aggregate, and every reader
// takes that column. A HAVING that reads it becomes a FILTER above the
// PROJECT, since the aggregate filters before it projects; any other HAVING
// stays in the aggregate.
func TestSharedAvgFinalizerPlan(t *testing.T) {
	for _, tc := range []struct {
		name, sql    string
		havingMoves  bool
		havingStays  bool
		inlineBeside int
	}{
		{"having and order by", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1 order by avg(l_quantity)`, true, false, 0},
		{"select and order by", `select l_returnflag, avg(l_quantity), count(*) from lineitem
			group by l_returnflag order by avg(l_quantity)`, false, false, 0},
		{"twice in select", `select avg(l_quantity), avg(l_quantity) + 1, count(*) from lineitem`, false, false, 0},
		// avg(l_discount) has one reader, which takes its call.
		{"beside a single reader and another having", `select l_returnflag, avg(l_quantity), avg(l_quantity) * 2,
			avg(l_discount), count(*) from lineitem group by l_returnflag having sum(l_tax) > 1`, false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			query := p.GetQuery()
			parent := make(map[int32]*planpb.Node)
			var agg *planpb.Node
			for nodeID := range cteReachablePlanNodes(query) {
				node := query.Nodes[nodeID]
				for _, child := range node.Children {
					parent[child] = node
				}
				if node.NodeType == planpb.Node_AGG {
					require.Nil(t, agg, "one aggregate")
					agg = node
				}
			}
			require.NotNil(t, agg)
			project := parent[agg.NodeId]
			require.Equal(t, planpb.Node_PROJECT, project.NodeType)
			shared := 0
			for _, expr := range project.ProjectList {
				if f := expr.GetF(); f != nil && f.Func.ObjName == "_avg_from_sum" {
					shared++
				} else {
					require.NotNil(t, expr.GetCol(), "the PROJECT passes the other outputs on")
				}
			}
			require.Equal(t, 1, shared)
			_, finalizers := planAggregatesAndFinalizers(query)
			require.Equal(t, 1+tc.inlineBeside, finalizers)

			above := parent[project.NodeId]
			require.NotNil(t, above)
			require.Equal(t, tc.havingMoves, above.NodeType == planpb.Node_FILTER)
			require.Equal(t, tc.havingStays, len(agg.FilterList) > 0)
		})
	}
}

// TestNestedSharedAvgFinalizerPlan: an aggregate over a grouped derived table
// reads the PROJECT that shares the inner aggregate's AVG, whether or not it
// gets a PROJECT of its own. Building the plan resolves every column, so a
// reader left on the inner aggregate's columns fails it.
func TestNestedSharedAvgFinalizerPlan(t *testing.T) {
	// The inner AVG has its HAVING and the outer MAX as readers.
	const inner = `(select l_returnflag k, l_quantity q, avg(l_discount) a, count(*) c
		from lineitem group by l_returnflag, l_quantity having avg(l_discount) > 0.01) v`
	for _, tc := range []struct {
		name, sql string
		// shared counts the aggregates with a PROJECT that finalizes above
		// them and all their other outputs passed on as columns.
		shared, finalizers int
		aggs               []string
	}{
		{"both levels", `select k, avg(q), count(q), max(a) from ` + inner + `
			group by k having avg(q) > 1`,
			2, 2, []string{"count", "max", "starcount", "sum", "sum"}},
		{"both levels, outer having stays", `select k, avg(q), avg(q) + 1, count(q), max(a) from ` + inner + `
			group by k having max(a) > 0.02`,
			2, 2, []string{"count", "max", "starcount", "sum", "sum"}},
		// The outer AVG has one reader, which takes its call.
		{"inner level only", `select k, avg(q) + 1, count(q), max(a) from ` + inner + ` group by k`,
			1, 2, []string{"count", "max", "starcount", "sum", "sum"}},
		{"inner level only, outer avg whole", `select k, avg(q), max(a) from ` + inner + ` group by k`,
			1, 1, []string{"avg", "max", "starcount", "sum"}},
		// The middle AVG has its HAVING and the top MAX as readers, and the
		// top reads the inner AVG through the middle MAX.
		{"three levels", `select avg(x), avg(x) + 1, count(x), max(y), max(m) from (
			select k, max(q) x, avg(q) y, count(q), max(a) m from ` + inner + `
			group by k having avg(q) > 1) w`,
			3, 3, []string{"count", "count", "max", "max", "max", "max", "starcount", "sum", "sum", "sum"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			query := p.GetQuery()
			aggs, finalizers := planAggregatesAndFinalizers(query)
			require.Equal(t, tc.aggs, aggs)
			require.Equal(t, tc.finalizers, finalizers)

			shared := 0
			for nodeID := range cteReachablePlanNodes(query) {
				node := query.Nodes[nodeID]
				if node.NodeType != planpb.Node_PROJECT ||
					query.Nodes[node.Children[0]].NodeType != planpb.Node_AGG {
					continue
				}
				calls, others := 0, 0
				for _, expr := range node.ProjectList {
					if f := expr.GetF(); f != nil && f.Func.ObjName == "_avg_from_sum" {
						calls++
					} else if expr.GetCol() == nil {
						others++
					}
				}
				if calls > 0 && others == 0 {
					shared++
				}
			}
			require.Equal(t, tc.shared, shared)
		})
	}
}

// TestCanProjectAboveAgg: a PROJECT above an aggregate, with its HAVING in a
// FILTER above that, stands only for a plain aggregate.
func TestCanProjectAboveAgg(t *testing.T) {
	builder := &QueryBuilder{scalarReaggAliases: map[int32][]scalarReaggAlias{7: {{}}}}
	plain := func() *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_AGG, BindingTags: []int32{1, 2}, GroupingFlag: []bool{true, true}}
	}
	require.True(t, builder.canProjectAboveAgg(plain()))
	for name, change := range map[string]func(*planpb.Node){
		// The aggregate types a key that its grouping set leaves out as nullable.
		"grouping set":  func(n *planpb.Node) { n.GroupingFlag[1] = false },
		"rollup option": func(n *planpb.Node) { n.ExtraOptions = "sort_rollup" },
		// The aggregate applies its limit after HAVING.
		"limit":      func(n *planpb.Node) { n.Limit = &planpb.Expr{} },
		"offset":     func(n *planpb.Node) { n.Offset = &planpb.Expr{} },
		"positional": func(n *planpb.Node) { n.BindingTags = n.BindingTags[:1] },
		"projected":  func(n *planpb.Node) { n.ProjectList = []*planpb.Expr{{}} },
		"aliases":    func(n *planpb.Node) { n.NodeId = 7 },
	} {
		node := plain()
		change(node)
		require.False(t, builder.canProjectAboveAgg(node), name)
	}
}

// TestSplitAvgAggregatesNamesSums checks that EXPLAIN can name the SUM a
// finalizer reads, both a written one and one the rewrite added.
func TestSplitAvgAggregatesNamesSums(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		`select sum(l_quantity), avg(l_quantity), avg(l_discount), count(*) from lineitem`)
	require.NoError(t, err)
	var names []string
	query := p.GetQuery()
	for nodeID := range cteReachablePlanNodes(query) {
		for _, expr := range query.Nodes[nodeID].ProjectList {
			if f := expr.GetF(); f != nil && f.Func.ObjName == "_avg_from_sum" {
				names = append(names, f.Args[0].GetCol().GetName())
			}
		}
	}
	sort.Strings(names)
	require.Equal(t, []string{"sum(lineitem.l_discount)", "sum(lineitem.l_quantity)"}, names)
}

// TestAvgSplitsAsDivision: the planner splits only an AVG that the Sirius
// export can send as a decimal division. AVG over DECIMAL(38,30) has result
// scale 34, above the division's 30, so it stays whole; DECIMAL(38,26) has
// scale 30 and splits.
func TestAvgSplitsAsDivision(t *testing.T) {
	for _, tc := range []struct {
		arg      types.Type
		avgScale int32
		splits   bool
	}{
		{types.New(types.T_decimal128, 38, 30), 34, false},
		{types.New(types.T_decimal128, 38, 26), 30, true},
		{types.New(types.T_decimal64, 15, 2), 6, true},
		// SUM widens to Decimal256 where AVG's result stays Decimal128.
		{types.New(types.T_decimal64, 18, 0), 4, false},
		// AVG(BIGINT) divides exactly, but its SUM(BIGINT) is declined.
		{types.T_int64.ToType(), 4, false},
	} {
		require.Equal(t, tc.avgScale, aggexec.AvgReturnType([]types.Type{tc.arg}).Scale, tc.arg.String())
		require.Equal(t, tc.splits, AvgSplitsAsDivision(tc.arg), tc.arg.String())
	}
}
