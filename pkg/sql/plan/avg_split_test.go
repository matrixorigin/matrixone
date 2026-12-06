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
	"sort"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/stretchr/testify/require"
)

// finalizerCalls returns the number of _avg_from_sum calls in expr.
func finalizerCalls(expr *planpb.Expr) int {
	n := 0
	if f := expr.GetF(); f != nil {
		if f.Func.ObjName == "_avg_from_sum" {
			n++
		}
		for _, arg := range f.Args {
			n += finalizerCalls(arg)
		}
	}
	if w := expr.GetW(); w != nil {
		n += finalizerCalls(w.WindowFunc)
		for _, key := range w.PartitionBy {
			n += finalizerCalls(key)
		}
		for _, order := range w.OrderBy {
			n += finalizerCalls(order.Expr)
		}
	}
	return n
}

// planAggregatesAndFinalizers returns the aggregate names of every AGG node,
// sorted, and the number of _avg_from_sum calls anywhere in the plan.
func planAggregatesAndFinalizers(query *planpb.Query) ([]string, int) {
	var aggs []string
	finalizers := 0
	count := func(expr *planpb.Expr) { finalizers += finalizerCalls(expr) }
	for nodeID := range cteReachablePlanNodes(query) {
		node := query.Nodes[nodeID]
		if node.NodeType == planpb.Node_AGG {
			for _, agg := range node.AggList {
				aggs = append(aggs, agg.GetF().Func.ObjName)
			}
		}
		for _, list := range [][]*planpb.Expr{
			node.ProjectList, node.FilterList, node.OnList, node.GroupBy, node.AggList, node.WinSpecList,
		} {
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

// requireFinalizersOncePerGroup checks that every _avg_from_sum call runs once
// for each row of an aggregate: it is in an aggregate's HAVING, or only
// PROJECTs, FILTERs, SORTs and WINDOWs separate its node from an aggregate
// below. A join in between would repeat the aggregate's rows.
func requireFinalizersOncePerGroup(t *testing.T, query *planpb.Query) {
	t.Helper()
	for nodeID := range cteReachablePlanNodes(query) {
		node := query.Nodes[nodeID]
		n := 0
		lists := [][]*planpb.Expr{node.ProjectList, node.OnList, node.GroupBy, node.AggList, node.WinSpecList}
		if node.NodeType != planpb.Node_AGG {
			lists = append(lists, node.FilterList)
		}
		for _, list := range lists {
			for _, expr := range list {
				n += finalizerCalls(expr)
			}
		}
		for _, order := range node.OrderBy {
			n += finalizerCalls(order.Expr)
		}
		if n == 0 {
			continue
		}
		for below := node; ; {
			require.Len(t, below.Children, 1, "%v holds a call above a %v", node.NodeType, below.NodeType)
			below = query.Nodes[below.Children[0]]
			if below.NodeType == planpb.Node_AGG {
				break
			}
			require.Contains(t, []planpb.Node_NodeType{
				planpb.Node_PROJECT, planpb.Node_FILTER, planpb.Node_SORT, planpb.Node_WINDOW,
			}, below.NodeType, "%v holds a call above a %v", node.NodeType, below.NodeType)
		}
	}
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
		// So would keeping a count that nothing reads: remap prunes it.
		{"unread count", `select a from (select avg(l_quantity) a, count(*) c from lineitem) s`,
			[]string{"avg"}, 0},
		{"unread sum and count", `select a from (select avg(l_quantity) a, sum(l_quantity) b, count(*) c from lineitem) s`,
			[]string{"avg"}, 0},
		// The derived table's PROJECT stays, with its count column unread.
		{"unread count in a kept projection", `select a + 1, a + 2 from (
			select avg(l_quantity) + 0 a, count(*) c from lineitem) s`,
			[]string{"avg"}, 0},
		{"unread count under an outer join", `select o_orderkey, s.a from orders left join (
			select l_orderkey k, avg(l_quantity) + 1 a, count(*) c from lineitem group by l_orderkey) s
			on o_orderkey = s.k`,
			[]string{"avg"}, 0},
		// UNION ALL drops a column that nothing reads; UNION keeps them all.
		{"unread count under union all", `select a from (
			select avg(l_quantity) a, count(*) c from lineitem
			union all select avg(l_discount), count(*) from lineitem) u`,
			[]string{"avg", "avg"}, 0},
		{"count read through union all", `select avg(l_quantity) a, count(*) c from lineitem
			union all select avg(l_discount), count(*) from lineitem`,
			[]string{"starcount", "starcount", "sum", "sum"}, 2},
		{"count read by union", `select a from (
			select avg(l_quantity) a, count(*) c from lineitem
			union select avg(l_discount), count(*) from lineitem) u`,
			[]string{"starcount", "starcount", "sum", "sum"}, 2},
		// One reference of the CTE reads the AVG, the other the count.
		{"count read by another copy", `with w as (select avg(l_quantity) a, count(*) c from lineitem)
			select x.a, y.c from w x, w y`,
			[]string{"avg", "starcount"}, 0},
		{"count read only by having", `select a from (
			select avg(l_quantity) a from lineitem group by l_returnflag having count(*) > 1) s`,
			[]string{"starcount", "sum"}, 1},
		{"count read only by order by", `select l_returnflag, avg(l_quantity) from lineitem
			group by l_returnflag order by count(*)`,
			[]string{"starcount", "sum"}, 1},
		{"count read through a derived table", `select a, c from (
			select avg(l_quantity) a, sum(l_quantity) b, count(*) c from lineitem) s`,
			[]string{"starcount", "sum"}, 1},
		{"count read by an insert", `insert into nation (n_nationkey, n_name, n_regionkey, n_comment)
			select l_orderkey, 'x', count(*), cast(avg(l_quantity) as varchar) from lineitem group by l_orderkey`,
			[]string{"starcount", "sum"}, 1},
		{"count read only by a window", `select l_returnflag, avg(l_quantity), sum(count(*)) over ()
			from lineitem group by l_returnflag`,
			[]string{"starcount", "sum"}, 1},
		// The window's result is not read, so remap drops it and its count.
		{"count read only by an unread window", `select k, a from (
			select l_returnflag k, avg(l_quantity) a, sum(count(*)) over () w
			from lineitem group by l_returnflag) s`,
			[]string{"avg"}, 0},
		{"beside a window", `select l_returnflag, avg(l_quantity), count(*), rank() over (order by l_returnflag)
			from lineitem group by l_returnflag`,
			[]string{"starcount", "sum"}, 1},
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
			requireFinalizersOncePerGroup(t, p.GetQuery())
		})
	}
}

// TestSharedAvgFinalizerPlan: an AVG that several expressions read is
// finalized once, in a PROJECT directly above its aggregate, and every reader
// takes that column. A HAVING that reads it becomes a FILTER above the
// PROJECT, since the aggregate filters before it projects; any other HAVING
// stays in the aggregate. The PROJECT also takes the call of an AVG beside it
// that has one reader.
func TestSharedAvgFinalizerPlan(t *testing.T) {
	for _, tc := range []struct {
		name, sql   string
		havingMoves bool
		havingStays bool
		shared      int
	}{
		{"having and order by", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1 order by avg(l_quantity)`, true, false, 1},
		{"select and order by", `select l_returnflag, avg(l_quantity), count(*) from lineitem
			group by l_returnflag order by avg(l_quantity)`, false, false, 1},
		{"twice in select", `select avg(l_quantity), avg(l_quantity) + 1, count(*) from lineitem`, false, false, 1},
		{"beside a single reader and another having", `select l_returnflag, avg(l_quantity), avg(l_quantity) * 2,
			avg(l_discount), count(*) from lineitem group by l_returnflag having sum(l_tax) > 1`, false, true, 2},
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
			require.Equal(t, tc.shared, shared)
			_, finalizers := planAggregatesAndFinalizers(query)
			require.Equal(t, tc.shared, finalizers)
			requireFinalizersOncePerGroup(t, query)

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
	// The inner AVG has its HAVING and the outer MAX as readers. The outer
	// query reads the inner count in every case but the last.
	const inner = `(select l_returnflag k, l_quantity q, avg(l_discount) a, count(*) c
		from lineitem group by l_returnflag, l_quantity having avg(l_discount) > 0.01) v`
	for _, tc := range []struct {
		name, sql string
		// shared counts the aggregates with a PROJECT that finalizes above
		// them and all their other outputs passed on as columns.
		shared, finalizers int
		aggs               []string
	}{
		{"both levels", `select k, avg(q), count(q), max(a), sum(c) from ` + inner + `
			group by k having avg(q) > 1`,
			2, 2, []string{"count", "max", "starcount", "sum", "sum", "sum"}},
		{"both levels, outer having stays", `select k, avg(q), avg(q) + 1, count(q), max(a), sum(c) from ` + inner + `
			group by k having max(a) > 0.02`,
			2, 2, []string{"count", "max", "starcount", "sum", "sum", "sum"}},
		// The outer AVG has one reader, which takes its call.
		{"inner level only", `select k, avg(q) + 1, count(q), max(a), sum(c) from ` + inner + ` group by k`,
			1, 2, []string{"count", "max", "starcount", "sum", "sum", "sum"}},
		{"inner level only, outer avg whole", `select k, avg(q), max(a), sum(c) from ` + inner + ` group by k`,
			1, 1, []string{"avg", "max", "starcount", "sum", "sum"}},
		// The middle AVG has its HAVING and the top MAX as readers, and the
		// top reads the inner AVG and count through the middle aggregate.
		{"three levels", `select avg(x), avg(x) + 1, count(x), max(y), max(m), sum(n), sum(d) from (
			select k, max(q) x, avg(q) y, count(q) n, max(a) m, sum(c) d from ` + inner + `
			group by k having avg(q) > 1) w`,
			3, 3, []string{"count", "count", "max", "max", "max", "max", "starcount",
				"sum", "sum", "sum", "sum", "sum", "sum"}},
		// Nothing reads the inner count, so the inner AVG stays whole.
		{"outer level only", `select k, avg(q), count(q), max(a) from ` + inner + `
			group by k having avg(q) > 1`,
			1, 1, []string{"avg", "count", "max", "sum"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			query := p.GetQuery()
			aggs, finalizers := planAggregatesAndFinalizers(query)
			require.Equal(t, tc.aggs, aggs)
			require.Equal(t, tc.finalizers, finalizers)
			requireFinalizersOncePerGroup(t, query)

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

// TestAvgFinalizerBelowJoin: a join above the aggregate can repeat its rows,
// so a reader above the join does not take the call, even when it is the
// only reader. A PROJECT between the aggregate and the join holds it.
func TestAvgFinalizerBelowJoin(t *testing.T) {
	for name, sql := range map[string]string{
		"scalar aggregate, cross join": `select s.a, s.c, o_orderkey from orders cross join (
			select avg(l_quantity) a, count(*) c from lineitem) s`,
		"grouped aggregate, inner join": `select n_name, t.a, t.c from nation, (
			select l_suppkey k, avg(l_quantity) a, count(*) c from lineitem group by l_suppkey) t
			where n_nationkey = t.k`,
		"join condition reads it": `select o_orderkey, s.c from orders join (
			select avg(l_quantity) a, count(*) c from lineitem) s on o_totalprice > s.a`,
		"filter above the join reads it": `select o_orderkey, s.c from orders cross join (
			select avg(l_quantity) a, count(*) c from lineitem) s where o_totalprice > s.a`,
		"outer join": `select o_orderkey, s.a, s.c from orders left join (
			select l_orderkey k, avg(l_quantity) a, count(*) c from lineitem group by l_orderkey) s
			on o_orderkey = s.k`,
		"expression of the avg": `select s.a, s.c, o_orderkey from orders cross join (
			select avg(l_quantity) + 1 a, count(*) c from lineitem) s`,
		"scalar subquery": `select o_orderkey, (select avg(l_quantity) from lineitem having count(*) > 0)
			from orders`,
		"limit on the derived table": `select s.a, s.c, o_orderkey from orders cross join (
			select avg(l_quantity) a, count(*) c from lineitem group by l_returnflag limit 2) s`,
	} {
		t.Run(name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
			require.NoError(t, err)
			query := p.GetQuery()
			aggs, finalizers := planAggregatesAndFinalizers(query)
			require.Equal(t, []string{"starcount", "sum"}, aggs)
			require.Equal(t, 1, finalizers)
			requireFinalizersOncePerGroup(t, query)
			joins := 0
			for nodeID := range cteReachablePlanNodes(query) {
				if query.Nodes[nodeID].NodeType == planpb.Node_JOIN {
					joins++
				}
			}
			require.Equal(t, 1, joins, "the plan keeps its join")
		})
	}
}

// TestInlineAvgFinalizerAddsNoOperator: where one expression reads the AVG
// and runs once for each of the aggregate's rows, it takes the call, and the
// plan has the operators of the same query over MAX, which is never split.
func TestInlineAvgFinalizerAddsNoOperator(t *testing.T) {
	shape := func(sql string) (string, int) {
		p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
		require.NoError(t, err)
		query := p.GetQuery()
		var walk func(int32) string
		walk = func(id int32) string {
			node := query.Nodes[id]
			out := node.NodeType.String() + "("
			for _, child := range node.Children {
				out += walk(child)
			}
			return out + ")"
		}
		_, finalizers := planAggregatesAndFinalizers(query)
		requireFinalizersOncePerGroup(t, query)
		return walk(query.Steps[len(query.Steps)-1]), finalizers
	}
	for name, sql := range map[string]string{
		"select list":      `select l_returnflag, %s(l_quantity), count(*) from lineitem group by l_returnflag`,
		"expression":       `select l_returnflag, %s(l_quantity) + 1, count(*) from lineitem group by l_returnflag`,
		"having":           `select l_returnflag, count(*) from lineitem group by l_returnflag having %s(l_quantity) > 1`,
		"order by":         `select l_returnflag, count(*) from lineitem group by l_returnflag order by %s(l_quantity)`,
		"above a sort":     `select l_returnflag, %s(l_quantity), count(*) from lineitem group by l_returnflag order by count(*) limit 3`,
		"above a filter":   `select l_returnflag, %s(l_quantity), count(*) from lineitem group by l_returnflag having sum(l_tax) > 1`,
		"above a window":   `select l_returnflag, %s(l_quantity), count(*), rank() over (order by l_returnflag) from lineitem group by l_returnflag`,
		"window argument":  `select l_returnflag, count(*), max(%s(l_quantity)) over () from lineitem group by l_returnflag`,
		"outer aggregate":  `select max(a), sum(c) from (select %s(l_quantity) a, count(*) c from lineitem group by l_returnflag) s`,
		"scalar aggregate": `select %s(l_quantity), count(*) from lineitem`,
	} {
		t.Run(name, func(t *testing.T) {
			split, finalizers := shape(fmt.Sprintf(sql, "avg"))
			require.Equal(t, 1, finalizers)
			whole, _ := shape(fmt.Sprintf(sql, "max"))
			require.Equal(t, whole, split)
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
