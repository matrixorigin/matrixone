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
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// graphShortestPaths returns a pattern of n path searches with conditions
// conditions: half read no variable, half the start of the first search.
func graphShortestPaths(n, conditions int) string {
	var paths, where []string
	for i := 0; i < n; i++ {
		paths = append(paths, fmt.Sprintf("any shortest (a%d)-[is reports_to]->*(b%d)", i, i))
	}
	for i := 0; i < conditions; i++ {
		if i%2 == 0 {
			where = append(where, fmt.Sprintf("%d <> -1", i))
		} else {
			where = append(where, fmt.Sprintf("a0.name <> 'x%d'", i))
		}
	}
	return "select * from graph_table(split_graph match " + strings.Join(paths, ", ") +
		" where " + strings.Join(where, " and ") + " columns (a0.name as n))"
}

// graphBalancedAnd returns n conditions over the ends of a one-edge pattern,
// joined by AND as a balanced tree.
func graphBalancedAnd(lo, hi int) string {
	if hi-lo == 1 {
		return fmt.Sprintf("a.name <> 'x%d'", lo)
	}
	mid := (lo + hi) / 2
	return "(" + graphBalancedAnd(lo, mid) + " and " + graphBalancedAnd(mid, hi) + ")"
}

// graphPlanBytes returns the bytes allocated to plan sql once.
func graphPlanBytes(t *testing.T, compiler CompilerContext, sql string, budget graphPlanBudget) (uint64, error) {
	g := firstGraphTable(t, parseGraphStatement(t, compiler, sql))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
	b.graphBudget = &budget
	_, err := b.bindGraphTable(g, NewBindContext(b, nil))
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc, err
}

// Placing the conditions of the graph predicate does not take work for every
// pair of a search and a condition. The node budget here stops planning at the
// first search, so that only the placement grows with the number of searches.
func TestGraphShortestPlacementIsLinear(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	budget := graphPlanBudget{extensions: graphCandidateBudget, branches: graphBranchBudget, nodes: 1}
	bytes := func(paths int) uint64 {
		n, err := graphPlanBytes(t, compiler, graphShortestPaths(paths, 512), budget)
		require.ErrorContains(t, err, "plan node budget exceeded")
		return n
	}
	bytes(4) // warm up
	few, many := bytes(16), bytes(64)
	t.Logf("%d bytes for 16 searches, %d for 64", few, many)
	require.Less(t, float64(many)/float64(few), 2.0, "%d bytes for 16 searches, %d for 64", few, many)
}

// graphNestedAnd returns n conditions joined by AND, inside depth parentheses.
func graphNestedAnd(n, depth int) string {
	var conditions []string
	for i := 0; i < n; i++ {
		conditions = append(conditions, fmt.Sprintf("b.name <> 'x%d'", i))
	}
	return strings.Repeat("(", depth) + strings.Join(conditions, " and ") + strings.Repeat(")", depth)
}

// graphWrappedAnd returns n conditions joined one at a time, each AND in
// parentheses of its own.
func graphWrappedAnd(n int) string {
	e := "b.name <> 'x0'"
	for i := 1; i < n; i++ {
		e = fmt.Sprintf("(%s and b.name <> 'x%d')", e, i)
	}
	return e
}

// The graph predicate is joined again as a balanced tree, which the binder
// splits in O(n log n) time, whatever its shape: a balanced tree, nested
// parentheses, or a list with every AND in parentheses. Also when it has a
// search and no condition moves.
func TestGraphTablePredicateIsBalanced(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	for _, match := range []string{"(a)-[is reports_to]->(b)", "any shortest (a)-[is reports_to]->*(b)"} {
		bytes := func(where string) uint64 {
			sql := "select * from graph_table(split_graph match " + match + " where " + where + " columns (a.name as n))"
			n, err := graphPlanBytes(t, compiler, sql, newGraphPlanBudget())
			require.NoError(t, err)
			return n
		}
		bytes(graphBalancedAnd(0, 64)) // warm up
		for _, c := range []struct {
			name      string
			few, many string
			growth    float64 // allowed for the larger input
		}{
			// 4 times the conditions.
			{"balanced", graphBalancedAnd(0, 2048), graphBalancedAnd(0, 8192), 6},
			{"wrapped", graphWrappedAnd(1024), graphWrappedAnd(4096), 6},
			// The same conditions inside 8 times the parentheses.
			{"nested", graphNestedAnd(512, 1024), graphNestedAnd(512, 8192), 1.5},
		} {
			few, many := bytes(c.few), bytes(c.many)
			t.Logf("%s %s: %d bytes, then %d", match, c.name, few, many)
			require.Less(t, float64(many)/float64(few), c.growth, "%s %s: %d bytes, then %d", match, c.name, few, many)
		}
	}
}

// Conditions on no variable are copied into the search from every start table
// one by one, as the conditions on the start are. They take about half the
// bytes of conditions on the start of the same size, which are also bound to
// columns; copied as one tree of all of them, they took about as many.
func TestGraphShortestConstantsPerSearch(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	// 128 start tables, of which only v0 has an edge.
	var vertices []string
	for i := 0; i < 128; i++ {
		vertices = append(vertices, fmt.Sprintf("pgq_employee as v%d key (id) label person properties (id, name)", i))
	}
	registerGraph(t, compiler, "create property graph wide vertex tables ("+strings.Join(vertices, ", ")+
		") edge tables (pgq_reports as reports key (id) source key (src) references v0 (id) destination key (dst) references v0 (id) label reports_to no properties)")
	bytes := func(condition string) uint64 {
		var where []string
		for i := 0; i < 256; i++ {
			where = append(where, fmt.Sprintf(condition, i))
		}
		sql := "select * from graph_table(wide match any shortest (a)->+(b) where " + strings.Join(where, " and ") + " columns (b.name as n))"
		n, err := graphPlanBytes(t, compiler, sql, newGraphPlanBudget())
		require.NoError(t, err)
		return n
	}
	bytes("%d + 1 + 2 > 0") // warm up
	constants, start := bytes("%d + 1 + 2 > 0"), bytes("a.id + %d + 2 > 0")
	t.Logf("%d bytes for conditions on no variable, %d on the start", constants, start)
	require.Less(t, float64(constants)/float64(start), 0.75, "%d bytes for conditions on no variable, %d on the start", constants, start)
}

// A search reads the conditions on its start in the order written, as before
// they were grouped by what they read: a filter evaluates conditions of the
// same cost in that order, which decides which error it reports.
func TestGraphShortestStartFilterOrder(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	const fails = "length(a.name) + 9223372036854775807 > 0"
	// order returns, for every scan of the vertices whose filter has the
	// condition that fails, whether that condition comes first.
	order := func(where string) []bool {
		p, err := buildGraphPlan(t, compiler, "select * from graph_table(split_graph match any shortest (a)-[is reports_to]->*(b) where "+where+" columns (a.name as n))")
		require.NoError(t, err, where)
		var firsts []bool
		for _, node := range reachableNodes(p.GetQuery()) {
			if node.NodeType != pb.Node_TABLE_SCAN || node.TableDef.Name != "pgq_employee" || len(node.FilterList) < 2 {
				continue
			}
			for i, filter := range node.FilterList {
				if strings.Contains(filter.String(), "9223372036854775807") {
					firsts = append(firsts, i == 0)
				}
			}
		}
		require.NotEmpty(t, firsts, where)
		return firsts
	}
	for where, first := range map[string]bool{
		"1 = 0 and " + fails:                           false,
		fails + " and 1 = 0":                           true,
		"rand() < 0 and (" + fails + " or rand() < 0)": false,
		"(" + fails + " or rand() < 0) and rand() < 0": true,
	} {
		for _, got := range order(where) {
			require.Equal(t, first, got, where)
		}
	}
}

// Searches from the same variable do not copy the conditions an earlier one
// moved: the first search that can take the conditions that may give another
// answer each time takes them all, and the next ones only skip them.
func TestGraphShortestSharedStartIsLinear(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	registerGraph(t, compiler, "create property graph vertices_only vertex tables (pgq_employee as v key (id) label person properties (id, name))")
	budget := graphPlanBudget{extensions: graphCandidateBudget, branches: graphBranchBudget, nodes: 1 << 30}
	bytes := func(n int) uint64 {
		var paths, where []string
		for i := 0; i < n; i++ {
			paths = append(paths, "any shortest (a)->+(a)")
			where = append(where, fmt.Sprintf("a.id + %d > rand()", i))
		}
		sql := "select * from graph_table(vertices_only match " + strings.Join(paths, ", ") +
			" where " + strings.Join(where, " and ") + " columns (a.name as n))"
		got, err := graphPlanBytes(t, compiler, sql, budget)
		require.NoError(t, err)
		return got
	}
	bytes(64) // warm up
	few, many := bytes(1024), bytes(4096)
	t.Logf("%d bytes for 1024 searches and conditions, %d for 4096", few, many)
	require.Less(t, float64(many)/float64(few), 5.5, "%d bytes for 1024 searches and conditions, %d for 4096", few, many)
}

// Two searches from the same variable can start from different tables. One
// that moves a condition that may give another answer each time does not take
// from the other the conditions it checks again.
func TestGraphShortestSharedStartKeepsConditions(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	// count returns the filters that have the given text.
	count := func(paths, where, text string) int {
		p, err := buildGraphPlan(t, compiler, "select * from graph_table(ownership match "+paths+" where "+where+" columns (b.name as b, c.name as c))")
		require.NoError(t, err, paths)
		n := 0
		for _, node := range reachableNodes(p.GetQuery()) {
			for _, filter := range node.FilterList {
				if strings.Contains(filter.String(), text) {
					n++
				}
			}
		}
		return n
	}
	for _, paths := range []string{
		"any shortest (a is human)-[is owns]->+(b), any shortest (a is party)-[is owns]->+(c)",
		"any shortest (a is party)-[is owns]->+(b), any shortest (a is human)-[is owns]->+(c)",
	} {
		stable := count(paths, "a.name <> 'x'", `"x"`)
		require.Positive(t, stable, paths)
		require.Equal(t, stable, count(paths, "rand() < 2 and a.name <> 'x'", `"x"`), paths)
		require.Equal(t, 1, count(paths, "rand() < 2 and a.name <> 'x'", "rand"), paths)
	}
}

// Finding what a condition reads does not copy it: the search that takes it
// copies it again, and a condition that stays copies nothing on main.
func TestGraphShortestConditionReadsCopiesNothing(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	var names []string
	for i := 0; i < 4096; i++ {
		names = append(names, fmt.Sprintf("'x%d'", i))
	}
	stmt := parseGraphStatement(t, compiler, "select * from graph_table(org_graph match (a) where a.name in ("+strings.Join(names, ", ")+") columns (a.name))")
	condition := firstGraphTable(t, stmt).Where.Expr
	p := &graphPatternPlanner{domains: map[string]*graphVariableDomain{"a": {}}}
	ctx := context.Background()
	variable, reads := p.conditionReads(ctx, condition)
	require.Equal(t, "a", variable)
	require.Equal(t, graphReadsStart, reads)
	allocs := testing.AllocsPerRun(10, func() { p.conditionReads(ctx, condition) })
	require.Less(t, allocs, 16.0)
}

// A condition that cannot be placed on a start is found without formatting it
// into an error message, however large it is.
func TestGraphShortestConditionReadsSkipsMessages(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	payload := strings.Repeat("x", 1<<16)
	// Raw bytes that are no UTF-8 grow when lowercased.
	raw := strings.Repeat("\xe9", 1<<16)
	for _, c := range []struct {
		name, where string
		reads       graphConditionReads
	}{
		{"graph function", "a.id > 0 or element_id('" + payload + "') = 1", graphReadsOther},
		{"unknown path", "a.id > 0 or path_length(" + payload + ") = 1", graphReadsOther},
		{"path of raw bytes", "a.id > 0 or path_length(" + raw + ") = 1", graphReadsOther},
		{"property of raw bytes", "a.id > 0 or property_exists(a, " + raw + ")", graphReadsStart},
	} {
		stmt := parseGraphStatement(t, compiler, "select * from graph_table(org_graph match (a) where "+c.where+" columns (a.name))")
		condition := firstGraphTable(t, stmt).Where.Expr
		p := &graphPatternPlanner{domains: map[string]*graphVariableDomain{"a": {}}}
		ctx := context.Background()
		_, reads := p.conditionReads(ctx, condition)
		require.Equal(t, c.reads, reads, c.name)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		p.conditionReads(ctx, condition)
		runtime.ReadMemStats(&after)
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(len(payload)), "a name or message was built: %s", c.name)
	}
}

// A search takes a condition that reads no variable but gives another answer
// each time without rewriting it a second time to see, so a wide subquery is
// walked as often as on main.
func TestGraphShortestRunOnceConditionIsNotRewrittenTwice(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	registerGraph(t, compiler, "create property graph vertices_only vertex tables (pgq_employee as v key (id) label person properties (id, name))")
	bytes := func(n int, where string) uint64 {
		var tables []string
		for i := 0; i < n; i++ {
			tables = append(tables, fmt.Sprintf("pgq_employee t%d", i))
		}
		sub := "exists (select 1 from " + strings.Join(tables, ", ") + ")"
		sql := strings.ReplaceAll(where, "SUB", sub)
		got, err := graphPlanBytes(t, compiler, sql, newGraphPlanBudget())
		require.NoError(t, err)
		return got
	}
	graph := "select * from graph_table(vertices_only match (a)->(a), any shortest (a)->+(a) where SUB columns (a.name as n))"
	own := "select * from graph_table(vertices_only match (a)->(a), any shortest (a where SUB)->+(a) where 1 = 1 columns (a.name as n))"
	bytes(64, graph) // warm up
	inGraph, inStart := bytes(4096, graph), bytes(4096, own)
	t.Logf("%d bytes in the graph predicate, %d in the start's own", inGraph, inStart)
	// The graph predicate is read to find what it reads, a read that copies
	// nothing and keeps no names, and is not rewritten again to see whether
	// the search takes it. The start's own predicate is: the graph predicate
	// costs less than half of that.
	require.Less(t, inGraph, inStart/2, "%d bytes in the graph predicate, %d in the start's own", inGraph, inStart)
}

// A start predicate that fails stops planning before the conditions of the
// graph predicate are read, as on main.
func TestGraphShortestEarlyErrorIsCheap(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	bytes := func(n int) uint64 {
		var where []string
		for i := 0; i < n; i++ {
			where = append(where, fmt.Sprintf("a.name <> 'x%d'", i))
		}
		sql := "select * from graph_table(split_graph match any shortest (a where a.missing = 0)-[is reports_to]->*(b) where " +
			strings.Join(where, " and ") + " columns (a.name as n))"
		got, err := graphPlanBytes(t, compiler, sql, newGraphPlanBudget())
		require.ErrorContains(t, err, "a.missing")
		return got
	}
	bytes(64) // warm up
	got := bytes(8192)
	t.Logf("%d bytes for 8192 conditions", got)
	require.Less(t, got, uint64(8192*96), "%d bytes for 8192 conditions", got)
}

func BenchmarkGraphShortestPlanning(b *testing.B) {
	split := newGraphTestCompiler(b, graphEmployeeDDL, graphReportsDDL)
	registerGraph(b, split, graphSplitDecl)
	vertices := newGraphTestCompiler(b, graphEmployeeDDL)
	registerGraph(b, vertices, "create property graph vertices_only vertex tables (pgq_employee as v key (id) label person properties (id, name))")
	var written, shared, volatile []string
	for i := 0; i < 8192; i++ {
		written = append(written, fmt.Sprintf("a.name <> 'x%d'", i))
		volatile = append(volatile, fmt.Sprintf("a.id + %d > rand()", i))
	}
	for i := 0; i < 1364; i++ {
		shared = append(shared, "any shortest (a)->+(a)")
	}
	// 2,048 nested subqueries, the innermost with 8,192 references.
	nested := strings.Repeat("exists (select 1 from pgq_employee u where ", 2047) +
		"exists (select 1 from pgq_employee t where 1 in (" + strings.Repeat("t.id, ", 8191) + "t.id))" + strings.Repeat(")", 2047)
	for _, c := range []struct {
		name     string
		compiler CompilerContext
		sql      string
	}{
		{"searches=700/conditions=4000", split, graphShortestPaths(700, 4000)},
		{"searches=64/conditions=256", split, graphShortestPaths(64, 256)},
		{"searches=8/conditions=64", split, graphShortestPaths(8, 64)},
		{"ordinary/balanced=8192", split, "select * from graph_table(split_graph match (a)-[is reports_to]->(b) where " + graphBalancedAnd(0, 8192) + " columns (a.name as n))"},
		{"ordinary/written=8192", split, "select * from graph_table(split_graph match (a)-[is reports_to]->(b) where " + strings.Join(written, " and ") + " columns (a.name as n))"},
		{"nested/depth=2048/references=8192", vertices, "select * from graph_table(vertices_only match (a)->(a), any shortest (a)->+(a) where " + nested + " columns (a.name as n))"},
		{"shared/searches=1364/conditions=8192", vertices, "select * from graph_table(vertices_only match " + strings.Join(shared, ", ") + " where " + strings.Join(volatile, " and ") + " columns (a.name as n))"},
	} {
		b.Run(c.name, func(b *testing.B) {
			stmt, err := mysql.ParseOne(c.compiler.GetContext(), c.sql, 1)
			require.NoError(b, err)
			defer stmt.Free()
			for range b.N {
				_, err = BuildPlan(c.compiler, stmt, false, nil)
			}
			if err != nil {
				b.Logf("%v", err)
			}
		})
	}
}

// Every branch of an expanded pattern reads the one search of an ANY
// SHORTEST path, instead of binding its own copy (#35667).
func TestGraphShortestSearchIsBoundOnce(t *testing.T) {
	compiler := newGraphTestCompiler(t,
		"create table va (id bigint primary key, x int, s varchar(8))",
		"create table vb (id bigint primary key, x int, t varchar(8))",
		"create table eaa (id bigint primary key, w int, src bigint, dst bigint)",
		"create table eab (id bigint primary key, w int, src bigint, dst bigint)",
		"create table eba (id bigint primary key, w int, src bigint, dst bigint)")
	registerGraph(t, compiler, `create property graph g
		vertex tables (va as va key (id) label A properties (id,x,s) label N properties (id,x),
			vb as vb key (id) label B properties (id,x,t) label N properties (id,x))
		edge tables (eaa as eaa key (id) source key (src) references va (id) destination key (dst) references va (id) label R properties (id, w) label E properties (id, w),
			eab as eab key (id) source key (src) references va (id) destination key (dst) references vb (id) label S properties (id, w) label E properties (id, w),
			eba as eba key (id) source key (src) references vb (id) destination key (dst) references va (id) label Q properties (id, w) label E properties (id, w))`)
	plan := func(sql string) *pb.Query {
		p, err := buildGraphPlan(t, compiler, sql)
		require.NoError(t, err, sql)
		return p.GetQuery()
	}
	alone := countNodes(plan("select count(*) from graph_table(g match any shortest (v3)-[]->*(v4) columns (v4.id b)) t"), pb.Node_RECURSIVE_CTE)
	require.Positive(t, alone)
	for _, quantifier := range []string{"{1,1}", "{1,2}"} {
		q := plan("select count(*) from graph_table(g match (v0)-[]-(v1 is A)-[is R]-" + quantifier +
			"(v2), any shortest (v3)-[]->*(v4) columns (v0.id a, v4.id b)) t")
		require.Equal(t, alone, countNodes(q, pb.Node_RECURSIVE_CTE), quantifier)
		require.Greater(t, countNodes(q, pb.Node_UNION_ALL), 1, quantifier)
	}
}

// graphChain registers a graph whose vertex tables v0 to v<n-1> are joined in a
// chain by the edge tables e0 to e<n-2>, all with the label next.
func graphChain(t *testing.T, n int) *MockCompilerContext {
	var ddls, vertices, edges []string
	for i := 0; i < n; i++ {
		ddls = append(ddls, fmt.Sprintf("create table v%d (id bigint primary key)", i))
		vertices = append(vertices, fmt.Sprintf("v%d as v%d key (id) label v%d properties (id)", i, i, i))
	}
	for i := 0; i < n-1; i++ {
		ddls = append(ddls, fmt.Sprintf("create table e%d (id bigint primary key, src bigint, dst bigint)", i))
		edges = append(edges, fmt.Sprintf("e%d as e%d key (id) source key (src) references v%d (id) destination key (dst) references v%d (id) label next properties (id)", i, i, i, i+1))
	}
	compiler := newGraphTestCompiler(t, ddls...)
	registerGraph(t, compiler, fmt.Sprintf("create property graph chain vertex tables (%s) edge tables (%s)",
		strings.Join(vertices, ", "), strings.Join(edges, ", ")))
	return compiler
}

// A search inspects every edge of its hop once, however many tables it reaches
// (#35668). Inspecting them again for each of the 65 tables of a chain would
// take 65 * 64 inspections, more than a statement may make.
func TestGraphShortestInspectsEachEdgeOnce(t *testing.T) {
	compiler := graphChain(t, 65)
	p, err := buildGraphPlan(t, compiler, "select * from graph_table(chain match any shortest (a is v0)-[is next]->{1,1}(b) columns (a.id as a, b.id as b)) t")
	require.NoError(t, err)
	// The branches of all end tables read one search.
	require.Equal(t, 1, countNodes(p.GetQuery(), pb.Node_RECURSIVE_CTE))

	// The search from the first table reaches all tables, and the one from the
	// last table only its start. Both inspect 66 tables for the labels, the start
	// table and the 64 edges.
	for _, start := range []string{"v0", "v64"} {
		g := firstGraphTable(t, parseGraphStatement(t, compiler,
			"select * from graph_table(chain match any shortest (a is "+start+")-[is next]->*(b is v64) columns (a.id as a)) t"))
		budget := newGraphPlanBudget()
		b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
		b.graphBudget = &budget
		_, err := b.bindGraphTable(g, NewBindContext(b, nil))
		require.NoError(t, err, start)
		require.Equal(t, 66+1+64, graphCandidateBudget-budget.extensions, start)
	}
}

// The key columns in the steps of a search have a budget of their own, which
// is checked before the search is built: they grow with the product of steps
// and tables, which the plan nodes do not.
func TestGraphShortestSearchColumnBudget(t *testing.T) {
	compiler := graphChain(t, 9)
	g := firstGraphTable(t, parseGraphStatement(t, compiler,
		"select * from graph_table(chain match any shortest (a is v0)-[is next]->*(b is v8) columns (a.id as a)) t"))
	plan := func(columns int) error {
		budget := newGraphPlanBudget()
		budget.searchColumns = columns
		b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
		b.graphBudget = &budget
		_, err := b.bindGraphTable(g, NewBindContext(b, nil))
		return err
	}
	// Eight steps with the keys of the start and of nine tables.
	require.NoError(t, plan(8*10))
	require.ErrorContains(t, plan(8*10-1), "search column budget exceeded")

	search := func(steps, tables, startKey, otherKey int) *graphSearch {
		s := &graphSearch{steps: make([]graphSearchStep, steps)}
		for i := 0; i < tables; i++ {
			width := otherKey
			if i == 0 {
				width = startKey
			}
			s.tables = append(s.tables, &GraphElementTable{key: make([]string, width)})
		}
		s.start = s.tables[0]
		return s
	}
	// One wide key among narrow ones counts in full.
	require.Greater(t, search(1024, 49, 128, 1).stepColumns(), graphSearchColumnBudget)
	// Whatever the keys are, a search that the candidate budget allowed when
	// every table inspected every edge stays allowed.
	require.LessOrEqual(t, search(64, 64, 512, 512).stepColumns(), graphSearchColumnBudget)
}

// cancelingGraphCompiler cancels its context when it resolves its table number
// cancelAt, and still resolves the tables after it.
type cancelingGraphCompiler struct {
	*MockCompilerContext
	cancel             context.CancelFunc
	resolved, cancelAt int
}

func (c *cancelingGraphCompiler) Resolve(db, table string, snapshot *Snapshot, output *TableResolution) (*ObjectRef, *TableDef, error) {
	c.resolved++
	if c.resolved == c.cancelAt {
		c.cancel()
	}
	return c.MockCompilerContext.Resolve(db, table, snapshot, output)
}

// Canceling a statement stops the planning of its search at the next step,
// both while the search is built, which resolves the vertex tables that hold
// their own edges, and while it is bound.
func TestGraphShortestPlanningObservesCancellation(t *testing.T) {
	const tables = 17
	var vertices, edges []string
	for i := 0; i < tables; i++ {
		vertices = append(vertices, fmt.Sprintf("vx as v%d key (id) label v%d properties (id)", i, i))
	}
	for i := 0; i < tables-1; i++ {
		edges = append(edges, fmt.Sprintf("vx as e%d key (id) source key (id) references v%d (id) destination key (dst) references v%d (id) label next properties (id)", i, i, i+1))
	}
	vertexRows := newGraphTestCompiler(t, "create table vx (id bigint primary key, dst bigint)")
	registerGraph(t, vertexRows, fmt.Sprintf("create property graph chain vertex tables (%s) edge tables (%s)",
		strings.Join(vertices, ", "), strings.Join(edges, ", ")))

	sql := fmt.Sprintf("select * from graph_table(chain match any shortest (a is v0)-[is next]->*(b is v%d) columns (a.id as a)) t", tables-1)
	for name, base := range map[string]*MockCompilerContext{"edge tables": graphChain(t, tables), "vertex rows": vertexRows} {
		plan := func(cancelAt int) (int, error) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			base.SetContext(ctx)
			defer base.SetContext(context.Background())
			compiler := &cancelingGraphCompiler{MockCompilerContext: base, cancel: cancel, cancelAt: cancelAt}
			_, err := BuildPlan(compiler, parseGraphStatement(t, base, sql), false, nil)
			return compiler.resolved, err
		}
		all, err := plan(0)
		require.NoError(t, err, name)
		// Loading the graph resolves the graph and each of its elements first.
		loaded := 1 + tables + tables - 1
		require.Greater(t, all, loaded+tables, name)
		for cancelAt := loaded; cancelAt <= all; cancelAt++ {
			resolved, err := plan(cancelAt)
			require.ErrorIs(t, err, context.Canceled, "%s, %d of %d", name, cancelAt, all)
			require.LessOrEqual(t, resolved, cancelAt+2, "%s, %d of %d", name, cancelAt, all)
		}
	}
}
