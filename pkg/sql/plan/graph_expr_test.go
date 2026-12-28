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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func graphResultNames(p *Plan) []string {
	cols := GetResultColumnsFromPlan(p)
	names := make([]string, 0, len(cols))
	for _, col := range cols {
		names = append(names, col.Name)
	}
	return names
}

func TestGraphTableUnnamedColumns(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	registerGraph(t, compiler, graphOrgDecl)
	const items = "a.Name, m.name as boss, upper(a.name), length(m.name) + 1, a.name is null or m.name like 'R%'"
	p, err := buildGraphPlan(t, compiler, "select * from graph_table(org_graph match (a)-[is reports_to]->(m) columns ("+items+"))")
	require.NoError(t, err)
	// An unnamed item is named as in a derived table: a property reference
	// after its property as written, any other expression after its text.
	derived, err := buildGraphPlan(t, compiler, "select * from (select "+items+
		" from pgq_employee a join pgq_employee m on m.id = a.manager_id) d")
	require.NoError(t, err)
	require.Equal(t, graphResultNames(derived), graphResultNames(p))
	require.Equal(t, []string{"Name", "boss", "upper(a.name)", "length(m.name) + 1", "a.name is null or m.name like R%"}, graphResultNames(p))
}

func TestGraphTableScalarExpressions(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	const query = `select * from graph_table(ownership
		match (a is party where upper(a.name) like 'A%' and a.name in ('Alice', 'Ann'))
			-[is owns]->(b is party where b.name between 'A' and 'Z')
		where length(a.name) + 1 > 2 and cast(b.name as char(4)) is not null and not (a.name <=> b.name)
		columns (
			case when a.salary > 10 then 'high' else 'low' end as band,
			coalesce(a.salary, 0) * 2 as twice,
			concat(a.name, '->', b.name) as edge))`
	p, err := buildGraphPlan(t, compiler, query)
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	require.Equal(t, []string{"band", "twice", "edge"}, graphResultNames(p))
	require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id)
	require.Equal(t, int32(types.T_int64), cols[1].Typ.Id)
	// Scalar expressions stay inside the branches: no outer aggregation.
	require.Zero(t, countNodes(p.GetQuery(), plan.Node_AGG))
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_UNION_ALL))
}

func TestGraphTableAggregates(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	// Two branches, one aggregate over both of them.
	p, err := buildGraphPlan(t, compiler, `select * from graph_table(ownership match (a is party)-[is owns]->(b is party)
		columns (count(*) as n, count(distinct b.name) as targets, max(a.salary) + 1 as top))`)
	require.NoError(t, err)
	require.Equal(t, []string{"n", "targets", "top"}, graphResultNames(p))
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_AGG))
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_UNION_ALL))

	// count(*) reads no property; the branches still produce one row per match.
	p, err = buildGraphPlan(t, compiler, "select * from graph_table(ownership match (a is party) columns (count(*) as n))")
	require.NoError(t, err)
	require.Equal(t, []string{"n"}, graphResultNames(p))

	// No assignment connects the endpoints: the aggregate sees zero rows.
	p, err = buildGraphPlan(t, compiler, "select * from graph_table(ownership match (a is party)-[is owns]->(b is human) columns (count(*) as n))")
	require.NoError(t, err)
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_AGG))
}

func TestGraphTableSubqueries(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphPersonDDL)
	registerGraph(t, compiler, graphOrgDecl)
	for _, tc := range []struct{ name, query string }{
		{"uncorrelated in graph predicate", "select * from graph_table(org_graph match (a) where a.name in (select name from pgq_person) columns (a.name))"},
		{"correlated in element predicate", "select * from graph_table(org_graph match (a where exists (select 1 from pgq_person p where p.name = a.name)) columns (a.name))"},
		{"scalar subquery in COLUMNS", "select * from graph_table(org_graph match (a) columns (a.name, (select count(*) from pgq_person p where p.name = a.name) as twins))"},
		// The subquery's own table a hides the graph variable a.
		{"shadowed variable", "select * from graph_table(org_graph match (a) where exists (select 1 from pgq_person a where a.salary > 0) columns (a.name))"},
		// A subquery table named like the derived table moves the derived table.
		{"derived table name taken", "select * from graph_table(org_graph match (a) where exists (select 1 from pgq_person graph_table where graph_table.name = a.name) columns (a.name))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildGraphPlan(t, compiler, tc.query)
			require.NoError(t, err)
			require.Equal(t, "name", graphResultNames(p)[0])
		})
	}
}

// A non-lateral derived table reads the enclosing scope, including when
// its own name or a sibling's name matches a graph variable.
func TestGraphDerivedTableScope(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	registerGraph(t, compiler, "create property graph g vertex tables (pgq_employee as v key (id) label person properties (id, name))")
	for _, sub := range []string{
		"select a.id from (select a.id) a",
		"select a.x from (select a.id as x) a join (select a.id as y) b on a.x = b.y",
		"select b.x from (select a.id as x) b, (select 1 as y) a where b.x = a.y",
		"select b.x from (select 1 as y) a, (select a.id as x) b where b.x = a.y",
		"select a.x from (select b.y as x from (select a.id as y) b) a",
		"select (select a.x from (select a.k as x) a) from (select 1 as k) a",
		"with a as (select 1 as k) select a.x from (select a.id as x) a",
		"select a.x from (select a.k as x from (select 1 as k) a) a",
		"select 1 from pgq_employee a cross join (generate_series(1, a.id) s)",
		"select 1 from pgq_employee a cross apply generate_series(1, a.id) s",
		"select 1 from (select a.id + 1) a join (select 2 as `a.id + 1`) d using (`a.id + 1`)",
	} {
		for _, prepare := range []bool{false, true} {
			sql := "select * from graph_table(g match (a) where exists (" + sub + ") columns (a.id))"
			_, err := BuildPlan(compiler, parseGraphStatement(t, compiler, sql), prepare, nil)
			require.NoError(t, err, sub)
		}
	}
}

func TestGraphTableWindowFunctions(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	// Two branches; the window ranks the matches of both.
	p, err := buildGraphPlan(t, compiler, `select * from graph_table(ownership match (a is party)-[is owns]->(b is party)
		columns (a.name, rank() over (partition by b.name order by a.salary desc) as r, count(*) over () as n))`)
	require.NoError(t, err)
	require.Equal(t, []string{"name", "r", "n"}, graphResultNames(p))
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_UNION_ALL))
	require.Equal(t, 2, countNodes(p.GetQuery(), plan.Node_WINDOW))

	// A subquery keeps its own windows, including a WINDOW clause.
	_, err = buildGraphPlan(t, compiler, `select * from graph_table(ownership match (a is party)
		where a.name in (select name from (select name, row_number() over w as k from pgq_person window w as (order by salary)) s where k = 1)
		columns (a.name))`)
	require.NoError(t, err)
}

func TestGraphTableTableFunctionsInSubqueries(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	for _, query := range []string{
		"select * from graph_table(ownership match (a is party) where a.salary in (select result * 100 from generate_series(1, 3) g) columns (a.name))",
		"select * from graph_table(ownership match (a is party) where exists (select 1 from pgq_person x cross apply generate_series(1, x.salary) g where x.id = 1) columns (a.name))",
	} {
		_, err := buildGraphPlan(t, compiler, query)
		require.NoError(t, err, query)
	}
}

func TestGraphTableMatchNumberAndPropertyExists(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	// MATCHNUM numbers the matches in a window between the union and COLUMNS.
	p, err := buildGraphPlan(t, compiler, "select * from graph_table(ownership match (v is party) columns (matchnum() as m, v.name))")
	require.NoError(t, err)
	require.Equal(t, []string{"m", "name"}, graphResultNames(p))
	require.Equal(t, int32(types.T_uint64), GetResultColumnsFromPlan(p)[0].Typ.Id, "ROW_NUMBER is BIGINT UNSIGNED")
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_WINDOW))

	// PROPERTY_EXISTS is a constant per branch: no deferral without other reasons.
	p, err = buildGraphPlan(t, compiler, `select * from graph_table(ownership match (v is party where property_exists(v, salary))
		columns (v.name, property_exists(v, salary) as paid))`)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_bool), GetResultColumnsFromPlan(p)[1].Typ.Id)
	require.Zero(t, countNodes(p.GetQuery(), plan.Node_WINDOW)+countNodes(p.GetQuery(), plan.Node_AGG))

	// Under aggregation both become slots of the union.
	p, err = buildGraphPlan(t, compiler, `select * from graph_table(ownership match (v is party)
		columns (max(matchnum()) as matches, sum(case when property_exists(v, salary) then 1 else 0 end) as paid))`)
	require.NoError(t, err)
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_AGG))
	require.Equal(t, 1, countNodes(p.GetQuery(), plan.Node_WINDOW))
}

// testGraphValues reads every property of a from the scan a_0.
type testGraphValues struct{ graphProbeValues }

func (testGraphValues) property(n *tree.UnresolvedName) (tree.Expr, error) {
	return graphColumn("a_0", n.ColName()), nil
}

// TestGraphExprRewriterLeavesInputUnchanged guards the copy: every branch
// rewrites the same syntax tree, so a rewrite must not change it.
func TestGraphExprRewriterLeavesInputUnchanged(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	stmt := parseGraphStatement(t, compiler, `select * from graph_table(org_graph match (a)
		where case when a.name like 'A%' then a.id between 1 and 9 else exists (select 1 from t where t.c = a.id) end
		columns (a.name))`)
	where := firstGraphTable(t, stmt).Where.Expr
	before := tree.String(where, 0)
	r := graphExprRewriter{variables: map[string]*graphVariableDomain{"a": {}}, values: testGraphValues{}, aliases: map[string]bool{}}
	rewritten, err := r.rewriteGraphExpr(where)
	require.NoError(t, err)
	require.Equal(t, before, tree.String(where, 0))
	require.NotContains(t, tree.String(rewritten, 0), " a.")
	require.Contains(t, tree.String(rewritten, 0), "t.c = a_0.id")
	require.True(t, r.sawSubquery)
	require.True(t, r.aliases["t"])
}

// A table name hides a graph variable in its block and the blocks inside it,
// also after an inner block that declares the same name closes, and no longer
// once its own block closes.
func TestGraphExprRewriterShadowsByBlock(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	for _, c := range []struct {
		where string
		err   string
		kept  []string // left to the subquery
		read  []string // read from the graph
	}{
		{where: "exists (select 1 from t as a where exists (select 1 from u as a where a.x = 1) and a.y = 2) and a.id = 3",
			kept: []string{"a.x = 1", "a.y = 2"}, read: []string{"a_0.id = 3"}},
		{where: "exists (select 1 from t as a, u as a where a.y = 2) and exists (select 1 from u where a.id = 4)",
			kept: []string{"a.y = 2"}, read: []string{"a_0.id = 4"}},
		{where: "exists (select 1 from t as a where exists (select 1 from u where a.x = 1)) and exists (select 1 from v where a.z = 5)",
			kept: []string{"a.x = 1"}, read: []string{"a_0.z = 5"}},
		{where: "exists (select 1 from t as a where exists (select 1 from u as b where element_id(a) = 1))", err: "graph function"},
	} {
		stmt := parseGraphStatement(t, compiler, "select * from graph_table(org_graph match (a) where "+c.where+" columns (a.name))")
		r := graphExprRewriter{variables: map[string]*graphVariableDomain{"a": {}}, values: testGraphValues{}}
		rewritten, err := r.rewriteGraphExpr(firstGraphTable(t, stmt).Where.Expr)
		require.Empty(t, r.shadow, c.where)
		require.Empty(t, r.shadowed, c.where)
		if c.err != "" {
			require.ErrorContains(t, err, c.err, c.where)
			continue
		}
		require.NoError(t, err, c.where)
		text := tree.String(rewritten, 0)
		for _, kept := range c.kept {
			require.Contains(t, text, kept, c.where)
		}
		for _, read := range c.read {
			require.Contains(t, text, read, c.where)
		}
	}
}

// An inspection walks the syntax tree itself, so it must put back every node,
// also those the values replace and those above an error halfway.
func TestGraphExprRewriterInspectLeavesInputUnchanged(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	for _, c := range []struct {
		where string
		err   string
	}{
		{"case when a.name like 'A%' then a.id between 1 and 9 else exists (select 1 from t where t.c = a.id) end", ""},
		{"not (a.id in (select c from t where t.c = a.id) or property_exists(a, name) or abs(a.id) + rand() > 0)", ""},
		// An inspection needs only to know that it failed, not the message.
		{"(a.id > 0 or (a.name = 'x' and element_id(a) = 1))", "inspection failed"},
		{"cast(a.id as signed) > 0 or (a.id in (select c from t where t.c = a.id) and path_length(p) > 2)", "unknown graph path variable"},
		{"a.id between 1 and path_length(p) + a.id", "unknown graph path variable"},
	} {
		stmt := parseGraphStatement(t, compiler, "select * from graph_table(org_graph match (a) where "+c.where+" columns (a.name))")
		where := firstGraphTable(t, stmt).Where.Expr
		before := tree.String(where, 0)
		r := graphExprRewriter{variables: map[string]*graphVariableDomain{"a": {}}, values: testGraphValues{}}
		err := r.inspectGraphExpr(where)
		if c.err == "" {
			require.NoError(t, err, c.where)
		} else {
			require.ErrorContains(t, err, c.err, c.where)
		}
		require.Equal(t, before, tree.String(where, 0), c.where)
	}
}

// Only the name of a graph variable can shadow one, so a subquery block keeps
// no other name, and the set of every alias exists only for the caller that
// asks for it.
func TestGraphExprRewriterHidesOnlyVariables(t *testing.T) {
	r := graphExprRewriter{variables: map[string]*graphVariableDomain{"a": {}}}
	scope := map[string]bool{}
	r.enter(scope)
	for i := 0; i < 64; i++ {
		r.hide(scope, fmt.Sprintf("T%d", i))
	}
	require.Empty(t, scope)
	require.Empty(t, r.shadowed)
	require.Nil(t, r.aliases)
	r.hide(scope, "A")
	r.hide(scope, "a")
	require.Equal(t, map[string]bool{"a": true}, scope)
	require.Equal(t, map[string]int{"a": 1}, r.shadowed)
	r.leave()
	require.Empty(t, r.shadowed)

	probe := graphExprRewriter{variables: r.variables, aliases: map[string]bool{}}
	probe.hide(map[string]bool{}, "T1")
	require.Equal(t, map[string]bool{"t1": true}, probe.aliases)
}

// A start column's original spelling is an implicit heading. An explicit
// alias would let the next SELECT item read it as an unqualified column.
func TestGraphShortestImplicitStartColumn(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	registerGraph(t, compiler, "create property graph g vertex tables (pgq_employee as v key (id) label person properties (id))")
	for _, first := range []string{"a.id", "a.`ID`"} {
		for _, prepare := range []bool{false, true} {
			build := func(second string) error {
				sql := "select * from graph_table(g match any shortest (a where exists " +
					"(select 1 from (select " + first + ", " + second + " as x) d))->*(b) columns (a.id as src))"
				_, err := BuildPlan(compiler, parseGraphStatement(t, compiler, sql), prepare, nil)
				return err
			}
			require.ErrorContains(t, build("id"), "column id does not exist", first)
			require.NoError(t, build("a.id"), first)
		}
	}
}
