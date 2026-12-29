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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// Each of these statements has exactly one graph scan. Count catalog reads
// of that graph to observe the planning attempts without a production hook.
type graphPlanningCounter struct {
	*MockCompilerContext
	mode     int64
	attempts int
}

func (c *graphPlanningCounter) GetLowerCaseTableNames() int64 { return c.mode }

func (c *graphPlanningCounter) ResolvePersistentRelation(db, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if name == "g" || name == "g2" {
		c.attempts++
	}
	return resolvePersistentRelation(c.MockCompilerContext, db, name, snapshot)
}

func TestGraphPlanningAttempts(t *testing.T) {
	mock := newGraphTestCompiler(t, "create table v(id int primary key, k int)", "create table rel(id int primary key, s int, d int)")
	registerGraph(t, mock, `create property graph g vertex tables (v as n key (id) label node properties (id,k))
        edge tables (rel as r key(id) source key(s) references n(id) destination key(d) references n(id) label link properties(id))`)
	registerGraph(t, mock, "create property graph g2 vertex tables (v as v1 key(id) label n1 properties(id), v as v2 key(id) label n2 properties(id))")
	const start = "g match any shortest (s)-[e]->*(t) where "
	const ends = " columns (s.id as src, t.id as dst)"
	const local = "exists (select 1 from v s where s.id=1)"
	for _, pattern := range []string{
		"g match (a) columns (a.id)",
		"g match (a) columns ((select A.id) as n)",
		"g match (a) columns ((select d.id from (select a.id) d) as n)",
		"g match (a) columns ((select max(a.id) from v a) as n)",
		"g match (a) columns ((select a.id from (select a.id) a) as n)",
		"g match (a) columns ((select a.k from (select 7 as id) a) as n)",
		"g match (a) columns ((select max(b.id) from v b join (select 7 as id) a on b.id=a.k) as n)",
		"g match (a) columns ((select a.x from (select id as x from v b order by abs(b.id-a.k) limit 1) a) as n)",
		"g match (a) columns ((select a.x from (select 7 as x having a.k=2) a) as n)",
		"g match (a) columns (((select id as x from v a limit 2) order by abs(x-a.id) limit 1) as n)",
		start + "s.id in (select t.id from v t)" + ends,
		start + "s.id in (select s.id from v s where s.id=1)" + ends,
		start + local + ends,
		"g2 match any shortest (s)->*(t) where " + local + ends,
		"g match any shortest (x)->*(y), any shortest (s)->*(t) where " + local + ends,
		start + "exists (select 1 from (select s.id as x) s where s.x=1)" + ends,
		start + "s.id in (select x from (select t.id as x) t)" + ends,
		start + "s.id in (select x from (select t.k as x) t)" + ends,
	} {
		for _, mode := range []int64{0, 1} {
			for _, prepare := range []bool{false, true} {
				c := &graphPlanningCounter{MockCompilerContext: mock, mode: mode}
				before := c.GetContext()
				sql := "select * from graph_table(" + pattern + ") gt"
				stmt, err := mysql.ParseOne(before, sql, mode)
				require.NoError(t, err, pattern)
				p, err := BuildPlan(c, stmt, prepare, nil)
				stmt.Free()
				require.NoError(t, err, pattern)
				require.NotNil(t, p.GetQuery())
				require.Equal(t, before, c.GetContext())
				require.Equal(t, 1, c.attempts, sql)
			}
		}
	}
}

func TestGraphScopedParameterType(t *testing.T) {
	compiler := newGraphTestCompiler(t, "create table nv(id bigint primary key)")
	registerGraph(t, compiler, "create property graph ng vertex tables (nv as n key(id) label node properties(id))")
	for _, alias := range []string{"z", "a"} {
		for _, expr := range []string{"a.id + ?", "? + a.id"} {
			sql := "select * from graph_table(ng match (a) columns ((select x from (select " + expr + " as x) " + alias + ") as n)) t"
			p, err := BuildPlan(compiler, parseGraphStatement(t, compiler, sql), true, nil)
			require.NoError(t, err, sql)
			params := collectPlanParamTypes(p)
			require.NotEmpty(t, params, sql)
			for _, typ := range params {
				require.Equal(t, types.T_int64, typ, sql)
			}
		}
	}
}

func TestGraphSubqueryBindings(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, `create property graph g
		vertex tables (pgq_employee as v key (id) label person properties (id, name))
		edge tables (pgq_reports as r key (id) source key (src) references v (id)
			destination key (dst) references v (id) label reports_to properties (id))`)
	for _, tc := range []struct{ pattern, wantErr string }{
		{"(a) columns ((select count(*) from (select a.id as x) a where a.x = 2) as n)", ""},
		{"(a) columns ((select max(b.id) from pgq_employee b join pgq_employee z on b.id=a.id cross join (select 7 as id) a) as n)", ""},
		{"(a) columns ((select a.missing from (select a.missing) a) as n)", "unknown graph property a.missing"},
		{"(a where exists (select 1 from (select b.id as x) b where b.x=1))-[e]->(b) columns (a.id)", "element predicate referencing another element's variable b"},
		{"(a)-[e]->{1,2}(b) columns ((select e.id from (select e.id) e) as n)", "reference to e outside its quantified edge pattern"},
		{"any shortest (a)->*(b) where exists (select 1 from (select a.id as x) a where a.x=1) columns (a.id)", ""},
		{"any shortest (s)-[e]->*(t) where s.id in (select x from (select t.id as x) t) columns (s.id)", ""},
		{"any shortest (s where exists (select 1 from (select t.id as x) t))->*(t) columns (s.id)", "element predicate referencing another element's variable t"},
		{"any shortest (s)->*(t) where s.id in (select t.id from pgq_employee t) columns (s.id)", ""},
		{"(a) columns (matchnum() as m, (select a.id from (select a.id) a) as n)", ""},
		{"(a) columns (a.id as src, ((select id as x from pgq_employee a limit 2) order by abs(x-a.id) limit 1) as n)", ""},
	} {
		sql := "select * from graph_table(g match " + tc.pattern + ")"
		for _, prepare := range []bool{false, true} {
			_, err := BuildPlan(compiler, parseGraphStatement(t, compiler, sql), prepare, nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr, tc.pattern)
			} else {
				require.NoError(t, err, tc.pattern)
			}
		}
	}
}

// Rebinding the same parsed statement must leave ownership, parameters
// and the compiler context as they were after a single successful bind.
func TestGraphPlanBindingState(t *testing.T) {
	mock := newGraphTestCompiler(t, "create table v(id int primary key,k int)")
	registerGraph(t, mock, "create property graph g vertex tables (v as n key(id) label node properties(id,k))")
	const sql = "select * from graph_table(g match (a) columns ((select a.id from (select a.id) a) as n)) gt"
	c := &graphPlanningCounter{MockCompilerContext: mock, mode: 1}
	before := c.GetContext()
	stmt := parseGraphStatement(t, c, sql).(*tree.Select)
	for range 2 {
		input := NewPlanningInput(stmt, ExecutionIntent{}, c)
		require.NotNil(t, input)
		c.attempts = 0
		p, err := BuildPlanWithExecutionOwner(c, stmt, false, input, stmt)
		require.NoError(t, err)
		require.Equal(t, 1, c.attempts)
		require.False(t, input.claim(stmt))
		require.Len(t, p.GetQuery().GraphAccesses, 2) // graph and vertex table
		require.Equal(t, before, c.GetContext())
	}
	c.attempts = 0
	_, err := BindSelectForAuthorization(c, stmt)
	require.NoError(t, err)
	require.Equal(t, 1, c.attempts)
	require.Equal(t, before, c.GetContext())
	c.attempts = 0
	maintenance := defines.WithIndexMaintenanceViewBinding(before)
	c.SetContext(maintenance)
	require.NoError(t, BindIndexMaintenanceView(c, stmt))
	require.Equal(t, 1, c.attempts)
	require.Equal(t, maintenance, c.GetContext())
	c.SetContext(before)
	c.attempts = 0
	q := parseGraphStatement(t, c, "select * from graph_table(g match (a) columns ((select a.x from (select a.id+? as x) a where a.x>?) as n)) gt")
	p, err := BuildPlan(c, q, true, nil)
	require.NoError(t, err)
	require.Equal(t, 1, c.attempts)
	_, params, err := ResetPreparePlan(c, p, 2)
	require.NoError(t, err)
	require.Len(t, params, 2)
	require.Equal(t, before, c.GetContext())
}

func TestGraphAliasSpelling(t *testing.T) {
	mock := newGraphTestCompiler(t, "create table v(id int primary key,k int)")
	registerGraph(t, mock, "create property graph g vertex tables (v as n key(id) label node properties(id,k))")
	for _, sql := range []string{
		"select A.id,(select sum(n) from graph_table(g match (a) columns ((select A.id from (select 7 as id) a) as n)) gt) from v A order by 1",
		"select * from graph_table(g match (a) columns ((select a.k from (select 7 as k) A) as n)) gt",
		"select * from graph_table(g match (A) columns ((select A.id from (select A.id) A) as n)) gt",
	} {
		c := &graphPlanningCounter{MockCompilerContext: mock, mode: 0}
		stmt, err := mysql.ParseOne(c.GetContext(), sql, 0)
		require.NoError(t, err)
		_, err = BuildPlan(c, stmt, false, nil)
		stmt.Free()
		require.NoError(t, err, sql)
		require.Equal(t, 1, c.attempts, sql)
	}
	// Changing the FROM name in a different page or UNION arm, or
	// outside a CTE, cannot change the graph reading of A.id.
	for _, alias := range []string{"a", "z"} {
		for _, sub := range []string{
			"(select id as x from v " + alias + " limit 2) order by abs(x-A.id) limit 1",
			"select max(x) from (select A.id as x union all select " + alias + ".id from v " + alias + " where false) d",
			"with c as (select A.id x) select c.x from c cross join v " + alias + " limit 1",
		} {
			c := &graphPlanningCounter{MockCompilerContext: mock, mode: 0}
			sql := "select * from graph_table(g match (a) columns (a.id as src, (" + sub + ") as n)) gt order by 1"
			stmt, err := mysql.ParseOne(c.GetContext(), sql, 0)
			require.NoError(t, err, sql)
			_, err = BuildPlan(c, stmt, false, nil)
			stmt.Free()
			require.NoError(t, err, sql)
			require.Equal(t, 1, c.attempts, sql)
		}
	}
}

// A multi-table start cannot take a subquery. The SQL-name hint must
// still let placement classify it once for all paths sharing the start.
func TestGraphSharedStartWithLocalNames(t *testing.T) {
	c := newGraphTestCompiler(t, graphEmployeeDDL)
	registerGraph(t, c, "create property graph g vertex tables (pgq_employee as v key (id) label node properties (id))")
	registerGraph(t, c, "create property graph g2 vertex tables (pgq_employee as v1 key (id) label n1 properties (id), pgq_employee as v2 key (id) label n2 properties (id))")
	for _, g := range []string{"g", "g2"} {
		allocated := func(n int) uint64 {
			const path = "any shortest (a)->+(a)"
			const filter = "exists (select 1 from (select a.id as x) a where a.x=1)"
			sql := "select * from graph_table(" + g + " match " + strings.TrimSuffix(strings.Repeat(path+",", n), ",") + " where " + strings.TrimSuffix(strings.Repeat(filter+" and ", n), " and ") + " columns (a.missing as n))"
			// Stop before constructing any search plan.
			size, err := graphPlanBytes(t, c, sql, newGraphPlanBudget())
			require.ErrorContains(t, err, "unknown graph property a.missing")
			return size
		}
		allocated(8)
		few, many := allocated(16), allocated(64)
		require.Less(t, float64(many)/float64(few), 5.5, "%s: %d bytes at 16 paths, %d at 64", g, few, many)
	}
}

// A missed property in the second SELECT must not turn the first
// SELECT's restricted search into one starting from every vertex.
func TestGraphScopeKeepsOtherStartFilters(t *testing.T) {
	c := newGraphTestCompiler(t, "create table vertex(id int primary key,dst int)")
	registerGraph(t, c, `create property graph cg vertex tables (vertex as n key(id) label node properties(id,dst))
 edge tables (vertex as r key(id) source key(id) references n(id) destination key(dst) references n(id) label link properties(id))`)
	const local = "s.id in (select s.id from vertex s where s.id=1)"
	const search = "select count(*) from graph_table(cg match any shortest (s)->*(t) where " + local
	const end = " columns (t.id as d)) q"
	const other = "select (select max(n) from graph_table(cg match (a) columns (a.id as src, (select a.dst from (select 7 as id) a) as n)) gt where gt.src=a.id) from vertex a"
	for _, sql := range []string{
		search + end + " union all " + other,
		search + " and s.id in (select x from (select t.id as x) t)" + end,
	} {
		p, err := buildGraphPlan(t, c, sql)
		require.NoError(t, err)
		q := p.GetQuery()
		var scans int
		var visit func(int32)
		visit = func(id int32) {
			n := q.Nodes[id]
			if n.NodeType == pb.Node_TABLE_SCAN {
				scans++
			}
			for _, child := range n.Children {
				visit(child)
			}
		}
		for _, n := range q.Nodes {
			if n.NodeType == pb.Node_RECURSIVE_CTE {
				visit(q.Steps[n.SourceStep[0]])
			}
		}
		require.Equal(t, 2, scans, sql)
	}
}

func TestGraphScopeSingleBind(t *testing.T) {
	mock := newGraphTestCompiler(t, "create table v(id int primary key,k int)")
	registerGraph(t, mock, "create property graph g vertex tables (v as n key(id) label node properties(id,k))")
	c := &graphPlanningCounter{MockCompilerContext: mock, mode: 1}
	const value = "(select a.id from (select a.id) a) as n"
	const warn = "json_merge('[1]','[2]') as j"
	for _, cols := range []string{warn + ", " + value, value + ", " + warn} {
		c.attempts = 0
		sink := new(jsonMergeWarningTestSink)
		c.SetContext(WithJSONMergeWarningContext(c.GetContext(), sink, JSONMergeWarningUser))
		_, err := buildGraphPlan(t, c, "select (select sum(n) from graph_table(g match (a) columns ("+cols+")) t) from v a")
		require.NoError(t, err)
		require.Equal(t, []uint16{1287}, sink.codes)
		require.Equal(t, 1, c.attempts)
	}
	// Extra work before the graph should neither be repeated nor affect
	// whether its ordinary SQL parent can supply a missing property.
	c.attempts = 0
	_, err := buildGraphPlan(t, c, "select "+strings.Repeat("(select max(k) from v),", 8)+"a.id,(select sum(n) from graph_table(g match (a) columns ("+value+")) t) from v a order by 1")
	require.NoError(t, err)
	require.Equal(t, 1, c.attempts)
}

func TestGraphScopeViewColumns(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	c := newGraphTestCompiler(t, "create table v(id int primary key,k int)")
	registerGraph(t, c, "create property graph g vertex tables (v as n key(id) label node properties(id,k))")
	for i, name := range []string{"v", "g"} {
		def, obj := c.tables[name], c.objects[name]
		def.DbId, def.DbName, def.TblId, def.LogicalId, def.Version = 7, "tpch", uint64(27+i), uint64(127+i), 3
		obj.Obj, obj.Db = int64(def.TblId), 7
		f.compiler.tables[name] = def
		f.compiler.objects[name] = obj
	}
	// The outer projection fits the view derivation budget exactly once.
	sql := "select " + strings.Repeat("1,", 2048) + "a.id,(select max(n) from graph_table(g match (a) columns (a.id as src,(select a.k from (select 7 as id) a) as n)) gt where gt.src=a.id) from v a order by 1"
	p, err := buildViewSchemaTestPlan(t, f.request(t), sql, false)
	require.NoError(t, err)
	require.NotNil(t, p)
}
