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

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// Each of these statements has exactly one graph scan. Count catalog reads
// of that graph to observe the planning attempts without a production hook.
type graphPlanningCounter struct {
	*MockCompilerContext
	mode     int64
	attempts []bool
}

func (c *graphPlanningCounter) GetLowerCaseTableNames() int64 { return c.mode }

func (c *graphPlanningCounter) ResolvePersistentRelation(db, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if name == "g" || name == "g2" {
		c.attempts = append(c.attempts, c.GetContext().Value(graphConservativeKey{}) != nil)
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
	for _, tc := range []struct {
		pattern string
		retry   bool
	}{
		{"g match (a) columns (a.id)", false},
		{"g match (a) columns ((select A.id) as n)", false},
		{"g match (a) columns ((select d.id from (select a.id) d) as n)", false},
		{"g match (a) columns ((select max(a.id) from v a) as n)", false},
		{"g match (a) columns ((select a.id from (select a.id) a) as n)", true},
		{"g match (a) columns ((select a.k from (select 7 as id) a) as n)", true},
		{"g match (a) columns ((select max(b.id) from v b join (select 7 as id) a on b.id=a.k) as n)", true},
		{"g match (a) columns ((select a.x from (select id as x from v b order by abs(b.id-a.k) limit 1) a) as n)", true},
		{"g match (a) columns ((select a.x from (select 7 as x having a.k=2) a) as n)", true},
		{"g match (a) columns (((select id as x from v a limit 2) order by abs(x-a.id) limit 1) as n)", false},
		{start + "s.id in (select t.id from v t)" + ends, false},
		{start + "s.id in (select s.id from v s where s.id=1)" + ends, false},
		{start + local + ends, false},
		{"g2 match any shortest (s)->*(t) where " + local + ends, false},
		{"g match any shortest (x)->*(y), any shortest (s)->*(t) where " + local + ends, false},
		{start + "exists (select 1 from (select s.id as x) s where s.x=1)" + ends, false},
		{start + "s.id in (select x from (select t.id as x) t)" + ends, true},
		{start + "s.id in (select x from (select t.k as x) t)" + ends, true},
	} {
		for _, mode := range []int64{0, 1} {
			for _, prepare := range []bool{false, true} {
				c := &graphPlanningCounter{MockCompilerContext: mock, mode: mode}
				before := c.GetContext()
				sql := "select * from graph_table(" + tc.pattern + ") gt"
				stmt, err := mysql.ParseOne(before, sql, mode)
				require.NoError(t, err, tc.pattern)
				p, err := BuildPlan(c, stmt, prepare, nil)
				stmt.Free()
				require.NoError(t, err, tc.pattern)
				require.NotNil(t, p.GetQuery())
				require.Equal(t, before, c.GetContext())
				want := []bool{false}
				if tc.retry {
					want = append(want, true)
				}
				require.Equal(t, want, c.attempts, sql)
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
func TestGraphPlanRetryState(t *testing.T) {
	mock := newGraphTestCompiler(t, "create table v(id int primary key,k int)")
	registerGraph(t, mock, "create property graph g vertex tables (v as n key(id) label node properties(id,k))")
	const sql = "select * from graph_table(g match (a) columns ((select a.id from (select a.id) a) as n)) gt"
	c := &graphPlanningCounter{MockCompilerContext: mock, mode: 1}
	before := c.GetContext()
	stmt := parseGraphStatement(t, c, sql).(*tree.Select)
	for range 2 {
		input := NewPlanningInput(stmt, ExecutionIntent{}, c)
		require.NotNil(t, input)
		c.attempts = nil
		p, err := BuildPlanWithExecutionOwner(c, stmt, false, input, stmt)
		require.NoError(t, err)
		require.Equal(t, []bool{false, true}, c.attempts)
		require.False(t, input.claim(stmt))
		require.Len(t, p.GetQuery().GraphAccesses, 2) // graph and vertex table
		require.Equal(t, before, c.GetContext())
	}
	c.attempts = nil
	_, err := BindSelectForAuthorization(c, stmt)
	require.NoError(t, err)
	require.Equal(t, []bool{false, true}, c.attempts)
	require.Equal(t, before, c.GetContext())
	c.attempts = nil
	maintenance := defines.WithIndexMaintenanceViewBinding(before)
	c.SetContext(maintenance)
	require.NoError(t, BindIndexMaintenanceView(c, stmt))
	require.Equal(t, []bool{false, true}, c.attempts)
	require.Equal(t, maintenance, c.GetContext())
	c.SetContext(before)
	c.attempts = nil
	q := parseGraphStatement(t, c, "select * from graph_table(g match (a) columns ((select a.x from (select a.id+? as x) a where a.x>?) as n)) gt")
	p, err := BuildPlan(c, q, true, nil)
	require.NoError(t, err)
	require.Equal(t, []bool{false, true}, c.attempts)
	_, params, err := ResetPreparePlan(c, p, 2)
	require.NoError(t, err)
	require.Len(t, params, 2)
	require.Equal(t, before, c.GetContext())
}

func TestGraphAliasSpelling(t *testing.T) {
	mock := newGraphTestCompiler(t, "create table v(id int primary key,k int)")
	registerGraph(t, mock, "create property graph g vertex tables (v as n key(id) label node properties(id,k))")
	for _, tc := range []struct {
		sql  string
		want []bool
	}{
		{"select A.id,(select sum(n) from graph_table(g match (a) columns ((select A.id from (select 7 as id) a) as n)) gt) from v A order by 1", []bool{false}},
		{"select * from graph_table(g match (a) columns ((select a.k from (select 7 as k) A) as n)) gt", []bool{false, true}},
		{"select * from graph_table(g match (A) columns ((select A.id from (select A.id) A) as n)) gt", []bool{false, true}},
	} {
		c := &graphPlanningCounter{MockCompilerContext: mock, mode: 0}
		stmt, err := mysql.ParseOne(c.GetContext(), tc.sql, 0)
		require.NoError(t, err)
		_, err = BuildPlan(c, stmt, false, nil)
		stmt.Free()
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.want, c.attempts, tc.sql)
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
			require.Equal(t, []bool{false}, c.attempts, sql)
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
