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
	"encoding/json"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// Exercise catalog decoding with the same stored representation as SQL CREATE.
func installGraphRows(t *testing.T, compiler *MockCompilerContext, definitions ...string) {
	t.Helper()
	rows := make(map[string]string)
	for _, ddl := range definitions {
		stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		decl := stmt.(*tree.CreatePropertyGraph)
		g, err := BindCreatePropertyGraph(compiler, "tpch", decl, nil)
		require.NoError(t, err)
		payload, err := json.Marshal(storedGraphDefinition{Declaration: *decl, Relations: graphRelations(g)})
		require.NoError(t, err)
		_, predicate, err := graphCatalogPredicate(compiler, "tpch", string(decl.Name), nil)
		require.NoError(t, err)
		rows[predicate] = string(payload)
	}
	prior := compiler.internalSQLExecutor
	compiler.internalSQLExecutor = executor.NewMemExecutor(func(q string) (executor.Result, error) {
		_, predicate, ok := strings.Cut(q, "from mo_catalog.mo_property_graphs where ")
		if !ok {
			return executor.Result{}, nil
		}
		payload, ok := rows[predicate]
		if !ok {
			return executor.Result{}, nil
		}
		result := executor.NewMemResult([]types.Type{types.T_varchar.ToType(), types.T_uint32.ToType(), types.T_text.ToType(), types.T_uint32.ToType()}, compiler.GetProcess().Mp())
		result.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendStringRows(result, 0, []string{"test-id"}))
		require.NoError(t, executor.AppendFixedRows(result, 1, []uint32{GraphCatalogVersion}))
		require.NoError(t, executor.AppendStringRows(result, 2, []string{payload}))
		require.NoError(t, executor.AppendFixedRows(result, 3, []uint32{42}))
		return result.GetResult(), nil
	})
	t.Cleanup(func() { compiler.internalSQLExecutor = prior })
}

func TestGraphTableOneHopBinding(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	p, err := runOneStmt(mock, t, "create table employee (id bigint primary key, name varchar(32), manager_id bigint)")
	require.NoError(t, err)
	table := p.GetDdl().GetCreateTable().GetTableDef()
	table.TableType = catalog.SystemOrdinaryRel // the engine publishes the DDL's relkind on resolution
	mock.ctxt.tables["employee"] = table
	mock.ctxt.objects["employee"] = &ObjectRef{SchemaName: "tpch", ObjName: "employee"}
	compiler := &mock.ctxt
	installGraphRows(t, compiler,
		"create property graph org_graph vertex tables(employee as people key(id) label person properties(name)) edge tables(employee as reports key(id) source key(id) references people(id) destination key(manager_id) references people(id) label reports_to no properties)",
		"create property graph downward vertex tables(employee as staff key(id) label staff properties(name as display_name)) edge tables(employee as reports key(id) source key(manager_id) references staff(id) destination key(id) references staff(id) label manages properties(id as report_id))")
	const query = `select * from graph_table(org_graph match (e is person where e.name = 'Alice')-[is reports_to]->(m is person) columns (m.name as manager_name))`
	ddl, err := ShowCreateGraph(compiler, "tpch", "org_graph")
	require.NoError(t, err)
	require.Equal(t, "test-id", ddl.ID)
	require.Equal(t, uint32(42), ddl.OwnerID)
	require.Contains(t, ddl.SQL, "`org_graph`")
	parse := func(sql string) tree.Statement {
		t.Helper()
		stmt, err := mysql.ParseOne(compiler.GetContext(), sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt
	}
	stmt := parse(query)
	public, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(public)
	require.Len(t, cols, 1)
	require.Equal(t, "manager_name", cols[0].Name)
	require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id)
	require.Equal(t, int32(32), cols[0].Typ.Width)

	// Inspect typed expressions before join reordering and column remapping.
	b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
	ast := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0]
	root, _, err := b.buildTable(ast, NewBindContext(b, nil), nil)
	require.NoError(t, err)
	name := func(e *pb.Expr) string {
		t.Helper()
		c := e.GetCol()
		require.NotNil(t, c)
		return b.nameByColRef[[2]int32{c.RelPos, c.ColPos}]
	}
	var equalities [][]string
	var filters []*pb.Expr
	for _, node := range b.qry.Nodes {
		for _, on := range node.OnList {
			require.Equal(t, "=", on.GetF().GetFunc().GetObjName())
			args := on.GetF().Args
			equalities = append(equalities, []string{name(args[0]), name(args[1])})
		}
		filters = append(filters, node.FilterList...)
	}
	require.Equal(t, [][]string{{"dst.id", "src.manager_id"}}, equalities)
	require.Len(t, filters, 1)
	filter := filters[0].GetF()
	require.Equal(t, "=", filter.Func.ObjName)
	require.Equal(t, "src.name", name(filter.Args[0]))
	literal := filter.Args[1]
	if cast := literal.GetF(); cast != nil && cast.Func.ObjName == "cast" {
		literal = cast.Args[0]
	}
	require.Equal(t, "Alice", literal.GetLit().GetSval())
	require.Equal(t, "dst.name", name(b.qry.Nodes[root].ProjectList[0]))

	for _, tc := range []struct{ from, to, msg string }{
		{"org_graph", "no_graph", "unknown property graph"},
		{"reports_to", "absent", "unknown edge label"},
		{"e is person", "e is absent", "unknown vertex label"},
		{"m.name as", "m.manager_id as", "unknown graph property"},
		{"e.name =", "m.name =", "unknown graph variable"},
		{"select *", "select e.name", "missing FROM-clause entry for table 'e'"},
		{"m.name as", "dst.name as", "unknown graph variable"},
	} {
		_, err := BuildPlan(compiler, parse(strings.Replace(query, tc.from, tc.to, 1)), false, nil)
		require.Error(t, err, tc)
		require.Contains(t, err.Error(), tc.msg)
	}

	// The same base column has a different public name in this graph. A
	// same-named CTE in the calling query must not shadow its base relation.
	alt := parse(`with employee as (select 1 as unrelated)
		select g.report, g.staff_id from graph_table(downward
		match (a is staff)-[r is manages]->(b is staff)
		where a.display_name = 'Robin'
		columns (b.display_name as report, r.report_id as staff_id)) as g`)
	down, err := BuildPlan(compiler, alt, false, nil)
	require.NoError(t, err)
	out := GetResultColumnsFromPlan(down)
	require.Len(t, out, 2)
	require.Equal(t, "report", out[0].Name)
	require.Equal(t, int32(types.T_varchar), out[0].Typ.Id)
	require.Equal(t, "staff_id", out[1].Name)
	require.Equal(t, int32(types.T_int64), out[1].Typ.Id)

	// A replacement table can have identical names, types and keys. Its relation
	// identity still differs from the table on which the graph was declared.
	table.TblId++
	_, err = BuildPlan(compiler, stmt, false, nil)
	require.ErrorContains(t, err, "base table definition changed")
	// A database recreated with the same name has a fresh graph namespace.
	compiler.GetDatabaseIdFunc = func(string, *Snapshot) (uint64, error) { return 24, nil }
	_, err = BuildPlan(compiler, stmt, false, nil)
	require.ErrorContains(t, err, "unknown property graph")
}

func TestGraphEdgeSourceIdentity(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	ddl, err := runOneStmt(mock, t, "create table staff (org bigint, id bigint, boss bigint, primary key (org, id))")
	require.NoError(t, err)
	def := ddl.GetDdl().GetCreateTable().GetTableDef()
	def.TableType = catalog.SystemOrdinaryRel
	mock.ctxt.tables["staff"] = def
	mock.ctxt.objects["staff"] = &ObjectRef{SchemaName: "tpch", ObjName: "staff"}
	b := NewQueryBuilder(pb.Query_SELECT, &mock.ctxt, false, true)
	ctx := NewBindContext(b, nil)
	for _, tc := range []struct {
		name                string
		vertexKey, endpoint []string
		want                bool
	}{
		{"full", []string{"org", "id"}, []string{"org", "id"}, true},
		{"same pairs in a different order", []string{"ID", "org"}, []string{"id", "ORG"}, true},
		{"crossed components", []string{"org", "id"}, []string{"id", "org"}, false},
		{"partial key", []string{"id"}, []string{"id"}, false},
		{"repeated key component", []string{"id", "id"}, []string{"id", "id"}, false},
		{"non-key column", []string{"org", "boss"}, []string{"org", "boss"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vertex := &GraphElementTable{Table: "staff", Key: tc.vertexKey}
			edge := &GraphEdgeTable{GraphElementTable: GraphElementTable{Table: "staff"}, Source: GraphEndpoint{vertex, tc.endpoint}}
			got, err := b.graphEdgeUsesVertexRow(ctx, "tpch", vertex, edge, edge.Source)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	vertex := &GraphElementTable{Table: "staff", Key: []string{"org", "id"}}
	edge := &GraphEdgeTable{GraphElementTable: GraphElementTable{Table: "staff"}, Source: GraphEndpoint{vertex, vertex.Key}}
	ctx.remapOption = &tree.RewriteOption{}
	got, err := b.graphEdgeUsesVertexRow(ctx, "tpch", vertex, edge, edge.Source)
	require.NoError(t, err)
	require.False(t, got, "a rewritten input may have a different row identity")

	ctx.remapOption = nil
	// A graph key can survive a change of the catalog schema.
	def.Pkey = nil
	got, err = b.graphEdgeUsesVertexRow(ctx, "tpch", vertex, edge, edge.Source)
	require.NoError(t, err)
	require.False(t, got, "the graph declaration cannot stand in for the current catalog primary key")
}

func TestCreateGraphRejectsInvalidIdentifierBytes(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, sql := range []string{
		"create property graph `caf\xe9` vertex tables (staff as v key(id) label person no properties)",
		"create property graph org vertex tables (staff as v key(id) label person properties(name as `caf\xe9`))",
	} {
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		err = CreateGraphInCatalog(&mock.ctxt, "tpch", stmt.(*tree.CreatePropertyGraph), 0)
		require.ErrorContains(t, err, "property graph identifiers must be valid UTF-8")
	}
}

func TestBindCreatePropertyGraph(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	compiler := &mock.ctxt
	for _, tc := range []struct{ table, ddl string }{
		{"staff", "create table staff (site int, id bigint, name varchar(32), primary key(site,id))"},
		{"reports", "create table reports (edge_id bigint primary key, office int, emp bigint, boss bigint, day_key date, embedding vecf32(3))"},
		{"sites", "create table sites (region int, code double, primary key(region,code))"},
		{"links", "create table links (name varchar(16) collate utf8mb4_general_ci primary key, office int, emp bigint, boss bigint)"},
	} {
		p, err := runOneStmt(mock, t, tc.ddl)
		require.NoError(t, err)
		def := p.GetDdl().GetCreateTable().GetTableDef()
		def.TableType = catalog.SystemOrdinaryRel
		def.TblId = uint64(len(compiler.tables) + 1)
		for i, col := range def.Cols {
			col.Seqnum = uint32(i)
		}
		compiler.tables[tc.table] = def
		compiler.objects[tc.table] = &ObjectRef{SchemaName: "tpch", ObjName: tc.table}
	}
	const sql = "create property graph org vertex tables (staff as people key (site,id) label person properties (name as display_name)) " +
		"edge tables (reports as r key (edge_id) source key (office,emp) references people (site,id) " +
		"destination key (office,boss) references people (site,id) label reports_to no properties)"
	bind := func(sql string) (*PropertyGraph, error) {
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BindCreatePropertyGraph(compiler, compiler.DefaultDatabase(), stmt.(*tree.CreatePropertyGraph), nil)
	}
	for _, bad := range []string{
		strings.Replace(sql, "people key (site,id)", "people key (id,site)", 1),
		strings.Replace(sql, "references people (site,id)", "references people (id,site)", 1),
	} {
		_, err := bind(bad)
		require.Error(t, err)
	}
	for _, tc := range []struct{ from, to, msg string }{
		{"staff as people key (site,id)", "sites as people key (region,code)", "graph key sites.code"},
		{"reports as r key (edge_id)", "links as r key (name)", "graph key links.name"},
		{"destination key (office,boss)", "destination key (office,embedding)", "incomparable graph endpoint"},
		{"source key (office,emp)", "source key (office,day_key)", "incomparable graph endpoint"},
		{"destination key (office,boss)", "destination key (office,day_key)", "incomparable graph endpoint"},
		{"edge tables (reports", "edge tables (reports as other key (edge_id) source key (office,emp) references people (site,id) destination key (office,boss) references people (site,id) label reports_to properties (edge_id), reports", "inconsistent property set"},
		{"label reports_to no properties", "label reports_to properties (edge_id as display_name)", "inconsistent declared type"},
	} {
		_, err := bind(strings.Replace(sql, tc.from, tc.to, 1))
		require.ErrorContains(t, err, tc.msg)
	}
	graph, err := bind(sql)
	require.NoError(t, err)
	vertex, edge := graph.Vertices["person"][0], graph.Edges["reports_to"][0]
	require.Equal(t, compiler.tables["staff"].TblId, vertex.relationID)
	require.Equal(t, "name", vertex.Properties["display_name"])
	col := compiler.tables["staff"].Cols[2]
	require.Equal(t, col.Seqnum, vertex.columns["name"].seqnum)
	require.Equal(t, col.Typ, vertex.columns["name"].typ)
	require.Equal(t, []string{"site", "id"}, vertex.Key)
	require.Same(t, vertex, edge.Source.Vertex)
	require.Same(t, vertex, edge.Destination.Vertex)
	require.Equal(t, []string{"office", "boss"}, edge.Destination.Columns)
}

// Cancel when the first branch has been lowered, before the second can be admitted.
type graphEnumerationContext struct {
	context.Context
	planner *graphPatternPlanner
	cancel  context.CancelFunc
}

func (c *graphEnumerationContext) Err() error {
	if c.planner.query != nil {
		c.cancel()
	}
	return c.Context.Err()
}

func TestGraphChainPlanningBudgets(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	compiler := &mock.ctxt
	p, err := runOneStmt(mock, t, "create table people(id int primary key, manager_id int)")
	require.NoError(t, err)
	def := p.GetDdl().GetCreateTable().GetTableDef()
	def.TableType = catalog.SystemOrdinaryRel
	compiler.tables["people"] = def
	compiler.objects["people"] = &ObjectRef{SchemaName: "tpch", ObjName: "people"}
	stmt, err := mysql.ParseOne(t.Context(), `create property graph chain vertex tables(people as v key(id) label person properties(id))
        edge tables(people as a key(id) source key(id) references v(id) destination key(manager_id) references v(id) label link no properties label route no properties,
                    people as b key(id) source key(id) references v(id) destination key(manager_id) references v(id) label link no properties)`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	graph, err := BindCreatePropertyGraph(compiler, "tpch", stmt.(*tree.CreatePropertyGraph), nil)
	require.NoError(t, err)
	sql, err := mysql.ParseOne(t.Context(), `select * from graph_table(chain match (v is person)-[r is link|route]->(m is person)<-[r is link|route]-(v is person) columns(v.id as id))`, 1)
	require.NoError(t, err)
	defer sql.Free()
	g := sql.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr).Left.(*tree.AliasedTableExpr).Expr.(*tree.GraphTable)
	planner := func(budget graphPlanBudget) *graphPatternPlanner {
		b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
		b.graphBudget = budget
		return &graphPatternPlanner{builder: b, ctx: NewBindContext(b, nil), database: "tpch", graph: graph, pattern: g}
	}
	for _, tc := range []struct {
		budget graphPlanBudget
		reason string
	}{
		{graphPlanBudget{20, 1, 100}, "completed branch"},
		{graphPlanBudget{1, 2, 100}, "candidate extension"},
		{graphPlanBudget{20, 2, 1}, "plan node"},
	} {
		pp := planner(tc.budget)
		_, err := pp.build()
		require.ErrorContains(t, err, tc.reason)
		require.Empty(t, pp.builder.qry.Nodes, "no partial logical plan on rejection")
	}
	pp := planner(graphPlanBudget{20, 2, 100})
	original := compiler.GetContext()
	canceled, cancel := context.WithCancel(original)
	defer cancel()
	compiler.SetContext(&graphEnumerationContext{Context: canceled, cancel: cancel, planner: pp})
	_, err = pp.build()
	compiler.SetContext(original)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, pp.builder.qry.Nodes)
	pp = planner(graphPlanBudget{40, 2, 100})
	_, err = pp.build()
	require.NoError(t, err)
	require.Zero(t, pp.builder.graphBudget.branches)
	// A second graph expression on the same builder spends the same budget.
	pp.query = nil
	_, err = pp.build()
	require.ErrorContains(t, err, "completed branch")
}

func TestGraphLabelPropertyTypes(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	compiler := &mock.ctxt
	p, err := runOneStmt(mock, t, `create table staff (id bigint primary key, salary decimal(12,2) not null,
		nick varchar(17) collate utf8mb4_bin not null, other varchar(17) collate utf8mb4_general_ci)`)
	require.NoError(t, err)
	def := p.GetDdl().GetCreateTable().GetTableDef()
	def.TableType = catalog.SystemOrdinaryRel
	compiler.tables["staff"] = def
	compiler.objects["staff"] = &ObjectRef{SchemaName: "tpch", ObjName: "staff"}

	const ddl = `create property graph labels vertex tables (
		staff as full_v key(id) label salaried properties(salary,nick) label person no properties,
		staff as part_v key(id) label temp no properties label person no properties)
		edge tables (staff as r key(id) source key(id) references part_v(id) destination key(id) references part_v(id)
		label link no properties label reporting no properties)`
	bind := func(ddl string) (*PropertyGraph, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BindCreatePropertyGraph(compiler, "tpch", stmt.(*tree.CreatePropertyGraph), nil)
	}
	for _, tc := range []struct{ from, to, msg string }{
		{"label salaried properties(salary,nick)", "label salaried properties(salary,nick) label SALARIED no properties", "duplicate graph label"},
		{"label reporting no properties", "label link no properties", "duplicate graph label"},
		{"label person no properties", "label person properties(other as nick)", "maps to both"},
		{"label temp no properties", "label temp properties(other as nick)", "inconsistent declared type"},
		{"label person no properties", "label person properties(salary)", "inconsistent property set"},
	} {
		_, err := bind(strings.Replace(ddl, tc.from, tc.to, 1))
		require.ErrorContains(t, err, tc.msg)
	}
	g, err := bind(ddl)
	require.NoError(t, err)
	require.Same(t, g.Edges["link"][0], g.Edges["reporting"][0])
	installGraphRows(t, compiler, ddl)

	for _, pattern := range []string{
		"(v is salaried|temp)", "(v is temp|salaried)", "(v)",
		// Only the mapping without either property can participate in this join.
		"(v is salaried|temp)-[is link]->(w)",
		// No mapping satisfies both occurrences of v.
		"(v is salaried)-[is link]->(v is temp)",
	} {
		p, err := runOneStmt(mock, t, "select * from graph_table(labels match "+pattern+" columns(v.salary as pay,v.nick as nick))")
		require.NoError(t, err, pattern)
		cols := GetResultColumnsFromPlan(p)
		require.Len(t, cols, 2)
		for i, col := range def.Cols[1:3] {
			want := col.Typ
			got := cols[i].Typ
			require.Equal(t, want.Id, got.Id, pattern)
			require.Equal(t, want.Width, got.Width, pattern)
			require.Equal(t, want.Scale, got.Scale, pattern)
			require.True(t, want.SameCollation(got), pattern)
			require.False(t, got.NotNullable, pattern)
		}
	}
}
