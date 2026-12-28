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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// registerGraph stores a graph in the mock compiler's catalog as CREATE
// PROPERTY GRAPH would, without checking the declaration, so that a test can
// also query a graph whose declaration does not fit its tables.
func registerGraph(t testing.TB, compiler *MockCompilerContext, ddl string) {
	t.Helper()
	decl, err := ParseGraphDeclaration(context.Background(), ddl)
	require.NoError(t, err, ddl)
	defer decl.Free()
	// The mock catalog holds its relations under lower-case names.
	name := strings.ToLower(string(decl.Name.ObjectName))
	compiler.tables[name] = &TableDef{Name: name, DbName: "tpch", TableType: catalog.SystemGraphRel, Createsql: GraphDeclarationSQL(decl)}
	compiler.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name}
}

func parseGraphStatement(t *testing.T, compiler CompilerContext, sql string) tree.Statement {
	t.Helper()
	stmt := mustParseStmt(t, compiler.GetContext(), sql)
	t.Cleanup(stmt.Free)
	return stmt
}

func buildGraphPlan(t *testing.T, compiler CompilerContext, sql string) (*Plan, error) {
	t.Helper()
	return BuildPlan(compiler, parseGraphStatement(t, compiler, sql), false, nil)
}

// reachableNodes returns the nodes reachable from the plan roots.
func reachableNodes(q *pb.Query) []*pb.Node {
	var out []*pb.Node
	var visit func(int32)
	visit = func(id int32) {
		node := q.Nodes[id]
		out = append(out, node)
		for _, child := range node.Children {
			visit(child)
		}
	}
	for _, step := range q.Steps {
		visit(step)
	}
	return out
}

func countNodes(q *pb.Query, typ pb.Node_NodeType) int {
	n := 0
	for _, node := range reachableNodes(q) {
		if node.NodeType == typ {
			n++
		}
	}
	return n
}

const (
	graphReportsDDL = "create table pgq_reports (id bigint primary key, src bigint, dst bigint)"
	graphPersonDDL  = "create table pgq_person (id bigint primary key, name varchar(32), salary int)"
	graphCompanyDDL = "create table pgq_company (id bigint primary key, name varchar(32))"
	graphOwnsDDL    = "create table pgq_owns (id bigint primary key, owner bigint, owned bigint)"
	graphHoldsDDL   = "create table pgq_holds (id bigint primary key, parent bigint, child bigint)"

	// The same relationship stored in a separate edge table.
	graphSplitDecl = `create property graph split_graph
		vertex tables (pgq_employee as people key (id) label person properties (name))
		edge tables (pgq_reports as reports key (id)
			source key (src) references people (id)
			destination key (dst) references people (id)
			label reports_to no properties)`
	// One label on two vertex tables; owns connects person to company and
	// company to company through different edge tables.
	graphOwnershipDecl = `create property graph ownership
		vertex tables (
			pgq_person as person key (id) label party properties (name) label human properties (name)
				label payroll properties (salary),
			pgq_company as company key (id) label party properties (name))
		edge tables (
			pgq_owns as owns key (id) source key (owner) references person (id)
				destination key (owned) references company (id) label owns no properties,
			pgq_holds as holds key (id) source key (parent) references company (id)
				destination key (child) references company (id) label owns no properties)`
)

func TestGraphDeclarationBinding(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL, graphPersonDDL, graphCompanyDDL,
		"create table pgq_dept (org bigint, id int, name varchar(20), primary key (org, id))",
		"create table pgq_member (id bigint primary key, dept_org bigint, dept_id bigint, joined date)",
		"create table pgq_float_key (id double primary key, name varchar(32))",
		"create table pgq_text (id bigint primary key, name text)")
	const query = "select * from graph_table(g match (v) columns (v.id as id))"
	for _, tc := range []struct {
		name, decl, err string
	}{
		{"valid self-referencing edge", `vertex tables (pgq_employee as people key (id) label person properties (id, name))
			edge tables (pgq_employee as reports key (id) source key (id) references people (id)
			destination key (manager_id) references people (id) label reports_to no properties)`, ""},
		{"composite keys and mixed integer widths", `vertex tables (pgq_dept as dept key (org, id) label dept properties (id))
			edge tables (pgq_member as member key (id) source key (dept_org, dept_id) references dept (org, id)
			destination key (dept_org, dept_id) references dept (org, id) label in_dept no properties)`, ""},
		{"implicit alias", `vertex tables (pgq_employee key (id) label person no properties)`, "explicit alias and KEY"},
		{"implicit key", `vertex tables (pgq_employee as people label person no properties)`, "explicit alias and KEY"},
		{"implicit label", `vertex tables (pgq_employee as people key (id))`, "explicit LABEL"},
		{"duplicate alias", `vertex tables (pgq_employee as v key (id) label a no properties, pgq_person as v key (id) label b no properties)`, "duplicate graph element alias"},
		{"unknown table", `vertex tables (pgq_absent as v key (id) label a no properties)`, "pgq_absent"},
		{"key is not the primary key", `vertex tables (pgq_employee as v key (manager_id) label a no properties)`, "primary key"},
		{"partial composite key", `vertex tables (pgq_dept as v key (org) label a no properties)`, "complete primary key"},
		{"composite key out of order", `vertex tables (pgq_dept as v key (id, org) label a no properties)`, "in order"},
		{"floating-point key", `vertex tables (pgq_float_key as v key (id) label a no properties)`, "does not distinguish stored keys"},
		{"unknown property column", `vertex tables (pgq_employee as v key (id) label a properties (salary))`, "unknown graph property column"},
		{"renamed property", `vertex tables (pgq_employee as v key (id) label a properties (name as full_name))`, "renamed graph property"},
		{"duplicate label on one element", `vertex tables (pgq_employee as v key (id) label a no properties label a no properties)`, "duplicate graph label"},
		{"shared label with different properties", `vertex tables (pgq_employee as e key (id) label a properties (name),
			pgq_company as c key (id) label a no properties)`, "different properties"},
		{"one property with two types", `vertex tables (pgq_employee as e key (id) label a properties (name),
			pgq_text as x key (id) label b properties (name))`, "inconsistent declared types"},
		{"endpoint references an edge", `vertex tables (pgq_employee as people key (id) label person no properties)
			edge tables (pgq_reports as r key (id) source key (src) references r (id)
			destination key (dst) references people (id) label l no properties)`, "unknown vertex element r"},
		{"endpoint arity", `vertex tables (pgq_dept as dept key (org, id) label dept no properties)
			edge tables (pgq_member as m key (id) source key (dept_id) references dept (id)
			destination key (dept_org, dept_id) references dept (org, id) label l no properties)`, "complete key"},
		{"endpoint key order", `vertex tables (pgq_dept as dept key (org, id) label dept no properties)
			edge tables (pgq_member as m key (id) source key (dept_id, dept_org) references dept (id, org)
			destination key (dept_org, dept_id) references dept (org, id) label l no properties)`, "declaration order"},
		{"incomparable endpoint", `vertex tables (pgq_employee as people key (id) label person no properties)
			edge tables (pgq_member as m key (id) source key (joined) references people (id)
			destination key (dept_id) references people (id) label l no properties)`, "incomparable graph endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registerGraph(t, compiler, "create property graph g "+tc.decl)
			_, err := buildGraphPlan(t, compiler, query)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestGraphTableCatalogDependencies(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	names := []string{"ownership", "pgq_person", "pgq_company", "pgq_owns", "pgq_holds"}
	for i, name := range names {
		def := compiler.tables[name]
		def.DbId, def.TblId, def.Version = 7, uint64(i+10), uint32(i)
	}
	// Only people match this label. The whole declaration must still bind,
	// including unused vertices and edges, even if no scan survives.
	p, err := buildGraphPlan(t, compiler,
		"select * from graph_table(ownership match (p is human) columns (p.name)) where false")
	require.NoError(t, err)
	q := DeepCopyQuery(p.GetQuery())
	got := make([]string, 0, len(q.CatalogDependencies))
	for _, ref := range q.CatalogDependencies {
		got = append(got, ref.ObjName)
		def := compiler.tables[ref.ObjName]
		require.NotNil(t, def)
		require.Equal(t, "tpch", ref.SchemaName)
		require.EqualValues(t, def.DbId, ref.Db)
		require.EqualValues(t, def.TblId, ref.Obj)
		require.EqualValues(t, def.Version, ref.Server)
	}
	require.ElementsMatch(t, names, got)
	accesses := make([]string, 0, len(q.GraphAccesses))
	for _, access := range q.GraphAccesses {
		accesses = append(accesses, access.RelationName)
	}
	require.ElementsMatch(t, []string{"ownership", "pgq_person"}, accesses)
}

func TestGraphTableOneHopPlan(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphOrgDecl)
	registerGraph(t, compiler, graphSplitDecl)
	const oneHop = `select * from graph_table(%s match (a is person where a.name = 'Alice')
		-[is reports_to]->(m is person) columns (m.name as manager_name))`

	p, err := buildGraphPlan(t, compiler, fmt.Sprintf(oneHop, "org_graph"))
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	require.Len(t, cols, 1)
	require.Equal(t, "manager_name", cols[0].Name)
	require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id)
	require.Equal(t, int32(32), cols[0].Typ.Width)
	// The edge shares the scan of its source vertex: two scans, one join.
	require.Equal(t, 2, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
	require.Zero(t, countNodes(p.GetQuery(), pb.Node_UNION_ALL))

	// A separate edge table takes the general three-scan path.
	p, err = buildGraphPlan(t, compiler, fmt.Sprintf(oneHop, "split_graph"))
	require.NoError(t, err)
	require.Equal(t, 3, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
}

func TestGraphTableSelfLoopPlan(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphOrgDecl)
	registerGraph(t, compiler, graphSplitDecl)
	for _, tc := range []struct {
		graph, pattern       string
		scans, joins, unions int
	}{
		{"split_graph", "(a)-[r is reports_to]-(a)", 2, 1, 0},
		{"split_graph", "(a)-[is reports_to]->(a)", 2, 1, 0},
		// The edge shares the source row, including when traversed backwards.
		{"org_graph", "(a)-[is reports_to]-(a)", 1, 0, 0},
		{"org_graph", "(a)<-[is reports_to]-(a)", 1, 0, 0},
		// Only the second hop is forced to be a loop.
		{"split_graph", "(a)-[is reports_to]->(b)-[is reports_to]-(b)", 4, 3, 0},
		// Returning to an earlier vertex does not force the last hop to be a loop.
		{"split_graph", "(a)-[is reports_to]->(b)-[is reports_to]-(a)", 8, 6, 1},
		// Two different variables and two anonymous vertices need both directions.
		{"split_graph", "(a)-[is reports_to]-(b)", 6, 4, 1},
		{"split_graph", "()-[is reports_to]-()", 6, 4, 1},
	} {
		t.Run(tc.graph+tc.pattern, func(t *testing.T) {
			sql := "select * from graph_table(" + tc.graph + " match " + tc.pattern + " columns (1 as n))"
			p, err := buildGraphPlan(t, compiler, sql)
			require.NoError(t, err)
			require.Equal(t, tc.unions, countNodes(p.GetQuery(), pb.Node_UNION_ALL))
			require.Equal(t, tc.scans, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
			require.Equal(t, tc.joins, countNodes(p.GetQuery(), pb.Node_JOIN))
		})
	}
}

func TestGraphTableChainScanShapes(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphOrgDecl)
	registerGraph(t, compiler, graphSplitDecl)
	chain := func(graph string, hops int) string {
		q := "select * from graph_table(" + graph + " match (a is person)"
		for i := 1; i <= hops; i++ {
			q += fmt.Sprintf("-[is reports_to]->(m%d is person)", i)
		}
		return q + fmt.Sprintf(" columns (m%d.name as top))", hops)
	}
	for hops := 1; hops <= 3; hops++ {
		p, err := buildGraphPlan(t, compiler, chain("org_graph", hops))
		require.NoError(t, err)
		require.Equal(t, hops+1, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN), "shared scans, %d hops", hops)
		p, err = buildGraphPlan(t, compiler, chain("split_graph", hops))
		require.NoError(t, err)
		require.Equal(t, 2*hops+1, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN), "general scans, %d hops", hops)
	}
}

// Path patterns of one MATCH share their variables. A vertex named again reads
// the scan it already has, in whichever path and position it is named.
func TestGraphTableSeveralPaths(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOrgDecl)
	registerGraph(t, compiler, graphSplitDecl)
	registerGraph(t, compiler, graphOwnershipDecl)
	for _, tc := range []struct {
		graph, pattern       string
		scans, joins, unions int
	}{
		{"split_graph", "(a)-[is reports_to]->(b), (a)-[is reports_to]->(c)", 5, 4, 0},
		{"split_graph", "(a)-[is reports_to]->(c), (b)-[is reports_to]->(c)", 5, 4, 0},
		{"split_graph", "(a)-[is reports_to]->(b), (b)-[is reports_to]->(c)", 5, 4, 0},
		{"split_graph", "(a)-[is reports_to]->(b), (b)-[is reports_to]->(a)", 4, 3, 0},
		// A path of one vertex adds no scan when the vertex is named already.
		{"split_graph", "(a)-[is reports_to]->(b), (b), (a)", 3, 2, 0},
		// The edge of each path is the row of its own source vertex.
		{"org_graph", "(a)-[is reports_to]->(c), (b)-[is reports_to]->(c)", 3, 2, 0},
		{"org_graph", "(a)-[is reports_to]->(b), (a)-[is reports_to]->(c)", 3, 2, 0},
		// Paths without a common variable combine every match of each.
		{"org_graph", "(a), (b)", 2, 1, 0},
		// A shared variable keeps its element table in every path: a company
		// can be both an owner and a target of holds, a person cannot.
		{"ownership", "(a is party)-[is owns]->(b), (c is human)-[is owns]->(b)", 10, 8, 1},
	} {
		t.Run(tc.graph+tc.pattern, func(t *testing.T) {
			p, err := buildGraphPlan(t, compiler, "select * from graph_table("+tc.graph+" match "+tc.pattern+" columns (1 as n))")
			require.NoError(t, err)
			require.Equal(t, tc.unions, countNodes(p.GetQuery(), pb.Node_UNION_ALL))
			require.Equal(t, tc.scans, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
			require.Equal(t, tc.joins, countNodes(p.GetQuery(), pb.Node_JOIN))
		})
	}
	// The path patterns are joined on their common variable, not multiplied.
	p, err := buildGraphPlan(t, compiler, "select * from graph_table(split_graph match (a)-[is reports_to]->(c), (b)-[is reports_to]->(c) columns (a.name as a_name, b.name as b_name))")
	require.NoError(t, err)
	for _, node := range reachableNodes(p.GetQuery()) {
		if node.NodeType == pb.Node_JOIN {
			require.NotEmpty(t, node.OnList)
		}
	}
}

// Every number of repetitions is planned as its own branch.
func TestGraphTableBoundedQuantifiers(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOrgDecl)
	registerGraph(t, compiler, graphSplitDecl)
	registerGraph(t, compiler, graphOwnershipDecl)
	plan := func(graph, pattern string) (*pb.Query, error) {
		p, err := buildGraphPlan(t, compiler, "select * from graph_table("+graph+" match "+pattern+" columns (1 as n))")
		if err != nil {
			return nil, err
		}
		return p.GetQuery(), nil
	}
	for _, tc := range []struct {
		graph, pattern  string
		scans, branches int
	}{
		{"split_graph", "(a)-[is reports_to]->{2}(b)", 5, 1},
		{"split_graph", "(a)->{2}(b)", 5, 1},
		{"split_graph", "(a)-[is reports_to]->{1,3}(b)", 3 + 5 + 7, 3},
		// Zero repetitions read the one vertex both ends are.
		{"split_graph", "(a)-[is reports_to]->{0,2}(b)", 1 + 3 + 5, 3},
		{"split_graph", "(a)-[is reports_to]->{,2}(b)", 1 + 3 + 5, 3},
		// Two orientations per repetition.
		{"split_graph", "(a)-[is reports_to]-{1,2}(b)", 2*3 + 4*5, 2 + 4},
		// Both ends are one vertex: a loop, or a cycle of two edges.
		{"split_graph", "(a)-[is reports_to]->{1,2}(a)", 2 + 4, 2},
		{"split_graph", "(a)-[is reports_to]->{1,2}(b)-[is reports_to]->(c)", 5 + 7, 2},
		{"split_graph", "(a)-[is reports_to]->{1,2}(b), (b)-[is reports_to]->{1,2}(c)", 5 + 7 + 7 + 9, 4},
		{"org_graph", "(a)-[is reports_to]->{1,3}(b)", 2 + 3 + 4, 3},
		// person->company, then company->company, where only the end has a label
		// test: a vertex between two repetitions can be any vertex.
		{"ownership", "(a is human)-[is owns]->{1,3}(b is party)", 3 + 5 + 7, 3},
		{"ownership", "(a is party)-[is owns]->{0,1}(b is human)", 1, 1},
	} {
		t.Run(tc.graph+tc.pattern, func(t *testing.T) {
			q, err := plan(tc.graph, tc.pattern)
			require.NoError(t, err)
			require.Equal(t, tc.branches-1, countNodes(q, pb.Node_UNION_ALL))
			require.Equal(t, tc.scans, countNodes(q, pb.Node_TABLE_SCAN))
		})
	}
	// Two choices per repetition: 2 + 4 + ... + 128 = 254 branches of 256. One
	// more repetition exceeds the plan nodes before the branches.
	_, err := plan("split_graph", "(a)-[is reports_to]-{1,7}(b)")
	require.NoError(t, err)
	_, err = plan("split_graph", "(a)-[is reports_to]-{1,8}(b)")
	require.ErrorContains(t, err, "budget exceeded")
}

// PATH_LENGTH is the number of edges of the path in each branch.
func TestGraphTablePathLength(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	p, err := buildGraphPlan(t, compiler, "select * from graph_table(split_graph match p = (a)-[is reports_to]->{1,3}(b), q = (b) columns (path_length(p) as p, path_length(Q) as q, path_length(p)))")
	require.NoError(t, err)
	require.Equal(t, 2, countNodes(p.GetQuery(), pb.Node_UNION_ALL))
	cols := GetResultColumnsFromPlan(p)
	require.Equal(t, "path_length(p)", cols[2].Name)
	for _, col := range cols {
		require.Equal(t, int32(types.T_int64), col.Typ.Id)
	}
}

func TestGraphTableShortestStartKey(t *testing.T) {
	compiler := newGraphTestCompiler(t, strings.Replace(graphEmployeeDDL, "primary key", "primary key default 7", 1), graphReportsDDL)
	registerGraph(t, compiler, strings.Replace(graphSplitDecl, "properties (name)", "properties (id, name)", 1))

	// Count only the result branch. The anchor and the recursive members
	// can have different numbers of scans depending on the hop.
	for _, tc := range []struct {
		name, projection, pattern, columns string
		scans                              int
	}{
		{"first edge", "count(*), sum((src + dst) * 2)", "(a)->+(b)", "a.id as src, b.id as dst", 1},
		{"zero hops", "min(src), max(n)", "(a)<-*(b)", "A.id as src, path_length(p) as n", 1},
		{"bounded", "count(distinct src)", "(a)-{2,4}(b)", "a.id as src", 1},
		{"unused start", "count(dst)", "(a)->+(b)", "b.name as dst", 1},
		{"multiple paths", "min(src)", "(a)->+(b), (a)", "a.id as src", 2},
		{"non-key projection", "count(n)", "(a)->+(b)", "a.name as n", 2},
		{"start condition", "min(src)", "(a where a.id = 1)->+(b)", "a.id as src", 2},
		{"graph predicate", "min(src)", "(a)->+(b) where a.name = b.name", "a.id as src", 2},
		{"computed property", "min(n)", "(a)->+(b)", "a.id + rand() as n", 2},
		{"order sensitive", "any_value(src)", "(a)->+(b)", "a.id as src", 2},
		{"column metadata", "src", "(a)->+(b)", "a.id as src", 2},
		{"column default", "sum(1+default(src))", "(a)->+(b)", "a.id as src", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "select " + tc.projection + " from graph_table(split_graph match p = any shortest " + tc.pattern + " columns (" + tc.columns + "))"
			p, err := buildGraphPlan(t, compiler, sql)
			require.NoError(t, err)
			q := p.GetQuery()
			branch := &pb.Query{Nodes: q.Nodes, Steps: q.Steps[len(q.Steps)-1:]}
			require.Equal(t, tc.scans, countNodes(branch, pb.Node_TABLE_SCAN))
			require.Equal(t, tc.scans, countNodes(branch, pb.Node_JOIN))
		})
	}

	// An outer locking read collects its targets from the result branch.
	const from = "graph_table(split_graph match any shortest (a)->+(b) columns (b.id as dst, a.id as src)) g"
	for _, sql := range []string{
		"select * from " + from + " for update",
		"select * from (select * from " + from + ") t for share",
	} {
		p, err := buildGraphPlan(t, compiler, sql)
		require.NoError(t, err)
		var targets int
		for _, node := range reachableNodes(p.GetQuery()) {
			targets += len(node.LockTargets)
		}
		require.Equal(t, 2, targets, sql)
	}
}

func TestGraphTableShortestStartNeedsNonNullKey(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	// A declaration without a non-null guarantee cannot prove that a key
	// from the anchor will match itself in the departure join.
	compiler.tables["pgq_employee"].Cols[0].Default.NullAbility = true
	p, err := buildGraphPlan(t, compiler, "select count(dst) from graph_table(split_graph match any shortest (a)->+(b) columns (b.name as dst))")
	require.NoError(t, err)
	require.Equal(t, 6, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
}

func TestGraphTableShortestCompositeStart(t *testing.T) {
	compiler := newGraphTestCompiler(t, "create table pgq_pair (k bigint, j int, x bigint, y int, primary key (k, j))")
	registerGraph(t, compiler, `create property graph pairs
		vertex tables (pgq_pair as v key(k,j) label v properties(k,j))
		edge tables (pgq_pair as e key(k,j) source key(k,j) references v(k,j)
			destination key(x,y) references v(k,j) label e no properties)`)
	// Project in reverse key order, with aliases that also name search columns.
	stmt := parseGraphStatement(t, compiler, `select min(start_0) as x, max(hops) as y from graph_table(pairs match p=any shortest
		(a)->{1,2}(b) columns (a.j as start_0, a.k as hops, path_length(p) as n))`)
	p, err := BuildPlan(compiler, stmt, true, nil)
	require.NoError(t, err)
	require.Equal(t, 3, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
	cols := GetResultColumnsFromPlan(p)
	require.Len(t, cols, 2)
	require.Equal(t, int32(types.T_int32), cols[0].Typ.Id)
	require.Equal(t, int32(types.T_int64), cols[1].Typ.Id)
}

// A search for shortest paths is a recursive CTE that keeps the first row of
// every pair of ends.
func TestGraphTableAnyShortestPlan(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL,
		"create table pgq_full (id bigint primary key, src bigint not null, dst bigint not null)")
	registerGraph(t, compiler, graphSplitDecl)
	registerGraph(t, compiler, graphOwnershipDecl)
	search := func(graph, match string) (*pb.Query, *pb.Node) {
		p, err := buildGraphPlan(t, compiler, "select * from graph_table("+graph+" match "+match+")")
		require.NoError(t, err, match)
		var found []*pb.Node
		for _, node := range reachableNodes(p.GetQuery()) {
			if node.NodeType == pb.Node_RECURSIVE_CTE {
				found = append(found, node)
			}
		}
		require.Len(t, found, 1, match)
		return p.GetQuery(), found[0]
	}
	// The start, the vertex, and no phase for a lower bound of zero.
	_, cte := search("split_graph", "p = any shortest (a)-[is reports_to]->*(b) columns (a.name as a, b.name as b, path_length(p) as n)")
	require.True(t, cte.RecursiveUnionDistinct)
	require.Len(t, cte.RecursiveDedupKey, 2)
	require.Len(t, cte.SourceStep, 2)
	// A lower bound adds the phase, and each direction its own member.
	_, cte = search("split_graph", "p = any shortest (a)-[is reports_to]-+(b) columns (a.name as a, b.name as b, path_length(p) as n)")
	require.Len(t, cte.RecursiveDedupKey, 3)
	require.Len(t, cte.SourceStep, 3)
	// Persons and companies: the start, the table, the key of each, the phase.
	q, cte := search("ownership", "any shortest (a is human)-[is owns]->+(b) columns (a.name as a, b.name as b)")
	require.Len(t, cte.RecursiveDedupKey, 5)
	// owns from a person, holds from a company, but no edge back to a person.
	require.Len(t, cte.SourceStep, 3)
	require.Zero(t, countNodes(q, pb.Node_UNION_ALL))

	// A path of at least one edge starts with the edges that leave the start, if
	// they are of one table. Otherwise the search starts with the vertices.
	anchor := func(graph, match string) (joins int) {
		q, cte := search(graph, match+" columns (a.name as a, b.name as b)")
		var visit func(id int32)
		visit = func(id int32) {
			if q.Nodes[id].NodeType == pb.Node_JOIN {
				joins++
			}
			for _, child := range q.Nodes[id].Children {
				visit(child)
			}
		}
		visit(q.Steps[cte.SourceStep[0]])
		return joins
	}
	require.Equal(t, 1, anchor("split_graph", "any shortest (a)-[is reports_to]->+(b)"))
	require.Equal(t, 1, anchor("split_graph", "any shortest (a)<-[is reports_to]-{2,}(b)"))
	require.Equal(t, 1, anchor("ownership", "any shortest (a is human)-[is owns]->+(b)"))
	require.Equal(t, 0, anchor("split_graph", "any shortest (a)-[is reports_to]->*(b)"))
	require.Equal(t, 0, anchor("split_graph", "any shortest (a)-[is reports_to]->{,3}(b)"))
	require.Equal(t, 0, anchor("split_graph", "any shortest (a)-[is reports_to]-+(b)"))

	// An edge that is the row of the vertex it leaves needs no scan of its own:
	// one for each of the anchor, the member, and the two ends of the branch.
	registerGraph(t, compiler, graphOrgDecl)
	for match, scans := range map[string]int{
		"any shortest (a)-[is reports_to]->+(b)": 4,
		"any shortest (a)-[is reports_to]->*(b)": 4,
		"any shortest (a)<-[is reports_to]-+(b)": 6,
	} {
		q, _ := search("org_graph", match+" columns (a.name as a, b.name as b)")
		require.Equal(t, scans, countNodes(q, pb.Node_TABLE_SCAN), match)
	}

	// Edges without a target are filtered, if there can be any.
	registerGraph(t, compiler, `create property graph full_graph
		vertex tables (pgq_employee as people key (id) label person properties (name))
		edge tables (pgq_full as reports key (id) source key (src) references people (id)
			destination key (dst) references people (id) label reports_to no properties)`)
	for graph, filtered := range map[string]int{"split_graph": 2, "full_graph": 0} {
		for _, quantifier := range []string{"+", "{2,3}"} {
			q, _ := search(graph, "any shortest (a where a.name = 'x')-[is reports_to]->"+quantifier+"(b) columns (a.name as a, b.name as b)")
			found := 0
			for _, node := range reachableNodes(q) {
				if node.NodeType == pb.Node_TABLE_SCAN && node.TableDef.Name != "pgq_employee" && len(node.FilterList) > 0 {
					found++
				}
			}
			require.Equal(t, filtered, found, graph+quantifier)
		}
	}

	// Predicates on the start alone also filter the scan the search starts from.
	starts := func(match string) (filtered int) {
		q, _ := search("split_graph", match+" columns (a.name as a, b.name as b)")
		for _, node := range reachableNodes(q) {
			if node.NodeType == pb.Node_TABLE_SCAN && node.TableDef.Name == "pgq_employee" && len(node.FilterList) > 0 {
				filtered++
			}
		}
		return filtered
	}
	require.Equal(t, 2, starts("any shortest (a where a.name = 'x')-[is reports_to]->*(b)"))
	require.Equal(t, 2, starts("any shortest (a)-[is reports_to]->*(b) where a.name = 'x'"))
	require.Equal(t, 3, starts("any shortest (a)-[is reports_to]->*(b) where (a.name = 'x' and b.name = 'y')"))
	require.Equal(t, 1, starts("any shortest (a)-[is reports_to]->*(b) where b.name = 'y'"))
	require.Equal(t, 2, starts("any shortest (a where a.name = 'x')-[is reports_to]->+(b)"))
	// A volatile function and a subquery are evaluated once, at the start.
	require.Equal(t, 1, starts("any shortest (a where rand() < 0.5 and a.name = 'x')-[is reports_to]->+(b)"))
	require.Equal(t, 1, starts("any shortest (a where rand() < 0.5 and a.name = 'x')-[is reports_to]-+(b)"))
	require.Equal(t, 1, starts("any shortest (a where rand() < 0.5 and a.name = 'x')-[is reports_to]->*(b)"))
	require.Equal(t, 2, starts("any shortest (a)-[is reports_to]->*(b) where rand() < 0.5 and b.name <> 'y'"))
	for _, where := range []string{
		"any shortest (a where a.name in (select name from pgq_person limit 10))-[is reports_to]->*(b)",
		"any shortest (a)-[is reports_to]->*(b) where a.name in (select name from pgq_person limit 10) and b.name <> 'y'",
	} {
		q, cte := search("split_graph", where+" columns (a.name as a, b.name as b)")
		persons := 0
		for _, node := range reachableNodes(q) {
			if node.NodeType == pb.Node_TABLE_SCAN && node.TableDef.Name == "pgq_person" {
				persons++
			}
		}
		require.Equal(t, 1, persons, where)
		// The anchor, the first source of the recursion, reads it.
		inAnchor := false
		var visit func(id int32)
		visit = func(id int32) {
			inAnchor = inAnchor || q.Nodes[id].NodeType == pb.Node_TABLE_SCAN && q.Nodes[id].TableDef.Name == "pgq_person"
			for _, child := range q.Nodes[id].Children {
				visit(child)
			}
		}
		visit(q.Steps[cte.SourceStep[0]])
		require.True(t, inAnchor, where)
	}
}

// The predicate of a quantified edge is checked like a WHERE clause, also when
// only walks without an edge can match and no branch evaluates it.
func TestGraphTableQuantifiedPredicateIsBound(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL)
	registerGraph(t, compiler, `create property graph estate
		vertex tables (
			pgq_person as person key (id) label human properties (name),
			pgq_company as company key (id) label firm properties (name))
		edge tables (pgq_owns as owns key (id) source key (owner) references person (id)
			destination key (owned) references company (id) label owns properties (id, owner))`)
	// owns leads from a person to a company, so no edge connects two persons.
	plan := func(edge, end string) (*pb.Query, error) {
		p, err := buildGraphPlan(t, compiler, "select * from graph_table(estate match (a is human)-["+edge+"]->{,1}(b is "+end+") columns (a.name as a, b.name as b))")
		if err != nil {
			return nil, err
		}
		return p.GetQuery(), nil
	}
	for _, predicate := range []string{
		"sum(e.owner) > 0", "e.id = 1 and count(*) > 1", "e.owner > 1 or max(e.id) = 2", "no_such_function(e.owner)",
		"e.owner in (1, (2, 3))", "abs(e.owner, 1, 2) = 1", "row_number() over (order by e.id) = 1",
	} {
		t.Run(predicate, func(t *testing.T) {
			_, matched := plan("e is owns where "+predicate, "firm")
			require.Error(t, matched)
			_, unmatched := plan("e is owns where "+predicate, "human")
			require.EqualError(t, unmatched, matched.Error())
			// No edge leaves a company, so this search has no step.
			_, err := buildGraphPlan(t, compiler, "select * from graph_table(estate match any shortest (a is firm)-[e is owns where "+predicate+"]->*(b is firm) columns (a.name as a, b.name as b))")
			require.EqualError(t, err, matched.Error())
		})
	}
	for _, edge := range []string{
		"e is owns where e.owner > 1", "e where e.owner + 1 = e.id and (e.id is null or e.owner between 1 and 9)",
		"e is owns where concat(e.owner, 'x') like '1%'", "is owns where rand() < 0.5", "e where property_exists(e, owner)",
	} {
		t.Run(edge, func(t *testing.T) {
			q, err := plan(edge, "human")
			require.NoError(t, err)
			require.Equal(t, 1, countNodes(q, pb.Node_TABLE_SCAN), "only the identity walk")
			require.Zero(t, countNodes(q, pb.Node_JOIN))
			q, err = plan(edge, "firm")
			require.NoError(t, err)
			require.Equal(t, 3, countNodes(q, pb.Node_TABLE_SCAN))
		})
	}
}

func TestGraphTableLabelExpansion(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	for _, tc := range []struct {
		name, match string
		branches    int
	}{
		// person->company and company->company; no impossible combination.
		{"outgoing", "(a is party)-[is owns]->(b is party)", 2},
		// The reverse orientations add company<-person and company<-company.
		{"either direction", "(a is party)-[is owns]-(b is party)", 4},
		{"incoming", "(a is party)<-[is owns]-(b is party)", 2},
		// Only persons carry the human label.
		{"destination label narrows", "(a is party)-[is owns]->(b is human)", 0},
		{"source label narrows", "(a is human)-[is owns]->(b)", 1},
		{"repeated variable", "(a is party)-[is owns]->(b)-[is owns]->(a)", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildGraphPlan(t, compiler, "select * from graph_table(ownership match "+tc.match+" columns (a.name as a_name))")
			require.NoError(t, err)
			unions := countNodes(p.GetQuery(), pb.Node_UNION_ALL)
			if tc.branches == 0 {
				require.Zero(t, unions)
				return
			}
			require.Equal(t, tc.branches-1, unions)
		})
	}
}

// An edge without a label can be any edge table of the graph, like a vertex
// without a label.
func TestGraphTableUnlabeledEdges(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL, graphEmployeeDDL)
	registerGraph(t, compiler, `create property graph mixed
		vertex tables (
			pgq_person as person key (id) label person properties (name),
			pgq_company as company key (id) label company properties (name))
		edge tables (
			pgq_owns as owns key (id) source key (owner) references person (id)
				destination key (owned) references company (id) label owns properties (owned),
			pgq_holds as holds key (id) source key (parent) references company (id)
				destination key (child) references company (id) label holds properties (child))`)
	for _, tc := range []struct {
		name, match, columns string
		branches             int
	}{
		{"outgoing", "(a)-[]->(b)", "b.name", 2},
		{"incoming", "(a)<-[]-(b)", "b.name", 2},
		{"either direction", "(a)-[]-(b)", "b.name", 4},
		{"abbreviated outgoing", "(a)->(b)", "b.name", 2},
		{"abbreviated incoming", "(a)<-(b)", "b.name", 2},
		{"abbreviated either direction", "(a)-(b)", "b.name", 4},
		{"vertex labels narrow the edge tables", "(a is person)->(b)", "b.name", 1},
		{"two hops", "(a)->(b)->(c)", "c.name", 2},
		// A property of one edge table is NULL in the branches of the others.
		{"properties of different edge tables", "(a)-[e]->(b)", "e.owned, e.child", 2},
		{"repeated variable with a label", "(a)-[e]->(b)-[e is holds]->(c)", "e.child", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildGraphPlan(t, compiler, "select * from graph_table(mixed match "+tc.match+" columns ("+tc.columns+"))")
			require.NoError(t, err)
			require.Equal(t, tc.branches-1, countNodes(p.GetQuery(), pb.Node_UNION_ALL))
		})
	}
	_, err := buildGraphPlan(t, compiler, "select * from graph_table(mixed match (a)-[e]->(b) columns (e.name))")
	require.ErrorContains(t, err, "unknown graph property e.name")
}

// A graph may have no edge tables. An unlabeled edge then matches nothing,
// and the result keeps the declared columns.
func TestGraphTableUnlabeledEdgeWithoutEdgeTables(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL)
	registerGraph(t, compiler, "create property graph people vertex tables (pgq_person as person key (id) label person properties (name, salary))")
	for _, query := range []string{
		"select * from graph_table(people match (a)->(b) columns (b.name as name, a.salary as pay))",
		"select * from graph_table(people match (a)-(b)<-(a) columns (b.name as name, a.salary as pay))",
		"select * from graph_table(people match (a)->(b), (b)->(a), (a)->(c) columns (b.name as name, a.salary as pay))",
		"select * from graph_table(people match (a)-[e]->(b)-[e]->(a) where not property_exists(e, name) columns (b.name as name, a.salary as pay))",
		"select * from graph_table(people match (a)-[e where exists (select 1)]->(b) columns (max(b.name) as name, sum(a.salary) as pay))",
	} {
		p, err := buildGraphPlan(t, compiler, query)
		require.NoError(t, err, query)
		cols := GetResultColumnsFromPlan(p)
		require.Equal(t, []string{"name", "pay"}, []string{cols[0].Name, cols[1].Name}, query)
		require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id, query)
	}
	_, err := buildGraphPlan(t, compiler, "select * from graph_table(people match (a)-[e]->(b) columns (e.name))")
	require.ErrorContains(t, err, "unknown graph property e.name")
	_, err = buildGraphPlan(t, compiler, "select * from graph_table(people match (a)-[e is knows]->(b) columns (b.name))")
	require.ErrorContains(t, err, "unknown edge label knows")
}

func TestGraphTableTypedMissingProperty(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, `create property graph staff vertex tables (
		pgq_person as person key (id) label worker properties (name) label payroll properties (salary),
		pgq_company as company key (id) label worker properties (name) label org properties (name))`)
	p, err := buildGraphPlan(t, compiler, "select * from graph_table(staff match (v is worker) columns (v.name as name, v.salary as pay))")
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	require.Equal(t, int32(types.T_int32), cols[1].Typ.Id, "the declared type of salary")
	require.Equal(t, 1, countNodes(p.GetQuery(), pb.Node_UNION_ALL))
	// No element table reachable through org exposes salary.
	_, err = buildGraphPlan(t, compiler, "select * from graph_table(staff match (v is org) columns (v.salary as pay))")
	require.ErrorContains(t, err, "unknown graph property v.salary")
}

func TestGraphTableDisconnectedPatternKeepsSchema(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	// owns never ends at a human, so no assignment connects the endpoints.
	const disconnected = "select * from graph_table(ownership match (a is party)-[is owns]->(b is human) where a.name = 'x' columns (b.name as b_name, b.salary as pay))"
	p, err := buildGraphPlan(t, compiler, disconnected)
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	require.Equal(t, []string{"b_name", "pay"}, []string{cols[0].Name, cols[1].Name})
	require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id)
	require.Equal(t, int32(types.T_int32), cols[1].Typ.Id)
	// A misspelled property is still diagnosed on a disconnected path.
	_, err = buildGraphPlan(t, compiler, "select * from graph_table(ownership match (a is party)-[is owns]->(b is human) columns (b.nmae as b_name))")
	require.ErrorContains(t, err, "unknown graph property b.nmae")
}

func TestGraphTableRejectsInvalidPatterns(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOrgDecl)
	registerGraph(t, compiler, graphOwnershipDecl)
	for _, tc := range []struct{ name, query, err string }{
		{"unknown graph", "select * from graph_table(no_graph match (a) columns (a.name as n))", "unknown property graph tpch.no_graph"},
		{"unknown vertex label", "select * from graph_table(org_graph match (a is absent) columns (a.name as n))", "unknown vertex label absent"},
		{"unknown edge label", "select * from graph_table(org_graph match (a)-[is absent]->(b) columns (a.name as n))", "unknown edge label absent"},
		{"unknown property", "select * from graph_table(org_graph match (a) columns (a.salary as n))", "unknown graph property a.salary"},
		{"unknown variable", "select * from graph_table(org_graph match (a) columns (z.name as n))", "unknown graph variable z"},
		{"vertex and edge variable", "select * from graph_table(org_graph match (a)-[a is reports_to]->(b) columns (b.name as n))", "both a vertex and an edge"},
		{"unqualified property", "select * from graph_table(org_graph match (a) where name = 'x' columns (a.name as n))", "must be qualified"},
		{"duplicate expression name", "select * from graph_table(org_graph match (a) columns (upper(a.name), upper(a.name)))", "Duplicate column name 'upper(a.name)'"},
		{"duplicate output name", "select * from graph_table(org_graph match (a)-[is reports_to]->(b) columns (a.name, b.NAME))", "Duplicate column name 'NAME'"},
		{"duplicate alias", "select * from graph_table(org_graph match (a) columns (a.name, upper(a.name) as Name))", "Duplicate column name 'Name'"},
		{"graph variable outside GRAPH_TABLE", "select a.name from graph_table(org_graph match (a) columns (a.name as n)) g", "missing FROM-clause entry for table 'a'"},
		{"non-local element predicate", "select * from graph_table(org_graph match (a)-[is reports_to]->(b is person where a.name = 'x') columns (b.name as n))", "another element's variable a"},
		{"MATCHNUM in a predicate", "select * from graph_table(org_graph match (a) where matchnum() > 1 columns (a.name))", "GRAPH_TABLE matchnum() outside COLUMNS"},
		{"MATCHNUM in an element predicate", "select * from graph_table(org_graph match (a where exists (select matchnum())) columns (a.name))", "outside COLUMNS"},
		{"MATCHNUM with arguments", "select * from graph_table(org_graph match (a) columns (matchnum(a.name) as m))", "MATCHNUM takes no arguments"},
		{"PROPERTY_EXISTS on a property reference", "select * from graph_table(org_graph match (a) columns (property_exists(a.name, name) as e))", "PROPERTY_EXISTS takes a graph variable and a property name"},
		{"PROPERTY_EXISTS on an unknown variable", "select * from graph_table(org_graph match (a) columns (property_exists(z, name) as e))", "unknown graph variable z"},
		{"PROPERTY_EXISTS on another element", "select * from graph_table(org_graph match (a)-[is reports_to]->(b where property_exists(a, name)) columns (b.name))", "another element's variable a"},
		{"unqualified name in COLUMNS", "select * from graph_table(org_graph match (a) columns (upper(name) as n))", "must be qualified"},
		{"unknown variable in subquery", "select * from graph_table(org_graph match (a) where a.name in (select z.name from pgq_employee e) columns (a.name as n))", "missing FROM-clause entry for table 'z'"},
		{"non-local reference in subquery", "select * from graph_table(org_graph match (a)-[is reports_to]->(b where exists (select 1 from pgq_employee e where e.name = a.name)) columns (b.name as n))", "another element's variable a"},
		{"unknown property in subquery", "select * from graph_table(org_graph match (a) where exists (select 1 from pgq_employee e where e.id = a.salary) columns (a.name as n))", "unknown graph property a.salary"},
		{"path and element variable", "select * from graph_table(org_graph match a = (a) columns (a.name as n))", "graph variable a is used as both a path and an element"},
		{"path variable declared twice", "select * from graph_table(org_graph match p = (a), p = (b) columns (a.name as n))", "graph path variable p is declared more than once"},
		{"unknown path variable", "select * from graph_table(org_graph match p = (a) columns (path_length(q) as n))", "unknown graph path variable q"},
		{"length of an element", "select * from graph_table(org_graph match p = (a) columns (path_length(a) as n))", "unknown graph path variable a"},
		{"length of a property", "select * from graph_table(org_graph match p = (a) columns (path_length(a.name) as n))", "PATH_LENGTH takes a path variable"},
		{"length in an element predicate", "select * from graph_table(org_graph match p = (a where path_length(p) = 1) columns (a.name as n))", "path_length(p) in an element predicate"},
		{"length in an element subquery", "select * from graph_table(org_graph match p = (a where exists (select 1 from pgq_employee e where e.id = path_length(p))) columns (a.name as n))", "path_length(p) in an element predicate"},
		{"length in a quantified edge", "select * from graph_table(org_graph match p = (a)-[is reports_to where path_length(p) = 1]->{1,2}(b) columns (a.name as n))", "path_length(p) in an element predicate"},
		{"path in COLUMNS", "select * from graph_table(org_graph match p = (a) columns (p as n))", "must be qualified by a graph variable"},
		{"unbounded quantifier of a later path", "select * from graph_table(org_graph match (a), (a)-[is reports_to]->*(b) columns (b.name as n))", "quantifier * without an upper bound"},
		{"non-local element predicate across paths", "select * from graph_table(org_graph match (a), (b where b.name = a.name) columns (b.name as n))", "another element's variable a"},
		{"vertex and edge variable across paths", "select * from graph_table(org_graph match (a)-[e is reports_to]->(b), (e) columns (b.name as n))", "both a vertex and an edge"},
		{"unbounded quantifier", "select * from graph_table(org_graph match (a)-[is reports_to]->+(b) columns (b.name as n))", "quantifier + without an upper bound needs ANY SHORTEST"},
		{"quantifier without an upper bound", "select * from graph_table(org_graph match (a)-[is reports_to]->{2,}(b) columns (b.name as n))", "quantifier {2,} without an upper bound"},
		{"quantifier above the limit", "select * from graph_table(org_graph match (a)-[is reports_to]->{1,11}(b) columns (b.name as n))", "quantifier {1,11}: the upper bound must be at most 10"},
		{"reversed bounds of a search", "select * from graph_table(org_graph match any shortest (a)-[is reports_to]->{3,2}(b) columns (b.name as n))", "quantifier {3,2}: the upper bound must be at least 1 and at least the lower bound"},
		{"search with a lower bound above the limit", "select * from graph_table(org_graph match any shortest (a)-[is reports_to]->{11,}(b) columns (b.name as n))", "quantifier {11,}: the lower bound must be at most 10 in ANY SHORTEST"},
		{"search with both bounds above the limit", "select * from graph_table(org_graph match any shortest (a)-[is reports_to]->{11,20}(b) columns (b.name as n))", "quantifier {11,20}: the lower bound must be at most 10 in ANY SHORTEST"},
		{"search with a huge lower bound", "select * from graph_table(org_graph match any shortest (a)-[is reports_to]-{1000000000,}(b) columns (b.name as n))", "the lower bound must be at most 10 in ANY SHORTEST"},
		{"search without a quantifier", "select * from graph_table(org_graph match any shortest (a)-[is reports_to]->(b) columns (b.name as n))", "ANY SHORTEST over anything but one quantified edge pattern"},
		{"search over two hops", "select * from graph_table(org_graph match any shortest (a)-[is reports_to]->*(b)-[is reports_to]->(c) columns (b.name as n))", "ANY SHORTEST over anything but one quantified edge pattern"},
		{"search over a vertex", "select * from graph_table(org_graph match any shortest (a) columns (a.name as n))", "ANY SHORTEST over anything but one quantified edge pattern"},
		{"subquery on the edge of a search", "select * from graph_table(org_graph match any shortest (a)-[e is reports_to where exists (select 1)]->*(b) columns (b.name as n))", "subquery in the predicate of a quantified edge pattern"},
		{"edge of a search in COLUMNS", "select * from graph_table(org_graph match any shortest (a)-[e is reports_to]->*(b) columns (e.id as n))", "reference to e outside its quantified edge pattern"},
		{"reversed quantifier", "select * from graph_table(org_graph match (a)-[is reports_to]->{3,2}(b) columns (b.name as n))", "quantifier {3,2}: the upper bound must be at least 1 and at least the lower bound"},
		{"quantifier of zero", "select * from graph_table(org_graph match (a)-[is reports_to]->{0}(b) columns (b.name as n))", "quantifier {0}: the upper bound must be at least 1"},
		{"repeated edge in COLUMNS", "select * from graph_table(org_graph match (a)-[e is reports_to]->{1,2}(b) columns (e.id as n))", "reference to e outside its quantified edge pattern"},
		{"repeated edge in an aggregate", "select * from graph_table(org_graph match (a)-[e is reports_to]->{1,2}(b) columns (count(e.id) as n))", "reference to e outside its quantified edge pattern"},
		{"repeated edge in the graph predicate", "select * from graph_table(org_graph match (a)-[e is reports_to]->{1,2}(b) where e.id = 1 columns (b.name as n))", "reference to e outside its quantified edge pattern"},
		{"PROPERTY_EXISTS on a repeated edge", "select * from graph_table(org_graph match (a)-[e is reports_to]->{1,2}(b) columns (property_exists(e, id) as n))", "reference to e outside its quantified edge pattern"},
		{"repeated edge declared twice", "select * from graph_table(org_graph match (a)-[e is reports_to]->{1,2}(b)-[e is reports_to]->(c) columns (b.name as n))", "graph variable e of a quantified edge pattern is declared more than once"},
		{"subquery on a repeated edge", "select * from graph_table(org_graph match (a)-[e is reports_to where exists (select 1)]->{1,2}(b) columns (b.name as n))", "subquery in the predicate of a quantified edge pattern"},
		{"unknown property of a repeated edge", "select * from graph_table(org_graph match (a)-[e is reports_to where e.nosuch = 1]->{,2}(b) columns (b.name as n))", "unknown graph property e.nosuch"},
		{"other variable in a repeated edge", "select * from graph_table(org_graph match (a)-[e is reports_to where a.name = 'x']->{1,2}(b) columns (b.name as n))", "another element's variable a"},
		{"all properties", "select * from graph_table(org_graph match (a) columns (a.*))", "all-properties"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildGraphPlan(t, compiler, tc.query)
			require.Error(t, err)
			t.Logf("%s: %v", tc.name, err)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestGraphTablePlanningBudgets(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, compiler, graphOwnershipDecl)
	// Exactly two complete assignments: person->company and company->company.
	stmt := parseGraphStatement(t, compiler,
		"select * from graph_table(ownership match (a is party)-[is owns]->(b is party) columns (a.name as n))")
	g := firstGraphTable(t, stmt)
	plan := func(budget graphPlanBudget) error {
		b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
		b.graphBudget = &budget
		_, err := b.bindGraphTable(g, NewBindContext(b, nil))
		return err
	}
	require.NoError(t, plan(graphPlanBudget{extensions: 100, branches: 2, nodes: 100}))
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 100, branches: 1, nodes: 100}), "completed assignment budget exceeded")
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 1, branches: 2, nodes: 100}), "candidate inspection budget exceeded")
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 100, branches: 2, nodes: 8}), "plan node budget exceeded")
	// The default budgets plan the same statement.
	mustBuildPlan(t, compiler, stmt)

	// Both paths have two assignments, which agree on the company they end at.
	g = firstGraphTable(t, parseGraphStatement(t, compiler,
		"select * from graph_table(ownership match (a is party)-[is owns]->(b is party), (c is party)-[is owns]->(b) columns (a.name as n))"))
	require.NoError(t, plan(graphPlanBudget{extensions: 100, branches: 4, nodes: 100}))
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 100, branches: 3, nodes: 100}), "completed assignment budget exceeded")
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 100, branches: 4, nodes: 54}), "plan node budget exceeded")
	require.NoError(t, plan(graphPlanBudget{extensions: 100, branches: 4, nodes: 55}))

	// Cancellation is observed during enumeration.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	compiler.SetContext(cancelled)
	defer compiler.SetContext(context.Background())
	require.ErrorIs(t, plan(newGraphPlanBudget()), context.Canceled)
}

func firstGraphTable(t *testing.T, stmt tree.Statement) *tree.GraphTable {
	t.Helper()
	from := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0]
	for {
		switch v := from.(type) {
		case *tree.JoinTableExpr:
			from = v.Left
		case *tree.AliasedTableExpr:
			g, ok := v.Expr.(*tree.GraphTable)
			require.True(t, ok, "%T", v.Expr)
			return g
		default:
			t.Fatalf("unexpected FROM item %T", from)
		}
	}
}

// Graph variables are compared without regard to case in a pattern and in the
// references to it, and a graph's stored table names are looked up as they are
// stored, whatever lower_case_table_names is.
func TestGraphTableIdentifierCase(t *testing.T) {
	base := newGraphTestCompiler(t, "create table acct_cols (id bigint primary key, name varchar(32))", "create table acct_other (id bigint primary key)")
	withName, other := DeepCopyTableDef(base.tables["acct_cols"], true), DeepCopyTableDef(base.tables["acct_other"], true)
	withName.Name, other.Name = "Acct", "acct"
	created, err := mysql.ParseOne(context.Background(), "create property graph bank vertex tables (Acct as holder key (id) label party properties (id, name))", 0)
	require.NoError(t, err)
	defer created.Free()
	graph := &TableDef{Name: "bank", DbName: "tpch", TableType: catalog.SystemGraphRel, Createsql: GraphDeclarationSQL(created.(*tree.CreatePropertyGraph))}
	compiler := &caseSensitiveGraphCompiler{MockCompilerContext: base, defs: map[string]*TableDef{"bank": graph, "Acct": withName, "acct": other}}

	scanned := func(sql string, mode int64) []string {
		t.Helper()
		stmt, err := mysql.ParseOne(context.Background(), sql, mode)
		require.NoError(t, err, sql)
		defer stmt.Free()
		p, err := BuildPlan(compiler, stmt, false, nil)
		require.NoError(t, err, sql)
		var tables []string
		for _, node := range reachableNodes(p.GetQuery()) {
			if node.NodeType == pb.Node_TABLE_SCAN {
				tables = append(tables, node.TableDef.Name)
			}
		}
		return tables
	}
	for _, mode := range []int64{0, 1} {
		for _, sql := range []string{
			"select * from graph_table(bank match (V is party) columns (V.name as n))",
			"select * from graph_table(bank match (V is party where v.id = 1) columns (v.NAME as n))",
			"select * from graph_table(bank match (v is party) where V.id = 1 columns (count(V.id) as n))",
		} {
			// "Acct" is read, not the "acct" beside it.
			require.Equal(t, []string{"Acct"}, scanned(sql, mode), "%s (mode %d)", sql, mode)
		}
	}
}

// A search checks a vertex when it leaves it only if the edge key keeps its
// value in the type of the vertex key.
func TestGraphKeyKept(t *testing.T) {
	typ := func(oid types.T, width, scale int32) Type { return Type{Id: int32(oid), Width: width, Scale: scale} }
	for _, tc := range []struct {
		from, to Type
		kept     bool
	}{
		{typ(types.T_int64, 64, 0), typ(types.T_int64, 64, 0), true},
		{typ(types.T_int32, 32, 0), typ(types.T_int64, 64, 0), true},
		{typ(types.T_uint32, 32, 0), typ(types.T_int64, 64, 0), true},
		{typ(types.T_uint16, 16, 0), typ(types.T_uint64, 64, 0), true},
		{typ(types.T_varchar, 16, 0), typ(types.T_varchar, 16, 0), true},
		{typ(types.T_int64, 64, 0), typ(types.T_int32, 32, 0), false},
		{typ(types.T_uint64, 64, 0), typ(types.T_int64, 64, 0), false},
		{typ(types.T_int32, 32, 0), typ(types.T_uint64, 64, 0), false},
		{typ(types.T_float64, 64, 0), typ(types.T_int64, 64, 0), false},
		{typ(types.T_int64, 64, 0), typ(types.T_float64, 64, 0), false},
		{typ(types.T_decimal64, 10, 2), typ(types.T_decimal64, 10, 1), false},
		{typ(types.T_varchar, 32, 0), typ(types.T_varchar, 16, 0), false},
		{typ(types.T_char, 16, 0), typ(types.T_varchar, 16, 0), false},
	} {
		require.Equal(t, tc.kept, graphKeyKept(tc.from, tc.to), "%v -> %v", tc.from, tc.to)
	}
}

// A name in a subquery of a moved ANY SHORTEST start condition finds what it
// finds in the same pattern without ANY SHORTEST: not a column of the scans
// that the search generates, nor those scans under their generated names
// (#35430).
func TestGraphTableAnyShortestStartConditionNames(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL, graphCompanyDDL,
		"create table pgq_far (id int primary key, label varchar(8), wcol int)",
		"create table pgq_toward (id bigint primary key, src bigint, dst bigint, tcol int)")
	registerGraph(t, compiler, graphSplitDecl)
	registerGraph(t, compiler, `create property graph toward
		vertex tables (pgq_employee as people key (id) label person properties (name),
			pgq_far as far key (id) label far properties (label))
		edge tables (pgq_toward as toward key (id) source key (src) references people (id)
			destination key (dst) references far (id) label goes no properties)`)
	build := func(prepare bool, sql string) error {
		_, err := BuildPlan(compiler, parseGraphStatement(t, compiler, sql), prepare, nil)
		return err
	}
	both := func(graph, start, rest string) (string, string) {
		return "select * from graph_table(" + graph + " match any shortest " + start + rest,
			"select * from graph_table(" + graph + " match " + start + strings.Replace(strings.Replace(rest, "->+", "->", 1), "->*", "->", 1)
	}
	for _, tc := range []struct{ graph, start, rest, want string }{
		// a physical column of the start that is no property, and a property
		{"split_graph", "(a where exists (select 1 from pgq_reports r where manager_id = 1))", "-[is reports_to]->+(b) columns (a.name as a))", "column manager_id does not exist"},
		{"split_graph", "(a where exists (select 1 from pgq_reports r where manager_id = 1))", "-[is reports_to]->*(b) columns (a.name as a))", "column manager_id does not exist"},
		{"split_graph", "(a where exists (select 1 from pgq_reports r where name = 'x'))", "-[is reports_to]->+(b) columns (a.name as a))", "column name does not exist"},
		{"split_graph", "(a)", "-[is reports_to]->+(b) where exists (select 1 from pgq_reports r where manager_id = 1 and r.id = length(a.name)) columns (a.name as a))", "column manager_id does not exist"},
		{"split_graph", "(a where exists (select 1 from pgq_reports x where exists (select 1 from pgq_reports y where manager_id = y.id)))", "-[is reports_to]->+(b) columns (a.name as a))", "column manager_id does not exist"},
		{"split_graph", "(a)", "-[is reports_to]->+(b) where exists (select 1 from pgq_reports x where manager_id = 1) columns (a.name as a))", "column manager_id does not exist"},
		// the edge and the vertex it reaches, by name and by column
		{"split_graph", "(a where exists (select 1 from pgq_reports r where e.id = 1))", "-[is reports_to]->+(b) columns (a.name as a))", "missing FROM-clause entry for table 'e'"},
		{"split_graph", "(a where exists (select 1 from pgq_employee r where src = 1))", "-[is reports_to]->+(b) columns (a.name as a))", "column src does not exist"},
		{"toward", "(a is person where exists (select 1 from pgq_reports r where w.id = 1))", "-[is goes]->+(b) columns (a.name as a))", "missing FROM-clause entry for table 'w'"},
		{"toward", "(a is person where exists (select 1 from pgq_reports r where wcol = 1))", "-[is goes]->+(b) columns (a.name as a))", "column wcol does not exist"},
		{"toward", "(a is person where exists (select 1 from pgq_reports r where tcol = 1))", "-[is goes]->+(b) columns (a.name as a))", "column tcol does not exist"},
	} {
		shortest, plain := both(tc.graph, tc.start, tc.rest)
		for _, prepare := range []bool{false, true} {
			require.ErrorContains(t, build(prepare, plain), tc.want, plain)
			require.ErrorContains(t, build(prepare, shortest), tc.want, shortest)
		}
	}
	for _, sql := range []string{
		// the subquery's own column and a property of the start
		"select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where id = length(a.name)))-[is reports_to]->+(b) columns (a.name as a))",
		// a name that the enclosing query has reads its column, as without ANY SHORTEST
		"select * from pgq_company c where exists (select 1 from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports x where name = 'q'))-[is reports_to]->+(b) columns (a.name as a)) g)",
		"select * from pgq_company c where exists (select 1 from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports x where c.id = x.id))-[is reports_to]->+(b) columns (a.name as a)) g)",
		// a table of the subquery under a generated name
		"select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports `start edge` where `start edge`.id = 1))-[is reports_to]->+(b) columns (a.name as a))",
		"select * from graph_table(toward match any shortest (a is person where exists (select 1 from pgq_far `start arrival` where `start arrival`.wcol = 1))-[is goes]->+(b) columns (a.name as a))",
	} {
		for _, prepare := range []bool{false, true} {
			require.NoError(t, build(prepare, sql), sql)
		}
	}
}
