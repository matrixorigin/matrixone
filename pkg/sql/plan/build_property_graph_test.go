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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// newGraphTestCompiler returns a mock compiler whose default database "tpch"
// holds the given ordinary base tables.
func newGraphTestCompiler(t *testing.T, ddls ...string) *MockCompilerContext {
	t.Helper()
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, ddl := range ddls {
		p, err := runOneStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		def := p.GetDdl().GetCreateTable().GetTableDef()
		def.TableType = catalog.SystemOrdinaryRel // the engine reports the relkind on resolution
		mock.ctxt.tables[def.Name] = def
		mock.ctxt.objects[def.Name] = &ObjectRef{SchemaName: "tpch", ObjName: def.Name}
	}
	return &mock.ctxt
}

func buildGraphStatement(t *testing.T, compiler CompilerContext, sql string) (*Plan, error) {
	t.Helper()
	stmt, err := mysql.ParseOne(compiler.GetContext(), sql, 1)
	require.NoError(t, err, sql)
	defer stmt.Free()
	return BuildPlan(compiler, stmt, false, nil)
}

func graphProperty(def *TableDef, key string) string {
	for _, d := range def.Defs {
		for _, p := range d.GetProperties().GetProperties() {
			if p.Key == key {
				return p.Value
			}
		}
	}
	return ""
}

const (
	graphEmployeeDDL = "create table pgq_employee (id bigint primary key, name varchar(32), manager_id bigint)"
	graphOrgDecl     = `create property graph if not exists tpch.Org_Graph
		vertex tables (pgq_employee as people key (id) label person properties (name))
		edge tables (pgq_employee as reports key (id)
			source key (id) references people (id)
			destination key (manager_id) references people (id)
			label reports_to no properties)`
	graphOrgStored = "create property graph `org_graph` vertex tables (`pgq_employee` as `people` key (`id`) label `person` properties (`name`))" +
		" edge tables (`pgq_employee` as `reports` key (`id`) source key (`id`) references `people` (`id`)" +
		" destination key (`manager_id`) references `people` (`id`) label `reports_to` no properties)"
)

// A graph is planned as the creation of a relation with relkind 'g', no
// columns, and the quoted declaration without its database as rel_createsql.
func TestBuildCreatePropertyGraph(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	p, err := buildGraphStatement(t, compiler, graphOrgDecl)
	require.NoError(t, err)
	require.Equal(t, pb.DataDefinition_CREATE_VIEW, p.GetDdl().GetDdlType())
	create := p.GetDdl().GetCreateView()
	require.True(t, create.GetIfNotExists())
	require.False(t, create.GetReplace())
	require.Equal(t, "tpch", create.GetDatabase())
	def := create.GetTableDef()
	require.Equal(t, "org_graph", def.Name)
	require.True(t, IsPropertyGraph(def))
	require.Empty(t, def.Cols)
	require.Nil(t, def.ViewSql)
	require.Equal(t, catalog.SystemGraphRel, graphProperty(def, catalog.SystemRelAttr_Kind))
	require.Equal(t, graphOrgStored, graphProperty(def, catalog.SystemRelAttr_CreateSQL))

	// The stored text replays to itself.
	decl, err := ParseGraphDeclaration(context.Background(), graphOrgStored)
	require.NoError(t, err)
	defer decl.Free()
	require.Equal(t, graphOrgStored, GraphDeclarationSQL(decl))
	_, err = ParseGraphDeclaration(context.Background(), "select 1")
	require.ErrorContains(t, err, "expected CREATE PROPERTY GRAPH")
}

func TestBuildCreatePropertyGraphIdentifierLength(t *testing.T) {
	compiler := newGraphTestCompiler(t, "create table t (id int primary key)")
	limit := strings.Repeat("界", MaxIdentifierLength)
	decl := func(alias, label string) string {
		return "create property graph g vertex tables (t as `" + alias + "` key (id) label `" + label + "` no properties)"
	}
	_, err := buildGraphStatement(t, compiler, decl(limit, limit))
	require.NoError(t, err)
	for _, sql := range []string{decl(limit+"a", "l"), decl("v", limit+"b")} {
		_, err := buildGraphStatement(t, compiler, sql)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTooLongIdent), "%s: %v", sql, err)
	}
}

// The declaration is checked against the base tables when the graph is
// created. The cases follow PostgreSQL's create_property_graph.sql.
func TestBuildCreatePropertyGraphChecksDeclaration(t *testing.T) {
	compiler := newGraphTestCompiler(t,
		"create table t1 (a int primary key, b varchar(10))",
		"create table t2 (i int primary key, j int, k int)",
		"create table e1 (a int, i int, t varchar(10), primary key (a, i))",
		"create table tm1 (a int primary key, p1 varchar(10))",
		"create table tm2 (i int primary key, p1 int)",
		"create table tw1 (a int primary key, p1 varchar(10))",
		"create table tw2 (i int primary key, p1 varchar(15))",
		"create table tw3 (i int primary key, p1 varchar(10))",
		"create table tl2 (i int primary key, a int, b int, k int)",
		"create table nokey (a int, b int)",
		"create table fkey (a double primary key)",
		"create table gv1 (a int primary key, b varchar(10))",
		"create table ge (id int primary key, k1 varchar(10), k2 int, c varchar(10))",
		"create table ge_ok (id int primary key, k1 bigint, k2 int, c varchar(10))",
		"create table gv2 (m int primary key, n varchar(10))")
	for _, tc := range []struct{ name, decl, err string }{
		{"unknown table", "vertex tables (xx as xx key (a) label xx no properties)", "xx"},
		{"duplicate alias", "vertex tables (t1 as t1 key (a) label t1 no properties, t2 as t2 key (i) label t2 no properties, t1 as t1 key (a) label t1x no properties)", "duplicate graph element alias t1"},
		{"missing alias", "vertex tables (t1 key (a) label t1 no properties)", "explicit alias and KEY"},
		{"missing label", "vertex tables (t1 as t1 key (a))", "explicit LABEL"},
		{"renamed property", "vertex tables (t1 as t1 key (a) label t1 properties (b as c))", "renamed graph property"},
		{"no primary key", "vertex tables (nokey as v key (a) label v no properties)", "primary key"},
		{"partial key", "vertex tables (e1 as v key (a) label v no properties)", "primary key"},
		{"reordered key", "vertex tables (e1 as v key (i, a) label v no properties)", "in order"},
		{"key equality", "vertex tables (fkey as v key (a) label v no properties)", "does not distinguish stored keys"},
		{"unknown source vertex", `vertex tables (t1 as tt key (a) label tt no properties, t2 as t2 key (i) label t2 no properties)
			edge tables (e1 as e1 key (a, i) source key (a) references t1 (a) destination key (i) references t2 (i) label e1 no properties)`, "unknown vertex element t1"},
		{"unknown destination vertex", `vertex tables (t1 as t1 key (a) label t1 no properties, t2 as t2 key (i) label t2 no properties)
			edge tables (e1 as e1 key (a, i) source key (a) references t1 (a) destination key (i) references tx (i) label e1 no properties)`, "unknown vertex element tx"},
		{"property type", "vertex tables (tm1 as tm1 key (a) label tm1 properties (p1), tm2 as tm2 key (i) label tm2 properties (p1))", "inconsistent declared types"},
		{"property width", "vertex tables (tw1 as tw1 key (a) label tw1 properties (p1), tw2 as tw2 key (i) label tw2 properties (p1))", "inconsistent declared types"},
		{"same property type", "vertex tables (tw1 as tw1 key (a) label tw1 properties (p1), tw3 as tw3 key (i) label tw3 properties (p1))", ""},
		{"duplicate property", "vertex tables (t1 as t1 key (a) label l1 properties (a, a))", "duplicate graph property a"},
		{"unknown property", "vertex tables (t1 as t1 key (a) label l1 properties (z))", "unknown graph property column"},
		{"duplicate label", "vertex tables (t1 as t1 key (a) label l1 no properties label l1 no properties)", "duplicate graph label l1"},
		{"label property sets", "vertex tables (t1 as t1 key (a) label l1 properties (a, b), tl2 as tl2 key (i) label l1 properties (a, b, k))", "different properties"},
		{"endpoint type", `vertex tables (gv1 as gv1 key (a) label gv1 no properties, gv2 as gv2 key (m) label gv2 no properties)
			edge tables (ge as e key (id) source key (k1) references gv1 (a) destination key (k2) references gv2 (m) label e no properties)`, "incomparable graph endpoint"},
		{"endpoint width", `vertex tables (gv1 as gv1 key (a) label gv1 no properties, gv2 as gv2 key (m) label gv2 no properties)
			edge tables (ge_ok as e key (id) source key (k1) references gv1 (a) destination key (k2) references gv2 (m) label e no properties)`, ""},
		{"endpoint arity", `vertex tables (e1 as v key (a, i) label v no properties)
			edge tables (ge_ok as e key (id) source key (k2) references v (a) destination key (k2, k2) references v (a, i) label e no properties)`, "complete key"},
		{"unknown endpoint column", `vertex tables (gv1 as v key (a) label v no properties)
			edge tables (ge_ok as e key (id) source key (zz) references v (a) destination key (k2) references v (a) label e no properties)`, "unknown graph endpoint column"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildGraphStatement(t, compiler, "create property graph gx "+tc.decl)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.err)
		})
	}
}

// DROP and SHOW address a graph and nothing else, and the statements for
// tables refuse a graph.
func TestPropertyGraphIsNotATable(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	p, err := buildGraphStatement(t, compiler, graphOrgDecl)
	require.NoError(t, err)
	def := p.GetDdl().GetCreateView().GetTableDef()
	def.DbName = "tpch"
	def.Createsql = graphOrgStored
	compiler.tables[def.Name] = def
	compiler.objects[def.Name] = &ObjectRef{SchemaName: "tpch", ObjName: def.Name}

	p, err = buildGraphStatement(t, compiler, "drop property graph org_graph")
	require.NoError(t, err)
	drop := p.GetDdl().GetDropTable()
	require.Equal(t, "org_graph", drop.GetTable())
	require.True(t, drop.GetIsView(), "a graph is dropped like a view: one catalog row and no storage")

	for sql, want := range map[string]string{
		"drop property graph pgq_employee":        "unknown property graph",
		"drop property graph nosuch":              "unknown property graph",
		"show create property graph pgq_employee": "unknown property graph",
		"drop table org_graph":                    "is a property graph",
		"truncate table org_graph":                "is a property graph",
		"select * from org_graph":                 "is a property graph",
		"insert into org_graph values (1)":        "is a property graph",
		"delete from org_graph":                   "is a property graph",
		"alter table org_graph add column a int":  "is a property graph",
		"create index i on org_graph (a)":         "is a property graph",
		"create property graph org_graph vertex tables (org_graph as v key (id) label l no properties)": "ordinary base table",
	} {
		_, err := buildGraphStatement(t, compiler, sql)
		require.ErrorContains(t, err, want, sql)
	}
	// IF EXISTS never falls through to a table, a view or a graph of another kind.
	for _, sql := range []string{"drop property graph if exists pgq_employee", "drop property graph if exists nosuch", "drop table if exists org_graph"} {
		p, err = buildGraphStatement(t, compiler, sql)
		require.NoError(t, err, sql)
		require.Empty(t, p.GetDdl().GetDropTable().GetTable(), sql)
	}
}

// The metadata rows come from the declaration alone, so they describe an
// invalid graph as well; only the status depends on the base tables.
func TestDescribePropertyGraph(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	kinds := func(rows []PropertyGraphMetadataRow) map[string]int {
		counts := map[string]int{}
		for _, row := range rows {
			counts[row.Kind]++
		}
		return counts
	}
	rows := describeGraph(t, compiler, graphOrgStored)
	require.Equal(t, PropertyGraphMetadataRow{Kind: PropertyGraphRowGraph, Status: "VALID"}, rows[0])
	require.Equal(t, map[string]int{"GRAPH": 1, "ELEMENT": 2, "KEY": 2, "LABEL": 2, "PROPERTY": 1, "EDGE_END": 2}, kinds(rows))
	require.Contains(t, rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowElement, ElementAlias: "reports", ElementKind: "EDGE", TableName: "pgq_employee"})
	require.Contains(t, rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowKey, ElementAlias: "people", ColumnName: "id", OrdinalPosition: 1})
	require.Contains(t, rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowProperty, ElementAlias: "people", TableName: "pgq_employee",
		LabelName: "person", PropertyName: "name", ColumnName: "name"})
	require.Contains(t, rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowEdgeEnd, ElementAlias: "reports", EdgeEnd: "DESTINATION",
		ColumnName: "manager_id", VertexAlias: "people", VertexColumnName: "id", OrdinalPosition: 1})

	// Without its base table the graph is invalid and described the same.
	delete(compiler.tables, "pgq_employee")
	delete(compiler.objects, "pgq_employee")
	invalid := describeGraph(t, compiler, graphOrgStored)
	require.Equal(t, "INVALID", invalid[0].Status)
	require.Equal(t, rows[1:], invalid[1:])

	require.Equal(t, []PropertyGraphMetadataRow{{Kind: PropertyGraphRowGraph, Status: "INVALID"}},
		describeGraph(t, compiler, "select 1"))
}

// A declaration that does not fit the base tables is refused, except where it
// must be accepted as it is: IF NOT EXISTS over an existing relation, and the
// replay of a stored declaration by clone and restore.
func TestBuildCreatePropertyGraphWithoutBinding(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	p, err := buildGraphStatement(t, compiler, graphOrgDecl)
	require.NoError(t, err)
	def := p.GetDdl().GetCreateView().GetTableDef()
	compiler.tables[def.Name] = def
	compiler.objects[def.Name] = &ObjectRef{SchemaName: "tpch", ObjName: def.Name}
	delete(compiler.tables, "pgq_employee")
	delete(compiler.objects, "pgq_employee")

	const plain = "create property graph org_graph vertex tables (pgq_employee as people key (id) label person properties (name))"
	const ifNotExists = "create property graph if not exists org_graph vertex tables (pgq_employee as people key (id) label person properties (name))"
	_, err = buildGraphStatement(t, compiler, plain)
	require.Error(t, err, "the base table is gone")
	p, err = buildGraphStatement(t, compiler, ifNotExists)
	require.NoError(t, err, "the graph exists, so the statement has nothing to check")
	require.True(t, p.GetDdl().GetCreateView().GetIfNotExists())
	_, err = buildGraphStatement(t, compiler, strings.Replace(ifNotExists, "org_graph", "another", 1))
	require.Error(t, err, "a new graph is still checked")

	outer := compiler.GetContext()
	compiler.SetContext(WithStoredGraphDeclaration(outer))
	defer compiler.SetContext(outer)
	p, err = buildGraphStatement(t, compiler, strings.Replace(plain, "org_graph", "replayed", 1))
	require.NoError(t, err)
	require.Equal(t, "replayed", p.GetDdl().GetCreateView().GetTableDef().GetName())
}

// caseSensitiveGraphCompiler resolves table names exactly, as the catalog does
// under lower_case_table_names=0, where "Acct" and "acct" are two tables.
type caseSensitiveGraphCompiler struct {
	*MockCompilerContext
	defs map[string]*TableDef
}

func (c *caseSensitiveGraphCompiler) Resolve(_ string, name string, _ *Snapshot, out *TableResolution) (*ObjectRef, *TableDef, error) {
	out.Reset()
	def := c.defs[name]
	if def == nil {
		return nil, nil, nil
	}
	return &ObjectRef{SchemaName: "tpch", ObjName: name}, def, nil
}

func (c *caseSensitiveGraphCompiler) ResolveWithoutTemporaryAlias(db string, name string, snapshot *Snapshot, out *TableResolution) (*ObjectRef, *TableDef, error) {
	return c.Resolve(db, name, snapshot, out)
}

// A stored declaration keeps the identifiers it was created with. One created
// under lower_case_table_names=0 names its tables in mixed case, and reading
// it back must not fold them: the graph would be reported invalid, or bound to
// another table whose name differs only in case.
func TestStoredGraphDeclarationKeepsIdentifierCase(t *testing.T) {
	const ddl = "create property graph Bank vertex tables (Acct as Holder key (id) label Party properties (name))"
	created, err := mysql.ParseOne(context.Background(), ddl, 0)
	require.NoError(t, err)
	defer created.Free()
	stored := GraphDeclarationSQL(created.(*tree.CreatePropertyGraph))

	decl, err := ParseGraphDeclaration(context.Background(), stored)
	require.NoError(t, err)
	defer decl.Free()
	require.Equal(t, "Bank", string(decl.Name.ObjectName))
	require.Equal(t, "Acct", string(decl.Vertices[0].Table))
	require.Equal(t, stored, GraphDeclarationSQL(decl), "reading a declaration back does not change it")

	// A declaration created under lower_case_table_names=1 is stored folded
	// and is read back as it is.
	folded, err := mysql.ParseOne(context.Background(), ddl, 1)
	require.NoError(t, err)
	defer folded.Free()
	foldedStored := GraphDeclarationSQL(folded.(*tree.CreatePropertyGraph))
	foldedDecl, err := ParseGraphDeclaration(context.Background(), foldedStored)
	require.NoError(t, err)
	defer foldedDecl.Free()
	require.Equal(t, "acct", string(foldedDecl.Vertices[0].Table))

	base := newGraphTestCompiler(t, "create table acct_cols (id bigint primary key, name varchar(32))", "create table acct_other (id bigint primary key)")
	withName, other := base.tables["acct_cols"], base.tables["acct_other"]
	// "Acct" fits the declaration; "acct" has no column "name".
	compiler := &caseSensitiveGraphCompiler{MockCompilerContext: base, defs: map[string]*TableDef{"Acct": withName, "acct": other}}
	rows := describeGraph(t, compiler, stored)
	require.Equal(t, "VALID", rows[0].Status)
	// Element aliases are case-insensitive and stored in lower case.
	require.Contains(t, rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowElement, ElementAlias: "holder", ElementKind: "VERTEX", TableName: "Acct"})
	// Without "Acct" the graph is invalid, whatever "acct" holds.
	compiler.defs = map[string]*TableDef{"acct": withName}
	require.Equal(t, "INVALID", describeGraph(t, compiler, stored)[0].Status)
}

// describeGraph describes a stored declaration of database tpch at the
// current state, and requires that the catalog could be read.
func describeGraph(t *testing.T, compiler CompilerContext, declaration string) []PropertyGraphMetadataRow {
	t.Helper()
	rows, err := DescribePropertyGraph(compiler, "tpch", declaration, nil)
	require.NoError(t, err)
	return rows
}

// failingGraphCompiler fails every lookup of a base table with err.
type failingGraphCompiler struct {
	*MockCompilerContext
	err error
}

func (c *failingGraphCompiler) Resolve(string, string, *Snapshot, *TableResolution) (*ObjectRef, *TableDef, error) {
	return nil, nil, c.err
}

func (c *failingGraphCompiler) ResolveWithoutTemporaryAlias(string, string, *Snapshot, *TableResolution) (*ObjectRef, *TableDef, error) {
	return nil, nil, c.err
}

// INVALID says that a declaration does not fit its tables. A lookup that
// fails for another reason says nothing about the graph, so the failure is
// returned and a valid graph is never reported INVALID because of it.
func TestDescribePropertyGraphReturnsLookupFailures(t *testing.T) {
	base := newGraphTestCompiler(t, graphEmployeeDDL)
	require.Equal(t, "VALID", describeGraph(t, base, graphOrgStored)[0].Status)

	for name, lookupErr := range map[string]error{
		"canceled":      context.Canceled,
		"internal":      moerr.NewInternalErrorNoCtx("catalog read failed"),
		"txn":           moerr.NewTxnNotActiveNoCtx("aborted"),
		"rpc timeout":   moerr.NewRpcErrorNoCtx("timeout"),
		"backend close": moerr.NewBackendClosedNoCtx(),
	} {
		rows, err := DescribePropertyGraph(&failingGraphCompiler{MockCompilerContext: base, err: lookupErr}, "tpch", graphOrgStored, nil)
		require.ErrorIs(t, err, lookupErr, name)
		require.Nil(t, rows, name)
	}

	// A lookup that reports a missing database or table as an error is still
	// a verdict on the declaration.
	for name, missing := range map[string]error{
		"no table":    moerr.NewNoSuchTableNoCtx("tpch", "pgq_employee"),
		"no database": moerr.NewBadDBNoCtx("tpch"),
	} {
		rows, err := DescribePropertyGraph(&failingGraphCompiler{MockCompilerContext: base, err: missing}, "tpch", graphOrgStored, nil)
		require.NoError(t, err, name)
		require.Equal(t, "INVALID", rows[0].Status, name)
		require.Greater(t, len(rows), 1, name)
	}

	// The binder's own verdict is not a lookup failure.
	delete(base.tables, "pgq_employee")
	delete(base.objects, "pgq_employee")
	require.Equal(t, "INVALID", describeGraph(t, base, graphOrgStored)[0].Status)
}
