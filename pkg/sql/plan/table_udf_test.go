// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

type tableUdfMockCompilerContext struct {
	*MockCompilerContext
	udfs map[string]*function.Udf
}

func (c *tableUdfMockCompilerContext) ResolveUdf(name string, _ []*plan.Expr) (*function.Udf, error) {
	udf, ok := c.udfs[name]
	if !ok {
		return nil, nil
	}
	clone := *udf
	return &clone, nil
}

// ResolveViewUdf finds a function in a named database: every mock function
// lives in tpch.
func (c *tableUdfMockCompilerContext) ResolveViewUdf(name string, args []*plan.Expr, database string) (*function.Udf, error) {
	if database != "tpch" {
		return nil, nil
	}
	return c.ResolveUdf(name, args)
}

// tableUdfPlainContext resolves only in the session's database.
type tableUdfPlainContext struct {
	CompilerContext
}

// tableUdf builds the catalog view of a SQL table function from its CREATE
// statement, the way CREATE FUNCTION stores it.
func tableUdf(t *testing.T, create string) (string, *function.Udf) {
	stmt, err := mysql.ParseOne(context.Background(), create, 1)
	require.NoError(t, err)
	defer stmt.Free()
	cf := stmt.(*tree.CreateFunction)
	require.NoError(t, cf.Valid())
	desc, err := EncodeTableUdfReturnDescriptor(context.Background(), cf.Args, cf.ReturnType.Columns)
	require.NoError(t, err)
	udf := &function.Udf{
		Body:             cf.Body,
		Language:         string(tree.SQL),
		RetType:          TableUdfRetType(len(cf.ReturnType.Columns)),
		Db:               "tpch",
		ReturnDescriptor: desc,
	}
	for _, arg := range cf.Args {
		decl := arg.(*tree.FunctionArgDecl)
		udf.Args = append(udf.Args, &function.Arg{Name: decl.Name.ColName()})
	}
	return string(cf.Name.Name.ObjectName), udf
}

func newTableUdfContext(t *testing.T, creates ...string) *tableUdfMockCompilerContext {
	ctx := &tableUdfMockCompilerContext{
		MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)),
		udfs: map[string]*function.Udf{
			"scalar_fn": {Body: "$1", Language: string(tree.SQL), RetType: "INT"},
		},
	}
	for _, create := range creates {
		name, udf := tableUdf(t, create)
		ctx.udfs[name] = udf
	}
	return ctx
}

func buildTableUdfQuery(t *testing.T, ctx CompilerContext, sql string) (*plan.Query, error) {
	stmt, err := mysql.ParseOne(context.Background(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		return nil, err
	}
	return built.GetQuery(), nil
}

func tableUdfNodes(query *plan.Query, typ plan.Node_NodeType) []*plan.Node {
	var nodes []*plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == typ {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

const tfNations = `create function tf_nations(region int, max_key int) returns table(k int, name varchar(25), r int) language sql as
	'select n_nationkey, n_name, n_regionkey from nation where n_regionkey = region and n_nationkey <= $2'`

func TestSQLTableUdfIsInlined(t *testing.T) {
	ctx := newTableUdfContext(t, tfNations)
	query, err := buildTableUdfQuery(t, ctx, "select t.name from tf_nations(1, 20) t where t.k > 3")
	require.NoError(t, err)

	require.Empty(t, tableUdfNodes(query, plan.Node_FUNCTION_SCAN), "a SQL table function is planned as its body")
	scans := tableUdfNodes(query, plan.Node_TABLE_SCAN)
	require.Len(t, scans, 1)
	require.Equal(t, "nation", scans[0].TableDef.Name)
	// The caller's filter and both argument predicates reach the scan.
	require.Len(t, scans[0].FilterList, 3)
	for _, filter := range scans[0].FilterList {
		require.NotContains(t, filter.String(), "cast", "no cast is needed: body and declared types agree")
	}
}

func TestSQLTableUdfColumnsAndCasts(t *testing.T) {
	ctx := newTableUdfContext(t,
		`create function tf_wide(x bigint) returns table(name varchar(10), k bigint) language sql as 'select n_name, n_nationkey + x from nation'`)
	stmt, err := mysql.ParseOne(context.Background(), "select * from tf_wide(1)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	query := built.GetQuery()

	// The output carries the declared names and types.
	root := query.Nodes[query.Steps[0]]
	require.Len(t, root.ProjectList, 2)
	require.Equal(t, int32(10), root.ProjectList[0].Typ.Width)
	require.Equal(t, []string{"name", "k"}, query.Headings)
}

func TestSQLTableUdfQualifiedCall(t *testing.T) {
	ctx := newTableUdfContext(t, tfNations)
	sql := "select t.k from tpch.tf_nations(1, 2) t"
	_, err := buildTableUdfQuery(t, ctx, sql)
	require.NoError(t, err)

	// Planner wrappers that do not resolve by database themselves reach the
	// session's resolver through them.
	_, err = buildTableUdfQuery(t, newViewDependencyCaptureContext(ctx), sql)
	require.NoError(t, err)

	// A context that cannot resolve by database refuses the call.
	_, err = buildTableUdfQuery(t, &tableUdfPlainContext{CompilerContext: ctx.MockCompilerContext}, sql)
	require.ErrorContains(t, err, "table function tpch.tf_nations in this context")
}

func TestSQLTableUdfBindingName(t *testing.T) {
	ctx := newTableUdfContext(t, tfNations)
	// Unaliased, the call is named after the function; aliased, only the alias
	// names it.
	for _, sql := range []string{
		"select tf_nations.k from tf_nations(1, 2)",
		"select t.k from tf_nations(1, 2) t",
		"select k from tf_nations(1, 2) t",
	} {
		_, err := buildTableUdfQuery(t, ctx, sql)
		require.NoError(t, err, sql)
	}
	_, err := buildTableUdfQuery(t, ctx, "select tf_nations.k from tf_nations(1, 2) t")
	require.ErrorContains(t, err, "missing FROM-clause entry for table 'tf_nations'")
}

func TestSQLTableUdfArguments(t *testing.T) {
	ctx := newTableUdfContext(t, tfNations,
		// region is both an argument and nothing else; n_regionkey is a column
		// of nation and an argument here, and the argument wins.
		`create function tf_shadow(n_regionkey int) returns table(k int) language sql as 'select n_nationkey from nation where n_regionkey = 2'`)

	// Arguments are cast to the declared types: a string becomes an int.
	query, err := buildTableUdfQuery(t, ctx, "select * from tf_nations('1', 20)")
	require.NoError(t, err)
	require.Len(t, tableUdfNodes(query, plan.Node_TABLE_SCAN)[0].FilterList, 2)

	// A prepared-statement parameter matches any declared type.
	stmt, err := mysql.ParseOne(context.Background(), "select * from tf_nations(?, ?) t", 1)
	require.NoError(t, err)
	_, err = BuildPlan(ctx, stmt, true, nil)
	stmt.Free()
	require.NoError(t, err)

	// An argument named like a column takes the column's place: the filter
	// compares two constants and folds away, leaving no column reference.
	query, err = buildTableUdfQuery(t, ctx, "select * from tf_shadow(2)")
	require.NoError(t, err)
	for _, filter := range tableUdfNodes(query, plan.Node_TABLE_SCAN)[0].FilterList {
		require.NotContains(t, filter.String(), "n_regionkey")
	}
}

func TestSQLTableUdfErrors(t *testing.T) {
	ctx := newTableUdfContext(t, tfNations,
		`create function tf_two(x int) returns table(a int) language sql as 'select n_nationkey, n_name from nation'`,
		`create function tf_self(x int) returns table(a int) language sql as 'select a from tf_self(x) s'`,
		`create function tf_ping(x int) returns table(a int) language sql as 'select a from tf_pong(x) s'`,
		`create function tf_pong(x int) returns table(a int) language sql as 'select a from tf_ping(x) s'`,
	)
	for _, tc := range []struct {
		sql, err string
	}{
		{"select * from tf_two(1)", "table function tf_two returns 1 columns, but its query produces 2"},
		{"select * from tf_self(1)", "table function tf_self refers to itself"},
		{"select * from tf_ping(1)", "table function tf_ping refers to itself"},
		{"select * from nation n, tf_nations(n.n_regionkey, 3) t", "must not refer to columns or subqueries"},
		{"select tf_nations(1, 2)", "tf_nations is a table function; call it in a FROM clause"},
		{"select * from scalar_fn(1)", "scalar_fn is not a table function"},
		{"select * from no_such_fn(1)", "table function 'no_such_fn' not supported"},
		// A database-qualified call never reaches a builtin.
		{"select * from tpch.unnest('[1]') t", "table function 'unnest' not supported"},
		{"select * from other.tf_nations(1, 2) t", "table function 'tf_nations' not supported"},
	} {
		_, err := buildTableUdfQuery(t, ctx, tc.sql)
		require.ErrorContains(t, err, tc.err, tc.sql)
	}
}

func TestTableUdfReturnDescriptor(t *testing.T) {
	_, udf := tableUdf(t, `create function d(a decimal(12,2), b varchar(5)) returns table(x enum('p','q'), y decimal(20,4)) language sql as 'select 1, 2'`)
	desc, err := decodeTableUdfReturnDescriptor(context.Background(), udf.ReturnDescriptor)
	require.NoError(t, err)
	require.Len(t, desc.Args, 2)
	argType, err := tableUdfColumnType(context.Background(), desc.Args[0])
	require.NoError(t, err)
	require.Equal(t, int32(2), argType.Scale, "an argument keeps its declared precision")
	colType, err := tableUdfColumnType(context.Background(), desc.Columns[0].Type)
	require.NoError(t, err)
	enumType, err := tableUdfColumnType(context.Background(), "enum('p','q')")
	require.NoError(t, err)
	require.Equal(t, enumType.Enumvalues, colType.Enumvalues)
	require.NotEmpty(t, colType.Enumvalues)

	_, err = decodeTableUdfReturnDescriptor(context.Background(), "")
	require.ErrorContains(t, err, "invalid table function return descriptor")

	require.True(t, IsTableUdfRetType("table(3)"))
	require.False(t, IsTableUdfRetType("INT"))
	require.True(t, IsBuiltinTableFunctionName("UNNEST"))
	require.False(t, IsBuiltinTableFunctionName("tf_nations"))
}

func TestValidateSQLTableUdfBody(t *testing.T) {
	require.NoError(t, ValidateSQLTableUdfBody(context.Background(), "select 1 union select 2", ""))
	for _, body := range []string{"1 + 1", "select 1; select 2", "insert into t values (1)"} {
		require.Error(t, ValidateSQLTableUdfBody(context.Background(), body, ""), body)
	}
}
