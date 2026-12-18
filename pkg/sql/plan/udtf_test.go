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

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

// parseUdtf parses a callback CREATE FUNCTION of database d and returns its
// body and its argument and column types.
func parseUdtf(t *testing.T, sql string) (*UdtfBody, []types.Type, []types.Type) {
	t.Helper()
	ctx := context.Background()
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	cf := stmt.(*tree.CreateFunction)
	require.NoError(t, cf.Valid())
	descriptor, err := EncodeTableUdfReturnDescriptor(ctx, cf.Args, cf.ReturnType.Columns)
	require.NoError(t, err)
	args, _, cols, err := TableUdfSignature(ctx, descriptor)
	require.NoError(t, err)
	body, err := NewUdtfBody("d", cf.Callbacks, args, cols)
	require.NoError(t, err)
	return body, args, cols
}

// starlarkUdf is a Starlark routine of args returning values.
func starlarkUdf(t *testing.T, args []string, values ...types.Type) *function.Udf {
	returns := make([]function.ReturnValue, len(values))
	for i, v := range values {
		returns[i] = function.NewReturnValue("", v)
	}
	body, err := starlarkudf.EncodeBody(starlarkudf.Body{
		DefinitionSchemaVersion: udf.StarlarkDefinitionSchemaVersion,
		Handler:                 "main",
		Source:                  "def main(*a): return a",
		Returns:                 returns,
	})
	require.NoError(t, err)
	u := &function.Udf{Language: udf.LanguageStarlark, RetType: function.MultiReturnTypeName(len(values)), Body: body}
	for _, a := range args {
		u.Args = append(u.Args, &function.Arg{Type: a})
	}
	return u
}

func oids(ts ...types.Type) []types.T {
	out := make([]types.T, len(ts))
	for i, t := range ts {
		out[i] = t.Oid
	}
	return out
}

func TestResolveUdtf(t *testing.T) {
	ctx := context.Background()
	i64, b := types.T_int64.ToType(), types.T_bool.ToType()
	pair := []string{"bigint", "bigint"}
	r := udaTestResolver{
		"d.series_next": starlarkUdf(t, pair, b, i64, i64, i64),
		"d.no_more":     starlarkUdf(t, pair, i64, i64, i64, i64),
		"d.short":       starlarkUdf(t, pair, b, i64, i64),
		"d.init2":       starlarkUdf(t, []string{"bigint"}, i64, i64),
		"d.tab":         {Language: "sql", RetType: TableUdfRetType(1), Args: []*function.Arg{{Type: "bigint"}, {Type: "bigint"}}},
	}

	body, args, cols := parseUdtf(t, "create function s (lo bigint, hi bigint) returns table (n bigint) (nextfunc = series_next)")
	res, err := ResolveUdtf(ctx, r, body, args, cols)
	require.NoError(t, err)
	require.Nil(t, res.InitFunc)
	require.Equal(t, pair, body.NextFunc.Signature, "CREATE pins the signature")
	require.Equal(t, oids(i64, i64), oids(body.StateTypes()...), "the state defaults to the arguments")
	require.Equal(t, oids(b, i64, i64, i64), oids(body.Returns("NEXTFUNC")...))

	// A pinned signature that no longer resolves is an error.
	body.NextFunc.Signature = []string{"int", "bigint"}
	_, err = ResolveUdtf(ctx, r, body, args, cols)
	require.ErrorContains(t, err, "no longer exists")

	body, args, cols = parseUdtf(t, "create function s (x bigint) returns table (n bigint) "+
		"(stype = (bigint, bigint), initfunc = init2, nextfunc = series_next)")
	res, err = ResolveUdtf(ctx, r, body, args, cols)
	require.NoError(t, err)
	require.Equal(t, []string{"bigint"}, body.InitFunc.Signature)
	require.Equal(t, oids(i64, i64), oids(body.Returns("INITFUNC")...))
	require.False(t, res.InitFunc.Strict)

	for _, c := range []struct{ sql, err string }{
		{"create function s (lo int, hi bigint) returns table (n bigint) (stype = (bigint, bigint), nextfunc = series_next)",
			"without INITFUNC the arguments are the state"},
		{"create function s (lo bigint, hi bigint) returns table (n bigint) (nextfunc = no_more)",
			"returns BIGINT as value 1; its first value, whether it yields a row, must be BOOL"},
		{"create function s (lo bigint, hi bigint) returns table (n int) (nextfunc = series_next)",
			"returns BIGINT as value 2; the output column must be INT"},
		{"create function s (lo bigint, hi bigint) returns table (n bigint) (nextfunc = short)",
			"returns 3 values; it must return 4"},
		// A builtin returns one value, and the state has two.
		{"create function s (x bigint) returns table (n bigint) (stype = (bigint, bigint), initfunc = 'abs', nextfunc = series_next)",
			"INITFUNC abs returns 1 values; it must return 2"},
		{"create function s (lo bigint, hi bigint) returns table (n bigint) (nextfunc = tab)", "NEXTFUNC d.tab is a table function"},
		{"create function s (lo bigint, hi bigint) returns table (n bigint) (nextfunc = missing)", "function missing not found"},
	} {
		body, args, cols := parseUdtf(t, c.sql)
		_, err := ResolveUdtf(ctx, r, body, args, cols)
		require.ErrorContains(t, err, c.err, c.sql)
	}
}

func TestUdtfBodyRoundTrip(t *testing.T) {
	body, _, _ := parseUdtf(t, "create function s (x bigint) returns table (n bigint, m varchar(10)) "+
		"(stype = (bigint, text), initfunc = e.init, nextfunc = '+')")
	raw, err := EncodeUdtfBody(body)
	require.NoError(t, err)
	again, err := DecodeUdtfBody(raw)
	require.NoError(t, err)
	require.Equal(t, body, again)
	require.Len(t, again.Columns, 2)

	// References visits the UDFs only, and may change them.
	var roles []string
	again.References(func(role string, ref *UdaFuncRef) bool {
		roles = append(roles, role)
		ref.Db = "f"
		return true
	})
	require.Equal(t, []string{"INITFUNC"}, roles)
	require.Equal(t, "f", again.InitFunc.Db)

	ref, ok, err := DecodeRefBody("CALLBACK", raw)
	require.True(t, ok)
	require.NoError(t, err)
	encoded, err := ref.Encode()
	require.NoError(t, err)
	require.Equal(t, raw, encoded)
	_, ok, _ = DecodeRefBody("sql", raw)
	require.False(t, ok)
	_, ok, err = DecodeRefBody(UdaLanguage, raw)
	require.True(t, ok)
	require.Error(t, err, "a table function body is not an aggregate's")

	for _, bad := range []string{
		"{not json",
		`{"definition_schema_version":2,"stype":[{"oid":23}],"columns":[{"oid":23}],"nextfunc":{"builtin":"+"}}`,
		`{"definition_schema_version":1,"stype":[{"oid":23}],"columns":[{"oid":23}],"nextfunc":{}}`,
		`{"definition_schema_version":1,"stype":[{"oid":23}],"nextfunc":{"builtin":"+"}}`,
		`{"definition_schema_version":1,"columns":[{"oid":23}],"nextfunc":{"builtin":"+"}}`,
	} {
		_, err := DecodeUdtfBody(bad)
		require.Error(t, err, bad)
	}
	require.True(t, IsCallbackTableUdf("Callback"))
	require.False(t, IsCallbackTableUdf("sql"))
}

// A value of a multi-value SQL function whose body is select e1, ..., eN
// binds in place when ek means the same in any query.
func TestSqlUdfValueScalar(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		body   string
		k      int
		scalar bool
	}{
		{"select $1 + 1, $2", 0, true},
		{"select $1, concat($2, 'x')", 1, true},
		{"select sum($1), 2", 0, false},
		{"select 1, count(*)", 1, false},
		{"select (select 1), 2", 0, false},
		{"select row_number() over (), 2", 0, false},
		{"select rand(), $1", 0, false},
		{"select $1, now()", 1, false},
		{"select abs($1), $1", 0, true},
		{"select 1, 2 from t", 0, false},
		{"select 1, 2 where $1 > 0", 0, false},
	} {
		stmts, _, queryBody, err := function.ParseSQLUdfBody(ctx, c.body, 1, "")
		require.NoError(t, err, c.body)
		q, err := selectSQLUdfValue(ctx, "f", stmts, queryBody, 2, c.k)
		require.NoError(t, err, c.body)
		_, scalar := (*QueryBuilder)(nil).sqlUdfValueScalar(q)
		require.Equal(t, c.scalar, scalar, c.body)
		for _, s := range stmts {
			s.Free()
		}
	}
}

func TestTableFunctionDisplayName(t *testing.T) {
	def := &plan.UdtfDefinition{Name: "d.my_series"}
	param, err := def.Marshal()
	require.NoError(t, err)
	require.Equal(t, "d.my_series", (&plan.TableFunction{Name: UdtfFunctionName, Param: param}).DisplayName())
	require.Equal(t, UdtfFunctionName, (&plan.TableFunction{Name: UdtfFunctionName, Param: []byte("x")}).DisplayName())
	require.Equal(t, "unnest", (&plan.TableFunction{Name: "unnest"}).DisplayName())
}

func TestPushdownLimitToCallbackUdtf(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, true)
	u64 := MakePlan2Uint64ConstExprWithType
	newPlan := func(args ...*plan.Expr) (scan, project *plan.Node) {
		scan = &plan.Node{
			NodeType:        plan.Node_FUNCTION_SCAN,
			TableDef:        &plan.TableDef{TblFunc: &plan.TableFunction{Name: UdtfFunctionName}},
			TblFuncExprList: args,
		}
		project = &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{0}}
		builder.qry.Nodes = []*plan.Node{scan, project}
		return scan, project
	}
	constArg := makePlan2Int64ConstExprWithType(1)

	// LIMIT moves to the scan; a second pass changes nothing.
	scan, project := newPlan(constArg)
	limit := u64(5)
	project.Limit = limit
	builder.pushdownLimitToTableScan(1)
	builder.pushdownLimitToTableScan(1)
	require.Same(t, limit, scan.Limit)
	require.Nil(t, project.Limit)

	// With OFFSET the scan makes LIMIT + OFFSET rows; the project keeps both.
	scan, project = newPlan(constArg)
	project.Limit, project.Offset = u64(5), u64(7)
	builder.pushdownLimitToTableScan(1)
	require.Equal(t, uint64(12), scan.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(5), project.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(7), project.Offset.GetLit().GetU64Val())

	for name, shape := range map[string]func(scan, project *plan.Node){
		// The sum overflows.
		"offset overflow": func(_, p *plan.Node) { p.Limit, p.Offset = u64(1<<63), u64(1<<63) },
		// A filter on the scan drops rows after the function makes them.
		"scan filter": func(s, p *plan.Node) { s.FilterList = []*plan.Expr{constArg} },
		"order by":    func(_, p *plan.Node) { p.OrderBy = []*plan.OrderBySpec{{Expr: constArg}} },
		"limit 0":     func(_, p *plan.Node) { p.Limit = u64(0) },
		// Arguments that read another FROM item run once per row.
		"column argument": func(s, _ *plan.Node) {
			s.TblFuncExprList = []*plan.Expr{{Typ: constArg.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1}}}}
		},
		"other table function": func(s, _ *plan.Node) { s.TableDef.TblFunc.Name = "generate_series" },
	} {
		scan, project = newPlan(constArg)
		project.Limit = u64(5)
		shape(scan, project)
		builder.pushdownLimitToTableScan(1)
		require.Nil(t, scan.Limit, name)
		require.NotNil(t, project.Limit, name)
	}
}
