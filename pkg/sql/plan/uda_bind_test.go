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
	"strings"
	"testing"

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

// udaBindMockContext holds the UDFs (udfs) and aggregates (udas) of
// database tpch by name, and counts the aggregate-name probes.
type udaBindMockContext struct {
	*MockCompilerContext
	udfs   map[string]*function.Udf
	udas   map[string]*function.Udf
	probes int
}

func (c *udaBindMockContext) IsUda(name, database string) (bool, error) {
	c.probes++
	_, ok := c.udas[name]
	return ok && database == "tpch", nil
}

func (c *udaBindMockContext) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	if u, ok := c.udas[name]; ok && database == "tpch" {
		return u, nil
	}
	return nil, moerr.NewInvalidInputNoCtxf("no aggregate %s", name)
}

func (c *udaBindMockContext) ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error) {
	if u, ok := c.udfs[name]; ok && database == "tpch" {
		return u, nil
	}
	return nil, moerr.NewInvalidInputNoCtxf("function %s not found", name)
}

func (c *udaBindMockContext) ResolveUdf(name string, args []*Expr) (*function.Udf, error) {
	return c.ResolveViewUdf(name, args, "tpch")
}

// udaIdentity gives u the catalog identity of a current revision.
func udaIdentity(u *function.Udf, language string, args ...types.Type) *function.Udf {
	version, _ := udf.InProcessDefinitionSchemaVersion(language)
	u.Language = language
	u.Db = "tpch"
	u.FunctionID, u.DatabaseID, u.Revision, u.NamespaceVersion = 7, 1, 1, 1
	u.SemanticDefinitionSchemaVersion = version
	u.DefinitionFingerprint = strings.Repeat("cd", 32)
	u.ArgsType = args
	for _, a := range args {
		u.Args = append(u.Args, &function.Arg{Type: strings.ToLower(a.Oid.String())})
	}
	return u
}

func newUdaBindMockContext(t *testing.T) *udaBindMockContext {
	i64, f64 := types.T_int64.ToType(), types.T_float64.ToType()
	pair, err := starlarkudf.EncodeBody(starlarkudf.Body{
		DefinitionSchemaVersion: udf.StarlarkDefinitionSchemaVersion,
		Handler:                 "main",
		Source:                  "def main(s, n, x): return (s + x, n + 1)",
		Returns:                 []function.ReturnValue{function.NewReturnValue("s", f64), function.NewReturnValue("n", i64)},
	})
	require.NoError(t, err)
	sqlUdf := func(body string, args ...types.Type) *function.Udf {
		u := &function.Udf{Language: "sql", RetType: "bigint", Db: "tpch"}
		require.NoError(t, u.SetCatalogBody(body))
		u.ArgsType = args
		for range args {
			u.Args = append(u.Args, &function.Arg{Type: "bigint"})
		}
		return u
	}
	c := &udaBindMockContext{
		MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)),
		udfs: map[string]*function.Udf{
			"avg_step": udaIdentity(&function.Udf{Body: pair, RetType: function.MultiReturnTypeName(2)},
				udf.LanguageStarlark, f64, i64, f64),
			"add_one":    sqlUdf("$1 + 1", i64),
			"add_column": sqlUdf("$1 + n_nationkey", i64),
		},
		udas: map[string]*function.Udf{},
	}
	aggregate := func(name, sql string, result string) {
		body, inputs := parseUda(t, sql)
		body.SFunc.Db, body.SFunc.Name = udaTestDb(body.SFunc)
		for _, ref := range []*UdaFuncRef{body.CombineFunc, body.FinalFunc} {
			if ref != nil {
				ref.Db, ref.Name = udaTestDb(*ref)
			}
		}
		_, err := ResolveUda(context.Background(), c, body, inputs)
		require.NoError(t, err, name)
		raw, err := EncodeUdaBody(body)
		require.NoError(t, err)
		c.udas[name] = udaIdentity(&function.Udf{Body: raw, RetType: result}, udf.LanguageAggregate, inputs...)
	}
	aggregate("my_sum", "create aggregate my_sum (bigint) (sfunc = '+', stype = bigint, combinefunc = '+')", "bigint")
	aggregate("mov_sum", "create aggregate mov_sum (bigint) (sfunc = '+', stype = bigint, "+
		"msfunc = '+', minvfunc = '-', mstype = (bigint), mfinalfunc = abs, minitcond = 0)", "bigint")
	aggregate("my_avg", "create aggregate my_avg (double) (sfunc = avg_step, stype = (double, bigint), "+
		"finalfunc = '/', initcond = (0, 0))", "double")
	aggregate("plus_one", "create aggregate plus_one (bigint) (sfunc = '+', stype = bigint, finalfunc = add_one)", "bigint")
	aggregate("leaks", "create aggregate leaks (bigint) (sfunc = '+', stype = bigint, finalfunc = add_column)", "bigint")
	aggregate("cat", "create aggregate cat (varchar) (sfunc = concat, stype = text, initcond = 'it''s')", "text")
	aggregate("cat0", "create aggregate cat0 (varchar) (sfunc = concat, stype = text, initcond = '')", "text")
	aggregate("from_minus", "create aggregate from_minus (bigint) (sfunc = '+', stype = bigint, initcond = -5)", "bigint")
	return c
}

// udaTestDb moves a UDF reference of parseUda's database d to tpch.
func udaTestDb(ref UdaFuncRef) (string, string) {
	if ref.Builtin != "" {
		return "", ""
	}
	return "tpch", ref.Name
}

func buildUdaPlan(t *testing.T, c *udaBindMockContext, sql string) (*Plan, error) {
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	return BuildPlan(c, stmt, false, nil)
}

// udaCalls returns the aggregates of the plan's AGG nodes.
func udaCalls(t *testing.T, built *Plan) []*plan.Function {
	var calls []*plan.Function
	for _, node := range built.GetQuery().GetNodes() {
		if node.NodeType != plan.Node_AGG {
			continue
		}
		for _, agg := range node.AggList {
			calls = append(calls, agg.GetF())
		}
	}
	return calls
}

func udaDefinitionOf(t *testing.T, f *plan.Function) *plan.UdaDefinition {
	require.Equal(t, function.UdaFunctionName, f.Func.ObjName)
	def := &plan.UdaDefinition{}
	require.NoError(t, def.Unmarshal(f.GetAggConfig().GetUda().GetDefinition()))
	return def
}

// requireUdaCall checks that e calls fn over the definition's columns cols.
func requireUdaCall(t *testing.T, e *plan.Expr, fn string, cols ...int32) {
	t.Helper()
	f := e.GetF()
	require.NotNil(t, f, "%v", e)
	require.Equal(t, fn, f.Func.ObjName)
	var got []int32
	var walk func(*plan.Expr)
	walk = func(e *plan.Expr) {
		if col := e.GetCol(); col != nil {
			require.Equal(t, int32(0), col.RelPos)
			got = append(got, col.ColPos)
		}
		for _, a := range e.GetF().GetArgs() {
			walk(a)
		}
	}
	walk(e)
	require.Equal(t, cols, got)
}

func TestBindUdaBuiltins(t *testing.T) {
	c := newUdaBindMockContext(t)
	built, err := buildUdaPlan(t, c, "select n_regionkey, my_sum(n_nationkey) from nation group by n_regionkey")
	require.NoError(t, err)
	calls := udaCalls(t, built)
	require.Len(t, calls, 1)
	f := calls[0]
	require.Equal(t, int32(types.T_int64), f.Args[0].Typ.Id, "the argument is cast to the declared type")
	def := udaDefinitionOf(t, f)
	require.Equal(t, "tpch.my_sum", def.Name)
	require.Equal(t, uint64(1), def.Revision)
	require.Len(t, def.StateTypes, 1)
	require.Empty(t, def.Initcond)
	require.Len(t, def.Sfunc, 1)
	requireUdaCall(t, def.Sfunc[0], "+", 0, 1)
	require.True(t, def.SfuncStrict)
	require.Len(t, def.Combinefunc, 1)
	requireUdaCall(t, def.Combinefunc[0], "+", 0, 1)
	require.Nil(t, def.Finalfunc)

	// The plan depends on the aggregate's revision.
	require.NotEmpty(t, built.GetQuery().GetRoutineDependencies())

	// The same aggregate twice is one AGG entry and one probe of its name.
	c.probes = 0
	built, err = buildUdaPlan(t, c, "select my_sum(n_nationkey), my_sum(n_nationkey) + 1 from nation")
	require.NoError(t, err)
	require.Len(t, udaCalls(t, built), 1)
	require.Equal(t, 1, c.probes)

	// HAVING reads the projection's aggregate: its argument is qualified as
	// a builtin aggregate's is.
	built, err = buildUdaPlan(t, c, "select my_sum(n_nationkey) + 1 from nation having my_sum(n_nationkey) > 1")
	require.NoError(t, err)
	require.Len(t, udaCalls(t, built), 1)
}

// TestBindUdaInitCond binds an INITCOND as the SQL literal CREATE kept,
// not as its text.
func TestBindUdaInitCond(t *testing.T) {
	c := newUdaBindMockContext(t)
	literal := func(e *plan.Expr) *plan.Literal {
		for e.GetLit() == nil {
			args := e.GetF().GetArgs()
			require.NotEmpty(t, args, "%v", e)
			e = args[0]
		}
		return e.GetLit()
	}
	for name, want := range map[string]string{"cat": "it's", "cat0": ""} {
		built, err := buildUdaPlan(t, c, "select "+name+"(n_name) from nation")
		require.NoError(t, err)
		def := udaDefinitionOf(t, udaCalls(t, built)[0])
		require.Len(t, def.Initcond, 1)
		require.Equal(t, want, literal(def.Initcond[0]).GetSval(), name)
	}
	built, err := buildUdaPlan(t, c, "select from_minus(n_nationkey) from nation")
	require.NoError(t, err)
	def := udaDefinitionOf(t, udaCalls(t, built)[0])
	require.Equal(t, int64(-5), literal(def.Initcond[0]).GetI64Val())
}

func TestBindUdaUdfs(t *testing.T) {
	c := newUdaBindMockContext(t)
	built, err := buildUdaPlan(t, c, "select my_avg(n_nationkey) from nation")
	require.NoError(t, err)
	calls := udaCalls(t, built)
	require.Len(t, calls, 1)
	require.Equal(t, int32(types.T_float64), calls[0].Args[0].Typ.Id)
	def := udaDefinitionOf(t, calls[0])
	require.Len(t, def.Initcond, 2)
	require.Len(t, def.Sfunc, 2)
	for k, e := range def.Sfunc {
		requireUdaCall(t, e, function.StarlarkUdfFunctionName, 0, 1, 2)
		require.Equal(t, int32(k+1), e.GetF().ValueIndex, "state column %d is value %d", k, k+1)
	}
	require.False(t, def.SfuncStrict)
	require.Empty(t, def.Combinefunc)
	requireUdaCall(t, def.Finalfunc, "/", 0, 1)

	// A SQL FINALFUNC expands over the state column.
	built, err = buildUdaPlan(t, c, "select plus_one(n_nationkey) from nation")
	require.NoError(t, err)
	def = udaDefinitionOf(t, udaCalls(t, built)[0])
	requireUdaCall(t, def.Finalfunc, "+", 0)
}

func TestBindUdaErrors(t *testing.T) {
	c := newUdaBindMockContext(t)
	for _, tc := range []struct{ sql, err string }{
		{"select n_name from nation where my_sum(n_nationkey) > 1", "aggregate"},
		{"select my_sum(sum(n_nationkey)) from nation", "nested"},
		{"select leaks(n_nationkey) from nation", "reads column"},
		{"select __mo_uda(n_nationkey) from nation", "__mo_uda"},
	} {
		_, err := buildUdaPlan(t, c, tc.sql)
		require.ErrorContains(t, err, tc.err, tc.sql)
	}
}

// A wrapping compiler context forwards the aggregates of the one it wraps.
func TestUdaResolverForwarding(t *testing.T) {
	c := newUdaBindMockContext(t)
	for _, w := range []UdaResolver{
		&viewRegenerationContext{CompilerContext: c, defaultDatabase: "tpch"},
		&viewSchemaCompiler{CompilerContext: c},
		&viewDescriptionDependencyContext{CompilerContext: c},
		&viewDependencyCaptureContext{CompilerContext: c},
		&graphDependencyContext{CompilerContext: c},
		&charsetConversionCompilerContext{CompilerContext: c},
		&tableDumpBindContext{CompilerContext: c},
	} {
		found, err := w.IsUda("my_sum", "tpch")
		require.NoError(t, err)
		require.True(t, found)
		u, err := w.ResolveUda("my_sum", nil, "tpch")
		require.NoError(t, err)
		require.Equal(t, udf.LanguageAggregate, u.Language)
		// and the functions of an aggregate, in the aggregate's database
		u, err = w.ResolveViewUdf("add_one", nil, "tpch")
		require.NoError(t, err)
		require.Equal(t, "sql", u.Language)
	}
	dep := &viewDescriptionDependencyContext{CompilerContext: c}
	_, err := dep.ResolveUda("my_sum", nil, "tpch")
	require.NoError(t, err)
	require.True(t, dep.dependsOnUdf)

	// A context without aggregates has none.
	plain := &viewRegenerationContext{CompilerContext: c.MockCompilerContext}
	found, err := plain.IsUda("my_sum", "tpch")
	require.NoError(t, err)
	require.False(t, found)
	_, err = plain.ResolveUda("my_sum", nil, "tpch")
	require.Error(t, err)
	_, err = (&tableDumpBindContext{CompilerContext: c.MockCompilerContext}).ResolveViewUdf("add_one", nil, "tpch")
	require.Error(t, err)
}

// A definition's expression reads only the columns of its function.
func TestCheckUdaExpr(t *testing.T) {
	ctx := context.Background()
	col := func(relPos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: relPos, Name: "c"}}}
	}
	call := func(args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: args}}}
	}
	list := func(items ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: items}}}
	}
	own := call(col(udaColumnRelPos), list(col(udaColumnRelPos)))
	require.NoError(t, checkUdaExpr(ctx, "aggregate d.a", own))
	releaseUdaColumns(own)
	require.Equal(t, int32(0), own.GetF().Args[0].GetCol().RelPos)
	require.Equal(t, int32(0), own.GetF().Args[1].GetList().List[0].GetCol().RelPos)

	for want, e := range map[string]*plan.Expr{
		"reads column":  call(list(col(3))),
		"runs a query":  call(&plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{}}}),
		"parameter":     call(&plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{}}}),
		"runs a query ": {Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{}}},
		"or variable":   {Expr: &plan.Expr_V{V: &plan.VarRef{}}},
	} {
		err := checkUdaExpr(ctx, "aggregate d.a", e)
		require.ErrorContains(t, err, strings.TrimSpace(want))
		require.ErrorContains(t, err, "aggregate d.a")
	}
}

func TestIsReservedFunctionName(t *testing.T) {
	for _, name := range []string{"sum", "+", "nullif", "adddate", "subdate", "partition_in"} {
		require.True(t, IsReservedFunctionName(name), name)
	}
	require.False(t, IsReservedFunctionName("my_sum"))
}

// TestBindUdaOrderBy: a user-defined aggregate's ORDER BY keys become
// arguments after the aggregate's own, unless one names an argument
// (ORDER BY 1); a literal key orders nothing and is dropped.
func TestBindUdaOrderBy(t *testing.T) {
	c := newUdaBindMockContext(t)
	internal := uint32(plan.OrderBySpec_INTERNAL)
	for _, tc := range []struct {
		sql   string
		args  int
		count uint32
		order []*plan.AggregateOrderKey
	}{
		{"select cat(n_name order by n_nationkey desc) from nation", 2, 1,
			[]*plan.AggregateOrderKey{{ArgIndex: 1, Flag: internal | uint32(plan.OrderBySpec_DESC)}}},
		{"select cat(n_name order by 1, n_regionkey desc) from nation", 2, 1,
			[]*plan.AggregateOrderKey{{ArgIndex: 0, Flag: internal},
				{ArgIndex: 1, Flag: internal | uint32(plan.OrderBySpec_DESC)}}},
		{"select cat(n_name order by 'x') from nation", 1, 0, nil},
	} {
		built, err := buildUdaPlan(t, c, tc.sql)
		require.NoError(t, err, tc.sql)
		calls := udaCalls(t, built)
		require.Len(t, calls, 1, tc.sql)
		uda := calls[0].GetAggConfig().GetUda()
		require.Len(t, calls[0].Args, tc.args, tc.sql)
		require.Equal(t, tc.count, uda.ArgCount, tc.sql)
		require.Equal(t, tc.order, uda.Order, tc.sql)
		// Sorting its rows, the call merges partial states and does not
		// need its input in order.
		require.Equal(t, len(tc.order) != 0, aggregateConfigOrdersInput(calls[0]), tc.sql)
	}

	for _, tc := range []struct{ sql, err string }{
		{"select cat(n_name order by 2) from nation", "ORDER BY position 2 is not in cat arguments"},
		{"select abs(n_nationkey order by n_name) from nation", "abs takes no ORDER BY"},
		{"select cat(n_name order by sum(n_nationkey)) from nation", "nested"},
	} {
		_, err := buildUdaPlan(t, c, tc.sql)
		require.ErrorContains(t, err, tc.err, tc.sql)
	}
}

// TestBindUdaMoving binds the moving definition with the aggregate, in a
// GROUP BY and under OVER.
func TestBindUdaMoving(t *testing.T) {
	c := newUdaBindMockContext(t)
	check := func(def *plan.UdaDefinition) {
		require.Empty(t, def.Invfunc)
		m := def.Moving
		require.NotNil(t, m)
		require.Len(t, m.StateTypes, 1)
		require.Len(t, m.Initcond, 1)
		requireUdaCall(t, m.Sfunc[0], "+", 0, 1)
		requireUdaCall(t, m.Invfunc[0], "-", 0, 1)
		require.True(t, m.SfuncStrict)
		require.True(t, m.InvfuncStrict)
		requireUdaCall(t, m.Finalfunc, "abs", 0)
		require.Nil(t, m.Moving)
	}
	// A call that is not a window's does without it.
	built, err := buildUdaPlan(t, c, "select mov_sum(n_nationkey) from nation")
	require.NoError(t, err)
	require.Nil(t, udaDefinitionOf(t, udaCalls(t, built)[0]).Moving)

	built, err = buildUdaPlan(t, c, "select mov_sum(n_nationkey) over (order by n_name rows 2 preceding) from nation")
	require.NoError(t, err)
	var windows []*plan.Function
	for _, node := range built.GetQuery().GetNodes() {
		if node.NodeType == plan.Node_WINDOW {
			for _, w := range node.WinSpecList {
				windows = append(windows, w.GetW().GetWindowFunc().GetF())
			}
		}
	}
	require.Len(t, windows, 1)
	check(udaDefinitionOf(t, windows[0]))

	// Only window functions and aggregates take an OVER, whatever path
	// binds the function.
	for _, sql := range []string{
		"select abs(n_nationkey) over () from nation",
		"select grouping(n_regionkey) over () from nation group by n_regionkey",
		"select round(n_nationkey) over () from nation",
	} {
		_, err = buildUdaPlan(t, c, sql)
		require.ErrorContains(t, err, "is not a window function", sql)
	}
}
