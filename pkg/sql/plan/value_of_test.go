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
	"hash/fnv"
	"strings"
	"testing"

	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

// multiValueMockCompilerContext resolves script functions that return two
// values (mv: named, starlark; jv: unnamed, jq) and one (sv).
type multiValueMockCompilerContext struct {
	*MockCompilerContext
	t       *testing.T
	sqlBody string
	// resolved counts the resolutions of each name
	resolved map[string]int
}

func (c *multiValueMockCompilerContext) ResolveUdf(name string, _ []*plan.Expr) (*function.Udf, error) {
	c.resolved[name]++
	i64, vc := types.T_int64.ToType(), types.T_varchar.ToType()
	identity := func(u *function.Udf, language string) *function.Udf {
		version, _ := udf.InProcessDefinitionSchemaVersion(language)
		u.Language = language
		u.FunctionID, u.DatabaseID, u.Revision, u.NamespaceVersion = 1, 1, 1, 1
		u.SemanticDefinitionSchemaVersion = version
		u.DefinitionFingerprint = strings.Repeat("ab", 32)
		u.ArgsType = []types.Type{i64}
		return u
	}
	switch name {
	case "mv":
		body := starlarkudf.NewBody("", "def main(a): return (a, str(a))")
		body.Returns = []function.ReturnValue{function.NewReturnValue("total", i64), function.NewReturnValue("label", vc)}
		raw, err := starlarkudf.EncodeBody(body)
		require.NoError(c.t, err)
		return identity(&function.Udf{Body: raw, RetType: function.MultiReturnTypeName(2)}, udf.LanguageStarlark), nil
	case "nv":
		// a value named `1`, which is not value 1
		body := starlarkudf.NewBody("", "def main(a): return (a, a + 100)")
		body.Returns = []function.ReturnValue{function.NewReturnValue("lo", i64), function.NewReturnValue("1", i64)}
		raw, err := starlarkudf.EncodeBody(body)
		require.NoError(c.t, err)
		return identity(&function.Udf{Body: raw, RetType: function.MultiReturnTypeName(2)}, udf.LanguageStarlark), nil
	case "jv":
		body := jqudf.NewBody("[$a, $a]", []string{"a"})
		body.Returns = []function.ReturnValue{function.NewReturnValue("", i64), function.NewReturnValue("", i64)}
		raw, err := jqudf.EncodeBody(body)
		require.NoError(c.t, err)
		return identity(&function.Udf{Body: raw, RetType: function.MultiReturnTypeName(2)}, udf.LanguageJq), nil
	case "qv":
		body, err := function.EncodeSQLReturnsBody(c.sqlBody, []function.ReturnValue{
			function.NewReturnValue("lo", i64), function.NewReturnValue("hi", vc)})
		require.NoError(c.t, err)
		u := &function.Udf{Language: "sql", RetType: function.MultiReturnTypeName(2)}
		require.NoError(c.t, u.SetCatalogBody(body))
		return u, nil
	case "pv":
		argument, err := function.NewPythonTypeDescriptor(i64)
		require.NoError(c.t, err)
		source := "def h(ctx, a): return (a, str(a))"
		environment, err := udf.PythonEnvironmentDigest()
		require.NoError(c.t, err)
		body := function.PythonRoutineBody{
			DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
			Handler:                 "h",
			Source:                  source,
			Mode:                    "SCALAR",
			NullPolicy:              udf.NullCallHandler,
			ABIContract:             udf.PythonABIContract,
			AdapterVersion:          udf.PythonAdapterVersion,
			ArtifactDigest:          udf.PythonInlineArtifactDigest("h", source),
			EnvironmentDigest:       environment,
			SDKVersion:              udf.PythonSDKVersion,
			ArgTypes:                []function.PythonTypeDescriptor{argument},
		}
		require.NoError(c.t, body.SetReturnValues([]function.ReturnValue{
			function.NewReturnValue("total", i64), function.NewReturnValue("label", vc)}))
		raw, err := json.Marshal(body)
		require.NoError(c.t, err)
		u := &function.Udf{Language: udf.LanguagePython, Body: string(raw), RetType: function.MultiReturnTypeName(2),
			Args: []*function.Arg{{Name: "a", Type: "bigint"}}}
		u.FunctionID, u.DatabaseID, u.Revision, u.NamespaceVersion = 1, 1, 1, 1
		require.NoError(c.t, u.LoadPythonTypeContract())
		return u, nil
	case "cv":
		// takes and returns two values, as a COMBINEFUNC does a state
		body := starlarkudf.NewBody("", "def main(a, b): return (a, b)")
		body.Returns = []function.ReturnValue{function.NewReturnValue("", i64), function.NewReturnValue("", i64)}
		raw, err := starlarkudf.EncodeBody(body)
		require.NoError(c.t, err)
		u := identity(&function.Udf{Body: raw, RetType: function.MultiReturnTypeName(2)}, udf.LanguageStarlark)
		u.ArgsType = []types.Type{i64, i64}
		return u, nil
	case "sv":
		raw, err := starlarkudf.EncodeBody(starlarkudf.NewBody("", "def main(a): return a"))
		require.NoError(c.t, err)
		return identity(&function.Udf{Body: raw, RetType: "bigint"}, udf.LanguageStarlark), nil
	}
	return c.MockCompilerContext.ResolveUdf(name, nil)
}

func buildMultiValuePlan(t *testing.T, sql string) (*Plan, error) {
	return buildMultiValuePlanWithSQLBody(t, sql, "")
}

func buildMultiValuePlanWithSQLBody(t *testing.T, sql, sqlBody string) (*Plan, error) {
	built, _, err := buildMultiValuePlanCounted(t, sql, sqlBody)
	return built, err
}

// buildMultiValuePlanCounted also returns how many times each function name
// resolved.
func buildMultiValuePlanCounted(t *testing.T, sql, sqlBody string) (*Plan, map[string]int, error) {
	ctx := &multiValueMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)), t: t, sqlBody: sqlBody,
		resolved: make(map[string]int)}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	return built, ctx.resolved, err
}

// valueCalls collects the f(x).k calls of every projection of built.
func valueCalls(built *Plan) []*plan.Function {
	var calls []*plan.Function
	var walk func(e *plan.Expr)
	walk = func(e *plan.Expr) {
		if f := e.GetF(); f != nil {
			if f.ValueIndex > 0 {
				calls = append(calls, f)
			}
			for _, a := range f.Args {
				walk(a)
			}
		}
	}
	for _, node := range built.GetQuery().Nodes {
		for _, e := range node.ProjectList {
			walk(e)
		}
		for _, e := range node.FilterList {
			walk(e)
		}
	}
	return calls
}

func TestBindValueOf(t *testing.T) {
	built, err := buildMultiValuePlan(t, "select mv(n_nationkey).total, mv(n_nationkey).2, jv(n_nationkey).1 from nation where mv(n_nationkey).LABEL > '3'")
	require.NoError(t, err)
	calls := valueCalls(built)
	indexes := make(map[int32]int)
	for _, f := range calls {
		require.Len(t, f.ReturnTypes, 2)
		indexes[f.ValueIndex]++
		// the routine call returns the value picked
		require.Equal(t, f.ReturnTypes[f.ValueIndex-1].Id, f.RoutineCall.ReturnType.Id)
	}
	require.Positive(t, indexes[1])
	require.Positive(t, indexes[2])

	for sql, msg := range map[string]string{
		"select mv(n_nationkey) from nation":             "mv returns 2 values; use mv(...).k to pick one or mv(...).* to spread them",
		"select 1 + mv(n_nationkey) from nation":         "mv returns 2 values",
		"select mv(n_nationkey).3 from nation":           "mv returns 2 values; value 3 does not exist",
		"select mv(n_nationkey).0 from nation":           "value 0 does not exist",
		"select mv(n_nationkey).avg from nation":         "mv has no value named avg; its values are total, label",
		"select jv(n_nationkey).x from nation":           "jv does not name its values",
		"select sv(n_nationkey).1 from nation":           "sv returns one value",
		"select abs(n_nationkey).1 from nation":          "abs(nation.n_nationkey) returns one value",
		"select mv(jv(n_nationkey)).1 from nation":       "jv returns 2 values",
		"select mv(jv(n_nationkey).2).label from nation": "",
		// the arguments are qualified like those of any call
		"select mv(n_nationkey).1 from nation n1 join nation n2 using (n_nationkey)": "",
		"select mv(n_nationkey).1 from nation n1 join nation n2 on true":             "ambiguous",
		"select sum(mv(row_number() over ()).1) over () from nation":                 "window function 'row_number' in this context",
		"select sum(abs(row_number() over ())) over () from nation":                  "window function 'row_number' in this context",
	} {
		_, err := buildMultiValuePlan(t, sql)
		if msg == "" {
			require.NoError(t, err, sql)
			continue
		}
		require.ErrorContains(t, err, msg, sql)
	}
}

// A value named `1` and value 1 are different expressions: GROUP BY keeps
// both keys and each projection reads its own.
func TestValueOfNumericName(t *testing.T) {
	built, err := buildMultiValuePlan(t, "select nv(n_nationkey).1 as pos, nv(n_nationkey).`1` as named "+
		"from nation group by nv(n_nationkey).1, nv(n_nationkey).`1`")
	require.NoError(t, err)
	var groupBy []*plan.Expr
	for _, node := range built.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			groupBy = node.GroupBy
		}
	}
	require.Len(t, groupBy, 2)
	require.Equal(t, int32(1), groupBy[0].GetF().ValueIndex)
	require.Equal(t, int32(2), groupBy[1].GetF().ValueIndex)
	var refs []int32
	for _, node := range built.GetQuery().Nodes {
		if node.NodeType == plan.Node_PROJECT && len(node.ProjectList) == 2 {
			for _, e := range node.ProjectList {
				if col := e.GetCol(); col != nil {
					refs = append(refs, col.ColPos)
				}
			}
		}
	}
	require.Len(t, refs, 2)
	require.NotEqual(t, refs[0], refs[1], "each projection reads its own group key")
}

func TestValueOfIdentity(t *testing.T) {
	built, err := buildMultiValuePlan(t, "select mv(n_nationkey).1 from nation")
	require.NoError(t, err)
	calls := valueCalls(built)
	require.NotEmpty(t, calls)
	one := &plan.Expr{Expr: &plan.Expr_F{F: calls[0]}}
	copied := DeepCopyExpr(one)
	require.True(t, exprStructuralEqual(one, copied))
	require.Equal(t, calls[0].ValueIndex, copied.GetF().ValueIndex)
	require.Len(t, copied.GetF().ReturnTypes, 2)

	two := DeepCopyExpr(one)
	two.GetF().ValueIndex = 2
	require.False(t, exprStructuralEqual(one, two), "f(x).1 and f(x).2 are different values")
	h1, h2 := fnv.New64a(), fnv.New64a()
	hashExprInto(h1, one)
	hashExprInto(h2, two)
	require.NotEqual(t, h1.Sum64(), h2.Sum64())

	other := DeepCopyExpr(one)
	other.GetF().ReturnTypes[1].Id = int32(types.T_int32)
	require.False(t, exprStructuralEqual(one, other))
}

func TestBindSQLValueOf(t *testing.T) {
	// one row of expressions binds value k alone, cast to its declared type
	built, err := buildMultiValuePlanWithSQLBody(t, "select qv(n_nationkey).hi from nation", "select $1 + 1, $1 * 2")
	require.NoError(t, err)
	project := built.GetQuery().Nodes[built.GetQuery().Steps[0]].ProjectList[0]
	require.Equal(t, int32(types.T_varchar), project.Typ.Id)

	// a query keeps its meaning: value 1 is column 1 of the whole body
	_, err = buildMultiValuePlanWithSQLBody(t, "select qv(n_nationkey).lo from nation",
		"select $1, count(*) from region where r_regionkey < $1")
	require.NoError(t, err)

	for body, msg := range map[string]string{
		"$1 + 1":                        "its body must be select e1, ..., e2",
		"select $1":                     "its body must be select e1, ..., e2",
		"select * from region":          "its body must be select e1, ..., e2",
		"select region.* from region":   "its body must be select e1, ..., e2",
		"select 1, 2 union select 3, 4": "its body must be select e1, ..., e2",
	} {
		_, err := buildMultiValuePlanWithSQLBody(t, "select qv(n_nationkey).lo from nation", body)
		require.ErrorContains(t, err, msg, body)
	}
}

func TestBindPythonValueOf(t *testing.T) {
	for k, want := range []types.T{types.T_int64, types.T_varchar} {
		for _, form := range []string{"pv(n_nationkey)." + []string{"1", "2"}[k], "pv(n_nationkey)." + []string{"total", "label"}[k]} {
			built, err := buildMultiValuePlan(t, "select "+form+" from nation")
			require.NoError(t, err, form)
			project := built.GetQuery().Nodes[built.GetQuery().Steps[0]].ProjectList[0]
			require.Equal(t, int32(want), project.Typ.Id, form)
			call := project.GetF()
			require.NotNil(t, call.RoutineCall, form)
			require.Equal(t, int32(want), call.RoutineCall.ReturnType.Id, form)
			require.Equal(t, int32(k+1), call.ValueIndex, form)
			require.Len(t, call.ReturnTypes, 2, form)
		}
	}
	_, err := buildMultiValuePlan(t, "select pv(n_nationkey) from nation")
	require.ErrorContains(t, err, "use pv(...).k to pick one")
	_, err = buildMultiValuePlan(t, "select pv(n_nationkey).sum from nation")
	require.ErrorContains(t, err, "its values are total, label")
}

// projections is the project list of the last projection of built.
func projections(t *testing.T, sql, sqlBody string) []*plan.Expr {
	built, err := buildMultiValuePlanWithSQLBody(t, sql, sqlBody)
	require.NoError(t, err, sql)
	query := built.GetQuery()
	return query.Nodes[query.Steps[0]].ProjectList
}

// A whole call is the row of its values, and f(x).* spreads them: each binds
// to the same expressions as the values written by hand.
func TestBindWholeValues(t *testing.T) {
	for whole, byHand := range map[string]string{
		"mv(n_nationkey) = (1, 'a')":  "mv(n_nationkey).1 = 1 and mv(n_nationkey).2 = 'a'",
		"(1, 'a') <> mv(n_nationkey)": "1 <> mv(n_nationkey).1 or 'a' <> mv(n_nationkey).2",
		"jv(n_nationkey) < jv(n_regionkey)": "jv(n_nationkey).2 < jv(n_regionkey).2 and jv(n_nationkey).1 = jv(n_regionkey).1 " +
			"or jv(n_nationkey).1 < jv(n_regionkey).1",
		"(jv(n_nationkey).*, 3) <=> (1, 2, 3)": "jv(n_nationkey).1 <=> 1 and jv(n_nationkey).2 <=> 2 and 3 <=> 3",
		"cv(jv(n_nationkey).*).2":              "cv(jv(n_nationkey).1, jv(n_nationkey).2).2",
		"cv(jv(n_nationkey).*) > (1, 2)": "cv(jv(n_nationkey).1, jv(n_nationkey).2).2 > 2 and cv(jv(n_nationkey).1, jv(n_nationkey).2).1 = 1 " +
			"or cv(jv(n_nationkey).1, jv(n_nationkey).2).1 > 1",
		// the argument of the whole call is bound once per value, as by hand
		"mv((select max(r_regionkey) from region)) = (1, 'a')": "mv((select max(r_regionkey) from region)).1 = 1 " +
			"and mv((select max(r_regionkey) from region)).2 = 'a'",
	} {
		got, want := projections(t, "select "+whole+" from nation", ""), projections(t, "select "+byHand+" from nation", "")
		require.Len(t, got, 1, whole)
		require.True(t, exprStructuralEqual(want[0], got[0]), whole)
	}

	// the arguments of an aggregate spread too
	aggregate := func(sql string) *plan.Expr {
		built, err := buildMultiValuePlan(t, sql)
		require.NoError(t, err, sql)
		for _, node := range built.GetQuery().Nodes {
			if node.NodeType == plan.Node_AGG {
				return node.AggList[0]
			}
		}
		require.Fail(t, "no aggregate", sql)
		return nil
	}
	require.True(t, exprStructuralEqual(aggregate("select group_concat(jv(n_nationkey).1, jv(n_nationkey).2) from nation"),
		aggregate("select group_concat(jv(n_nationkey).*) from nation")))

	// in a grouped query the values meet their group keys, as by hand, and
	// every call binds (resolves) as often as by hand: a single-value call
	// once, through the same path as before whole calls existed
	for whole, byHand := range map[string]string{
		"select sv(n_nationkey) = sv(n_regionkey) from nation group by n_nationkey, n_regionkey having sv(n_nationkey) <> sv(1)": "select " +
			"0 + sv(n_nationkey) = sv(n_regionkey) from nation group by n_nationkey, n_regionkey having 0 + sv(n_nationkey) <> sv(1)",
		"select mv(n_nationkey) = (1, 'a') from nation group by mv(n_nationkey).1, mv(n_nationkey).2 " +
			"having mv(n_nationkey) <> (2, 'b')": "select mv(n_nationkey).1 = 1 and mv(n_nationkey).2 = 'a' from nation " +
			"group by mv(n_nationkey).1, mv(n_nationkey).2 having mv(n_nationkey).1 <> 2 or mv(n_nationkey).2 <> 'b'",
		"select cv(jv(n_nationkey).*).1 from nation group by jv(n_nationkey).1, jv(n_nationkey).2": "select " +
			"cv(jv(n_nationkey).1, jv(n_nationkey).2).1 from nation group by jv(n_nationkey).1, jv(n_nationkey).2",
	} {
		got, gotResolved, err := buildMultiValuePlanCounted(t, whole, "")
		require.NoError(t, err, whole)
		want, wantResolved, err := buildMultiValuePlanCounted(t, byHand, "")
		require.NoError(t, err, byHand)
		require.Equal(t, wantResolved, gotResolved, whole)
		if strings.HasPrefix(byHand, "select 0 + ") {
			continue // the shapes differ by the + 0
		}
		for i, node := range want.GetQuery().Nodes {
			for j, e := range node.ProjectList {
				require.True(t, exprStructuralEqual(e, got.GetQuery().Nodes[i].ProjectList[j]), whole)
			}
			for j, e := range node.FilterList {
				require.True(t, exprStructuralEqual(e, got.GetQuery().Nodes[i].FilterList[j]), whole)
			}
		}
	}

	// a SQL function binds to its body expressions
	for _, body := range []string{"select $1 + 1, $1 * 2", "select $1, count(*) from region where r_regionkey < $1"} {
		got := projections(t, "select qv(n_nationkey) = (1, 'a') from nation", body)
		want := projections(t, "select qv(n_nationkey).1 = 1 and qv(n_nationkey).2 = 'a' from nation", body)
		require.True(t, exprStructuralEqual(want[0], got[0]), body)
	}

	// f(x).* in a select list is one column per value, named by the value
	built, err := buildMultiValuePlan(t, "select jv(n_nationkey).*, mv(n_nationkey).* from nation")
	require.NoError(t, err)
	query := built.GetQuery()
	require.Equal(t, []string{"jv.1", "jv.2", "total", "label"}, query.Headings)
	got := query.Nodes[query.Steps[0]].ProjectList
	want := projections(t, "select jv(n_nationkey).1, jv(n_nationkey).2, mv(n_nationkey).1, mv(n_nationkey).2 from nation", "")
	require.Len(t, got, 4)
	for i := range want {
		require.True(t, exprStructuralEqual(want[i], got[i]), i)
	}
	_, err = buildMultiValuePlanWithSQLBody(t, "select k.lo from (select qv(n_nationkey).* from nation) k order by k.hi",
		"select $1 + 1, $1 * 2")
	require.NoError(t, err)
	// value names are headings, not aliases: ORDER BY total is the column
	// of nation, as with mv(n_nationkey).1 written by hand
	_, err = buildMultiValuePlan(t, "select mv(n_nationkey).* from nation order by total")
	require.ErrorContains(t, err, "total")
	got = projections(t, "select mv(n_nationkey).* from nation order by n_regionkey", "")
	want = projections(t, "select mv(n_nationkey).1, mv(n_nationkey).2 from nation order by n_regionkey", "")
	require.Len(t, got, 2)
	for i := range want {
		require.True(t, exprStructuralEqual(want[i], got[i]), i)
	}

	for _, sql := range []string{
		"select n_name from nation where mv(n_nationkey) >= (1, 'a') and (2, 'b') > mv(n_regionkey)",
		"select n_name from nation where mv(n_nationkey) <= mv(n_regionkey)",
		"select n_name from nation where mv(n_nationkey) in ((1, 'a'), (2, 'b'))",
		"select n_name from nation where mv(n_nationkey) not in (mv(1), (2, 'b'))",
		"select n_name from nation where (1, 'a', 2) in ((mv(n_nationkey).*, 2), (mv(n_regionkey).*, 3))",
		"select n_name from nation where (1, 'a') in (mv(n_nationkey), mv(n_regionkey))",
		"select n_name from nation where jv(n_nationkey) in (select n_nationkey, n_regionkey from nation)",
		"select n_name from nation where sv(n_nationkey) in (1, 2) and sv(n_nationkey) = sv(n_regionkey)",
	} {
		_, err := buildMultiValuePlan(t, sql)
		require.NoError(t, err, sql)
	}

	for sql, msg := range map[string]string{
		"select 1 + mv(n_nationkey) from nation":               "mv returns 2 values; use mv(...).k to pick one or mv(...).* to spread them",
		"select mv(n_nationkey) = (1, 'a', 3) from nation":     "two tuples have different length",
		"select (1, 2, 3) < jv(n_nationkey) from nation":       "two tuples have different length",
		"select mv(n_nationkey).* + 1 from nation":             ".* spreads 2 values; it can only appear in a select list, an argument list or a row",
		"select cast(jv(n_nationkey).* as int) from nation":    ".* spreads 2 values",
		"select n_name from nation where jv(n_nationkey).*":    ".* spreads 2 values",
		"select n_name from nation order by jv(n_nationkey).*": ".* spreads 2 values",
		"select 1 from nation group by jv(n_nationkey).*":      ".* spreads 2 values",
		"select sv(n_nationkey).* from nation":                 "sv(nation.n_nationkey) returns one value; sv(nation.n_nationkey).* spreads several",
		"select (abs(n_nationkey).*, 1) = (1, 2) from nation":  "abs(nation.n_nationkey) returns one value",
		"select mv(n_nationkey).* as m from nation":            "takes no alias",
		"select mv(max(n_nationkey)).* from nation":            "spreads its values here only when its arguments hold no aggregate",
		"select mv(sv(n_nationkey)).* from nation":             "subquery or user-defined function",
	} {
		_, err := buildMultiValuePlan(t, sql)
		require.ErrorContains(t, err, msg, sql)
	}
}
