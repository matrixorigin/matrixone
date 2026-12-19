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
	"encoding/json"
	"testing"

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

// udaTestResolver holds UDFs by db.name.
type udaTestResolver map[string]*function.Udf

func (r udaTestResolver) ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error) {
	if u, ok := r[database+"."+name]; ok {
		return u, nil
	}
	return nil, moerr.NewInvalidInputNoCtxf("function %s not found", name)
}

// parseUda parses a CREATE AGGREGATE of database d and returns its body
// and argument types.
func parseUda(t *testing.T, sql string) (*UdaBody, []types.Type) {
	t.Helper()
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	cf := stmt.(*tree.CreateFunction)
	require.NoError(t, cf.Valid())
	body, err := NewUdaBody("d", cf.Aggregate)
	require.NoError(t, err)
	inputs := make([]types.Type, len(cf.Args))
	for i, a := range cf.Args {
		inputs[i], err = GetFunctionTypeFromAst(a.(*tree.FunctionArgDecl).Type)
		require.NoError(t, err)
	}
	return body, inputs
}

// strictPythonBody is the catalog body of a Python (bigint, bigint) ->
// bigint routine that returns NULL on NULL input.
func strictPythonBody(t *testing.T) string {
	descriptor, err := function.NewPythonTypeDescriptor(types.T_int64.ToType())
	require.NoError(t, err)
	environment, err := udf.PythonEnvironmentDigest()
	require.NoError(t, err)
	const source = "def strict_step(ctx, s, x): return s + x"
	body, err := json.Marshal(function.PythonRoutineBody{
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		Handler:                 "strict_step",
		Source:                  source,
		Mode:                    "SCALAR",
		NullPolicy:              udf.NullReturnNull,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		SDKVersion:              udf.PythonSDKVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest("strict_step", source),
		EnvironmentDigest:       environment,
		ArgTypes:                []function.PythonTypeDescriptor{descriptor, descriptor},
		ReturnType:              &descriptor,
	})
	require.NoError(t, err)
	return string(body)
}

func TestResolveUdaBuiltins(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		sql    string
		result types.T
		strict bool
		err    string
	}{
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, combinefunc = '+')", result: types.T_int64, strict: true},
		{sql: "create aggregate a (double) (sfunc = greatest, stype = double, combinefunc = 'GREATEST')", result: types.T_float64, strict: true},
		{sql: "create aggregate a (double) (sfunc = GREATEST, stype = double)", result: types.T_float64, strict: true},
		// Operators go by their SQL symbol only.
		{sql: "create aggregate a (bigint) (sfunc = 'PLUS', stype = bigint)", err: "function plus not found"},
		// '/' is real division, 'div' integer division.
		{sql: "create aggregate a (bigint) (sfunc = 'div', stype = bigint, initcond = 1)", result: types.T_int64, strict: true},
		{sql: "create aggregate a (bigint) (sfunc = '/', stype = bigint, initcond = 1)", err: "returns DOUBLE"},
		// Implicit argument casts, as a call would get.
		{sql: "create aggregate a (int) (sfunc = '+', stype = bigint, initcond = 0)", result: types.T_int64, strict: true},
		// A decimal sum widens; STYPE must be what '+' returns.
		{sql: "create aggregate a (decimal(10,2)) (sfunc = '+', stype = decimal(10,2))", err: "returns DECIMAL"},
		{sql: "create aggregate a (bigint) (sfunc = sum, stype = bigint)", err: "aggregate or window function"},
		{sql: "create aggregate a (bigint) (sfunc = 'row_number', stype = bigint)", err: "aggregate or window function"},
		// A builtin returns one value, so it cannot be the SFUNC of a wider state.
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = (bigint, bigint), initcond = (0, 0))", err: "is a builtin, which returns one value; the state has 2"},
		// ... but it can be FINALFUNC for any state.
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, finalfunc = '-', initcond = 0)", err: "bad value"},
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, finalfunc = abs)", result: types.T_int64, strict: true},
		// The strict rules: the first input becomes the state only when it is one of the state type.
		{sql: "create aggregate a (int) (sfunc = '+', stype = bigint)", err: "needs an INITCOND with no NULL"},
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, initcond = null)", result: types.T_int64, strict: true},
		{sql: "create aggregate a (bigint, bigint) (sfunc = greatest, stype = bigint)", err: "needs an INITCOND with no NULL"},
		{sql: "create aggregate a (bigint, bigint) (sfunc = greatest, stype = bigint, initcond = -5)", result: types.T_int64, strict: true},
		// A moving definition: its own state, the same result, MINVFUNC
		// returning the moving state, the strict rules with MINITCOND.
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = bigint)", result: types.T_int64, strict: true},
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = double, minitcond = 0)", err: "the moving aggregate returns DOUBLE"},
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = double, minitcond = 0, mfinalfunc = 'round')", err: "the moving aggregate returns DOUBLE"},
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '/', mstype = bigint)", err: "MINVFUNC / returns DOUBLE as value 1; MSTYPE must be that type"},
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, msfunc = '/', minvfunc = '-', mstype = bigint)", err: "MSFUNC / returns DOUBLE"},
		{sql: "create aggregate a (int) (sfunc = '+', stype = bigint, initcond = 0, msfunc = '+', minvfunc = '-', mstype = bigint)", err: "MSFUNC + is strict, so the aggregate needs an MINITCOND"},
		{sql: "create aggregate a (int) (sfunc = '+', stype = bigint, initcond = 0, msfunc = '+', minvfunc = '-', mstype = bigint, minitcond = 0)", result: types.T_int64, strict: true},
		{sql: "create aggregate a (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = (bigint, bigint), minitcond = (0, 0))", err: "is a builtin, which returns one value; the state has 2"},
	}
	for _, c := range cases {
		t.Run(c.sql, func(t *testing.T) {
			body, inputs := parseUda(t, c.sql)
			res, err := ResolveUda(ctx, udaTestResolver{}, body, inputs)
			if err == nil {
				err = ResolveUdaMoving(ctx, udaTestResolver{}, res)
			}
			if c.err != "" {
				require.ErrorContains(t, err, c.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.result, res.Result.Oid)
			require.Equal(t, c.strict, res.SFunc.Strict)
			require.NotNil(t, body.Result)
		})
	}
}

func TestResolveUdaUdfs(t *testing.T) {
	ctx := context.Background()
	pair := []function.ReturnValue{
		function.NewReturnValue("", types.T_float64.ToType()),
		function.NewReturnValue("", types.T_int64.ToType()),
	}
	pairBody, err := starlarkudf.EncodeBody(starlarkudf.Body{
		DefinitionSchemaVersion: udf.StarlarkDefinitionSchemaVersion,
		Handler:                 "main",
		Source:                  "def main(s, n, x): return (s, n)",
		Returns:                 pair,
	})
	require.NoError(t, err)
	r := udaTestResolver{
		"d.avg_step": {Language: udf.LanguageStarlark, RetType: function.MultiReturnTypeName(2), Body: pairBody,
			Args: []*function.Arg{{Type: "double"}, {Type: "bigint"}, {Type: "double"}}},
		"d.avg_combine": {Language: udf.LanguageStarlark, RetType: function.MultiReturnTypeName(2), Body: pairBody,
			Args: []*function.Arg{{Type: "double"}, {Type: "bigint"}, {Type: "double"}, {Type: "bigint"}}},
		"d.one": {Language: "sql", RetType: "double", Args: []*function.Arg{{Type: "double"}, {Type: "bigint"}}},
		// A Python routine keeps its NULL policy in its body.
		"x.strict_step": {Language: udf.LanguagePython, RetType: "bigint", Body: strictPythonBody(t),
			Args: []*function.Arg{{Type: "bigint"}, {Type: "bigint"}}},
		"d.tab": {Language: "sql", RetType: TableUdfRetType(1), Args: []*function.Arg{{Type: "bigint"}, {Type: "bigint"}}},
	}
	body, inputs := parseUda(t, "create aggregate a (double) (sfunc = avg_step, stype = (double, bigint), "+
		"combinefunc = d.avg_combine, finalfunc = '/', initcond = (0, 0))")
	res, err := ResolveUda(ctx, r, body, inputs)
	require.NoError(t, err)
	require.Equal(t, []string{"double", "bigint", "double"}, body.SFunc.Signature)
	require.Equal(t, "d", body.CombineFunc.Db)
	require.Equal(t, "/", body.FinalFunc.Builtin)
	require.False(t, res.SFunc.Strict)
	require.Len(t, res.SFunc.Returns, 2)

	// A pinned signature that no longer resolves is an error.
	body.SFunc.Signature = []string{"float", "bigint", "double"}
	_, err = ResolveUda(ctx, r, body, inputs)
	require.ErrorContains(t, err, "no longer exists")

	// At most MaxVarlenaStateColumns state values are variable-length.
	body, inputs = parseUda(t, "create aggregate a (double) (sfunc = avg_step, stype = (text, text, text, text), finalfunc = one)")
	_, err = ResolveUda(ctx, r, body, inputs)
	require.ErrorContains(t, err, "more than 3 variable-length values")

	// A multi-value state needs a FINALFUNC.
	body, inputs = parseUda(t, "create aggregate a (double) (sfunc = avg_step, stype = (double, bigint))")
	_, err = ResolveUda(ctx, r, body, inputs)
	require.ErrorContains(t, err, "needs a FINALFUNC")

	// A single-value UDF cannot be SFUNC of a two-column state.
	body, inputs = parseUda(t, "create aggregate a (double) (sfunc = one, stype = (double, bigint), finalfunc = one)")
	_, err = ResolveUda(ctx, r, body, inputs)
	require.ErrorContains(t, err, "returns 1 values; the state has 2")

	// FINALFUNC returns one value.
	body, inputs = parseUda(t, "create aggregate a (double) (sfunc = avg_step, stype = (double, bigint), finalfunc = avg_step, initcond = (0, 0))")
	_, err = ResolveUda(ctx, r, body, inputs)
	require.Error(t, err)

	// The UDF null policy decides strictness, and a qualified name is a UDF.
	body, inputs = parseUda(t, "create aggregate a (bigint) (sfunc = x.strict_step, stype = bigint)")
	res, err = ResolveUda(ctx, r, body, inputs)
	require.NoError(t, err)
	require.True(t, res.SFunc.Strict)

	body, inputs = parseUda(t, "create aggregate a (bigint) (sfunc = tab, stype = bigint)")
	_, err = ResolveUda(ctx, r, body, inputs)
	require.ErrorContains(t, err, "table function")

	// The result type is pinned at CREATE: a later bind that resolves another fails.
	body, inputs = parseUda(t, "create aggregate a (bigint) (sfunc = '+', stype = bigint)")
	_, err = ResolveUda(ctx, r, body, inputs)
	require.NoError(t, err)
	v := function.NewReturnValue("", types.T_int32.ToType())
	body.Result = &v
	_, err = ResolveUda(ctx, r, body, inputs)
	require.ErrorContains(t, err, "when created")

	// MSFUNC and MINVFUNC are strict alike.
	body, inputs = parseUda(t, "create aggregate a (bigint) (sfunc = '+', stype = bigint, "+
		"msfunc = x.strict_step, minvfunc = x.lax_step, mstype = bigint, minitcond = 0)")
	r["x.lax_step"] = &function.Udf{Language: "sql", RetType: "bigint", Args: []*function.Arg{{Type: "bigint"}, {Type: "bigint"}}}
	// Only a window call resolves the moving definition.
	res, err = ResolveUda(ctx, r, body, inputs)
	require.NoError(t, err)
	require.Nil(t, res.Moving)
	require.ErrorContains(t, ResolveUdaMoving(ctx, r, res), "must both be strict or both not")
	body, inputs = parseUda(t, "create aggregate a (bigint) (sfunc = '+', stype = bigint, "+
		"msfunc = x.strict_step, minvfunc = x.strict_step, mstype = bigint, minitcond = 0)")
	res, err = ResolveUda(ctx, r, body, inputs)
	require.NoError(t, err)
	require.NoError(t, ResolveUdaMoving(ctx, r, res))
	require.True(t, res.Moving.SFunc.Strict)
	require.True(t, res.Moving.InvFunc.Strict)
	require.Equal(t, []string{"bigint", "bigint"}, body.Moving.InvFunc.Signature)
}

func TestUdaBodyRoundTrip(t *testing.T) {
	body, _ := parseUda(t, "create aggregate a (bigint) (sfunc = x.f, stype = (bigint, varchar(10)), combinefunc = g, finalfunc = '+', initcond = (null, 'a''b'))")
	raw, err := EncodeUdaBody(body)
	require.NoError(t, err)
	got, err := DecodeUdaBody(raw)
	require.NoError(t, err)
	require.Equal(t, body, got)
	require.True(t, got.InitNull(0))
	require.False(t, got.InitNull(1))
	var refs []string
	got.References(func(role string, ref *UdaFuncRef) bool {
		refs = append(refs, role+" "+ref.String())
		return true
	})
	require.Equal(t, []string{"SFUNC x.f", "COMBINEFUNC d.g"}, refs)

	// The moving definition's functions are the aggregate's too.
	body, _ = parseUda(t, "create aggregate a (bigint) (sfunc = '+', stype = bigint, msfunc = f, minvfunc = x.g, mstype = (bigint, text), mfinalfunc = h, minitcond = (0, ''))")
	raw, err = EncodeUdaBody(body)
	require.NoError(t, err)
	got, err = DecodeUdaBody(raw)
	require.NoError(t, err)
	require.Equal(t, body, got)
	refs = refs[:0]
	got.References(func(role string, ref *UdaFuncRef) bool {
		refs = append(refs, role+" "+ref.String())
		return true
	})
	require.Equal(t, []string{"MSFUNC d.f", "MFINALFUNC d.h", "MINVFUNC x.g"}, refs)
	refs = refs[:0]
	got.References(func(role string, ref *UdaFuncRef) bool {
		refs = append(refs, role)
		return false
	})
	require.Equal(t, []string{"MSFUNC"}, refs)

	for _, bad := range []string{
		"{",
		`{"definition_schema_version":2,"stype":[{"oid":22}],"sfunc":{"builtin":"+"}}`,
		`{"definition_schema_version":1,"stype":[],"sfunc":{"builtin":"+"}}`,
		`{"definition_schema_version":1,"stype":[{"oid":22}],"sfunc":{}}`,
		`{"definition_schema_version":1,"stype":[{"oid":22}],"initcond":[null,null],"sfunc":{"builtin":"+"}}`,
		`{"definition_schema_version":1,"stype":[{"oid":22}],"sfunc":{"builtin":"+"},"moving":{"stype":[{"oid":22}],"sfunc":{"builtin":"+"}}}`,
		`{"definition_schema_version":1,"stype":[{"oid":22}],"sfunc":{"builtin":"+"},"moving":{"stype":[],"sfunc":{"builtin":"+"},"invfunc":{"builtin":"-"}}}`,
		`{"definition_schema_version":1,"stype":[{"oid":22}],"sfunc":{"builtin":"+"},"moving":{"stype":[{"oid":22}],"sfunc":{"builtin":"+"},"invfunc":{"builtin":"-"},"combinefunc":{"builtin":"+"}}}`,
	} {
		_, err := DecodeUdaBody(bad)
		require.Error(t, err, bad)
	}
}
