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

package frontend

import (
	"context"
	"testing"

	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func parseCreateFunction(t *testing.T, sql string) *tree.CreateFunction {
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	cf, ok := stmt.(*tree.CreateFunction)
	require.True(t, ok)
	return cf
}

func TestMultiValueScriptFunctionBody(t *testing.T) {
	ctx := context.Background()
	cf := parseCreateFunction(t, `create function f(a bigint) returns (total bigint, label varchar(20)) language starlark as 'def f(a): return (a, str(a))' handler 'f'`)
	raw, err := newScriptFunctionBody(ctx, cf, "starlark")
	require.NoError(t, err)
	body, err := starlarkudf.DecodeBody(raw)
	require.NoError(t, err)
	require.Equal(t, []function.ReturnValue{
		{Name: "total", Oid: types.T_int64, Width: 64, Scale: -1},
		{Name: "label", Oid: types.T_varchar, Width: 20, Charset: types.CharsetUTF8},
	}, body.Returns)

	cf = parseCreateFunction(t, `create function g(a bigint) returns (json, bigint) language jq as '[$a, $a]'`)
	raw, err = newScriptFunctionBody(ctx, cf, "jq")
	require.NoError(t, err)
	jq, err := jqudf.DecodeBody(raw)
	require.NoError(t, err)
	require.Len(t, jq.Returns, 2)

	// each value must have a type of the language
	cf = parseCreateFunction(t, `create function h(a bigint) returns (bigint, date) language starlark as 'def h(a): return (a, a)' handler 'h'`)
	_, err = newScriptFunctionBody(ctx, cf, "starlark")
	require.ErrorContains(t, err, "DATE")

	// a single value keeps the catalog body of a single-value function
	cf = parseCreateFunction(t, `create function s(a bigint) returns bigint language starlark as 'def s(a): return a' handler 's'`)
	raw, err = newScriptFunctionBody(ctx, cf, "starlark")
	require.NoError(t, err)
	require.NotContains(t, raw, "returns")
}

// Cloning a multi-value SQL function rewrites its body and keeps its values.
func TestCloneMultiValueSQLFunctionBody(t *testing.T) {
	values := []function.ReturnValue{
		function.NewReturnValue("n", types.T_int64.ToType()),
		function.NewReturnValue("c", types.T_int64.ToType()),
	}
	body, err := function.EncodeSQLReturnsBody("select $1, count(*) from source_db.nation where n_nationkey < $1", values)
	require.NoError(t, err)
	refs, _, err := collectCloneRoutineReferences(t.Context(), body, "sql", "", "source_db", 1, true)
	require.NoError(t, err)
	require.NotEmpty(t, refs.tables)
	clone, err := rewriteCloneSQLFunctionBody(t.Context(), body, "", "source_db", "tpch", 1)
	require.NoError(t, err)
	got, err := function.DecodeSQLReturns(clone)
	require.NoError(t, err)
	require.Equal(t, values, got)
	text, _ := function.DecodeSQLUdfBody(clone)
	require.Contains(t, text, "`tpch`.`nation`")
}

// The catalog checks of a Python revision accept the TUPLE(N) rettype of a
// multi-value body, and compare every returned type.
func TestPythonMultiValueCatalogChecks(t *testing.T) {
	i64, vc := types.T_int64.ToType(), types.New(types.T_varchar, 20, 0)
	var multi, other, single function.PythonRoutineBody
	require.NoError(t, multi.SetReturnValues([]function.ReturnValue{
		function.NewReturnValue("", i64), function.NewReturnValue("", vc)}))
	require.NoError(t, other.SetReturnValues([]function.ReturnValue{
		function.NewReturnValue("", i64), function.NewReturnValue("", i64)}))
	require.NoError(t, single.SetReturnValues([]function.ReturnValue{function.NewReturnValue("", i64)}))

	require.True(t, pythonRevisionReturnTypeMatches("TUPLE(2)", multi))
	require.False(t, pythonRevisionReturnTypeMatches("TUPLE(3)", multi))
	require.False(t, pythonRevisionReturnTypeMatches("BIGINT", multi))
	require.True(t, pythonRevisionReturnTypeMatches("BIGINT", single))
	require.False(t, pythonRevisionReturnTypeMatches("TUPLE(2)", single))
	require.False(t, pythonRevisionReturnTypeMatches("BIGINT", function.PythonRoutineBody{}))

	require.True(t, samePythonRoutineSignature(multi, multi))
	require.False(t, samePythonRoutineSignature(multi, other))
	require.False(t, samePythonRoutineSignature(multi, single))
	require.False(t, samePythonRoutineSignature(function.PythonRoutineBody{}, function.PythonRoutineBody{}))

	require.Equal(t, []types.Type{i64, vc}, pythonReturnTypes(multi))
	require.Nil(t, pythonReturnTypes(single))
}
