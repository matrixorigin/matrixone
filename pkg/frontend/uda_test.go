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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func udaDependentsResult(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, name := range []string{"db", "name", "body"} {
		col := &MysqlColumn{}
		col.SetName(name)
		mrs.AddColumn(col)
	}
	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

func TestUdaDependents(t *testing.T) {
	ctx := context.Background()
	step := `{"definition_schema_version":1,"stype":[{"oid":31},{"oid":23}],` +
		`"sfunc":{"db":"d","name":"step","arg_types":["double","bigint","double"]},` +
		`"combinefunc":{"db":"d","name":"comb","arg_types":["double","bigint","double","bigint"]},` +
		`"finalfunc":{"db":"e","name":"fin","arg_types":["double","bigint"]},` +
		`"result":{"oid":31}}`
	noResult := `{"definition_schema_version":1,"stype":[{"oid":23}],` +
		`"sfunc":{"builtin":"+"},"finalfunc":{"db":"e","name":"fin","arg_types":["double","bigint"]}}`
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[udaDependentsSQL] = udaDependentsResult([][]interface{}{
		{"d", "agg", step},
		{"d", "old", noResult},
		{"d", "broken", "{not json"},
	})

	deps, err := udaDependents(ctx, bh, "d", "STEP", []string{"double", "bigint", "double"})
	require.NoError(t, err)
	require.Len(t, deps, 1)
	require.Equal(t, "SFUNC", deps[0].role)

	// Another signature or database is another function.
	deps, err = udaDependents(ctx, bh, "d", "step", []string{"double", "bigint"})
	require.NoError(t, err)
	require.Empty(t, deps)
	deps, err = udaDependents(ctx, bh, "x", "step", []string{"double", "bigint", "double"})
	require.NoError(t, err)
	require.Empty(t, deps)

	err = checkUdaDependentsOnDrop(ctx, bh, "d", "comb", []string{"double", "bigint", "double", "bigint"})
	require.ErrorContains(t, err, "is the COMBINEFUNC of aggregate d.agg")
	require.NoError(t, checkUdaDependentsOnDrop(ctx, bh, "d", "nothing", nil))

	state := []types.Type{types.T_float64.ToType(), types.T_int64.ToType()}
	require.NoError(t, checkUdaDependentsOnReplace(ctx, bh, "d", "step", []string{"double", "bigint", "double"}, state))
	err = checkUdaDependentsOnReplace(ctx, bh, "d", "step", []string{"double", "bigint", "double"},
		[]types.Type{types.T_float64.ToType(), types.T_int32.ToType()})
	require.ErrorContains(t, err, "REPLACE cannot change what it returns")
	// FINALFUNC keeps the aggregate's result type; one without a pinned result is not checked.
	fin := []string{"double", "bigint"}
	require.NoError(t, checkUdaDependentsOnReplace(ctx, bh, "e", "fin", fin, []types.Type{types.T_float64.ToType()}))
	err = checkUdaDependentsOnReplace(ctx, bh, "e", "fin", fin, []types.Type{types.T_int64.ToType()})
	require.ErrorContains(t, err, "is the FINALFUNC of aggregate d.agg")
}

func TestUdaCatalogHelpers(t *testing.T) {
	require.Equal(t, "decimal", udaRetTypeName(types.New(types.T_decimal128, 38, 2)))
	require.Equal(t, "bigint", udaRetTypeName(types.T_int64.ToType()))

	parse := func(sql string) *tree.CreateFunction {
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		return stmt.(*tree.CreateFunction)
	}
	returns, err := createFunctionReturnTypes(parse("create function f(a int) returns bigint language sql as '1'"))
	require.NoError(t, err)
	require.Equal(t, []types.T{types.T_int64}, []types.T{returns[0].Oid})
	returns, err = createFunctionReturnTypes(parse(
		"create function f(a int) returns (double, bigint) language starlark as 'x' handler 'f'"))
	require.NoError(t, err)
	require.Len(t, returns, 2)
	require.Equal(t, types.T_float64, returns[0].Oid)

	// The kinds a name can hold, in their errors.
	require.Equal(t, "an aggregate", udfKindAggregate.String())
	require.Equal(t, "a table function", udfKindTable.String())
	require.Equal(t, "a scalar function", udfKindScalar.String())
	require.Equal(t, "aggregate", plan2.UdaLanguage)
}
