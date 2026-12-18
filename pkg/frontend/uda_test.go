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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func udaDependentsResult(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, name := range []string{"db", "name", "body", "language"} {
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
	moving := `{"definition_schema_version":1,"stype":[{"oid":31}],"sfunc":{"builtin":"+"},"result":{"oid":31},` +
		`"moving":{"stype":[{"oid":31},{"oid":23}],` +
		`"sfunc":{"db":"d","name":"mstep","arg_types":["double","bigint","double"]},` +
		`"invfunc":{"db":"d","name":"unstep","arg_types":["double","bigint","double"]},` +
		`"finalfunc":{"db":"e","name":"mfin","arg_types":["double","bigint"]}}}`
	// A callback table function of (bigint, bigint) returning (n bigint).
	series := `{"definition_schema_version":1,"stype":[{"oid":23},{"oid":23}],"columns":[{"oid":23}],` +
		`"initfunc":{"db":"d","name":"sinit","arg_types":["bigint","bigint"]},` +
		`"nextfunc":{"db":"d","name":"snext","arg_types":["bigint","bigint"]}}`
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[udaDependentsSQL] = udaDependentsResult([][]interface{}{
		{"d", "agg", step, "aggregate"},
		{"d", "mov", moving, "aggregate"},
		{"d", "old", noResult, "aggregate"},
		{"d", "broken", "{not json", "aggregate"},
		{"d", "series", series, "callback"},
		{"d", "tbroken", "{not json", "callback"},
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

	// A moving definition's functions: MSFUNC and MINVFUNC return its
	// state, MFINALFUNC the aggregate's result.
	sig := []string{"double", "bigint", "double"}
	deps, err = udaDependents(ctx, bh, "d", "unstep", sig)
	require.NoError(t, err)
	require.Len(t, deps, 1)
	require.Equal(t, "MINVFUNC", deps[0].role)
	err = checkUdaDependentsOnDrop(ctx, bh, "d", "mstep", sig)
	require.ErrorContains(t, err, "is the MSFUNC of aggregate d.mov")
	require.NoError(t, checkUdaDependentsOnReplace(ctx, bh, "d", "unstep", sig, state))
	err = checkUdaDependentsOnReplace(ctx, bh, "d", "unstep", sig, state[:1])
	require.ErrorContains(t, err, "is the MINVFUNC of aggregate d.mov")
	require.NoError(t, checkUdaDependentsOnReplace(ctx, bh, "e", "mfin", fin, state[:1]))
	err = checkUdaDependentsOnReplace(ctx, bh, "e", "mfin", fin, state[1:])
	require.ErrorContains(t, err, "is the MFINALFUNC of aggregate d.mov")

	// A callback table function's INITFUNC returns its state; its NEXTFUNC
	// whether it yields a row, the row and the next state.
	pair := []string{"bigint", "bigint"}
	err = checkUdaDependentsOnDrop(ctx, bh, "d", "snext", pair)
	require.ErrorContains(t, err, "is the NEXTFUNC of table function d.series; drop the table function first")
	i64 := types.T_int64.ToType()
	require.NoError(t, checkUdaDependentsOnReplace(ctx, bh, "d", "sinit", pair, []types.Type{i64, i64}))
	err = checkUdaDependentsOnReplace(ctx, bh, "d", "sinit", pair, []types.Type{i64})
	require.ErrorContains(t, err, "is the INITFUNC of table function d.series")
	require.NoError(t, checkUdaDependentsOnReplace(ctx, bh, "d", "snext", pair,
		[]types.Type{types.T_bool.ToType(), i64, i64, i64}))
	err = checkUdaDependentsOnReplace(ctx, bh, "d", "snext", pair,
		[]types.Type{types.T_bool.ToType(), types.T_int32.ToType(), i64, i64})
	require.ErrorContains(t, err, "REPLACE cannot change what it returns")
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

// IsUda reads the aggregates of a name, and the scalar lookup reads the
// other routines.
func TestIsUda(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 0)
	ses := &Session{feSessionImpl: feSessionImpl{}}
	ses.SetAccountId(0)
	background := &backgroundExecTestWithHistory{}
	background.init()
	previous := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		return background
	}
	t.Cleanup(func() { NewBackgroundExec = previous })
	compiler := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}

	aggregate := catalogTestRoutine{id: 9, args: `[{"name":"x","type":"bigint"}]`, body: "{}", language: "aggregate", rettype: "bigint", db: "app", modified: "2026-12-14 00:00:00"}
	mySumSQL := catalogSQLOf(t, compiler, "my_sum", "app")
	background.sql2result[mySumSQL] = routineCatalogReadResult(aggregate)
	found, err := compiler.IsUda("my_sum", "app")
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, background.hasExecuted(mySumSQL))

	// A name of another kind of routine, and no routine.
	scalar := aggregate
	scalar.language = "sql"
	background.sql2result[catalogSQLOf(t, compiler, "scalar", "app")] = routineCatalogReadResult(scalar)
	found, err = compiler.IsUda("scalar", "app")
	require.NoError(t, err)
	require.False(t, found)
	background.sql2result[catalogSQLOf(t, compiler, "other", "app")] = &MysqlResultSet{}
	found, err = compiler.IsUda("other", "app")
	require.NoError(t, err)
	require.False(t, found)

	// An older catalog is read as before.
	readRoutinesLegacy(t, background, compiler, "old", "app")
	_, oldSQL := udfCatalogLookupKind(ctx, nil, "old", "app", true)
	background.sql2result[oldSQL] = routineCatalogReadResult(aggregate)
	found, err = compiler.IsUda("old", "app")
	require.NoError(t, err)
	require.True(t, found)

	// An account being created has no catalog of routines yet; any other
	// error is the caller's.
	missing := moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_user_defined_function")
	background.sql2err[catalogSQLOf(t, compiler, "f", "new")] = missing
	_, newSQL := udfCatalogLookupKind(ctx, nil, "f", "new", true)
	background.sql2err[newSQL] = missing
	found, err = compiler.IsUda("f", "new")
	require.NoError(t, err)
	require.False(t, found)
	background.sql2err[catalogSQLOf(t, compiler, "f", "broken")] = moerr.NewInternalErrorNoCtx("boom")
	_, err = compiler.IsUda("f", "broken")
	require.ErrorContains(t, err, "boom")

	_, err = compiler.IsUda("bad`name", "app")
	require.Error(t, err)
}
