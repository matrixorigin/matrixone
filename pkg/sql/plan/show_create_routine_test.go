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
	"testing"

	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	nativeudf "github.com/matrixorigin/matrixone/pkg/udf/native"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

// reparse parses sql, the SHOW CREATE text of a routine, as one statement.
func reparse(t *testing.T, sql, sqlMode string) tree.Statement {
	t.Helper()
	stmt, err := mysql.ParseOneWithSQLMode(t.Context(), sql, 1, sqlMode)
	require.NoError(t, err, sql)
	return stmt
}

func catalogArgs(t *testing.T, args ...function.Arg) string {
	b, err := json.Marshal(args)
	require.NoError(t, err)
	return string(b)
}

func TestShowCreateFunctionSQL(t *testing.T) {
	ctx := t.Context()
	varchar10 := types.New(types.T_varchar, 10, 0)
	decimal := types.New(types.T_decimal64, 10, 2)
	values := []function.ReturnValue{
		function.NewReturnValue("total", types.T_int64.ToType()),
		function.NewReturnValue("label", varchar10),
	}

	// A body with a quote, a backslash and a line break.
	sqlSource := "select a + b\n  from t where s = 'x\\y'"
	multiSQL, err := function.EncodeSQLReturnsBody(
		function.EncodeSQLJSONDecimalBody(function.EncodeSQLRadixBody(sqlSource, true), true),
		values,
	)
	require.NoError(t, err)
	starlark, err := starlarkudf.EncodeBody(starlarkudf.NewBody("f", "def f(a):\n  return a"))
	require.NoError(t, err)
	jq := jqudf.NewBody(".a + 1", []string{"a"})
	jq.Returns = values
	jqBody, err := jqudf.EncodeBody(jq)
	require.NoError(t, err)
	py := pythonBody(t, decimal, values)
	native := nativeudf.NewBody(udf.LanguageC, "vd", "int32_t vd(void) { return 0; }")
	vec := function.NewReturnValue("", types.New(types.T_array_float32, 3, 0))
	native.Mode, native.Return = udf.ModeVector, &vec
	nativeBody, err := nativeudf.EncodeBody(udf.LanguageC, native)
	require.NoError(t, err)
	table, err := EncodeTableUdfReturnDescriptor(ctx,
		tree.FunctionArgs{tree.NewFunctionArgDecl(nil, typeAst(t, "decimal(12,3)"), nil)},
		[]*tree.ReturnColumn{{Name: "Id", Type: typeAst(t, "int")}, {Name: "v", Type: typeAst(t, "varchar(5)")}})
	require.NoError(t, err)

	for _, c := range []struct {
		name string
		row  FunctionCatalogRow
		want string
	}{{
		name: "sql",
		row: FunctionCatalogRow{Name: "add2", Language: "sql", RetType: "int",
			Args: catalogArgs(t, function.Arg{Name: "a", Type: "int"}, function.Arg{Name: "b", Type: "int"}),
			Body: function.EncodeSQLUdfBody(sqlSource)},
		want: "CREATE FUNCTION `add2`(`a` int, `b` int) RETURNS int LANGUAGE sql AS 'select a + b\n  from t where s = ''x\\\\y'''",
	}, {
		name: "sql no backslash escapes",
		row: FunctionCatalogRow{Name: "add2", Language: "sql", RetType: "int", SQLMode: "NO_BACKSLASH_ESCAPES",
			Args: catalogArgs(t, function.Arg{Name: "a", Type: "int"}, function.Arg{Name: "b", Type: "int"}),
			Body: sqlSource},
		want: "CREATE FUNCTION `add2`(`a` int, `b` int) RETURNS int LANGUAGE sql AS 'select a + b\n  from t where s = ''x\\y'''",
	}, {
		name: "sql multi-value",
		row: FunctionCatalogRow{Name: "pair", Language: "sql", RetType: function.MultiReturnTypeName(2),
			Args: catalogArgs(t, function.Arg{Name: "a", Type: "int"}), Body: multiSQL},
		want: "CREATE FUNCTION `pair`(`a` int) RETURNS (`total` BIGINT, `label` VARCHAR(10)) LANGUAGE sql AS 'select a + b\n  from t where s = ''x\\\\y'''",
	}, {
		name: "sql table",
		row: FunctionCatalogRow{Name: "rows_of", Language: "sql", RetType: TableUdfRetType(2), ReturnDescriptor: table,
			Args: catalogArgs(t, function.Arg{Type: "decimal"}), Body: "select 1, 'a'"},
		want: "CREATE FUNCTION `rows_of`(decimal(12, 3)) RETURNS TABLE (`Id` int, `v` varchar(5)) LANGUAGE sql AS 'select 1, ''a'''",
	}, {
		name: "starlark",
		row: FunctionCatalogRow{Name: "inc", Language: "starlark", RetType: "bigint",
			Args: catalogArgs(t, function.Arg{Name: "a", Type: "bigint"}), Body: starlark},
		want: "CREATE FUNCTION `inc`(`a` bigint) RETURNS bigint LANGUAGE starlark AS 'def f(a):\n  return a' HANDLER 'f'",
	}, {
		name: "jq multi-value",
		row: FunctionCatalogRow{Name: "j", Language: "jq", RetType: function.MultiReturnTypeName(2),
			Args: catalogArgs(t, function.Arg{Name: "a", Type: "json"}), Body: jqBody},
		want: "CREATE FUNCTION `j`(`a` json) RETURNS (`total` BIGINT, `label` VARCHAR(10)) LANGUAGE jq AS '.a + 1'",
	}, {
		name: "c vector",
		row: FunctionCatalogRow{Name: "vd", Language: "c", RetType: "vecf32",
			Args: catalogArgs(t, function.Arg{Name: "v", Type: "vecf32"}), Body: nativeBody},
		want: "CREATE FUNCTION `vd`(`v` vecf32) RETURNS VECF32(3) LANGUAGE c AS 'int32_t vd(void) { return 0; }' HANDLER 'vd' MODE VECTOR",
	}, {
		name: "python",
		row: FunctionCatalogRow{Name: "py", Language: "python", RetType: function.MultiReturnTypeName(2),
			Args: catalogArgs(t, function.Arg{Name: "a", Type: "decimal"}), Body: py},
		want: "CREATE FUNCTION `py`(`a` DECIMAL(10,2)) RETURNS (`total` BIGINT, `label` VARCHAR(10)) LANGUAGE python AS 'def h(a):\n  return a, ''x''' HANDLER 'h' MODE SCALAR RETURNS NULL ON NULL INPUT",
	}} {
		t.Run(c.name, func(t *testing.T) {
			got, err := ShowCreateFunctionSQL(ctx, c.row)
			require.NoError(t, err)
			require.Equal(t, c.want, got)
			cf, ok := reparse(t, got, c.row.SQLMode).(*tree.CreateFunction)
			require.True(t, ok)
			require.Equal(t, c.row.Name, string(cf.Name.Name.ObjectName))
			source, _ := function.DecodeSQLUdfBody(c.row.Body)
			switch c.row.Language {
			case "starlark":
				source = "def f(a):\n  return a"
			case "jq":
				source = ".a + 1"
			case "python":
				source = "def h(a):\n  return a, 'x'"
			case "c":
				source = "int32_t vd(void) { return 0; }"
			}
			require.Equal(t, source, cf.Body)
		})
	}
}

func TestShowCreateAggregateSQL(t *testing.T) {
	zero, empty := "0", "''"
	body, err := EncodeUdaBody(&UdaBody{
		DefinitionSchemaVersion: udaDefinitionSchemaVersion,
		SType:                   []function.ReturnValue{function.NewReturnValue("", types.T_int64.ToType()), function.NewReturnValue("", types.New(types.T_varchar, 20, 0))},
		InitCond:                []*string{&zero, &empty},
		SFunc:                   UdaFuncRef{Db: "db1", Name: "step", Signature: []string{"bigint", "varchar", "int"}},
		CombineFunc:             &UdaFuncRef{Builtin: "+"},
		FinalFunc:               &UdaFuncRef{Db: "db1", Name: "fin"},
		Moving: &UdaBody{
			DefinitionSchemaVersion: udaDefinitionSchemaVersion,
			SType:                   []function.ReturnValue{function.NewReturnValue("", types.T_int64.ToType())},
			InitCond:                []*string{nil},
			SFunc:                   UdaFuncRef{Builtin: "+"},
			InvFunc:                 &UdaFuncRef{Builtin: "-"},
		},
	})
	require.NoError(t, err)
	row := FunctionCatalogRow{Name: "mysum", Language: udf.LanguageAggregate,
		Args: catalogArgs(t, function.Arg{Type: "int"}), Body: body}
	got, err := ShowCreateFunctionSQL(t.Context(), row)
	require.NoError(t, err)
	require.Equal(t, "CREATE AGGREGATE `mysum`(int) (sfunc = `db1`.`step`, stype = (BIGINT, VARCHAR(20)), "+
		"combinefunc = '+', finalfunc = `db1`.`fin`, initcond = (0, ''), "+
		"msfunc = '+', minvfunc = '-', mstype = BIGINT, minitcond = NULL)", got)
	cf, ok := reparse(t, got, "").(*tree.CreateFunction)
	require.True(t, ok)
	require.NotNil(t, cf.Aggregate)
	require.NotNil(t, cf.Aggregate.Moving)
}

func TestShowCreateRoutineSQLErrors(t *testing.T) {
	ctx := t.Context()
	_, err := ShowCreateFunctionSQL(ctx, FunctionCatalogRow{Name: "f", Args: "not json"})
	require.ErrorContains(t, err, "invalid arguments")
	_, err = ShowCreateFunctionSQL(ctx, FunctionCatalogRow{Name: "f", Args: "[]", Language: "cobol"})
	require.ErrorContains(t, err, "cobol")
	_, err = ShowCreateProcedureSQL(ctx, ProcedureCatalogRow{Name: "p", Args: "not json"})
	require.ErrorContains(t, err, "invalid arguments")
}

func TestShowCreateProcedureSQL(t *testing.T) {
	cp, ok := reparse(t, "create procedure p (in a int, out `unit price` varchar(10), inout `a``b` decimal(8,2)) 'begin set b = ''x''; end'", "").(*tree.CreateProcedure)
	require.True(t, ok)
	args := make([]tree.ProcedureArgForMarshal, len(cp.Args))
	for i, a := range cp.Args {
		decl := a.(*tree.ProcedureArgDecl)
		args[i] = tree.ProcedureArgForMarshal{ArgName: decl.GetName(tree.NewFmtCtx(dialect.MYSQL)), Name: decl.Name, Type: decl.Type.(*tree.T), InOutType: decl.InOutType}
	}
	argsJSON, err := json.Marshal(args)
	require.NoError(t, err)
	row := ProcedureCatalogRow{Name: "p", Args: string(argsJSON), Lang: "sql",
		Body: function.EncodeSQLJSONDecimalBody(function.EncodeSQLRadixBody(cp.Body, true), true)}
	got, err := ShowCreateProcedureSQL(t.Context(), row)
	require.NoError(t, err)
	require.Equal(t, "CREATE PROCEDURE `p`(IN `a` int, OUT `unit price` varchar(10), INOUT `a``b` decimal(8, 2)) LANGUAGE 'sql' 'begin set b = ''x''; end'", got)
	again, ok := reparse(t, got, "").(*tree.CreateProcedure)
	require.True(t, ok)
	require.Equal(t, cp.Body, again.Body)
	require.Len(t, again.Args, 3)
	for i, a := range again.Args {
		decl := a.(*tree.ProcedureArgDecl)
		require.Equal(t, args[i].ArgName, decl.GetName(tree.NewFmtCtx(dialect.MYSQL)))
		require.Equal(t, args[i].InOutType, decl.InOutType)
	}
}

// TestShowCreateFunctionQuotedArgs replays a function whose parameters need
// identifier quoting, next to an unnamed one: the catalog keeps names as the
// frontend writes them (unquoted), and SHOW CREATE must quote them back.
func TestShowCreateFunctionQuotedArgs(t *testing.T) {
	cf, ok := reparse(t, "create function f(`unit price` int, `a``b` int, int, `select` int) returns int language sql as 'select 1'", "").(*tree.CreateFunction)
	require.True(t, ok)
	args := make([]function.Arg, len(cf.Args))
	for i, a := range cf.Args {
		typ, err := GetFunctionArgTypeStrFromAst(a)
		require.NoError(t, err)
		args[i] = function.Arg{Name: a.GetName(tree.NewFmtCtx(dialect.MYSQL)), Type: typ}
	}
	require.Equal(t, []string{"unit price", "a`b", "", "select"}, []string{args[0].Name, args[1].Name, args[2].Name, args[3].Name})
	row := FunctionCatalogRow{Name: "f", Language: "sql", RetType: "int",
		Args: catalogArgs(t, args...), Body: function.EncodeSQLUdfBody("select 1")}
	got, err := ShowCreateFunctionSQL(t.Context(), row)
	require.NoError(t, err)
	require.Equal(t, "CREATE FUNCTION `f`(`unit price` int, `a``b` int, int, `select` int) RETURNS int LANGUAGE sql AS 'select 1'", got)
	again, ok := reparse(t, got, "").(*tree.CreateFunction)
	require.True(t, ok)
	require.Len(t, again.Args, len(args))
	for i, a := range again.Args {
		require.Equal(t, args[i].Name, a.GetName(tree.NewFmtCtx(dialect.MYSQL)))
	}
}

// pythonBody is the catalog body of a Python function taking a and
// returning values.
func pythonBody(t *testing.T, arg types.Type, values []function.ReturnValue) string {
	argType, err := function.NewPythonTypeDescriptor(arg)
	require.NoError(t, err)
	source := "def h(a):\n  return a, 'x'"
	body := function.PythonRoutineBody{
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		Handler:                 "h",
		Source:                  source,
		Mode:                    "SCALAR",
		NullPolicy:              udf.NullReturnNull,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest("h", source),
		EnvironmentDigest:       "env",
		SDKVersion:              udf.PythonSDKVersion,
		ArgTypes:                []function.PythonTypeDescriptor{argType},
	}
	require.NoError(t, body.SetReturnValues(values))
	b, err := json.Marshal(body)
	require.NoError(t, err)
	return string(b)
}

// typeAst is the parsed type of a column declared as typ.
func typeAst(t *testing.T, typ string) tree.ResolvableTypeReference {
	ct, ok := reparse(t, "create table x (c "+typ+")", "").(*tree.CreateTable)
	require.True(t, ok)
	return ct.Defs[0].(*tree.ColumnTableDef).Type
}
