// Copyright 2021 Matrix Origin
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

package mysql

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type sqlFormatCase struct {
	input  string
	output string
}

func mustParseStatement(t testing.TB, ctx context.Context, sql string) tree.Statement {
	t.Helper()
	stmt, err := ParseOne(ctx, sql, 1)
	if err != nil {
		t.Fatalf("parse %s failed with %v", sql, err)
	}
	return stmt
}

func formatsAs(input, output string) sqlFormatCase {
	return sqlFormatCase{input: input, output: output}
}

func roundTripSQL(input string) sqlFormatCase {
	return formatsAs(input, input)
}

func (tc sqlFormatCase) check(t *testing.T, lower int64, opts ...tree.FmtCtxOption) {
	t.Helper()
	stmt, err := ParseOne(t.Context(), tc.input, lower)
	if err != nil {
		t.Errorf("Parse(%q): %v", tc.input, err)
		return
	}
	defer stmt.Free()
	stmt.StmtKind()
	var got string
	if len(opts) == 0 {
		got = tree.String(stmt, dialect.MYSQL)
	} else {
		got = tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
	}
	if got != tc.output {
		t.Errorf("format %q: expected %q, got %q", tc.input, tc.output, got)
	}
}

func TestTransactionCompletionOptions(t *testing.T) {
	for _, verb := range []string{"commit", "rollback"} {
		for _, suffix := range []string{
			" and chain", " and chain no release", " and no chain",
			" and no chain release", " and no chain no release", " release", " no release",
		} {
			formatsAs(verb+" work"+suffix, verb+suffix).check(t, 1)
		}
		for _, suffix := range []string{" work work", " and chain release", " work and chain release", " release and chain"} {
			_, err := ParseOne(t.Context(), verb+suffix, 1)
			require.Error(t, err, verb+suffix)
		}
	}
}

func TestUseWithoutDatabase(t *testing.T) {
	formatsAs("use ", "use").check(t, 1)
}

func TestAlterConstraintDropIntent(t *testing.T) {
	for _, test := range []struct {
		clause string
		typ    tree.AlterTableDropType
	}{
		{"drop check ck", tree.AlterTableDropCheck},
		{"drop constraint ck", tree.AlterTableDropConstraint},
		{"drop foreign key ck", tree.AlterTableDropForeignKey},
	} {
		t.Run(test.clause, func(t *testing.T) {
			sql := "alter table t " + test.clause
			stmt := mustParseStatement(t, t.Context(), sql)
			defer stmt.Free()
			alter := stmt.(*tree.AlterTable)
			drop := alter.Options[0].(*tree.AlterOptionDrop)
			require.Equal(t, test.typ, drop.Typ)
			require.Equal(t, tree.Identifier("ck"), drop.Name)
			require.Equal(t, sql, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestDiagnosticCountAndLimitSyntax(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		want      string
		count     bool
		errors    bool
		hasLimit  bool
		wantError bool
	}{
		{name: "warning count", input: "show count(*) warnings", want: "show count(*) warnings", count: true},
		{name: "error count", input: "show count(*) errors", want: "show count(*) errors", count: true, errors: true},
		{name: "warning limit", input: "show warnings limit 2", want: "show warnings limit 2", hasLimit: true},
		{name: "error comma limit", input: "show errors limit 1, 2", want: "show errors limit 2 offset 1", hasLimit: true, errors: true},
		{name: "warning offset limit", input: "show warnings limit 2 offset 1", want: "show warnings limit 2 offset 1", hasLimit: true},
		{name: "count limit rejected", input: "show count(*) warnings limit 1", wantError: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), test.input, 1)
			if test.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, tree.String(stmt, dialect.MYSQL))

			switch stmt := stmt.(type) {
			case *tree.ShowWarnings:
				require.False(t, test.errors)
				require.Equal(t, test.count, stmt.Count)
				require.Equal(t, test.hasLimit, stmt.Limit != nil)
			case *tree.ShowErrors:
				require.True(t, test.errors)
				require.Equal(t, test.count, stmt.Count)
				require.Equal(t, test.hasLimit, stmt.Limit != nil)
			default:
				t.Fatalf("unexpected statement type %T", stmt)
			}
		})
	}
}

func TestShowGrantsForCurrentUser(t *testing.T) {
	tests := []struct {
		sql string
	}{
		{sql: "show grants for current_user"},
		{sql: "show grants for current_user()"},
	}

	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)

			grants, ok := stmt.(*tree.ShowGrants)
			require.True(t, ok)
			require.True(t, grants.CurrentUser)
			require.Empty(t, grants.Username)
			require.Empty(t, grants.Hostname)
			require.Equal(t, "show grants for current_user", tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestPythonFunctionOptions(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"create function py (x int) returns int language python as 'def py(ctx, x): return x' handler 'py' mode vector returns null on null input")
	defer stmt.Free()

	create, ok := stmt.(*tree.CreateFunction)
	require.True(t, ok)
	require.Equal(t, "VECTOR", create.Mode)
	require.Equal(t, "RETURNS_NULL_ON_NULL_INPUT", create.NullPolicy)
	require.NoError(t, create.Valid())
	require.Equal(t,
		"create function py (x int) returns int language python as 'def py(ctx, x): return x' handler 'py' mode vector returns null on null input",
		tree.String(stmt, dialect.MYSQL))

	reversed := mustParseStatement(t, context.Background(),
		"create function py (x int) returns int language python as 'def py(ctx, x): return x' handler 'py' returns null on null input mode scalar")
	defer reversed.Free()
	reversedCreate := reversed.(*tree.CreateFunction)
	require.Equal(t, "SCALAR", reversedCreate.Mode)
	require.Equal(t, "RETURNS_NULL_ON_NULL_INPUT", reversedCreate.NullPolicy)

	called := mustParseStatement(t, context.Background(),
		"create function py (x int) returns int language python as 'def py(ctx, x): return x' handler 'py' mode vector called on null input")
	defer called.Free()
	calledCreate := called.(*tree.CreateFunction)
	require.Equal(t, "VECTOR", calledCreate.Mode)
	require.Equal(t, "CALLED_ON_NULL_INPUT", calledCreate.NullPolicy)

	sqlOptions := mustParseStatement(t, context.Background(),
		"create function sql_fn (x int) returns int language sql as 'select $1' mode vector")
	defer sqlOptions.Free()
	require.ErrorContains(t, sqlOptions.(*tree.CreateFunction).Valid(), "require LANGUAGE PYTHON")
}

func TestCreateFunctionReturnsTable(t *testing.T) {
	sql := "create function db1.f (n int) returns table(a int, b varchar(10), c decimal(12,2)) language sql as 'select 1, 2, 3'"
	stmt := mustParseStatement(t, context.Background(), sql)
	defer stmt.Free()
	create := stmt.(*tree.CreateFunction)
	require.True(t, create.ReturnType.IsTable())
	require.Len(t, create.ReturnType.Columns, 3)
	require.Equal(t, tree.Identifier("b"), create.ReturnType.Columns[1].Name)
	require.NoError(t, create.Valid())
	formatted := tree.String(stmt, dialect.MYSQL)
	require.Equal(t, "create function db1.f (n int) returns table (a int, b varchar(10), c decimal(12, 2)) language sql as 'select 1, 2, 3'", formatted)
	reparsed := mustParseStatement(t, context.Background(), formatted)
	defer reparsed.Free()
	require.Equal(t, formatted, tree.String(reparsed, dialect.MYSQL))

	for _, tc := range []struct{ sql, err string }{
		{"create function f () returns table(a int, A int) language sql as 'select 1, 2'", "duplicate column name"},
		{"create function f () returns table(a int) language starlark as 'def main(): return 1'", "RETURNS TABLE with LANGUAGE starlark"},
	} {
		stmt := mustParseStatement(t, context.Background(), tc.sql)
		require.ErrorContains(t, stmt.(*tree.CreateFunction).Valid(), tc.err, tc.sql)
		stmt.Free()
	}
	_, err := ParseOne(context.Background(), "create function f () returns table() language sql as 'select 1'", 1)
	require.Error(t, err)

	// A table function call may name its database.
	call := mustParseStatement(t, context.Background(), "select * from db1.f(1, 2) t")
	defer call.Free()
	tf := call.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr).Left.(*tree.AliasedTableExpr).Expr.(*tree.TableFunction)
	require.Equal(t, "db1", tf.Database())
	require.Equal(t, "f", tf.Id())
	require.Equal(t, "select * from db1.f(1, 2) as t", tree.String(call, dialect.MYSQL))
}

func TestStarlarkFunctionLanguage(t *testing.T) {
	// LANGUAGE takes an identifier or a string, in any case.
	for _, lang := range []string{"starlark", "'starlark'", "'StarLark'", "STARLARK"} {
		stmt, err := ParseOne(context.Background(),
			"create function sl (x int) returns int language "+lang+" as 'def main(x): return x'", 1)
		require.NoError(t, err, lang)
		create := stmt.(*tree.CreateFunction)
		require.NoError(t, create.Valid(), lang)
		require.Equal(t, "starlark", create.Language, lang)
		require.Equal(t,
			"create function sl (x int) returns int language starlark as 'def main(x): return x'",
			tree.String(stmt, dialect.MYSQL))
		stmt.Free()
	}

	handler := mustParseStatement(t, context.Background(),
		"create function sl (x int) returns int language 'starlark' as 'def f(x): return x' handler 'f'")
	defer handler.Free()
	require.Equal(t, "f", handler.(*tree.CreateFunction).Handler)
	require.NoError(t, handler.(*tree.CreateFunction).Valid())

	imported := mustParseStatement(t, context.Background(),
		"create function sl (x int) returns int language starlark import 'lib.star'")
	defer imported.Free()
	require.Error(t, imported.(*tree.CreateFunction).Valid())

	// MODE VECTOR calls the handler once per batch; RETURNS NULL ON NULL
	// INPUT skips the rows with a NULL argument.
	vectorMode := mustParseStatement(t, context.Background(),
		"create function sl (x int) returns int language starlark as 'def main(n, x): return x' mode vector")
	defer vectorMode.Free()
	require.NoError(t, vectorMode.(*tree.CreateFunction).Valid())
	require.Equal(t, "VECTOR", vectorMode.(*tree.CreateFunction).Mode)
	require.Equal(t,
		"create function sl (x int) returns int language starlark as 'def main(n, x): return x' mode vector",
		tree.String(vectorMode, dialect.MYSQL))
	options := mustParseStatement(t, context.Background(),
		"create function sl (x int) returns int language starlark as 'def main(x): return x' returns null on null input")
	defer options.Free()
	require.NoError(t, options.(*tree.CreateFunction).Valid())
	require.Equal(t, "RETURNS_NULL_ON_NULL_INPUT", options.(*tree.CreateFunction).NullPolicy)

	// A quoted language other than starlark still reaches Valid's check.
	other := mustParseStatement(t, context.Background(),
		"create function sl (x int) returns int language 'lua' as 'x'")
	defer other.Free()
	require.Error(t, other.(*tree.CreateFunction).Valid())
}

func TestJqFunctionLanguage(t *testing.T) {
	for _, lang := range []string{"jq", "'jq'", "JQ", "'Jq'"} {
		stmt, err := ParseOne(context.Background(),
			"create function jf (doc json, k varchar(10)) returns json language "+lang+" as '.[$k]'", 1)
		require.NoError(t, err, lang)
		create := stmt.(*tree.CreateFunction)
		require.NoError(t, create.Valid(), lang)
		require.Equal(t, "jq", create.Language, lang)
		require.Equal(t,
			"create function jf (doc json, k varchar(10)) returns json language jq as '.[$k]'",
			tree.String(stmt, dialect.MYSQL))
		stmt.Free()
	}

	for _, bad := range []string{
		"create function jf (x int) returns int language jq as '.' handler 'main'",
		"create function jf (x int) returns int language jq import 'lib.jq'",
	} {
		stmt := mustParseStatement(t, context.Background(), bad)
		require.Error(t, stmt.(*tree.CreateFunction).Valid(), bad)
		stmt.Free()
	}

	vectorMode := mustParseStatement(t, context.Background(),
		"create function jf (x int) returns int language jq as '$x' mode vector")
	defer vectorMode.Free()
	require.NoError(t, vectorMode.(*tree.CreateFunction).Valid())
	require.Equal(t, "VECTOR", vectorMode.(*tree.CreateFunction).Mode)

	strict := mustParseStatement(t, context.Background(),
		"create function jf (x int) returns int language jq as '.' returns null on null input")
	defer strict.Free()
	require.NoError(t, strict.(*tree.CreateFunction).Valid())
}

// TestNativeFunctionLanguage: LANGUAGE C and LIB take AS and a HANDLER, a
// MODE and a NULL policy, in MO's form.
func TestNativeFunctionLanguage(t *testing.T) {
	for _, sql := range []string{
		"create function f (a bigint, b bigint) returns bigint language lib as 'udf/add.so' handler 'add_two_ints' returns null on null input",
		"create function f (a bigint, b bigint) returns bigint language c as 'int64_t f(int64_t a, int64_t b) { return a + b; }' handler 'f' mode vector",
		"create function f (a bigint) returns bigint language 'C' as 'x' handler 'f' mode scalar called on null input",
	} {
		stmt := mustParseStatement(t, context.Background(), sql)
		require.NoError(t, stmt.(*tree.CreateFunction).Valid(), sql)
		stmt.Free()
	}
	for _, bad := range []string{
		"create function f (a bigint) returns bigint language c as 'x'",
		"create function f (a bigint) returns bigint language lib import 'x.so' handler 'f'",
	} {
		stmt := mustParseStatement(t, context.Background(), bad)
		require.Error(t, stmt.(*tree.CreateFunction).Valid(), bad)
		stmt.Free()
	}
}

func TestPythonOptionKeywordsPreserveBareIdentifiers(t *testing.T) {
	for _, name := range []string{"CaLLeD", "InPuT", "ScaLaR", "VecToR"} {
		wantName := strings.ToLower(name)
		t.Run("function/"+name, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), "select "+name+"(1)")
			defer stmt.Free()
			fn := firstSelectExpr(t, stmt).(*tree.FuncExpr)
			require.Equal(t, wantName, fn.FuncName.Compare())
			require.Len(t, fn.Exprs, 1)
			require.Equal(t, "1", tree.String(fn.Exprs[0], dialect.MYSQL))
		})
		t.Run("create role/"+name, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), "create role "+name)
			defer stmt.Free()
			roles := stmt.(*tree.CreateRole).Roles
			require.Len(t, roles, 1)
			require.Equal(t, wantName, roles[0].UserName)
		})
		t.Run("set role/"+name, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), "set role "+name)
			defer stmt.Free()
			require.Equal(t, wantName, stmt.(*tree.SetRole).Role.UserName)
		})
		t.Run("iceberg ref/"+name, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), "select * from t for iceberg ref "+name)
			defer stmt.Free()
			join := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr)
			table := join.Left.(*tree.AliasedTableExpr).Expr.(*tree.TableName)
			require.NotNil(t, table.IcebergRef)
			require.Equal(t, tree.IcebergRefNamedRef, table.IcebergRef.Type)
			require.Equal(t, tree.Identifier(name), table.IcebergRef.RefName)
		})
	}
}

func TestPythonFunctionImportIsRejectedBeforeExecution(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"create function py (x int) returns int language python import 'udf.py' handler 'py'")
	defer stmt.Free()

	create, ok := stmt.(*tree.CreateFunction)
	require.True(t, ok)
	require.True(t, create.Import)
	require.ErrorContains(t, create.Valid(), "immutable artifact catalog")
}

func TestCreateTablePreservesIndexIdentifierCase(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"create table t (id int, v varchar(20), key MixedCaseIdx(v), unique key `UniQue_Mix`(id))")

	createStmt, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)

	var names []string
	for _, def := range createStmt.Defs {
		switch index := def.(type) {
		case *tree.Index:
			names = append(names, index.Name)
		case *tree.UniqueIndex:
			names = append(names, index.GetIndexName())
		}
	}

	require.Equal(t, []string{"MixedCaseIdx", "UniQue_Mix"}, names)
}

// TestUniqueConstraintSymbolPreservesIdentifierCase pins the mixed-case
// residual of issue #31659: an explicit "CONSTRAINT `Uq_MiXeD` UNIQUE"
// symbol keeps its declared spelling through the real parser, byte-equal
// to the equivalent "UNIQUE KEY `Uq_MiXeD`(k)" name, including quoted
// Unicode and embedded-backtick spellings, for CREATE and ALTER ADD.
// Primary-key, foreign-key and check symbols intentionally keep their
// legacy case-normalized form; their name lookup and duplicate rejection
// consumers are unchanged by this fix and the pins below guard that scope.
func TestUniqueConstraintSymbolPreservesIdentifierCase(t *testing.T) {
	symbolIndex := func(sql string) *tree.UniqueIndex {
		stmt := mustParseStatement(t, context.Background(), sql)
		// Root finding: the AST nodes belong to the owning test's lifetime.
		// A helper-local defer Free scrubbed the pooled nodes before the
		// caller's assertions; returning them unleased would leak pool
		// objects. Free exactly when the owning test finishes.
		t.Cleanup(stmt.Free)
		var found *tree.UniqueIndex
		for _, def := range stmt.(*tree.CreateTable).Defs {
			if u, ok := def.(*tree.UniqueIndex); ok {
				found = u
			}
		}
		require.NotNil(t, found)
		return found
	}

	symbol := symbolIndex(
		"create table symbol_case (id int primary key, k int, constraint `Uq_MiXeD` unique(k))")
	require.Equal(t, "Uq_MiXeD", symbol.GetIndexName())

	explicit := symbolIndex(
		"create table explicit_case (id int primary key, k int, unique key `Uq_MiXeD`(k))")
	require.Equal(t, explicit.GetIndexName(), symbol.GetIndexName())

	unicodeSymbol := symbolIndex(
		"create table unicode_case (id int primary key, k int, constraint `MiXeD_πανα` unique(k))")
	unicodeControl := symbolIndex(
		"create table unicode_control (id int primary key, k int, unique key `MiXeD_πανα`(k))")
	require.Equal(t, unicodeControl.GetIndexName(), unicodeSymbol.GetIndexName())

	embedded := symbolIndex(
		"create table embedded_case (id int primary key, k int, constraint `a``b` unique(k))")
	embeddedControl := symbolIndex(
		"create table embedded_control (id int primary key, k int, unique key `a``b`(k))")
	require.Equal(t, embeddedControl.GetIndexName(), embedded.GetIndexName())

	// ALTER ADD CONSTRAINT goes through the same constraint_keyword owner.
	alter := mustParseStatement(t, context.Background(),
		"alter table t add constraint `AlTeR_MiXeD` unique(k)")
	defer alter.Free()
	var added *tree.UniqueIndex
	for _, opt := range alter.(*tree.AlterTable).Options {
		switch o := opt.(type) {
		case *tree.AlterOptionAdd:
			if u, ok := o.Def.(*tree.UniqueIndex); ok {
				added = u
			}
		}
	}
	require.NotNil(t, added)
	require.Equal(t, "AlTeR_MiXeD", added.GetIndexName())

	// Scope guard: PK/FK/CHECK symbols keep their legacy case-normalized
	// form, so their name lookup, duplicate rejection and drop behavior
	// are untouched by the UNIQUE-symbol fix above.
	stmt := mustParseStatement(t, context.Background(),
		"create table pins (id int, k int, "+
			"constraint `Pk_MiXeD` primary key (id), "+
			"constraint `Fk_MiXeD` foreign key (k) references p(k), "+
			"constraint `Ck_MiXeD` check (k > 0))")
	defer stmt.Free()
	primaryKey := ""
	foreignKey := ""
	checkKey := ""
	for _, def := range stmt.(*tree.CreateTable).Defs {
		switch v := def.(type) {
		case *tree.PrimaryKeyIndex:
			primaryKey = v.ConstraintSymbol
		case *tree.ForeignKey:
			foreignKey = v.ConstraintSymbol
		case *tree.CheckIndex:
			checkKey = v.ConstraintSymbol
		}
	}
	require.Equal(t, "pk_mixed", primaryKey)
	require.Equal(t, "fk_mixed", foreignKey)
	require.Equal(t, "ck_mixed", checkKey)
}

func TestConfigIsNonReservedIdentifier(t *testing.T) {
	_, err := ParseOne(context.Background(), "CREATE TABLE config ("+
		"`key` VARCHAR(255) PRIMARY KEY,"+
		"value TEXT NOT NULL DEFAULT (''),"+
		"ctime TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"+
		"mtime TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"+
		")", 1)
	require.NoError(t, err)

	mustParseStatement(t, context.Background(), "create table t (config int)")
	mustParseStatement(t, context.Background(), "show config")
	mustParseStatement(t, context.Background(), "alter account config set MYSQL_COMPATIBILITY_MODE a = 1")
	mustParseStatement(t, context.Background(), "alter account config tenant1 set MYSQL_COMPATIBILITY_MODE = '1'")
	mustParseStatement(t, context.Background(), "create account config admin_name = admin identified by 'Passw0rd'")
	mustParseStatement(t, context.Background(), "alter account config suspend")
	mustParseStatement(t, context.Background(), "select account config from t")
}

func TestSubscriptionAliases(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		aliases []string
	}{
		{"explicit", "select c_sub as subscription from dmz_org", []string{"subscription"}},
		{"implicit", "select c_sub subscription from dmz_org", []string{"subscription"}},
		{"mixed case", "select c_sub as SuBsCrIpTiOn from dmz_org", []string{"SuBsCrIpTiOn"}},
		{"quoted control", "select c_sub as `subscription` from dmz_org", []string{"subscription"}},
		{"plural control", "select c_sub as subscriptions from dmz_org", []string{"subscriptions"}},
		{"native projection", "select coalesce(c_authconfig,JSON_UNQUOTE('{}')) as authconfig, coalesce(c_sub,JSON_UNQUOTE('{}')) as subscription from dmz_org", []string{"authconfig", "subscription"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), tt.sql)
			t.Cleanup(stmt.Free)
			require.IsType(t, &tree.Select{}, stmt)
			clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
			require.Len(t, clause.Exprs, len(tt.aliases))
			for i, alias := range tt.aliases {
				require.Equal(t, alias, clause.Exprs[i].As.Origin())
			}
			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString())
			roundTrip := mustParseStatement(t, context.Background(), formatted)
			t.Cleanup(roundTrip.Free)
			require.Equal(t, formatted, tree.StringWithOpts(roundTrip, dialect.MYSQL, tree.WithSingleQuoteString()))
		})
	}
}

func TestSubscriptionIdentifiers(t *testing.T) {
	for _, input := range []string{
		"create database subscription",
		"create table subscription (subscription int)",
		"select subscription.subscription from subscription as subscription",
	} {
		t.Run(input, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), input)
			t.Cleanup(stmt.Free)
			require.Equal(t, input, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestSubscriptionCommands(t *testing.T) {
	tests := []struct {
		sql  string
		want tree.Statement
	}{
		{"show ccpr subscription 'task-1'", &tree.ShowCcprSubscriptions{TaskId: "task-1"}},
		{"show ccpr subscriptions", &tree.ShowCcprSubscriptions{}},
		{"drop ccpr subscription if exists 'task-1'", &tree.DropCcprSubscription{TaskID: "task-1", IfExists: true}},
		{"pause ccpr subscription 'task-1'", &tree.PauseCcprSubscription{TaskID: "task-1"}},
		{"resume ccpr subscription 'task-1'", &tree.ResumeCcprSubscription{TaskID: "task-1"}},
		{"show subscriptions", &tree.ShowSubscriptions{}},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), tt.sql)
			t.Cleanup(stmt.Free)
			require.Equal(t, tt.want, stmt)
		})
	}
	for _, input := range []string{
		"show ccpr subscription", "drop ccpr subscription",
		"pause ccpr subscription", "resume ccpr subscription",
	} {
		t.Run(input, func(t *testing.T) {
			_, err := ParseOne(context.Background(), input, 1)
			require.Error(t, err)
		})
	}
}

func TestCreateTablePreservesIndexIdentifierCaseWithTypeOption(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"create table t (v varchar(20), key TypeOptionIdx type btree(v))")

	createStmt, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)

	index, ok := createStmt.Defs[1].(*tree.Index)
	require.True(t, ok)
	require.Equal(t, "TypeOptionIdx", index.Name)
}

func TestCreateIndexPreservesIndexIdentifierCase(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"create index MixedCaseIdx on t(v)")

	createStmt, ok := stmt.(*tree.CreateIndex)
	require.True(t, ok)
	require.Equal(t, tree.Identifier("MixedCaseIdx"), createStmt.Name)
}

func TestCreateIndexUsingSuffix(t *testing.T) {
	cases := []struct {
		sql     string
		typ     tree.IndexType
		comment string
	}{
		{"create index idx on t(v) using btree", tree.INDEX_TYPE_BTREE, ""},
		{"create index idx using hash on t(v) using btree comment 'tail'", tree.INDEX_TYPE_BTREE, "tail"},
		{"create index idx using hash on t(v) comment 'tail' using btree", tree.INDEX_TYPE_BTREE, "tail"},
		{"create index idx using btree on t(v)", tree.INDEX_TYPE_BTREE, ""},
		{"create index idx on t(v)", tree.INDEX_TYPE_INVALID, ""},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), tc.sql)
			createStmt, ok := stmt.(*tree.CreateIndex)
			require.True(t, ok)
			require.Equal(t, tc.typ, createStmt.IndexOption.IType)
			require.Equal(t, tc.comment, createStmt.IndexOption.Comment)

			// IndexOption formatting currently emits COMMENT values without SQL
			// quotes, so keep the AST round-trip assertion to representable cases.
			if tc.comment != "" {
				return
			}
			formatted := tree.String(stmt, dialect.MYSQL)
			roundTripped := mustParseStatement(t, context.Background(), formatted)
			roundTrippedCreate, ok := roundTripped.(*tree.CreateIndex)
			require.True(t, ok)
			require.Equal(t, tc.typ, roundTrippedCreate.IndexOption.IType)
			require.Equal(t, tc.comment, roundTrippedCreate.IndexOption.Comment)
		})
	}
}

func TestForeignKeyNameRemainsCaseInsensitive(t *testing.T) {
	stmt, err := ParseOne(context.Background(),
		"create table t (id int, parent_id int, foreign key MixedFK(parent_id) references t(id))", 1)
	require.NoError(t, err)

	createStmt, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	foreignKey, ok := createStmt.Defs[2].(*tree.ForeignKey)
	require.True(t, ok)
	require.Equal(t, "mixedfk", foreignKey.Name)

	stmt = mustParseStatement(t, context.Background(),
		"alter table t drop foreign key MixedFK")

	alterStmt, ok := stmt.(*tree.AlterTable)
	require.True(t, ok)
	drop, ok := alterStmt.Options[0].(*tree.AlterOptionDrop)
	require.True(t, ok)
	require.Equal(t, tree.Identifier("mixedfk"), drop.Name)
}

func TestSetNamesAssignmentKind(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		setNames bool
		system   bool
	}{
		{name: "set names syntax", sql: "set names 'utf8mb4'", setNames: true},
		{name: "reserved user variable", sql: "set @names = 'utf8mb4'"},
		{name: "optimizer hints system variable", sql: "set optimizer_hints = ''", system: true},
		{name: "optimizer hints user variable", sql: "set @optimizer_hints = ''"},
		{name: "clear privilege cache system variable", sql: "set clear_privilege_cache = 1", system: true},
		{name: "clear privilege cache user variable", sql: "set @clear_privilege_cache = 1"},
		{name: "enable privilege cache system variable", sql: "set enable_privilege_cache = 1", system: true},
		{name: "enable privilege cache user variable", sql: "set @enable_privilege_cache = 1"},
		{name: "runtime filter limit system variable", sql: "set runtime_filter_limit_in = 1", system: true},
		{name: "runtime filter limit user variable", sql: "set @runtime_filter_limit_in = 1"},
		{name: "runtime filter bloom system variable", sql: "set runtime_filter_limit_bloom_filter = 1", system: true},
		{name: "runtime filter bloom user variable", sql: "set @runtime_filter_limit_bloom_filter = 1"},
		{name: "disable aggregate statement system variable", sql: "set disable_agg_statement = 1", system: true},
		{name: "disable aggregate statement user variable", sql: "set @disable_agg_statement = 1"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			setVar, ok := stmt.(*tree.SetVar)
			require.True(t, ok)
			require.Len(t, setVar.Assignments, 1)
			require.Equal(t, test.setNames, setVar.Assignments[0].SetNames)
			require.Equal(t, test.system, setVar.Assignments[0].System)
		})
	}
}

func TestSetTransactionScope(t *testing.T) {
	tests := []struct {
		sql   string
		scope tree.TransactionScope
	}{
		{sql: "set transaction isolation level read committed", scope: tree.TransactionScopeNext},
		{sql: "set session transaction isolation level read committed", scope: tree.TransactionScopeSession},
		{sql: "set global transaction isolation level read committed", scope: tree.TransactionScopeGlobal},
	}

	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			setTxn, ok := stmt.(*tree.SetTransaction)
			require.True(t, ok)
			require.Equal(t, test.scope, setTxn.Scope)
		})
	}
}

func TestSetTransactionIsolationVariableScope(t *testing.T) {
	tests := []struct {
		sql   string
		scope tree.TransactionScope
	}{
		{sql: "set transaction_isolation = 'READ-COMMITTED'", scope: tree.TransactionScopeSession},
		{sql: "set session transaction_isolation = 'READ-COMMITTED'", scope: tree.TransactionScopeSession},
		{sql: "set local transaction_isolation = 'READ-COMMITTED'", scope: tree.TransactionScopeSession},
		{sql: "set global transaction_isolation = 'READ-COMMITTED'", scope: tree.TransactionScopeGlobal},
		{sql: "set @@transaction_isolation = 'READ-COMMITTED'", scope: tree.TransactionScopeNext},
		{sql: "set @@session.transaction_isolation = 'READ-COMMITTED'", scope: tree.TransactionScopeSession},
		{sql: "set @@global.transaction_isolation = 'READ-COMMITTED'", scope: tree.TransactionScopeGlobal},
	}

	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			setVar, ok := stmt.(*tree.SetVar)
			require.True(t, ok)
			require.Len(t, setVar.Assignments, 1)
			require.Equal(t, test.scope, setVar.Assignments[0].TxnScope)
		})
	}
}

func TestDropFunctionIfExists(t *testing.T) {
	tests := []struct {
		sql      string
		ifExists bool
	}{
		{sql: "drop function f_lookup (int)"},
		{sql: "drop function if exists f_lookup (p_id int)", ifExists: true},
	}

	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			drop, ok := stmt.(*tree.DropFunction)
			require.True(t, ok)
			require.Equal(t, test.ifExists, drop.IfExists)
			require.Equal(t, test.sql, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestGroupingAcceptsExpressions(t *testing.T) {
	const sql = "select grouping(year(o.order_date), c.city) from orders as o, customers as c group by year(o.order_date), c.city with rollup"
	const formatted = "select grouping(year(o.order_date), c.city) from orders as o cross join customers as c group by year(o.order_date), c.city with rollup"

	stmt := mustParseStatement(t, context.Background(), sql)
	defer stmt.Free()

	require.Equal(t, formatted, tree.String(stmt, dialect.MYSQL))
}

func TestInsertColumnQualification(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		numParts int
	}{
		{
			name:     "unqualified",
			sql:      "insert into db1.t1 (id, value) values (1, 10)",
			numParts: 1,
		},
		{
			name:     "table qualified",
			sql:      "insert into db1.t1 (t1.id, t1.value) values (1, 10)",
			numParts: 2,
		},
		{
			name:     "database and table qualified",
			sql:      "insert into db1.t1 (db1.t1.id, db1.t1.value) values (1, 10)",
			numParts: 3,
		},
		{
			name:     "quoted database and table qualified",
			sql:      "insert into `db1`.`t1` (`db1`.`t1`.`id`, `db1`.`t1`.`value`) values (1, 10)",
			numParts: 3,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			insert, ok := stmt.(*tree.Insert)
			require.True(t, ok)
			require.Equal(t, tree.Identifier("db1"), insert.TargetDatabaseName)
			require.Equal(t, tree.Identifier("t1"), insert.TargetTableName)
			require.Equal(t, tree.IdentifierList{"id", "value"}, insert.Columns)
			require.Len(t, insert.ColumnNames, 2)
			for _, columnName := range insert.ColumnNames {
				require.Equal(t, test.numParts, columnName.NumParts)
			}

			formatted := tree.String(stmt, dialect.MYSQL)
			roundTripped := mustParseStatement(t, context.Background(), formatted)
			defer roundTripped.Free()

			roundTripInsert, ok := roundTripped.(*tree.Insert)
			require.True(t, ok)
			require.Equal(t, insert.Columns, roundTripInsert.Columns)
			require.Equal(t, formatted, tree.String(roundTripped, dialect.MYSQL))
		})
	}

	caseSensitive, err := ParseOne(context.Background(),
		"insert into CaseMode.T (CaseMode.T.id) values (1)", 0)
	require.NoError(t, err)
	defer caseSensitive.Free()
	caseSensitiveInsert := caseSensitive.(*tree.Insert)
	require.Equal(t, tree.Identifier("CaseMode"), caseSensitiveInsert.TargetDatabaseName)
	require.Equal(t, tree.Identifier("T"), caseSensitiveInsert.TargetTableName)
	require.Equal(t, "CaseMode", caseSensitiveInsert.ColumnNames[0].DbName())
	require.Equal(t, "T", caseSensitiveInsert.ColumnNames[0].TblName())

	_, err = ParseOne(context.Background(),
		"insert into db1.t1 (catalog.db1.t1.id) values (1)", 1)
	require.Error(t, err)
}

func TestQualifiedInsertColumnsDoNotExpandSharedConsumers(t *testing.T) {
	stmt, err := ParseOne(context.Background(),
		"insert into t(id, v) values (1, 2) on duplicate key update v = values(other.wrong.v)", 1)
	require.NoError(t, err)
	defer stmt.Free()

	insert := stmt.(*tree.Insert)
	valuesCall := insert.OnDuplicateUpdate[0].Expr.(*tree.FuncExpr)
	valuesColumn := valuesCall.Exprs[0].(*tree.UnresolvedName)
	require.Equal(t, 3, valuesColumn.NumParts)
	require.Equal(t, "other", valuesColumn.DbNameOrigin())
	require.Equal(t, "wrong", valuesColumn.TblNameOrigin())
	require.Equal(t, "v", valuesColumn.ColNameOrigin())

	mustParseStatement(t, context.Background(),
		"merge into target t using source s on t.id = s.id when not matched then insert (id, v) values (s.id, s.v)")

	merge := mustParseStatement(t, context.Background(),
		"merge into target t using source s on t.id = s.id when not matched then insert (t.id, t.v) values (s.id, s.v)")
	require.Contains(t, tree.String(merge, dialect.MYSQL), "insert (id, v)")

	_, err = ParseOne(context.Background(),
		"merge into target t using source s on t.id = s.id when not matched then insert (other.wrong.id, v) values (s.id, s.v)", 1)
	require.Error(t, err)
}

func TestInsertIgnoreAndOnDuplicateUpdateAreIndependent(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		wantIgnore bool
		wantUpdate int
	}{
		{
			name:       "plain ignore",
			sql:        "insert ignore into t values (1)",
			wantIgnore: true,
		},
		{
			name:       "ignore with update",
			sql:        "insert ignore into t (id, v) values (1, 2) on duplicate key update v = values(v), v = v + 1",
			wantIgnore: true,
			wantUpdate: 2,
		},
		{
			name:       "legacy duplicate ignore",
			sql:        "insert into t values (1) on duplicate key ignore",
			wantIgnore: true,
		},
		{
			name:       "combined duplicate ignore",
			sql:        "insert ignore into t values (1) on duplicate key ignore",
			wantIgnore: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			insert, ok := stmt.(*tree.Insert)
			require.True(t, ok)
			require.Equal(t, test.wantIgnore, insert.IsIgnore())
			require.Len(t, insert.GetOnDuplicateUpdate(), test.wantUpdate)
			if test.wantUpdate > 0 {
				// Keep duplicate assignment targets as an ordered stream.
				require.Equal(t, "v", insert.GetOnDuplicateUpdate()[0].Names[0].ColName())
				require.Equal(t, "v", insert.GetOnDuplicateUpdate()[1].Names[0].ColName())
			}

			formatted := tree.String(stmt, dialect.MYSQL)
			roundTripped := mustParseStatement(t, context.Background(), formatted)
			defer roundTripped.Free()
			roundTripInsert, ok := roundTripped.(*tree.Insert)
			require.True(t, ok)
			require.Equal(t, insert.IsIgnore(), roundTripInsert.IsIgnore())
			require.Len(t, roundTripInsert.GetOnDuplicateUpdate(), test.wantUpdate)
			require.Equal(t, formatted, tree.String(roundTripped, dialect.MYSQL))
		})
	}
}

func TestQuantifiedTableSubqueryParse(t *testing.T) {
	tests := []struct {
		sql  string
		want string
	}{
		{
			sql:  "select 1 where 1 = any (table tv)",
			want: "select * from tv",
		},
		{
			sql:  "select 1 where 1 = any (table tv order by v desc limit 1)",
			want: "select * from tv order by v desc limit 1",
		},
	}

	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			selectStmt := stmt.(*tree.Select)
			where := selectStmt.Select.(*tree.SelectClause).Where
			comparison := where.Expr.(*tree.ComparisonExpr)
			subquery := comparison.Right.(*tree.Subquery)
			parenSelect := subquery.Select.(*tree.ParenSelect)

			require.Equal(t, test.want, tree.String(parenSelect.Select, dialect.MYSQL))
		})
	}
}

func TestSelectSharedLockParse(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "for share",
			sql:  "SELECT id FROM t WHERE id = '1' FOR SHARE",
			want: "select id from t where id = 1 for share",
		},
		{
			name: "lock in share mode",
			sql:  "SELECT id FROM t WHERE id = '1' LOCK IN SHARE MODE",
			want: "select id from t where id = 1 for share",
		},
		{
			name: "for update nowait",
			sql:  "SELECT id FROM t WHERE id = '1' FOR UPDATE NOWAIT",
			want: "select id from t where id = 1 for update nowait",
		},
		{
			name: "for share nowait",
			sql:  "SELECT id FROM t WHERE id = '1' FOR SHARE NOWAIT",
			want: "select id from t where id = 1 for share nowait",
		},
		{
			name: "for share skip locked",
			sql:  "SELECT id FROM t WHERE id = '1' FOR SHARE SKIP LOCKED",
			want: "select id from t where id = 1 for share skip locked",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			selectStmt, ok := stmt.(*tree.Select)
			require.True(t, ok)
			require.NotNil(t, selectStmt.SelectLockInfo)
			switch test.name {
			case "for update nowait":
				require.Equal(t, tree.SelectLockForUpdateNoWait, selectStmt.SelectLockInfo.LockType)
			case "for share nowait":
				require.Equal(t, tree.SelectLockForShareNoWait, selectStmt.SelectLockInfo.LockType)
			case "for share skip locked":
				require.Equal(t, tree.SelectLockForShareSkipLocked, selectStmt.SelectLockInfo.LockType)
			default:
				require.Equal(t, tree.SelectLockForShare, selectStmt.SelectLockInfo.LockType)
			}
			require.Equal(t, test.want, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestSelectLockContextualNoWait(t *testing.T) {
	for _, mode := range []string{"UPDATE", "SHARE"} {
		for _, word := range []string{"nowait", "nOwAiT", "/*! nowait */", "/*! nowait */ /* tail */"} {
			sql := "SELECT id FROM t FOR " + mode + " /* option */ " + word
			stmt := mustParseStatement(t, context.Background(), sql)
			require.Equal(t, "select id from t for "+strings.ToLower(mode)+" nowait", tree.String(stmt, dialect.MYSQL))
			stmt.Free()
		}
		for _, word := range []string{"other", "nowaits", "`nowait`", "'nowait'"} {
			sql := "SELECT id FROM t FOR " + mode + " " + word
			stmt, err := ParseOne(context.Background(), sql, 1)
			if stmt != nil {
				stmt.Free()
			}
			require.Error(t, err, sql)
		}
	}
}

func TestSelectLockContextualSkipLocked(t *testing.T) {
	for _, word := range []string{"locked", "lOcKeD", "/*! locked */"} {
		sql := "SELECT id FROM t FOR SHARE SKIP /* option */ " + word
		stmt := mustParseStatement(t, context.Background(), sql)
		require.Equal(t, tree.SelectLockForShareSkipLocked, stmt.(*tree.Select).SelectLockInfo.LockType)
		stmt.Free()
	}
	for _, word := range []string{"", "other", "lockeds", "`locked`", "'locked'"} {
		sql := "SELECT id FROM t FOR SHARE SKIP " + word
		stmt, err := ParseOne(context.Background(), sql, 1)
		if stmt != nil {
			stmt.Free()
		}
		require.Error(t, err, sql)
	}
}

func TestSelectLockModifiersRemainUsableAsIdentifiers(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(), "SELECT nowait, locked, t.nowait, t.locked FROM t")
	defer stmt.Free()
	require.Equal(t, "select nowait, locked, t.nowait, t.locked from t", tree.String(stmt, dialect.MYSQL))
}

func TestSelectLockRejectsUnsupportedOrConflictingModifiers(t *testing.T) {
	for _, sql := range []string{
		"SELECT id FROM t FOR UPDATE SKIP LOCKED",
		"SELECT id FROM t FOR UPDATE NOWAIT NOWAIT",
		"SELECT id FROM t FOR SHARE NOWAIT SKIP LOCKED",
		"SELECT id FROM t FOR SHARE SKIP LOCKED NOWAIT",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			if stmt != nil {
				stmt.Free()
			}
			require.Error(t, err)
		})
	}
}

func TestSQLModeParserModes(t *testing.T) {
	t.Run("ansi quotes changes double quoted token from string to identifier", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(context.Background(), `select "abc"`, 1, "")
		require.NoError(t, err)
		defer stmt.Free()
		require.IsType(t, &tree.NumVal{}, firstSelectExpr(t, stmt))

		stmt, err = ParseOneWithSQLMode(context.Background(), `select "abc"`, 1, "ANSI_QUOTES")
		require.NoError(t, err)
		defer stmt.Free()
		name, ok := firstSelectExpr(t, stmt).(*tree.UnresolvedName)
		require.True(t, ok)
		require.Equal(t, "abc", name.ColName())
	})

	t.Run("pipes default to logical or unless PIPES_AS_CONCAT is set", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(context.Background(), `select 'a'||'b'`, 1, "")
		require.NoError(t, err)
		defer stmt.Free()
		require.IsType(t, &tree.OrExpr{}, firstSelectExpr(t, stmt))

		stmt, err = ParseOneWithSQLMode(context.Background(), `select 'a'||'b'`, 1, "PIPES_AS_CONCAT")
		require.NoError(t, err)
		defer stmt.Free()
		fn, ok := firstSelectExpr(t, stmt).(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "concat", fn.Func.FunctionReference.(*tree.UnresolvedName).ColName())
	})

	t.Run("default pipes preserve logical OR precedence in comparisons", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(context.Background(), `select id < 4 || id > 5`, 1, "")
		require.NoError(t, err)
		defer stmt.Free()

		orExpr, ok := firstSelectExpr(t, stmt).(*tree.OrExpr)
		require.True(t, ok)
		_, ok = orExpr.Left.(*tree.ComparisonExpr)
		require.True(t, ok)
		_, ok = orExpr.Right.(*tree.ComparisonExpr)
		require.True(t, ok)
	})

	t.Run("PIPES_AS_CONCAT has concat precedence, not or precedence", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(context.Background(), `select true or 'a'||'b'`, 1, "PIPES_AS_CONCAT")
		require.NoError(t, err)
		defer stmt.Free()

		orExpr, ok := firstSelectExpr(t, stmt).(*tree.OrExpr)
		require.True(t, ok)
		fn, ok := orExpr.Right.(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "concat", fn.Func.FunctionReference.(*tree.UnresolvedName).ColName())
	})

	t.Run("PIPES_AS_CONCAT binds between bit xor and unary", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(context.Background(), `select 1^2||-3`, 1, "PIPES_AS_CONCAT")
		require.NoError(t, err)
		defer stmt.Free()

		xorExpr, ok := firstSelectExpr(t, stmt).(*tree.BinaryExpr)
		require.True(t, ok)
		require.Equal(t, tree.BIT_XOR, xorExpr.Op)
		fn, ok := xorExpr.Right.(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "concat", fn.Func.FunctionReference.(*tree.UnresolvedName).ColName())
		require.Len(t, fn.Exprs, 2)
		_, ok = fn.Exprs[1].(*tree.UnaryExpr)
		require.True(t, ok)
	})

	t.Run("PIPES_AS_CONCAT works as an unparenthesized LIKE pattern", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(
			context.Background(),
			`select 'Jack' like '%'||?||'%'`,
			1,
			"PIPES_AS_CONCAT",
		)
		require.NoError(t, err)
		defer stmt.Free()

		likeExpr, ok := firstSelectExpr(t, stmt).(*tree.ComparisonExpr)
		require.True(t, ok)
		require.Equal(t, tree.LIKE, likeExpr.Op)
		outerConcat, ok := likeExpr.Right.(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "concat", outerConcat.Func.FunctionReference.(*tree.UnresolvedName).ColName())
		require.Len(t, outerConcat.Exprs, 2)
		innerConcat, ok := outerConcat.Exprs[0].(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "concat", innerConcat.Func.FunctionReference.(*tree.UnresolvedName).ColName())
		require.Len(t, innerConcat.Exprs, 2)
		require.IsType(t, &tree.ParamExpr{}, innerConcat.Exprs[1])
	})

	t.Run("session parser mode does not inject PIPES_AS_CONCAT", func(t *testing.T) {
		sqlMode := SessionSQLModeForParser("ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION,NO_ZERO_DATE,NO_ZERO_IN_DATE,ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES")
		require.NotContains(t, sqlMode, "PIPES_AS_CONCAT")

		stmt, err := ParseOneWithSQLMode(context.Background(), `select 'a'||'b'`, 1, sqlMode)
		require.NoError(t, err)
		defer stmt.Free()
		orExpr, ok := firstSelectExpr(t, stmt).(*tree.OrExpr)
		require.True(t, ok)
		require.NotNil(t, orExpr.Left)
		require.NotNil(t, orExpr.Right)
	})

	t.Run("NO_BACKSLASH_ESCAPES keeps backslash as ordinary character", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(context.Background(), `select 'a\nb'`, 1, "")
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, "a\nb", firstSelectExpr(t, stmt).(*tree.NumVal).String())

		stmt, err = ParseOneWithSQLMode(context.Background(), `select 'a\nb'`, 1, "NO_BACKSLASH_ESCAPES")
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, `a\nb`, firstSelectExpr(t, stmt).(*tree.NumVal).String())
	})

	t.Run("REAL_AS_FLOAT changes REAL column type", func(t *testing.T) {
		stmt, err := ParseOneWithSQLMode(context.Background(), `create table t (r real)`, 1, "")
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, uint32(defines.MYSQL_TYPE_DOUBLE), firstColumnType(t, stmt).Oid)
		require.Equal(t, int32(64), firstColumnType(t, stmt).Width)

		stmt, err = ParseOneWithSQLMode(context.Background(), `create table t (r real)`, 1, "REAL_AS_FLOAT")
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, uint32(defines.MYSQL_TYPE_FLOAT), firstColumnType(t, stmt).Oid)
		require.Equal(t, int32(32), firstColumnType(t, stmt).Width)
	})
}

func TestHighNotPrecedence(t *testing.T) {
	ctx := context.Background()

	parseExpr := func(t *testing.T, sql, sqlMode string) tree.Expr {
		t.Helper()
		stmt, err := ParseOneWithSQLMode(ctx, sql, 1, sqlMode)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return firstSelectExpr(t, stmt)
	}

	t.Run("between changes precedence only when enabled", func(t *testing.T) {
		defaultExpr := parseExpr(t, "select not 1 between 2 and 3", "")
		defaultNot, ok := defaultExpr.(*tree.NotExpr)
		require.True(t, ok)
		require.IsType(t, &tree.RangeCond{}, defaultNot.Expr)

		highExpr := parseExpr(t, "select not 1 between 2 and 3", "HIGH_NOT_PRECEDENCE")
		highBetween, ok := highExpr.(*tree.RangeCond)
		require.True(t, ok)
		require.IsType(t, &tree.NotExpr{}, highBetween.Left)
	})

	t.Run("in changes precedence only when enabled", func(t *testing.T) {
		defaultExpr := parseExpr(t, "select not 0 in (0, 1)", "")
		defaultNot, ok := defaultExpr.(*tree.NotExpr)
		require.True(t, ok)
		defaultIn, ok := defaultNot.Expr.(*tree.ComparisonExpr)
		require.True(t, ok)
		require.Equal(t, tree.IN, defaultIn.Op)

		highExpr := parseExpr(t, "select not 0 in (0, 1)", "HIGH_NOT_PRECEDENCE")
		highIn, ok := highExpr.(*tree.ComparisonExpr)
		require.True(t, ok)
		require.Equal(t, tree.IN, highIn.Op)
		require.IsType(t, &tree.NotExpr{}, highIn.Left)
	})

	t.Run("high NOT is accepted in simple-expression unary positions", func(t *testing.T) {
		minusExpr, ok := parseExpr(t, "select - not 0", "HIGH_NOT_PRECEDENCE").(*tree.UnaryExpr)
		require.True(t, ok)
		require.Equal(t, tree.UNARY_MINUS, minusExpr.Op)
		require.IsType(t, &tree.NotExpr{}, minusExpr.Expr)

		bangExpr, ok := parseExpr(t, "select ! not 0", "HIGH_NOT_PRECEDENCE").(*tree.UnaryExpr)
		require.True(t, ok)
		require.Equal(t, tree.UNARY_MARK, bangExpr.Op)
		require.IsType(t, &tree.NotExpr{}, bangExpr.Expr)

		likeExpr, ok := parseExpr(t, "select '1' like not 0", "HIGH_NOT_PRECEDENCE").(*tree.ComparisonExpr)
		require.True(t, ok)
		require.Equal(t, tree.LIKE, likeExpr.Op)
		require.IsType(t, &tree.NotExpr{}, likeExpr.Right)
	})

	for _, sql := range []string{
		"select not (1 between 2 and 3)",
		"select (not 1) between 2 and 3",
		"select 1 not in (1)",
		"select 1 not like '2'",
		"select 1 not ilike '2'",
		"select 1 not regexp '2'",
		"select 1 not between 2 and 3",
		"select 1 is not null",
		"select 1 is not unknown",
		"select 1 is not true",
		"select 1 is not false",
		"create table if not exists t_high_not (a int not null)",
		"alter table t_high_not alter constraint c not enforced",
		"merge into target t using source s on t.id = s.id when not matched then insert (id) values (s.id)",
		"merge into target t using source s on t.id = s.id when not matched then insert values (s.id)",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOneWithSQLMode(ctx, sql, 1, "HIGH_NOT_PRECEDENCE")
			require.NoError(t, err)
			stmt.Free()
		})
	}
}

// A fulltext MATCH ... AGAINST pattern is stored unescaped and re-escaped on Format.
// Under NO_BACKSLASH_ESCAPES a backslash is a literal char, so the formatter must NOT
// re-escape it (WithNoBackslashEscape), otherwise every parse->format cycle doubles the
// backslashes and the search pattern drifts (#24823 follow-up). Verify the pattern is
// preserved across a mode-aware round-trip and that a second format is byte-identical.
func TestFullTextMatchPatternRoundTrip(t *testing.T) {
	ctx := context.Background()

	matchPattern := func(t *testing.T, stmt tree.Statement) string {
		t.Helper()
		sel, ok := stmt.(*tree.Select)
		require.True(t, ok)
		clause, ok := sel.Select.(*tree.SelectClause)
		require.True(t, ok)
		require.NotNil(t, clause.Where)
		m, ok := clause.Where.Expr.(*tree.FullTextMatchExpr)
		require.True(t, ok)
		// Post-#24796 the pattern is an Expr; a string literal is a *NumVal whose
		// String() returns the stored unescaped value.
		return m.Pattern.(*tree.NumVal).String()
	}

	// sql is the source; want is the parsed pattern value under NO_BACKSLASH_ESCAPES.
	cases := []struct{ name, sql, want string }{
		{"backslash-n literal", `select * from t where match(body) against('a\nb' in boolean mode)`, `a\nb`},
		{"ordinary backslashes", `select * from t where match(body) against('c\\d' in boolean mode)`, `c\\d`},
		{"trailing backslash", `select * from t where match(body) against('back\' in boolean mode)`, `back\`},
		{"backslash next to quote", `select * from t where match(body) against('x\''y' in boolean mode)`, `x\'y`},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s1, err := ParseOneWithSQLMode(ctx, c.sql, 1, "NO_BACKSLASH_ESCAPES")
			require.NoError(t, err)
			defer s1.Free()
			require.Equal(t, c.want, matchPattern(t, s1))

			f1 := tree.StringWithOpts(s1, dialect.MYSQL, tree.WithNoBackslashEscape())
			s2, err := ParseOneWithSQLMode(ctx, f1, 1, "NO_BACKSLASH_ESCAPES")
			require.NoError(t, err)
			defer s2.Free()

			// pattern survives the deparse->reparse unchanged (no drift)
			require.Equal(t, c.want, matchPattern(t, s2))
			// and a second format is byte-identical (no per-cycle growth)
			f2 := tree.StringWithOpts(s2, dialect.MYSQL, tree.WithNoBackslashEscape())
			require.Equal(t, f1, f2)
		})
	}

	// Default mode (backslash IS an escape): tree.String keeps re-escaping and must stay
	// idempotent — the mode-aware branch must not regress the default path.
	t.Run("default mode idempotent", func(t *testing.T) {
		sql := `select * from t where match(body) against('a\nb' in boolean mode)`
		s1, err := ParseOneWithSQLMode(ctx, sql, 1, "")
		require.NoError(t, err)
		defer s1.Free()
		require.Equal(t, "a\nb", matchPattern(t, s1)) // \n parsed as a newline

		f1 := tree.String(s1, dialect.MYSQL)
		s2, err := ParseOneWithSQLMode(ctx, f1, 1, "")
		require.NoError(t, err)
		defer s2.Free()
		require.Equal(t, "a\nb", matchPattern(t, s2))
		require.Equal(t, f1, tree.String(s2, dialect.MYSQL))
	})
}

func TestConvertToJSONBuildsCastExpr(t *testing.T) {
	ctx := context.Background()
	convertStmt := mustParseStatement(t, ctx, "select convert('1', json)")
	defer convertStmt.Free()

	convert, ok := firstSelectExpr(t, convertStmt).(*tree.CastExpr)
	require.True(t, ok)
	convertType, ok := convert.Type.(*tree.T)
	require.True(t, ok)
	require.Equal(t, uint32(defines.MYSQL_TYPE_JSON), convertType.InternalType.Oid)

	castStmt := mustParseStatement(t, ctx, "select cast('1' as json)")
	defer castStmt.Free()
	cast, ok := firstSelectExpr(t, castStmt).(*tree.CastExpr)
	require.True(t, ok)
	castType, ok := cast.Type.(*tree.T)
	require.True(t, ok)
	require.Equal(t, castType.InternalType, convertType.InternalType)

	usingStmt := mustParseStatement(t, ctx, "select convert('1' using utf8mb4)")
	defer usingStmt.Free()
	_, isCast := firstSelectExpr(t, usingStmt).(*tree.CastExpr)
	require.False(t, isCast)
}

func TestConvertUsingDeparseRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"select convert(payload using binary) from t",
		"select convert('1' using utf8mb4)",
	} {
		ast, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err)
		fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		ast.Format(fmtCtx)
		formatted := fmtCtx.String()
		require.Contains(t, formatted, " using ")
		mustParseStatement(t, context.Background(), formatted)
	}
}

func TestNumericExponentStatementBoundaries(t *testing.T) {
	ctx := context.Background()
	const sql = "select 1; select 1.5Efoo"
	stmts, err := Parse(ctx, sql, 1)
	for _, stmt := range stmts {
		t.Cleanup(stmt.Free)
	}
	require.Error(t, err)
	require.Empty(t, stmts)
	fragments, err := SplitSqlByStatementFragmentsWithSQLMode(ctx, sql, 1, "")
	require.Error(t, err)
	require.Empty(t, fragments)

	parser := &MySQLParser{}
	stmt, first, next, err := parser.ParseFirstStatementWithSQLMode(ctx, SQLContinuation{SQL: sql}, 1, "")
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, "select 1;", first)
	require.Equal(t, "select 1", tree.String(stmt, dialect.MYSQL))
	stmt, _, _, err = parser.ParseFirstStatementWithSQLMode(ctx, next, 1, "")
	if stmt != nil {
		t.Cleanup(stmt.Free)
	}
	require.Error(t, err)
	require.Nil(t, stmt)
	positioned, ok := err.(PositionedErr)
	require.True(t, ok)
	require.Contains(t, positioned.Near, "1.5Efoo")

	stmts, err = parser.Parse(ctx, "select 1.5e", 1)
	for _, stmt := range stmts {
		t.Cleanup(stmt.Free)
	}
	require.Error(t, err)
	require.Empty(t, stmts)
	stmts, err = parser.Parse(ctx, "select 1.5e1foo", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	require.Len(t, stmts, 1)
	expr := stmts[0].(*tree.Select).Select.(*tree.SelectClause).Exprs[0]
	require.Equal(t, "foo", expr.As.Origin())
	require.IsType(t, &tree.NumVal{}, expr.Expr)
	value, exact := expr.Expr.(*tree.NumVal).Float64()
	require.True(t, exact)
	require.Equal(t, float64(15), value)
}

func TestParseWithSQLModeAndFragments(t *testing.T) {
	ctx := context.Background()
	parser := &MySQLParser{}
	for _, tc := range []struct {
		name, sql, mode string
	}{
		{"empty", "", ""},
		{"blank fragments", "; /* comment */; select 1;; select 2", ""},
		{"compound", "begin select 1; select 2; end; select 3", ""},
		{"executable comment", "/*! select 1; /* save_result */ select 2 */; select 3", ""},
		{"quoted semicolon", `select 'a;b'; select 2`, ""},
		{"ansi quotes", `select ";"; select 2`, "ANSI_QUOTES"},
		{"no backslash escapes", `select 'a\'; select 2`, "NO_BACKSLASH_ESCAPES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantFragments, err := SplitSqlByStatementFragmentsWithSQLMode(ctx, tc.sql, 1, tc.mode)
			require.NoError(t, err)
			wantStmts, err := parser.ParseWithSQLMode(ctx, tc.sql, 1, tc.mode)
			require.NoError(t, err)
			want := make([]string, len(wantStmts))
			for i, stmt := range wantStmts {
				want[i] = tree.String(stmt, dialect.MYSQL)
				stmt.Free()
			}

			stmts, fragments, err := parser.ParseWithSQLModeAndFragments(ctx, tc.sql, 1, tc.mode)
			require.NoError(t, err)
			defer func() {
				for _, stmt := range stmts {
					stmt.Free()
				}
			}()
			require.Len(t, stmts, len(want))
			for i, stmt := range stmts {
				require.Equal(t, want[i], tree.String(stmt, dialect.MYSQL))
			}
			require.Equal(t, wantFragments, fragments)
			for _, fragment := range fragments {
				require.True(t, fragment.MatchesSource(tc.sql))
			}

			// A later parse must not change returned fragments or borrowed ASTs.
			other, err := parser.ParseWithSQLMode(ctx, "select 99; select 100", 1, "")
			require.NoError(t, err)
			for _, stmt := range other {
				stmt.Free()
			}
			require.Equal(t, wantFragments, fragments)
			for i, stmt := range stmts {
				require.Equal(t, want[i], tree.String(stmt, dialect.MYSQL))
			}
		})
	}

	stmts, fragments, err := parser.ParseWithSQLModeAndFragments(ctx, "select 1; select 1.5Efoo", 1, "")
	require.Error(t, err)
	require.Empty(t, stmts)
	require.Empty(t, fragments)
	stmts, fragments, err = parser.ParseWithSQLModeAndFragments(ctx, "select 7", 1, "")
	require.NoError(t, err)
	defer stmts[0].Free()
	require.Len(t, fragments, 1)
	require.Equal(t, "select 7", fragments[0].SQL)
}

func TestParseFirstWithSQLMode(t *testing.T) {
	ctx := context.Background()
	parser := &MySQLParser{}

	tests := []struct {
		name    string
		sql     string
		sqlMode string
		first   string
	}{
		{name: "simple statement", sql: "select 1; select 2", first: "select 1;"},
		{name: "plain locking boundary", sql: "select id from t for update; select 2", first: "select id from t for update;"},
		{name: "skip locking boundary", sql: "select id from t for share skip /*! locked */; select 2", first: "select id from t for share skip /*! locked */;"},
		{name: "contextual locking boundary", sql: "select id from t for share /*! nowait */; select 2", first: "select id from t for share /*! nowait */;"},

		{name: "leading empty statements", sql: ";; select 1; select 2", first: ";; select 1;"},
		{
			name:  "nested compound statement",
			sql:   "begin select 1; begin select 2; end; end; select 3",
			first: "begin select 1; begin select 2; end; end;",
		},
		{
			name:    "mode-sensitive string",
			sql:     `select 'a\'; select 2`,
			sqlMode: "NO_BACKSLASH_ESCAPES",
			first:   `select 'a\';`,
		},
		{
			name:  "statement without delimiter",
			sql:   "select 1 /* trailing comment */",
			first: "select 1 /* trailing comment */",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt, end, err := parser.ParseFirstWithSQLMode(ctx, test.sql, 1, test.sqlMode)
			require.NoError(t, err)
			require.NotNil(t, stmt)
			defer stmt.Free()
			require.Equal(t, test.first, test.sql[:end])
		})
	}
	t.Run("future comment does not start a continuation", func(t *testing.T) {
		const ignored = "/*!99999 set sql_mode='ANSI_QUOTES'; select 99 */ "
		stmt, first, next, err := parser.ParseFirstStatementWithSQLMode(ctx, SQLContinuation{SQL: ignored + "select 1; select 2"}, 1, "")
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, "select 1", tree.String(stmt, dialect.MYSQL))
		require.Equal(t, ignored+"select 1;", first)
		require.Equal(t, SQLContinuation{SQL: " select 2"}, next)
		second, _, rest, err := parser.ParseFirstStatementWithSQLMode(ctx, next, 1, "")
		require.NoError(t, err)
		defer second.Free()
		require.Equal(t, "select 2", tree.String(second, dialect.MYSQL))
		require.Empty(t, rest.SQL)
		require.False(t, rest.InExecutableComment)
	})

	t.Run("executable comment continuation and parser reuse", func(t *testing.T) {
		input := SQLContinuation{SQL: `/*!50000 set sql_mode='NO_BACKSLASH_ESCAPES'; select 'x\'; select 2 */; select 3`}
		for i, want := range []string{
			`/*!50000 set sql_mode='NO_BACKSLASH_ESCAPES'; */`,
			`/*!  select 'x\'; */`,
			`/*!  select 2 */;`,
			` select 3`,
		} {
			mode := ""
			if i > 0 {
				mode = "NO_BACKSLASH_ESCAPES"
			}
			stmt, first, next, err := parser.ParseFirstStatementWithSQLMode(ctx, input, 1, mode)
			require.NoError(t, err)
			stmt.Free()
			require.Equal(t, want, first)
			parsed, err := ParseOneWithSQLMode(ctx, first, 1, mode)
			require.NoError(t, err)
			parsed.Free()
			input = next
		}
		require.Empty(t, input.SQL)
		require.False(t, input.InExecutableComment)
		_, _, _, err := parser.ParseFirstStatementWithSQLMode(ctx, SQLContinuation{SQL: "select from", InExecutableComment: true}, 1, "")
		require.Error(t, err)
		stmt, end, err := parser.ParseFirstWithSQLMode(ctx, "select 4; select 5", 1, "")
		require.NoError(t, err)
		stmt.Free()
		require.Equal(t, len("select 4;"), end)
	})
}

func TestParseCompoundStatementList(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(), "begin select 1; end;")
	stmt.Free()

	stmts, err := Parse(context.Background(), "begin select 1; end; select 2", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	require.Len(t, stmts, 2)
	require.IsType(t, &tree.CompoundStmt{}, stmts[0])
	require.IsType(t, &tree.Select{}, stmts[1])
}

func BenchmarkParseFirstCompoundStatement(b *testing.B) {
	for _, statementCount := range []int{10, 100, 1000} {
		b.Run(strconv.Itoa(statementCount), func(b *testing.B) {
			var sql strings.Builder
			sql.WriteString("begin ")
			for i := 0; i < statementCount; i++ {
				sql.WriteString("select 1;")
			}
			sql.WriteString("end; select 2")
			input := sql.String()
			ctx := context.Background()
			parser := &MySQLParser{}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				stmt, _, err := parser.ParseFirstWithSQLMode(ctx, input, 1, "")
				if err != nil {
					b.Fatal(err)
				}
				stmt.Free()
			}
		})
	}
}

func firstSelectExpr(t *testing.T, stmt tree.Statement) tree.Expr {
	t.Helper()
	sel, ok := stmt.(*tree.Select)
	require.True(t, ok)
	clause, ok := sel.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, clause.Exprs, 1)
	return clause.Exprs[0].Expr
}

func extractFirstWindowSpec(t *testing.T, stmt tree.Statement) *tree.WindowSpec {
	t.Helper()
	window, ok := firstSelectExpr(t, stmt).(*tree.FuncExpr)
	require.True(t, ok)
	require.NotNil(t, window.WindowSpec)
	return window.WindowSpec
}

func TestPreparedWindowFrameMarkers(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"select sum(n_nationkey) over (order by n_nationkey rows between ? preceding and ? following) from nation")
	defer stmt.Free()

	window := extractFirstWindowSpec(t, stmt)
	require.IsType(t, &tree.ParamExpr{}, window.Frame.Start.Expr)
	require.IsType(t, &tree.ParamExpr{}, window.Frame.End.Expr)
}

func TestQuantileExactWeightedParseForms(t *testing.T) {
	stmt, err := ParseOne(context.Background(),
		"select quantileExactWeighted(v, w, 0.5) from t", 1)
	require.NoError(t, err)
	defer stmt.Free()

	fn, ok := firstSelectExpr(t, stmt).(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, "quantileExactWeighted", fn.FuncName.Origin())
	require.Len(t, fn.Exprs, 3)
	require.Equal(t, tree.FUNC_TYPE_DEFAULT, fn.Type)

	stmt = mustParseStatement(t, context.Background(),
		"select quantileExactWeighted(distinct v, w, 0.5) from t")
	defer stmt.Free()

	fn, ok = firstSelectExpr(t, stmt).(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, tree.FUNC_TYPE_DISTINCT, fn.Type)

	stmt = mustParseStatement(t, context.Background(),
		"select quantileExactWeighted(v, w, 0.5) over (partition by g) from t")
	defer stmt.Free()

	window := extractFirstWindowSpec(t, stmt)
	require.Len(t, window.PartitionBy, 1)

	stmt = mustParseStatement(t, context.Background(),
		"select quantileExactWeighted(v, w, 0.5) over ("+
			"order by id rows between 1 preceding and current row) from t")
	defer stmt.Free()

	window = extractFirstWindowSpec(t, stmt)
	require.True(t, window.HasFrame)
	require.NotNil(t, window.Frame)
}

func TestVarianceWindowSpec(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"select variance(amount) over (partition by customer_id) from orders")
	defer stmt.Free()

	window := extractFirstWindowSpec(t, stmt)
	require.Len(t, window.PartitionBy, 1)
}

func TestBitXorWindowSpec(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(),
		"select bit_xor(v) over (partition by grp order by id rows between unbounded preceding and current row) from t")
	defer stmt.Free()

	fn, ok := firstSelectExpr(t, stmt).(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, "bit_xor", fn.Func.FunctionReference.(*tree.UnresolvedName).ColName())
	require.NotNil(t, fn.WindowSpec)
	require.Len(t, fn.WindowSpec.PartitionBy, 1)
	require.Len(t, fn.WindowSpec.OrderBy, 1)
	require.True(t, fn.WindowSpec.HasFrame)

	identifierStmt := mustParseStatement(t, context.Background(), "select bit_xor from t")
	defer identifierStmt.Free()

	identifier, ok := firstSelectExpr(t, identifierStmt).(*tree.UnresolvedName)
	require.True(t, ok)
	require.Equal(t, "bit_xor", identifier.ColName())
}

func TestValueWindowDefaultModifiers(t *testing.T) {
	testCases := []struct {
		name      string
		sql       string
		canonical string
	}{
		{
			name:      "LAG RESPECT NULLS",
			sql:       "select lag(v) respect nulls over (order by id) from t",
			canonical: "select lag(v) over (order by id) from t",
		},
		{
			name:      "LAG with offset RESPECT NULLS",
			sql:       "select lag(v, 2) respect nulls over (order by id) from t",
			canonical: "select lag(v, 2) over (order by id) from t",
		},
		{
			name:      "LAG with offset and default RESPECT NULLS",
			sql:       "select lag(v, 2, 0) respect nulls over (order by id) from t",
			canonical: "select lag(v, 2, 0) over (order by id) from t",
		},
		{
			name:      "LEAD RESPECT NULLS",
			sql:       "select lead(v) respect nulls over (order by id) from t",
			canonical: "select lead(v) over (order by id) from t",
		},
		{
			name:      "LEAD with offset RESPECT NULLS",
			sql:       "select lead(v, 2) respect nulls over (order by id) from t",
			canonical: "select lead(v, 2) over (order by id) from t",
		},
		{
			name:      "LEAD with offset and default RESPECT NULLS",
			sql:       "select lead(v, 2, 0) respect nulls over (order by id) from t",
			canonical: "select lead(v, 2, 0) over (order by id) from t",
		},
		{
			name:      "FIRST_VALUE RESPECT NULLS",
			sql:       "select first_value(v) respect nulls over (order by id) from t",
			canonical: "select first_value(v) over (order by id) from t",
		},
		{
			name:      "LAST_VALUE RESPECT NULLS",
			sql:       "select last_value(v) respect nulls over (order by id) from t",
			canonical: "select last_value(v) over (order by id) from t",
		},
		{
			name:      "NTH_VALUE RESPECT NULLS",
			sql:       "select nth_value(v, 2) respect nulls over (order by id) from t",
			canonical: "select nth_value(v, 2) over (order by id) from t",
		},
		{
			name:      "NTH_VALUE FROM FIRST",
			sql:       "select nth_value(v, 2) from first over (order by id) from t",
			canonical: "select nth_value(v, 2) over (order by id) from t",
		},
		{
			name:      "NTH_VALUE FROM FIRST RESPECT NULLS",
			sql:       "select nth_value(v, 2) from first respect nulls over (order by id) from t",
			canonical: "select nth_value(v, 2) over (order by id) from t",
		},
		{
			name:      "RESPECT remains a non-reserved identifier",
			sql:       "select respect from t",
			canonical: "select respect from t",
		},
		{
			name:      "RESPECT remains a generic function name",
			sql:       "select respect()",
			canonical: "select respect()",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), testCase.sql)
			defer stmt.Free()
			require.Equal(t, testCase.canonical, tree.String(stmt, dialect.MYSQL))
		})
	}

	for _, sql := range []string{
		"select lag(v) ignore nulls over (order by id) from t",
		"select nth_value(v, 2) from last over (order by id) from t",
	} {
		t.Run("reject "+sql, func(t *testing.T) {
			_, err := ParseOne(context.Background(), sql, 1)
			require.Error(t, err)
		})
	}
}

func TestNamedWindowClause(t *testing.T) {
	sql := "select sum(v) over win, rank() over (base_win order by v) from t " +
		"window win as (partition by g order by v), base_win as (partition by g)"
	stmt := mustParseStatement(t, context.Background(), sql)
	defer stmt.Free()

	selectStmt, ok := stmt.(*tree.Select)
	require.True(t, ok)
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, clause.Windows, 2)
	require.Equal(t, "win", clause.Windows[0].Name.Compare())
	require.Nil(t, clause.Windows[0].Spec.RefName)
	require.Equal(t, "base_win", clause.Windows[1].Name.Compare())

	first, ok := clause.Exprs[0].Expr.(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, "win", first.WindowSpec.RefName.Compare())
	require.True(t, first.WindowSpec.ReferencedOnly)
	second, ok := clause.Exprs[1].Expr.(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, "base_win", second.WindowSpec.RefName.Compare())
	require.False(t, second.WindowSpec.ReferencedOnly)
	require.Len(t, second.WindowSpec.OrderBy, 1)

	require.Equal(t, sql, tree.String(stmt, dialect.MYSQL))
}

func TestRangeRemainsNonReservedWithWindowClauses(t *testing.T) {
	tests := []string{
		"select 1 as query, 1 as query_result, 1 as random, 1 as range, 1 as read, 1 as real, 1 as redundant, 1 as reference, 1 as release, 1 as reload",
		"select sum(v) over (order by v range between unbounded preceding and current row) from t",
		"select sum(v) over win from t window win as (order by v range between unbounded preceding and current row)",
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), sql)
			stmt.Free()
		})
	}
}

func firstColumnType(t *testing.T, stmt tree.Statement) tree.InternalType {
	t.Helper()
	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	require.Len(t, createTable.Defs, 1)
	col, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)
	return col.Type.(*tree.T).InternalType
}

func TestOriginSQL(t *testing.T) {
	roundTripSQL("select A from t1").check(t, 0)
}

func TestPositionFunctionSyntax(t *testing.T) {
	tests := []string{
		"select position('y' in 'xyz')",
		"select position(substr in str) from t1",
	}
	for _, sql := range tests {
		mustParseStatement(t, context.TODO(), sql)
	}
}

func TestIntegralToUint64(t *testing.T) {
	require.Equal(t, uint64(1), integralToUint64(int64(1)))
	require.Equal(t, uint64(1<<63), integralToUint64(uint64(1<<63)))
	require.PanicsWithValue(t, "unexpected integral type string", func() {
		integralToUint64("1")
	})
}

func TestTableOptionAutoIncrementUint64Boundaries(t *testing.T) {
	tests := []struct {
		value string
		want  uint64
	}{
		{value: "9223372036854775807", want: 9223372036854775807},
		{value: "9223372036854775808", want: 9223372036854775808},
		{value: "18446744073709551614", want: 18446744073709551614},
		{value: "18446744073709551615", want: 18446744073709551615},
	}

	for _, test := range tests {
		t.Run(test.value, func(t *testing.T) {
			sql := "create table t (id bigint unsigned auto_increment primary key) auto_increment = " + test.value
			stmt := mustParseStatement(t, context.Background(), sql)
			defer stmt.Free()

			createTable, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)
			require.Len(t, createTable.Options, 1)
			option, ok := createTable.Options[0].(*tree.TableOptionAutoIncrement)
			require.True(t, ok)
			require.Equal(t, test.want, option.Value)
			require.Contains(t, tree.String(stmt, dialect.MYSQL), "auto_increment = "+test.value)
		})
	}
}

func TestNestedOuterJoin(t *testing.T) {
	const nested = "select * from t1 left join t2 left join t3 on t2.a = t3.a on t1.a = t3.a"
	const grouped = "select * from t1 left join (t2 left join t3 on t2.a = t3.a) on t1.a = t3.a"
	stmt := mustParseStatement(t, t.Context(), nested)
	defer stmt.Free()
	want := mustParseStatement(t, t.Context(), grouped)
	defer want.Free()

	root := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr)
	require.Equal(t, tree.JOIN_TYPE_LEFT, root.JoinType)
	require.IsType(t, &tree.JoinTableExpr{}, root.Right)
	require.Equal(t, tree.JOIN_TYPE_LEFT, root.Right.(*tree.JoinTableExpr).JoinType)
	require.Equal(t, want.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0], root)
	require.Equal(t, grouped, tree.String(stmt, dialect.MYSQL))

	// A condition before the next JOIN closes the first join on the left.
	const chain = "select * from t1 left join t2 on t1.a = t2.a left join t3 on t2.a = t3.a"
	chained := mustParseStatement(t, t.Context(), chain)
	defer chained.Free()
	join := chained.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr)
	require.IsType(t, &tree.JoinTableExpr{}, join.Left)
	require.Equal(t, chain, tree.String(chained, dialect.MYSQL))
}

func TestOuterJoinRequiresCondition(t *testing.T) {
	for _, sql := range []string{
		"select * from t1 left join t2",
		"select * from t1 left outer join t2 where t1.id = 1",
		"select * from t1 right join (select * from t2) as sub",
		"select * from t1 right outer join t2 order by t1.id",
		"select * from t1 full join t2",
		"select * from t1 full outer join t2 limit 1",
		"select * from t1 left join t2 join t3",
		"select * from t1 left join t2 left join t3 on t2.a = t3.a",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(context.Background(), sql, 1)
			require.ErrorContains(t, err, "outer join requires ON/USING clause")
		})
	}

	for _, sql := range []string{
		"select * from t1 left join t2 on t1.id = t2.id",
		"select * from t1 right outer join t2 using (id)",
		"select * from t1 full join t2 on true",
		"select * from t1 natural left join t2",
		"select * from t1 join t2",
		"select * from t1 inner join t2",
		"select * from t1 cross join t2",
		"select * from t1 straight_join t2",
	} {
		t.Run(sql, func(t *testing.T) {
			mustParseStatement(t, context.Background(), sql)
		})
	}
}

func TestNaturalInnerJoin(t *testing.T) {
	stmt := mustParseStatement(t, t.Context(), "select * from a natural inner join b")
	defer stmt.Free()
	join := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr)
	require.Equal(t, tree.JOIN_TYPE_NATURAL, join.JoinType)
	require.Nil(t, join.Cond)
	require.Equal(t, "select * from a natural join b", tree.String(stmt, dialect.MYSQL))

	for _, sql := range []string{
		"select * from a natural inner join b on a.id = b.id",
		"select * from a natural inner join b using (id)",
		"select * from a natural cross join b",
		"select * from a natural inner b",
		"select * from a natural inner left join b",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(t.Context(), sql, 1)
			require.Error(t, err)
		})
	}
}

func TestMySQLJoinSyntaxVariants(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "ODBC outer join escape",
			in:   "select * from { OJ a left outer join b on a.id = b.id }",
			want: "select * from a left join b on a.id = b.id",
		},
		{
			name: "ODBC escape is case insensitive",
			in:   "select * from { oj a right join b using (id) }",
			want: "select * from a right join b using (id)",
		},
		{
			name: "straight join using",
			in:   "select * from a straight_join b using(id)",
			want: "select * from a straight_join b using (id)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.in)
			defer stmt.Free()
			require.Equal(t, test.want, tree.String(stmt, dialect.MYSQL))
		})
	}

	_, err := ParseOne(context.Background(), "select * from { not_oj a join b on a.id = b.id }", 1)
	require.ErrorContains(t, err, "expected OJ in table reference escape")
}

func TestBinaryIntroducedHexLiteralHasDistinctType(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(), "select X'3132', _binary X'3132', _binary '1'")

	selectStmt, ok := stmt.(*tree.Select)
	require.True(t, ok)
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, clause.Exprs, 3)

	plainHex, ok := clause.Exprs[0].Expr.(*tree.NumVal)
	require.True(t, ok)
	require.Equal(t, tree.P_hexnum, plainHex.ValType)

	binaryHex, ok := clause.Exprs[1].Expr.(*tree.NumVal)
	require.True(t, ok)
	require.Equal(t, tree.P_ScoreBinaryHexnum, binaryHex.ValType)

	binaryString, ok := clause.Exprs[2].Expr.(*tree.NumVal)
	require.True(t, ok)
	require.Equal(t, tree.P_ScoreBinary, binaryString.ValType)
}

func TestRemovedStreamStatementsAreRejected(t *testing.T) {
	for _, sql := range []string{
		"create source src (id bigint) with (type = 'kafka')",
		"drop source src",
		"create connector for dst with (type = 'kafka')",
		"drop connector dst",
		"show connectors",
		"create dynamic table dst as select * from src",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(context.Background(), sql, 1)
			require.Error(t, err)
		})
	}
}

func TestCloneTableParsePreservesCloneOptions(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(),
		"create temporary table if not exists dst clone src copy grants to account acc")

	cloneStmt, ok := stmt.(*tree.CloneTable)
	require.True(t, ok)
	require.True(t, cloneStmt.CreateTable.Temporary)
	require.True(t, cloneStmt.CreateTable.IfNotExists)
	require.Equal(t, tree.Identifier("dst"), cloneStmt.CreateTable.Table.ObjectName)
	require.Equal(t, tree.Identifier("src"), cloneStmt.SrcTable.ObjectName)
	require.True(t, cloneStmt.CopyGrants)
	require.NotNil(t, cloneStmt.ToAccountOpt)
	require.Equal(t, tree.Identifier("acc"), cloneStmt.ToAccountOpt.AccountName)

	require.Equal(
		t,
		"create temporary table if not exists `dst` clone `src` copy grants to account `acc`",
		tree.StringWithOpts(cloneStmt, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()),
	)
}

func TestCloneDatabaseParsePreservesIfNotExists(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(),
		"create database if not exists dst clone src{snapshot = 'sp1'} to account acc")
	t.Cleanup(stmt.Free)

	cloneStmt, ok := stmt.(*tree.CloneDatabase)
	require.True(t, ok)
	require.True(t, cloneStmt.IfNotExists)
	require.Equal(t, tree.Identifier("dst"), cloneStmt.DstDatabase)
	require.Equal(t, tree.Identifier("src"), cloneStmt.SrcDatabase)
	require.NotNil(t, cloneStmt.AtTsExpr)
	require.NotNil(t, cloneStmt.ToAccountOpt)
	require.Equal(t, tree.Identifier("acc"), cloneStmt.ToAccountOpt.AccountName)

	require.Equal(
		t,
		"create database if not exists `dst` clone `src`{snapshot = 'sp1'} to account `acc`",
		tree.StringWithOpts(cloneStmt, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()),
	)
}

func TestCloneTableParseCopyGrantsWithoutToAccount(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(),
		"create table dst clone src copy grants")

	cloneStmt, ok := stmt.(*tree.CloneTable)
	require.True(t, ok)
	require.True(t, cloneStmt.CopyGrants)
	require.Nil(t, cloneStmt.ToAccountOpt)
	require.Equal(t, "create table `dst` clone `src` copy grants", tree.StringWithOpts(cloneStmt, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()))
}

func TestCloneTableParseFormattedMoTimestamp(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(),
		"create table dst clone src{MO_TS = 123}")

	cloneStmt, ok := stmt.(*tree.CloneTable)
	require.True(t, ok)
	require.NotNil(t, cloneStmt.SrcTable.AtTsExpr)
	require.Equal(t, tree.ATMOTIMESTAMP, cloneStmt.SrcTable.AtTsExpr.Type)
}

func TestTableDumpAndLoadParse(t *testing.T) {
	tests := []struct {
		sql   string
		check func(*testing.T, tree.Statement)
	}{
		{
			sql: "dump table db1.t1 to '/tmp/t1'",
			check: func(t *testing.T, stmt tree.Statement) {
				dump, ok := stmt.(*tree.DumpTable)
				require.True(t, ok)
				require.Equal(t, tree.Identifier("db1"), dump.Table.Schema())
				require.Equal(t, tree.Identifier("t1"), dump.Table.Name())
				require.Equal(t, "/tmp/t1", dump.Path)
				require.False(t, dump.MetadataOnly)
				require.Equal(t, "dump table db1.t1 to '/tmp/t1'", tree.String(dump, dialect.MYSQL))
				require.Equal(t, "dump table", dump.GetStatementType())
				require.Equal(t, tree.QueryTypeOth, dump.GetQueryType())
				require.Equal(t, "tree.DumpTable", dump.TypeName())
				require.Equal(t, "dump table", dump.String())
				dump.Free()
			},
		},
		{
			sql: "dump table t1 to 'file:///tmp/t1' metadata only",
			check: func(t *testing.T, stmt tree.Statement) {
				dump, ok := stmt.(*tree.DumpTable)
				require.True(t, ok)
				require.True(t, dump.MetadataOnly)
			},
		},
		{
			sql: "load table db2.t1 from '/tmp/t1'",
			check: func(t *testing.T, stmt tree.Statement) {
				load, ok := stmt.(*tree.LoadTable)
				require.True(t, ok)
				require.Equal(t, tree.Identifier("db2"), load.Table.Schema())
				require.Equal(t, tree.Identifier("t1"), load.Table.Name())
				require.Equal(t, "/tmp/t1", load.Path)
				require.Equal(t, "load table db2.t1 from '/tmp/t1'", tree.String(load, dialect.MYSQL))
				require.Equal(t, "load table", load.GetStatementType())
				require.Equal(t, tree.QueryTypeDML, load.GetQueryType())
				require.Equal(t, "tree.LoadTable", load.TypeName())
				require.Equal(t, "load table", load.String())
				load.Free()
			},
		},
		{
			sql: "load table t1 from '/tmp/owner''s' with release 'v4.2.8' checksum 'abc'",
			check: func(t *testing.T, stmt tree.Statement) {
				load, ok := stmt.(*tree.LoadTable)
				require.True(t, ok)
				require.Equal(t, "/tmp/owner's", load.Path)
				require.Equal(t, &tree.TableDumpSource{Release: "v4.2.8", Checksum: "abc"}, load.Source)
				require.Equal(t, "load table t1 from '/tmp/owner''s' with release 'v4.2.8' checksum 'abc'", tree.String(load, dialect.MYSQL))
			},
		},
	}
	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			test.check(t, stmt)
		})
	}
}

func TestDataBranchCreateTableParsesWithLeadingComment(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(),
		"/* cloud_user */\n  data branch create table dst from src")

	branchStmt, ok := stmt.(*tree.DataBranchCreateTable)
	require.True(t, ok)
	require.Equal(t, tree.Identifier("dst"), branchStmt.CreateTable.Table.ObjectName)
	require.Equal(t, tree.Identifier("src"), branchStmt.SrcTable.ObjectName)
}

func TestDataBranchCreateTablePreservesQuotedApostropheIdentifier(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(), "data branch create table `quote'dst` from `quote'src`")

	branchStmt, ok := stmt.(*tree.DataBranchCreateTable)
	require.True(t, ok)
	require.Equal(t, tree.Identifier("quote'dst"), branchStmt.CreateTable.Table.ObjectName)
	require.Equal(t, tree.Identifier("quote'src"), branchStmt.SrcTable.ObjectName)
}

func TestPrepareDataBranchStatements(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want any
	}{
		{
			name: "create table",
			sql:  "prepare stmt from data branch create table branch from base",
			want: &tree.DataBranchCreateTable{},
		},
		{
			name: "create database",
			sql:  "prepare stmt from data branch create database branch_db from base_db",
			want: &tree.DataBranchCreateDatabase{},
		},
		{
			name: "diff",
			sql:  "prepare stmt from data branch diff branch against base output count",
			want: &tree.DataBranchDiff{},
		},
		{
			name: "merge",
			sql:  "prepare stmt from data branch merge branch into base when conflict accept",
			want: &tree.DataBranchMerge{},
		},
		{
			name: "pick values parameter",
			sql:  "prepare stmt from data branch pick branch into base keys(?) when conflict accept",
			want: &tree.DataBranchPick{},
		},
		{
			name: "delete table",
			sql:  "prepare stmt from data branch delete table branch",
			want: &tree.DataBranchDeleteTable{},
		},
		{
			name: "delete database",
			sql:  "prepare stmt from data branch delete database branch_db",
			want: &tree.DataBranchDeleteDatabase{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.TODO(), tt.sql)
			defer stmt.Free()

			prepare, ok := stmt.(*tree.PrepareStmt)
			require.True(t, ok)
			require.IsType(t, tt.want, prepare.Stmt)
		})
	}
}

func TestDataBranchStatementFormatRoundTrip(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "create table",
			sql:  "data branch create table `dst``table` from `src``table` to account `acc``name`",
			want: "data branch create table `dst``table` from `src``table` to account `acc``name`",
		},
		{
			name: "delete table",
			sql:  "data branch delete table `db``name`.`table``name`",
			want: "data branch delete table `db``name`.`table``name`",
		},
		{
			name: "create database",
			sql:  "data branch create database `dst``db` from `src``db`{snapshot='snap''one'} to account `acc``name`",
			want: "data branch create database `dst``db` from `src``db`{snapshot = 'snap''one'} to account `acc``name`",
		},
		{
			name: "delete database",
			sql:  "data branch delete database `db``name`",
			want: "data branch delete database `db``name`",
		},
		{
			name: "diff output as",
			sql:  "data branch diff `db`.`target`{snapshot='target snap'} against `db`.`base`{snapshot='base snap'} columns (`id`, `select`) output as `out`.`result`",
			want: "data branch diff `db`.`target`{snapshot = 'target snap'} against `db`.`base`{snapshot = 'base snap'} columns (`id`, `select`) output as `out`.`result`",
		},
		{
			name: "diff output empty file",
			sql:  "data branch diff target against base output file ''",
			want: "data branch diff `target` against `base` output file ''",
		},
		{
			name: "diff output file",
			sql:  "data branch diff target against base output file '/tmp/branch''s/'",
			want: "data branch diff `target` against `base` output file '/tmp/branch''s/'",
		},
		{
			name: "diff output zero limit",
			sql:  "data branch diff target against base output limit 0",
			want: "data branch diff `target` against `base` output limit 0",
		},
		{
			name: "diff output count",
			sql:  "data branch diff target against base output count",
			want: "data branch diff `target` against `base` output count",
		},
		{
			name: "diff output summary",
			sql:  "data branch diff target against base output summary",
			want: "data branch diff `target` against `base` output summary",
		},
		{
			name: "merge default conflict behavior",
			sql:  "data branch merge src into dst",
			want: "data branch merge `src` into `dst`",
		},
		{
			name: "merge explicit conflict behavior",
			sql:  "data branch merge src into dst when conflict skip",
			want: "data branch merge `src` into `dst` when conflict skip",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, test.want, formatted)

			reparsed := mustParseStatement(t, context.Background(), formatted)
			defer reparsed.Free()
			require.IsType(t, stmt, reparsed)
			require.Equal(t, formatted, tree.String(reparsed, dialect.MYSQL))
		})
	}
}

func TestDataBranchPickFormatRoundTrip(t *testing.T) {
	for _, test := range []struct {
		name         string
		sql          string
		want         string
		wantSrcDB    tree.Identifier
		wantSrc      tree.Identifier
		wantDst      tree.Identifier
		wantFrom     string
		wantTo       string
		wantKeys     bool
		wantConflict int
	}{
		{
			name:         "quoted tables",
			sql:          "data branch pick `select`.`src``table` into `dst``table` keys (1) when conflict skip",
			want:         "data branch pick `select`.`src``table` into `dst``table` keys (1) when conflict skip",
			wantSrcDB:    tree.Identifier("select"),
			wantSrc:      tree.Identifier("src`table"),
			wantDst:      tree.Identifier("dst`table"),
			wantKeys:     true,
			wantConflict: tree.CONFLICT_SKIP,
		},
		{
			name:         "string snapshots",
			sql:          "data branch pick src into dst between snapshot 'snap one' and 'snap''two' when conflict accept",
			want:         "data branch pick `src` into `dst` between snapshot 'snap one' and 'snap''two' when conflict accept",
			wantSrc:      tree.Identifier("src"),
			wantDst:      tree.Identifier("dst"),
			wantFrom:     "snap one",
			wantTo:       "snap'two",
			wantConflict: tree.CONFLICT_ACCEPT,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()

			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, test.want, formatted)

			reparsed := mustParseStatement(t, context.Background(), formatted)
			defer reparsed.Free()

			pick, ok := reparsed.(*tree.DataBranchPick)
			require.True(t, ok)
			require.Equal(t, test.wantSrcDB, pick.SrcTable.SchemaName)
			require.Equal(t, test.wantSrc, pick.SrcTable.ObjectName)
			require.Equal(t, test.wantDst, pick.DstTable.ObjectName)
			require.Equal(t, test.wantFrom, pick.BetweenFrom)
			require.Equal(t, test.wantTo, pick.BetweenTo)
			if test.wantKeys {
				require.NotNil(t, pick.Keys)
				require.Equal(t, tree.PickKeysValues, pick.Keys.Type)
				require.Len(t, pick.Keys.KeyExprs, 1)
			} else {
				require.Nil(t, pick.Keys)
			}
			require.NotNil(t, pick.ConflictOpt)
			require.Equal(t, test.wantConflict, pick.ConflictOpt.Opt)
			require.Equal(t, formatted, tree.String(reparsed, dialect.MYSQL))
		})
	}
}

func TestDataBranchDiffOutputModes(t *testing.T) {
	stmt, err := ParseOne(context.TODO(), `data branch diff t1{snapshot="sp1"} against t2{snapshot="sp2"} output summary`, 1)
	require.NoError(t, err)

	diffStmt, ok := stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.NotNil(t, diffStmt.OutputOpt)
	require.True(t, diffStmt.OutputOpt.Summary)
	require.False(t, diffStmt.OutputOpt.Count)
	require.Nil(t, diffStmt.Columns)

	stmt = mustParseStatement(t, context.TODO(), "data branch diff t1 against t2 output count")

	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.NotNil(t, diffStmt.OutputOpt)
	require.False(t, diffStmt.OutputOpt.Summary)
	require.True(t, diffStmt.OutputOpt.Count)
	require.Nil(t, diffStmt.Columns)
}

func TestDataBranchDiffOutputLimitBoundaries(t *testing.T) {
	stmt, err := ParseOne(context.Background(), "data branch diff t1 against t2 output limit 9223372036854775807", 1)
	require.NoError(t, err)
	defer stmt.Free()

	diffStmt, ok := stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.NotNil(t, diffStmt.OutputOpt)
	require.NotNil(t, diffStmt.OutputOpt.Limit)
	require.Equal(t, int64(9223372036854775807), *diffStmt.OutputOpt.Limit)

	for _, value := range []string{
		"9223372036854775808",
		"18446744073709551615",
	} {
		t.Run(value, func(t *testing.T) {
			_, parseErr := ParseOne(context.Background(), "data branch diff t1 against t2 output limit "+value, 1)
			require.ErrorContains(t, parseErr, "OUTPUT LIMIT is out of range")
		})
	}

	_, err = ParseOne(context.Background(), "data branch diff t1 against t2 output limit 18446744073709551616", 1)
	require.ErrorContains(t, err, "syntax error")
}

func TestDataBranchDiffColumns(t *testing.T) {
	// COLUMNS with no output opt
	stmt, err := ParseOne(context.TODO(), "data branch diff t1 against t2 columns (id, name)", 1)
	require.NoError(t, err)
	diffStmt, ok := stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Equal(t, tree.IdentifierList{tree.Identifier("id"), tree.Identifier("name")}, diffStmt.Columns)
	require.Nil(t, diffStmt.OutputOpt)

	// COLUMNS with output limit
	stmt = mustParseStatement(t, context.TODO(), "data branch diff t1 against t2 columns (a, b, c) output limit 10")
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Equal(t, tree.IdentifierList{tree.Identifier("a"), tree.Identifier("b"), tree.Identifier("c")}, diffStmt.Columns)
	require.NotNil(t, diffStmt.OutputOpt)
	require.NotNil(t, diffStmt.OutputOpt.Limit)
	require.Equal(t, int64(10), *diffStmt.OutputOpt.Limit)

	// COLUMNS with OUTPUT AS preserves both the projection and qualified result table.
	stmt = mustParseStatement(t, context.TODO(), "data branch diff t1 against t2 columns (name, id) output as out_db.diff_out")
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Equal(t, tree.IdentifierList{tree.Identifier("name"), tree.Identifier("id")}, diffStmt.Columns)
	require.NotNil(t, diffStmt.OutputOpt)
	require.Equal(t, tree.Identifier("out_db"), diffStmt.OutputOpt.As.SchemaName)
	require.Equal(t, tree.Identifier("diff_out"), diffStmt.OutputOpt.As.ObjectName)

	// COLUMNS with snapshot and output file
	stmt = mustParseStatement(t, context.TODO(), `data branch diff t1{snapshot="sp1"} against t2{snapshot="sp2"} columns (x) output file '/tmp/'`)
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Equal(t, tree.IdentifierList{tree.Identifier("x")}, diffStmt.Columns)
	require.NotNil(t, diffStmt.OutputOpt)
	require.Equal(t, "/tmp/", diffStmt.OutputOpt.DirPath)

	// No COLUMNS (backward compatible)
	stmt = mustParseStatement(t, context.TODO(), "data branch diff t1 against t2")
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Nil(t, diffStmt.Columns)
	require.Nil(t, diffStmt.OutputOpt)
}

func TestJSONAggregateAliasIdentifiers(t *testing.T) {
	for _, name := range []string{"json_group_array", "json_group_object", "Json_Group_Array", "Json_Group_Object"} {
		for _, sql := range []string{
			"create role " + name,
			"alter role r rename to " + name,
			"set role " + name,
			"set role /*!80000 " + name + " */",
			"set role `" + name + "`",
			"grant r, " + name + " to u",
			"revoke " + name + ", r from u",
			"drop role " + name + ", r",
			"select * from gold_orders for iceberg ref " + name,
			"select * from gold_orders for iceberg ref " + name + " /*!80000 where id in */ (1,2)",
			"select * from gold_orders for iceberg ref /*!80000 " + name + " */ where id in (1,2)",
			"select * from gold_orders for iceberg ref `" + name + "`",
		} {
			t.Run(sql, func(t *testing.T) {
				stmt := mustParseStatement(t, t.Context(), sql)
				defer stmt.Free()
				switch node := stmt.(type) {
				case *tree.SetRole:
					require.Equal(t, strings.ToLower(name), node.Role.UserName)
				case *tree.Select:
					join := node.Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr)
					table := join.Left.(*tree.AliasedTableExpr).Expr.(*tree.TableName)
					require.NotNil(t, table.IcebergRef)
					require.Equal(t, tree.Identifier(name), table.IcebergRef.RefName)
				}
			})
		}
	}
}

func TestJSONAggregateAliasCallLookahead(t *testing.T) {
	for _, tc := range []struct{ name, args string }{
		{"Json_Group_Array", "v"},
		{"Json_Group_Object", "k, v"},
	} {
		for _, call := range []struct {
			pattern string
			want    tree.FuncType
		}{
			{"%s /* gap */ (distinct %s)", tree.FUNC_TYPE_DISTINCT},
			{"%s -- gap\n (all %s)", tree.FUNC_TYPE_ALL},
			{"/*!80000 %s */ (distinct %s)", tree.FUNC_TYPE_DISTINCT},
			{"/*!80000 %s */ (all %s)", tree.FUNC_TYPE_ALL},
			{"%s /*!80000 (distinct */ %s)", tree.FUNC_TYPE_DISTINCT},
			{"%s /*!99999 where id in */ (all %s)", tree.FUNC_TYPE_ALL},
		} {
			sql := fmt.Sprintf("select "+call.pattern+" over () from t", tc.name, tc.args)
			t.Run(sql, func(t *testing.T) {
				stmt := mustParseStatement(t, t.Context(), sql)
				defer stmt.Free()
				fn := firstSelectExpr(t, stmt).(*tree.FuncExpr)
				require.Equal(t, call.want, fn.Type)
				require.NotNil(t, fn.WindowSpec)
			})
		}
	}
}

func TestJSONAggregateAliasInvalidCalls(t *testing.T) {
	for _, sql := range []string{
		"select json_group_array()",
		"select json_group_array(1, 2)",
		"select json_group_object(1)",
		"select json_group_object(1, 2, 3)",
		"select json_member_of(distinct 1, '[1]')",
		"select jſon_group_array(distinct 1)",
	} {
		_, err := ParseOne(t.Context(), sql, 1)
		require.Error(t, err, sql)
	}
}

func TestJSONAggregateAliasRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		quote bool
	}{
		{"select json_group_array(distinct v), json_group_object(distinct k, v) from t", false},
		{"select json_group_array, json_group_object from json_group_array", false},
		{"show create table `json_group_array`.`json_group_object`", true},
		{"create database `json_group_object` clone `json_group_array`", true},
	} {
		var opts []tree.FmtCtxOption
		if tc.quote {
			opts = append(opts, tree.WithQuoteIdentifier())
		}
		sql := tc.sql
		for range 2 {
			stmt := mustParseStatement(t, t.Context(), sql)
			sql = tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
			stmt.Free()
			require.Equal(t, tc.sql, sql)
		}
	}
}

func TestQuoteIdentifer(t *testing.T) {
	formatsAs(
		"create table `db_testalterpartitiontablewithaddcolumn_702488000`.`testalterpartitiontablewithaddcolumn_copy_01979b62-2421-7956-81bf-53bb3b5a0090` (`c` int default null comment 'abc', `b` int default null, `d` int default null) partition by hash (c) partitions 2",
		"create table `db_testalterpartitiontablewithaddcolumn_702488000`.`testalterpartitiontablewithaddcolumn_copy_01979b62-2421-7956-81bf-53bb3b5a0090` (`c` int default null comment abc, `b` int default null, `d` int default null) partition by hash (`c`) partitions 2",
	).check(t, 1, tree.WithQuoteIdentifier())
}

func TestQuoteExpressionIdentifiers(t *testing.T) {
	quote := tree.WithQuoteIdentifierIf(IdentifierNeedsQuoting)
	for _, name := range []string{"value", "graph", "property"} {
		col := tree.NewUnresolvedColName(name)
		require.Equal(t, name, tree.StringWithOpts(col, dialect.MYSQL, quote))
	}
	for _, name := range []string{"x-y", "two words", "1e3", "NuLl", "current_timestamp", "$a$b", "a.b", "列"} {
		col := tree.NewUnresolvedColName(name)
		require.Equal(t, "`"+name+"`", tree.StringWithOpts(col, dialect.MYSQL, quote))
	}
	col := tree.NewUnresolvedName(tree.NewCStr("t_1", 1), tree.NewCStr("a`b", 1))
	require.Equal(t, "t_1.a`b", tree.String(col, dialect.MYSQL))
	require.Equal(t, "t_1.`a``b`", tree.StringWithOpts(col, dialect.MYSQL, quote))
	require.Equal(t, "`t_1`.`a``b`", tree.StringWithOpts(col, dialect.MYSQL, tree.WithQuoteIdentifier(), quote))
}

func TestQuoteSelectAlias(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "reserved table alias",
			sql:  "select `order`.col from tbl as `order`",
			want: "select `order`.`col` from `tbl` as `order`",
		},
		{
			name: "cte name and column aliases",
			sql:  "with `select` (`from`, `中文 列`) as (select col1, col2 from tbl) select `from` from `select`",
			want: "with `select`(`from`, `中文 列`) as (select `col1`, `col2` from `tbl`) select `from` from `select`",
		},
		{
			name: "derived alias columns and join using",
			sql:  "select `left`.`a b` from (select col as `a b` from tbl) as `left` (`a b`) join other as `right` using (`a b`)",
			want: "select `left`.`a b` from (select `col` as `a b` from `tbl`) as `left`(`a b`) inner join `other` as `right` using (`a b`)",
		},
		{
			name: "embedded backticks",
			sql:  "select `s``x`.`a``b` as `x``y` from `src``table` as `s``x`",
			want: "select `s``x`.`a``b` as `x``y` from `src``table` as `s``x`",
		},
		{
			name: "quoted index hints",
			sql:  "select * from tbl force index (`select`, `a b`, `x``y`)",
			want: "select * from `tbl` force index(`select`, `a b`, `x``y`)",
		},
		{
			name: "quoted user variables",
			sql:  "select @`a b`, @`select`, @`x``y`, @@global.autocommit, @@session.autocommit, @@autocommit",
			want: "select @`a b`, @`select`, @`x``y`, @@global.autocommit, @@autocommit, @@autocommit",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ast := mustParseStatement(t, context.TODO(), test.sql)
			require.Equal(
				t,
				test.want,
				tree.StringWithOpts(ast, dialect.MYSQL, tree.WithQuoteIdentifier()),
			)
		})
	}
}

func TestPitrInternal(t *testing.T) {
	for _, tc := range []sqlFormatCase{

		formatsAs(
			"create pitr pitr_d for database db1 range 1 'd' internal",
			"create pitr pitr_d for database db1 range 1  d internal",
		),
		roundTripSQL("drop pitr pitr_d internal"),
	} {
		stmt := mustParseStatement(t, t.Context(), tc.input)
		defer stmt.Free()
		require.Equal(t, tc.output, tree.String(stmt, dialect.MYSQL), tc.input)
		require.Equal(t, tree.EXEC_IN_ENGINE, stmt.StmtKind().ExecLocation())
	}
}

func TestRestoreSnapshotFromSyntaxHint(t *testing.T) {
	const hint = `FROM SNAPSHOT is not supported; use RESTORE DATABASE [account.]database{snapshot="snapshot_name"}`

	for _, sql := range []string{
		"restore database ki from snapshot kis",
		"restore account sys database ki from snapshot kis",
		"RESTORE DATABASE `Ki` /* target */ FROM SNAPSHOT 'KiS'",
	} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.ErrorContains(t, err, hint)
	}

	stmt, err := ParseOne(context.Background(), `restore database sys.ki{snapshot="kis"}`, 1)
	require.NoError(t, err)
	restored, ok := stmt.(*tree.RestoreSnapShot)
	require.True(t, ok)
	require.Equal(t, tree.Identifier("sys"), restored.AccountName)
	require.Equal(t, tree.Identifier("ki"), restored.DatabaseName)
	require.Equal(t, tree.Identifier("kis"), restored.SnapShotName)

	_, err = ParseOne(context.Background(), "restore database ki from nonsense kis", 1)
	require.Error(t, err)
	require.NotContains(t, err.Error(), hint)
}

func TestJoinGroupingRoundTrip(t *testing.T) {
	for _, from := range []string{
		"a natural join (b natural right join c)",
		"a natural join b natural right join c",
		"a left join (b join c on b.k = c.k) on a.k = b.k",
		"a join (b join c using (k)) using (id)",
		"a natural join (b natural left join (c natural join d))",
		"a cross join (select k from b) as d",
		"a join (b) on a.k = b.k",
	} {
		t.Run(from, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), "select * from "+from)
			defer stmt.Free()
			formatted := tree.String(stmt, dialect.MYSQL)
			parsed := mustParseStatement(t, t.Context(), formatted)
			defer parsed.Free()

			want := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables
			got := parsed.(*tree.Select).Select.(*tree.SelectClause).From.Tables
			require.Equal(t, want, got, formatted)
		})
	}
}

func TestValid(t *testing.T) {
	for _, tc := range []sqlFormatCase{
		roundTripSQL("select period from t1"),
		formatsAs(
			"create account 0b6d35cc_11ab_4da5_a5c5_c4c09917c11 admin_name='admin' identified by '123456';",
			"create account 0b6d35cc_11ab_4da5_a5c5_c4c09917c11 admin_name 'admin' identified by '******'",
		),
		formatsAs("select enable from t1;", "select enable from t1"),
		formatsAs(
			"select _wstart(ts), _wend(ts), max(temperature), min(temperature) from sensor_data where ts > \"2023-08-01 00:00:00.000\" and ts < \"2023-08-01 00:50:00.000\" interval(ts, 10, minute) sliding(5, minute) fill(prev);",
			"select _wstart(ts), _wend(ts), max(temperature), min(temperature) from sensor_data where ts > 2023-08-01 00:00:00.000 and ts < 2023-08-01 00:50:00.000 interval(ts, 10, minute) sliding(5, minute) fill(prev)",
		),
		formatsAs("select cluster_centers(a) from t1;", "select cluster_centers(a, 1,vector_l2_ops,random,false) from t1"),
		formatsAs("select cluster_centers(a kmeans '5') from t1;", "select cluster_centers(a, 5) from t1"),
		formatsAs(
			"select cluster_centers(a kmeans '5,vector_l2_ops') from t1;",
			"select cluster_centers(a, 5,vector_l2_ops) from t1",
		),
		formatsAs(
			"select cluster_centers(a kmeans '5,vector_cosine_ops') from t1;",
			"select cluster_centers(a, 5,vector_cosine_ops) from t1",
		),
		formatsAs(
			"select cluster_centers(a kmeans '5,vector_cosine_ops,kmeansplusplus') from t1;",
			"select cluster_centers(a, 5,vector_cosine_ops,kmeansplusplus) from t1",
		),
		formatsAs(
			"select cluster_centers(a kmeans '5,vector_cosine_ops,random') from t1;",
			"select cluster_centers(a, 5,vector_cosine_ops,random) from t1",
		),
		formatsAs(
			"select cluster_centers(a kmeans '5,vector_cosine_ops,random,true') from t1;",
			"select cluster_centers(a, 5,vector_cosine_ops,random,true) from t1",
		),
		formatsAs(
			"alter table t1 alter reindex idx1 IVFFLAT lists = 5 force_sync",
			"alter table t1 alter reindex idx1 ivfflat lists = 5 force_sync",
		),
		formatsAs(
			"alter table t1 alter reindex idx1 IVFFLAT force_sync",
			"alter table t1 alter reindex idx1 ivfflat force_sync",
		),
		formatsAs(
			"alter table t1 alter reindex idx1 IVFPQ force_sync",
			"alter table t1 alter reindex idx1 ivfpq force_sync",
		),
		formatsAs(
			"alter table t1 alter reindex idx1 IVFPQ lists = 4 force_sync",
			"alter table t1 alter reindex idx1 ivfpq lists = 4 force_sync",
		),
		formatsAs("alter table t1 alter reindex idx1 CAGRA", "alter table t1 alter reindex idx1 cagra"),
		formatsAs(
			"alter table t1 alter reindex idx1 CAGRA force_sync",
			"alter table t1 alter reindex idx1 cagra force_sync",
		),
		// The REINDEX rule shares index_option_list with CREATE INDEX, so the
		// AST node carries the full option set and Format now reproduces it
		// (lowercase) for a lossless round-trip — the graph-degree options are
		// emitted, not dropped. force_sync is emitted last.
		formatsAs(
			"alter table t1 alter reindex idx1 CAGRA intermediate_graph_degree = 8 graph_degree = 4 force_sync",
			"alter table t1 alter reindex idx1 cagra intermediate_graph_degree = 8 graph_degree = 4 force_sync",
		),
		formatsAs("alter table t1 alter reindex idx1 HNSW", "alter table t1 alter reindex idx1 hnsw"),
		// HNSW's REINDEX rule now takes an index_option_list (mysql_sql.y:
		// REINDEX ident HNSW index_option_list) so restore's RestoreInitSQL
		// can carry FORCE_SYNC, matching cagra/ivfpq/ivfflat.
		formatsAs("alter table t1 alter reindex idx1 HNSW force_sync", "alter table t1 alter reindex idx1 hnsw force_sync"),
		// Lossless round-trip of the per-index build options merged on reindex.
		formatsAs(
			"alter table t1 alter reindex idx1 IVFFLAT lists = 4 kmeans_train_percent = 80 kmeans_max_iteration = 50",
			"alter table t1 alter reindex idx1 ivfflat lists = 4 kmeans_train_percent = 80 kmeans_max_iteration = 50",
		),
		formatsAs(
			"alter table t1 alter reindex idx1 HNSW m = 32 ef_construction = 128 ef_search = 100 max_index_capacity = 100000",
			"alter table t1 alter reindex idx1 hnsw m = 32 ef_construction = 128 ef_search = 100 max_index_capacity = 100000",
		),
		formatsAs(
			"alter table t1 alter reindex idx1 HNSW max_bad_records = 0",
			"alter table t1 alter reindex idx1 hnsw max_bad_records = 0",
		),
		// String options must round-trip quoted (the grammar takes a STRING);
		// op_type itself is rejected at compile for reindex, but Format stays
		// re-parseable. (Parses, formats, re-parses to the same tree.)
		formatsAs(
			"alter table t1 alter reindex idx1 IVFFLAT op_type 'vector_l2_ops'",
			"alter table t1 alter reindex idx1 ivfflat op_type 'vector_l2_ops'",
		),
		formatsAs(
			"alter table t1 alter index idx1 IVFFLAT auto_update = true day = 33 hour = 12",
			"alter table t1 alter index idx1 ivfflat auto_update = true day = 33 hour = 12",
		),
		formatsAs(
			"alter table t1 alter index idx1 IVFFLAT auto_update = false",
			"alter table t1 alter index idx1 ivfflat auto_update = false",
		),
		formatsAs(
			"select _wstart(ts), _wend(ts), max(temperature), min(temperature) from sensor_data where ts > \"2023-08-01 00:00:00.000\" and ts < \"2023-08-01 00:50:00.000\" interval(ts, 10, minute) sliding(5, minute) fill(prev);",
			"select _wstart(ts), _wend(ts), max(temperature), min(temperature) from sensor_data where ts > 2023-08-01 00:00:00.000 and ts < 2023-08-01 00:50:00.000 interval(ts, 10, minute) sliding(5, minute) fill(prev)",
		),
		roundTripSQL("select row_number() over (partition by col1, col2 order by col3 desc range unbounded preceding) from t1"),
		roundTripSQL("select dense_rank() over (partition by col1, col2 order by col3 desc range unbounded preceding) from t1"),
		formatsAs(
			"select day_key,day_date,day,month,quarter,year,week,day_of_week from bi_date where 1=2;",
			"select day_key, day_date, day, month, quarter, year, week, day_of_week from bi_date where 1 = 2",
		),
		formatsAs(
			"select sum(a) over(partition by a range between interval 1 day preceding and interval 2 day following) from t1",
			"select sum(a) over (partition by a range between INTERVAL 1 day preceding and INTERVAL 2 day following) from t1",
		),
		formatsAs(
			"select rank() over(partition by a range between 1 preceding and current row) from t1",
			"select rank() over (partition by a range between 1 preceding and current row) from t1",
		),
		formatsAs("select rank() over(partition by a) from t1", "select rank() over (partition by a) from t1"),
		formatsAs(
			"select rank() over(partition by a order by b desc) from t1",
			"select rank() over (partition by a order by b desc) from t1",
		),
		roundTripSQL("select json_arrayagg(status) over (partition by customer_id order by id) from orders"),
		roundTripSQL("select json_arrayagg(status) from orders"),
		roundTripSQL("select json_objectagg(k, v) over (partition by c order by id) from t1"),
		roundTripSQL("select json_objectagg(k, v) from t1"),
		roundTripSQL("select json_arrayagg, json_objectagg from t1"),
		formatsAs(
			"load data url s3option {\"bucket\"='dan-test1', \"filepath\"='ex_table_dan_gzip.gz',\"role_arn\"='arn:aws:iam::468413122987:role/dev-cross-s3', \"external_id\"='5404f91c_4e59_4898_85b3', \"compression\"='auto'} into table hx3.t2 fields terminated by ',' enclosed by '\\\"' lines terminated by '\\n';\n",
			"load data url s3option {'bucket'='dan-test1', 'filepath'='ex_table_dan_gzip.gz', 'role_arn'='arn:aws:iam::468413122987:role/dev-cross-s3', 'external_id'='5404f91c_4e59_4898_85b3', 'compression'='auto'} into table hx3.t2 fields terminated by , enclosed by \" lines terminated by \n",
		),
		formatsAs(
			"load data url stageoption my_stage into table hx3.t2 fields terminated by ',' enclosed by '' lines terminated by '\\n';\n",
			"load data url from stage my_stage into table hx3.t2 fields terminated by , lines terminated by \n",
		),
		formatsAs("SHOW CREATE TABLE information_schema.PROCESSLIST;", "show create table information_schema.processlist"),
		formatsAs("create table t1 (a int comment '\"123123\\'')", "create table t1 (a int comment \"123123'')"),
		formatsAs("select * from t1 where a not ilike '%a'", "select * from t1 where a not ilike %a"),
		formatsAs("select * from t1 where a ilike '%a'", "select * from t1 where a ilike %a"),
		roundTripSQL("select * from result_scan(query_id)"),
		formatsAs("select * from meta_scan('query_id');", "select * from meta_scan(query_id)"),
		formatsAs("show variables like 'sql_mode'", "show variables like sql_mode"),
		formatsAs("show global variables like 'interactive_timeout'", "show global variables like interactive_timeout"),
		roundTripSQL("show index from t1 from db"),
		roundTripSQL("show index ignored from t1"),
		formatsAs("SHOW KEYS IGNORED IN db.t1 WHERE Key_name = 'i'", "show index ignored from db.t1 where Key_name = i"),
		roundTripSQL("show index status from t1"),
		formatsAs(
			"SHOW INDEXES STATUS IN db.t1 WHERE State = 'stopped'",
			"show index status from db.t1 where State = stopped",
		),
		roundTripSQL("create table ignored (ignored int)"),
		formatsAs("create table t2(a int, b datalink);", "create table t2 (a int, b datalink)"),
		formatsAs(
			"select * from (SELECT * FROM (SELECT 1, 2, 3)) AS t1",
			"select * from (select * from (select 1, 2, 3)) as t1",
		),
		formatsAs(
			"SELECT count(*) AS low_stock FROM (\nSELECT s_w_id, s_i_id, s_quantity\nFROM bmsql_stock\nWHERE s_w_id = 1 AND s_quantity < 1000 AND s_i_id IN (\nSELECT ol_i_id\nFROM bmsql_district\nJOIN bmsql_order_line ON ol_w_id = d_w_id\nAND ol_d_id = d_id\nAND ol_o_id >= d_next_o_id - 20\nAND ol_o_id < d_next_o_id\nWHERE d_w_id = 1 AND d_id = 1\n)\n);",
			"select count(*) as low_stock from (select s_w_id, s_i_id, s_quantity from bmsql_stock where s_w_id = 1 and s_quantity < 1000 and s_i_id in (select ol_i_id from bmsql_district inner join bmsql_order_line on ol_w_id = d_w_id and ol_d_id = d_id and ol_o_id >= d_next_o_id - 20 and ol_o_id < d_next_o_id where d_w_id = 1 and d_id = 1))",
		),
		formatsAs(
			"create account `abc@124` admin_name `abc@124` identified by '111'",
			"create account abc@124 admin_name 'abc@124' identified by '******'",
		),
		formatsAs(
			"create account account ADMIN_NAME 'root' IDENTIFIED BY '123456';",
			"create account account admin_name 'root' identified by '******'",
		),
		roundTripSQL("drop table if exists history"),
		formatsAs(
			"create user daisy@192.168.1.10 identified by '123456'",
			"create user daisy@192.168.1.10 identified by '******'",
		),
		roundTripSQL("create table t0 (a float(255, 3))"),
		formatsAs(
			"SELECT  id,name,view_type,attribute,attribute_filed,size,created_at,updated_at  FROM view_warehouse limit 0,10",
			"select id, name, view_type, attribute, attribute_filed, size, created_at, updated_at from view_warehouse limit 10 offset 0",
		),
		formatsAs(
			"select algo_alarm_record.* from algo_alarm_record inner join (SELECT id FROM algo_alarm_record use index(algo_alarm_record_algo_id_first_id_created_at_index) WHERE first_id = 0 AND created_at >= '2022-09-18 00:00:00' AND created_at <= '2022-10-18 00:00:00' and algo_id not in (9808,9809) order by id desc limit 0,10 ) e on e.id = algo_alarm_record.id order by algo_alarm_record.id desc;",
			"select algo_alarm_record.* from algo_alarm_record inner join (select id from algo_alarm_record use index(algo_alarm_record_algo_id_first_id_created_at_index) where first_id = 0 and created_at >= 2022-09-18 00:00:00 and created_at <= 2022-10-18 00:00:00 and algo_id not in (9808, 9809) order by id desc limit 10 offset 0) as e on e.id = algo_alarm_record.id order by algo_alarm_record.id desc",
		),
		formatsAs("SELECT * FROM kv WHERE k = 1 FOR UPDATE", "select * from kv where k = 1 for update"),
		roundTripSQL("select a from t1 use index(b)"),
		formatsAs(
			"SELECT   id,cid,status,ip,streams   FROM camera     WHERE (cid_type = ?)",
			"select id, cid, status, ip, streams from camera where (cid_type = ?)",
		),
		formatsAs(
			"CREATE  \nVIEW `xab0100` AS (\n  select `a`.`SYSUSERID` AS `sysuserid`,`a`.`USERID` AS `userid`,`a`.`USERNAME` AS `usernm`,`a`.`PWDHASH` AS `userpwd`,`a`.`USERTYPE` AS `usertype`,`a`.`EMPID` AS `empid`,`a`.`EMAIL` AS `email`,`a`.`TELO` AS `telo`,`a`.`TELH` AS `telh`,`a`.`MOBIL` AS `mobil`,(case `a`.`ACTIVED` when '1' then 'N' when '2' then 'Y' else 'Y' end) AS `useyn`,`a`.`ENABLEPWD` AS `enablepwd`,`a`.`ENABLEMMSG` AS `enablemmsg`,`a`.`FEECENTER` AS `feecenter`,left(concat(ifnull(`c`.`ORGID`,''),'|'),(char_length(concat(ifnull(`c`.`ORGID`,''),'|')) - 1)) AS `orgid`,left(concat(ifnull(`c`.`ORGNAME`,''),'|'),(char_length(concat(ifnull(`c`.`ORGNAME`,''),'|')) - 1)) AS `orgname`,ifnull(`a`.`ISPLANNER`,'') AS `isplanner`,ifnull(`a`.`ISWHEMPLOYEE`,'') AS `iswhemployee`,ifnull(`a`.`ISBUYER`,'') AS `isbuyer`,ifnull(`a`.`ISQCEMPLOYEE`,'') AS `isqceemployee`,ifnull(`a`.`ISSALEEMPLOYEE`,'') AS `issaleemployee`,`a`.`SEX` AS `sex`,ifnull(`c`.`ENTID`,'3') AS `ORGANIZATION_ID`,ifnull(`a`.`NOTICEUSER`,'') AS `NOTICEUSER` \n  from ((`kaf_cpcuser` `a` left join `kaf_cpcorguser` `b` on((`a`.`SYSUSERID` = `b`.`SYSUSERID`))) left join `kaf_cpcorg` `c` on((`b`.`ORGID` = `c`.`ORGID`))) \n  order by `a`.`SYSUSERID`,`a`.`USERID`,`a`.`USERNAME`,`a`.`USERPASS`,`a`.`USERTYPE`,`a`.`EMPID`,`a`.`EMAIL`,`a`.`TELO`,`a`.`TELH`,`a`.`MOBIL`,`a`.`ACTIVED`,`a`.`ENABLEPWD`,`a`.`ENABLEMMSG`,`a`.`FEECENTER`,`a`.`ISPLANNER`,`a`.`ISWHEMPLOYEE`,`a`.`ISBUYER`,`a`.`ISQCEMPLOYEE`,`a`.`ISSALEEMPLOYEE`,`a`.`SEX`,`c`.`ENTID`) ;\n",
			"create view xab0100 as (select a.SYSUSERID as sysuserid, a.USERID as userid, a.USERNAME as usernm, a.PWDHASH as userpwd, a.USERTYPE as usertype, a.EMPID as empid, a.EMAIL as email, a.TELO as telo, a.TELH as telh, a.MOBIL as mobil, (case a.ACTIVED when 1 then N when 2 then Y else Y end) as useyn, a.ENABLEPWD as enablepwd, a.ENABLEMMSG as enablemmsg, a.FEECENTER as feecenter, left(concat(ifnull(c.ORGID, ), |), (char_length(concat(ifnull(c.ORGID, ), |)) - 1)) as orgid, left(concat(ifnull(c.ORGNAME, ), |), (char_length(concat(ifnull(c.ORGNAME, ), |)) - 1)) as orgname, ifnull(a.ISPLANNER, ) as isplanner, ifnull(a.ISWHEMPLOYEE, ) as iswhemployee, ifnull(a.ISBUYER, ) as isbuyer, ifnull(a.ISQCEMPLOYEE, ) as isqceemployee, ifnull(a.ISSALEEMPLOYEE, ) as issaleemployee, a.SEX as sex, ifnull(c.ENTID, 3) as ORGANIZATION_ID, ifnull(a.NOTICEUSER, ) as NOTICEUSER from kaf_cpcuser as a left join kaf_cpcorguser as b on ((a.SYSUSERID = b.SYSUSERID)) left join kaf_cpcorg as c on ((b.ORGID = c.ORGID)) order by a.SYSUSERID, a.USERID, a.USERNAME, a.USERPASS, a.USERTYPE, a.EMPID, a.EMAIL, a.TELO, a.TELH, a.MOBIL, a.ACTIVED, a.ENABLEPWD, a.ENABLEMMSG, a.FEECENTER, a.ISPLANNER, a.ISWHEMPLOYEE, a.ISBUYER, a.ISQCEMPLOYEE, a.ISSALEEMPLOYEE, a.SEX, c.ENTID)",
		),
		formatsAs(
			"ALTER  \nVIEW `xab0100` AS (\n  select `a`.`SYSUSERID` AS `sysuserid`,`a`.`USERID` AS `userid`,`a`.`USERNAME` AS `usernm`,`a`.`PWDHASH` AS `userpwd`,`a`.`USERTYPE` AS `usertype`,`a`.`EMPID` AS `empid`,`a`.`EMAIL` AS `email`,`a`.`TELO` AS `telo`,`a`.`TELH` AS `telh`,`a`.`MOBIL` AS `mobil`,(case `a`.`ACTIVED` when '1' then 'N' when '2' then 'Y' else 'Y' end) AS `useyn`,`a`.`ENABLEPWD` AS `enablepwd`,`a`.`ENABLEMMSG` AS `enablemmsg`,`a`.`FEECENTER` AS `feecenter`,left(concat(ifnull(`c`.`ORGID`,''),'|'),(char_length(concat(ifnull(`c`.`ORGID`,''),'|')) - 1)) AS `orgid`,left(concat(ifnull(`c`.`ORGNAME`,''),'|'),(char_length(concat(ifnull(`c`.`ORGNAME`,''),'|')) - 1)) AS `orgname`,ifnull(`a`.`ISPLANNER`,'') AS `isplanner`,ifnull(`a`.`ISWHEMPLOYEE`,'') AS `iswhemployee`,ifnull(`a`.`ISBUYER`,'') AS `isbuyer`,ifnull(`a`.`ISQCEMPLOYEE`,'') AS `isqceemployee`,ifnull(`a`.`ISSALEEMPLOYEE`,'') AS `issaleemployee`,`a`.`SEX` AS `sex`,ifnull(`c`.`ENTID`,'3') AS `ORGANIZATION_ID`,ifnull(`a`.`NOTICEUSER`,'') AS `NOTICEUSER` \n  from ((`kaf_cpcuser` `a` left join `kaf_cpcorguser` `b` on((`a`.`SYSUSERID` = `b`.`SYSUSERID`))) left join `kaf_cpcorg` `c` on((`b`.`ORGID` = `c`.`ORGID`))) \n  order by `a`.`SYSUSERID`,`a`.`USERID`,`a`.`USERNAME`,`a`.`USERPASS`,`a`.`USERTYPE`,`a`.`EMPID`,`a`.`EMAIL`,`a`.`TELO`,`a`.`TELH`,`a`.`MOBIL`,`a`.`ACTIVED`,`a`.`ENABLEPWD`,`a`.`ENABLEMMSG`,`a`.`FEECENTER`,`a`.`ISPLANNER`,`a`.`ISWHEMPLOYEE`,`a`.`ISBUYER`,`a`.`ISQCEMPLOYEE`,`a`.`ISSALEEMPLOYEE`,`a`.`SEX`,`c`.`ENTID`) ;\n",
			"alter view xab0100 as (select a.SYSUSERID as sysuserid, a.USERID as userid, a.USERNAME as usernm, a.PWDHASH as userpwd, a.USERTYPE as usertype, a.EMPID as empid, a.EMAIL as email, a.TELO as telo, a.TELH as telh, a.MOBIL as mobil, (case a.ACTIVED when 1 then N when 2 then Y else Y end) as useyn, a.ENABLEPWD as enablepwd, a.ENABLEMMSG as enablemmsg, a.FEECENTER as feecenter, left(concat(ifnull(c.ORGID, ), |), (char_length(concat(ifnull(c.ORGID, ), |)) - 1)) as orgid, left(concat(ifnull(c.ORGNAME, ), |), (char_length(concat(ifnull(c.ORGNAME, ), |)) - 1)) as orgname, ifnull(a.ISPLANNER, ) as isplanner, ifnull(a.ISWHEMPLOYEE, ) as iswhemployee, ifnull(a.ISBUYER, ) as isbuyer, ifnull(a.ISQCEMPLOYEE, ) as isqceemployee, ifnull(a.ISSALEEMPLOYEE, ) as issaleemployee, a.SEX as sex, ifnull(c.ENTID, 3) as ORGANIZATION_ID, ifnull(a.NOTICEUSER, ) as NOTICEUSER from kaf_cpcuser as a left join kaf_cpcorguser as b on ((a.SYSUSERID = b.SYSUSERID)) left join kaf_cpcorg as c on ((b.ORGID = c.ORGID)) order by a.SYSUSERID, a.USERID, a.USERNAME, a.USERPASS, a.USERTYPE, a.EMPID, a.EMAIL, a.TELO, a.TELH, a.MOBIL, a.ACTIVED, a.ENABLEPWD, a.ENABLEMMSG, a.FEECENTER, a.ISPLANNER, a.ISWHEMPLOYEE, a.ISBUYER, a.ISQCEMPLOYEE, a.ISSALEEMPLOYEE, a.SEX, c.ENTID)",
		),
		roundTripSQL("select time from t1 as value"),
		formatsAs(
			"alter database test set mysql_compatibility_mode = '{transaction_isolation: REPEATABLE-READ, lower_case_table_names: 0}'",
			"alter database configuration for test as {transaction_isolation: REPEATABLE-READ, lower_case_table_names: 0} ",
		),
		roundTripSQL("show profiles"),
		formatsAs("CREATE TABLE new_t1 LIKE t1", "create table new_t1 like t1"),
		formatsAs("CREATE TABLE new_t1 LIKE test.t1", "create table new_t1 like test.t1"),
		// issue #25119: the IF NOT EXISTS clause must be preserved for the
		// CREATE TABLE ... LIKE form (it was previously dropped by the parser).
		formatsAs("CREATE TABLE IF NOT EXISTS new_t1 LIKE t1", "create table if not exists new_t1 like t1"),
		formatsAs(
			"CREATE TEMPORARY TABLE IF NOT EXISTS new_t1 LIKE t1",
			"create temporary table if not exists new_t1 like t1",
		),
		roundTripSQL("show privileges"),
		roundTripSQL("show events from db1"),
		roundTripSQL("show collation"),
		roundTripSQL("show plugins"),
		roundTripSQL("show procedure status"),
		roundTripSQL("show triggers from db1 where 1"),
		roundTripSQL("show engines"),
		roundTripSQL("show config"),
		roundTripSQL("show grants"),
		formatsAs("show grants for 'test'@'localhost'", "show grants for test@localhost"),
		roundTripSQL("show table status from t1"),
		roundTripSQL("show table status from t1"),
		roundTripSQL("grant connect on account * to role_r1"),
		roundTripSQL("select password from t1"),
		roundTripSQL("create table t1 (a datetime on update CURRENT_TIMESTAMP(1))"),
		formatsAs(
			`create table table10 (a int primary key, b varchar(10)) checksum=0 COMMENT="asdf"`,
			"create table table10 (a int primary key, b varchar(10)) checksum = 0 comment = 'asdf'",
		),
		formatsAs("commit work", "commit"),
		roundTripSQL("select * from tables"),
		roundTripSQL("update t1 set a = default"),
		formatsAs("truncate t1", "truncate table t1"),
		roundTripSQL("truncate table t1"),
		formatsAs("truncate db1.t1", "truncate table db1.t1"),
		roundTripSQL("truncate table db1.t1"),
		roundTripSQL("upgrade account all with retry 10"),
		roundTripSQL("upgrade account all"),
		formatsAs("upgrade account 'acc1' with retry 5", "upgrade account acc1 with retry 5"),
		formatsAs("upgrade account 'acc1'", "upgrade account acc1"),
		roundTripSQL("explain select * from emp"),
		formatsAs("explain verbose select * from emp", "explain (verbose) select * from emp"),
		formatsAs("explain analyze select * from emp", "explain (analyze) select * from emp"),
		formatsAs("explain analyze verbose select * from emp", "explain (analyze,verbose) select * from emp"),
		roundTripSQL("explain (analyze true,verbose false) select * from emp"),
		roundTripSQL("explain (analyze true,verbose false,format json) select * from emp"),
		formatsAs(
			"explain phyplan select * from emp where sal > 3000",
			"explain (phyplan) select * from emp where sal > 3000",
		),
		formatsAs("explain phyplan verbose select * from emp", "explain (phyplan,verbose) select * from emp"),
		formatsAs("explain phyplan analyze select * from emp", "explain (phyplan,analyze) select * from emp"),
		roundTripSQL("explain (phyplan true,verbose false) select * from emp"),
		roundTripSQL("explain (phyplan true,verbose false,format json) select * from emp"),
		roundTripSQL("explain (phyplan true,analyze true,verbose true) select * from emp"),
		formatsAs(
			"with t11 as (select * from t1) update t11 join t2 on t11.a = t2.b set t11.b = 1 where t2.a > 1",
			"with t11 as (select * from t1) update t11 inner join t2 on t11.a = t2.b set t11.b = 1 where t2.a > 1",
		),
		formatsAs(
			"UPDATE items,(SELECT id FROM items WHERE id IN (SELECT id FROM items WHERE retail / wholesale >= 1.3 AND quantity < 100)) AS discounted SET items.retail = items.retail * 0.9 WHERE items.id = discounted.id",
			"update items cross join (select id from items where id in (select id from items where retail / wholesale >= 1.3 and quantity < 100)) as discounted set items.retail = items.retail * 0.9 where items.id = discounted.id",
		),
		formatsAs("UPDATE IGNORE t SET a = 1 WHERE id = 2", "update ignore t set a = 1 where id = 2"),
		formatsAs(
			"UPDATE t SET remark = c.province FROM company c WHERE c.id = t.company_id",
			"update t set remark = c.province from company as c where c.id = t.company_id",
		),
		formatsAs(
			"UPDATE vec_join_case t SET remark = CONCAT('hot-', c.province) FROM company c WHERE c.id = t.company_id AND l2_distance(embedding, \"[0.2,0.2,0.3,0.3]\") < 0.35",
			"update vec_join_case as t set remark = CONCAT(hot-, c.province) from company as c where c.id = t.company_id and l2_distance(embedding, [0.2,0.2,0.3,0.3]) < 0.35",
		),
		formatsAs(
			"UPDATE t SET a = b.x FROM b, c WHERE t.id = b.id AND b.k = c.k",
			"update t set a = b.x from b cross join c where t.id = b.id and b.k = c.k",
		),
		formatsAs(
			"WITH cc AS (SELECT * FROM company) UPDATE t SET remark = c.province FROM cc c WHERE c.id = t.company_id",
			"with cc as (select * from company) update t set remark = c.province from cc as c where c.id = t.company_id",
		),
		formatsAs(
			"UPDATE t1 JOIN t2 ON t1.k = t2.k SET t1.v = t2.v FROM t3 WHERE t3.id = t1.id",
			"update t1 inner join t2 on t1.k = t2.k set t1.v = t2.v from t3 where t3.id = t1.id",
		),
		// FROM b JOIN c ON ... — the FROM-clause join tree must keep its
		// grouping after Format so round-tripping does not change the
		// associativity. (Cross-joining target+source previously dropped
		// the parens and re-parsed as (t CROSS b) JOIN c.)
		formatsAs(
			"UPDATE t SET v = c.v FROM b JOIN c ON b.k = c.k WHERE t.id = b.id",
			"update t set v = c.v from b inner join c on b.k = c.k where t.id = b.id",
		),
		formatsAs(
			"UPDATE t SET v = c.v FROM b LEFT JOIN c ON b.k = c.k WHERE t.id = b.id",
			"update t set v = c.v from b left join c on b.k = c.k where t.id = b.id",
		),
		// FROM "b, c JOIN d ON ..." parses to b CROSS (c INNER d). Without
		// the right-operand paren the round-trip would re-parse as
		// (b CROSS c) INNER d, changing the ON's binding.
		formatsAs(
			"UPDATE t SET v = d.v FROM b, c JOIN d ON c.k = d.k WHERE t.id = b.id AND b.k = c.k",
			"update t set v = d.v from b cross join (c inner join d on c.k = d.k) where t.id = b.id and b.k = c.k",
		),
		// Same shape but the inner join is LEFT, where the associativity
		// change is also a semantic change (which side is preserved).
		formatsAs(
			"UPDATE t SET v = d.v FROM b, c LEFT JOIN d ON c.k = d.k WHERE t.id = b.id AND b.k = c.k",
			"update t set v = d.v from b cross join (c left join d on c.k = d.k) where t.id = b.id and b.k = c.k",
		),
		formatsAs(
			"with t2 as (select * from t1) DELETE FROM a1, a2 USING t1 AS a1 INNER JOIN t2 AS a2 WHERE a1.id=a2.id;",
			"with t2 as (select * from t1) delete from a1, a2 using t1 as a1 inner join t2 as a2 where a1.id = a2.id",
		),
		formatsAs(
			"DELETE FROM a1, a2 USING t1 AS a1 INNER JOIN t2 AS a2 WHERE a1.id=a2.id;",
			"delete from a1, a2 using t1 as a1 inner join t2 as a2 where a1.id = a2.id",
		),
		formatsAs(
			"DELETE a1, a2 FROM t1 AS a1 INNER JOIN t2 AS a2 WHERE a1.id=a2.id",
			"delete from a1, a2 using t1 as a1 inner join t2 as a2 where a1.id = a2.id",
		),
		formatsAs(
			"DELETE FROM t1, t2 USING t1 INNER JOIN t2 INNER JOIN t3 WHERE t1.id=t2.id AND t2.id=t3.id",
			"delete from t1, t2 using t1 inner join t2 inner join t3 where t1.id = t2.id and t2.id = t3.id",
		),
		formatsAs(
			"DELETE t1, t2 FROM t1 INNER JOIN t2 INNER JOIN t3 WHERE t1.id=t2.id AND t2.id=t3.id",
			"delete from t1, t2 using t1 inner join t2 inner join t3 where t1.id = t2.id and t2.id = t3.id",
		),
		roundTripSQL("select cast(false as varchar)"),
		roundTripSQL("select cast(a as timestamp)"),
		formatsAs("select cast(\"2022-01-30\" as varchar);", "select cast(2022-01-30 as varchar)"),
		roundTripSQL("select cast(b as timestamp) from t2"),
		formatsAs("select cast(\"2022-01-01 01:23:34\" as varchar)", "select cast(2022-01-01 01:23:34 as varchar)"),
		formatsAs("select 1.2::int;", "select cast(1.2 as int)"),
		roundTripSQL("select serial_extract(col, 1 as varchar(3)) from t1"),
		formatsAs("select binary('Geeksforgeeks')", "select binary(Geeksforgeeks)"),
		formatsAs("show schemas where 1", "show databases where 1"),
		roundTripSQL("select role from t1"),
		formatsAs("select a || 'hello' || 'world' from t1;", "select a or hello or world from t1"),
		formatsAs("select col || 'bar'", "select col or bar"),
		formatsAs("select 'foo' || 'bar'", "select foo or bar"),
		formatsAs("select 'a\\'b'", "select a'b"),
		formatsAs("select char_length('\\n\\t\\r\\b\\0\\_\\%\\\\');", "select char_length(\\n\\t\\r\\b\\0\\_\\%\\\\)"),
		formatsAs("select CAST('10 ' as unsigned);", "select cast(10  as unsigned)"),
		formatsAs("select CAST('10 ' as unsigned integer);", "select cast(10  as integer unsigned)"),
		// issue #25131: `cast(<col> as unsigned)` must render a stable
		// target type. A preceding column reference must not leak into the
		// cast's target type (previously rendered "as <col> unsigned"),
		// otherwise GROUP BY / ORDER BY fail to match the same expression.
		roundTripSQL("select cast(vgpos as unsigned) from t group by cast(vgpos as unsigned) order by cast(vgpos as unsigned)"),
		roundTripSQL("select cast(vgpos as signed) from t group by cast(vgpos as signed)"),
		formatsAs(
			"SELECT ((+0) IN ((0b111111111111111111111111111111111111111111111111111),(rpad(1.0,2048,1)), (32767.1)));",
			"select ((+0) in ((0b111111111111111111111111111111111111111111111111111), (rpad(1.0, 2048, 1)), (32767.1)))",
		),
		roundTripSQL("select 0b111111111111111111111111111111111111111111111111111"),
		formatsAs(
			"select date,format,to_date(date, format) as to_date from t1;",
			"select date, format, to_date(date, format) as to_date from t1",
		),
		formatsAs(
			"select date,format,concat_ws(',',to_date(date, format)) as con from t1;",
			"select date, format, concat_ws(,, to_date(date, format)) as con from t1",
		),
		formatsAs(
			"select date,format,to_date(date, format) as to_date from t1;",
			"select date, format, to_date(date, format) as to_date from t1",
		),
		formatsAs(
			"select date,format,concat_ws(\" \",to_date(date, format),'') as con from t1;",
			"select date, format, concat_ws( , to_date(date, format), ) as con from t1",
		),
		roundTripSQL("select schema()"),
		roundTripSQL("select last_insert_id()"),
		formatsAs("show char set where charset = 'utf8mb4'", "show charset where charset = utf8mb4"),
		formatsAs("show charset where charset = 'utf8mb4'", "show charset where charset = utf8mb4"),
		formatsAs("show character set where charset = 'utf8mb4'", "show charset where charset = utf8mb4"),
		roundTripSQL("show config where a > 1"),
		formatsAs("set @@a = b", "set a = b"),
		formatsAs("set @a = b", "set a = b"),
		formatsAs(
			"CREATE TABLE t1 (datetime datetime, timestamp timestamp, date date)",
			"create table t1 (datetime datetime, timestamp timestamp, date date)",
		),
		formatsAs("SET timestamp=DEFAULT;", "set timestamp = default"),
		formatsAs(
			"SET timestamp=UNIX_TIMESTAMP('2011-07-31 10:00:00')",
			"set timestamp = UNIX_TIMESTAMP(2011-07-31 10:00:00)",
		),
		formatsAs(
			"select ltrim(\"a\"),rtrim(\"a\"),trim(BOTH \"\" from \"a\"),trim(BOTH \" \" from \"a\");",
			"select ltrim(a), rtrim(a), trim(both  from a), trim(both   from a)",
		),
		formatsAs("select rpad('hello', -18446744073709551616, '1');", "select rpad(hello, -18446744073709551616, 1)"),
		formatsAs("select rpad('hello', -18446744073709551616, '1');", "select rpad(hello, -18446744073709551616, 1)"),
		formatsAs(
			"SELECT CONCAT_WS(1471290948102948112341241204312904-23412412-4141, \"a\", \"b\")",
			"select CONCAT_WS(1471290948102948112341241204312904 - 23412412 - 4141, a, b)",
		),
		formatsAs(
			"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 UNION ( SELECT 1 UNION SELECT 1 ) );",
			"select * from t1 where a = any (select 1 union (select 1 union select 1))",
		),
		formatsAs(
			"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 except ( SELECT 1 except SELECT 1 ) );",
			"select * from t1 where a = any (select 1 except (select 1 except select 1))",
		),
		formatsAs(
			"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 intersect ( SELECT 1 intersect SELECT 1 ) );",
			"select * from t1 where a = any (select 1 intersect (select 1 intersect select 1))",
		),
		formatsAs(
			"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 minus ( SELECT 1 minus SELECT 1 ) );",
			"select * from t1 where a = any (select 1 minus (select 1 minus select 1))",
		),
		formatsAs(
			"SELECT * FROM t1 WHERE (a,b) = ANY (SELECT a, max(b) FROM t1 GROUP BY a);",
			"select * from t1 where (a, b) = any (select a, max(b) from t1 group by a)",
		),
		formatsAs("select  (1,2) != ALL (select * from t1);", "select (1, 2) != all (select * from t1)"),
		formatsAs("select s1, s1 = ANY (SELECT s1 FROM t2) from t1;", "select s1, s1 = any (select s1 from t2) from t1"),
		formatsAs(
			"select * from t3 where a >= some (select b from t2);",
			"select * from t3 where a >= some (select b from t2)",
		),
		formatsAs("select 9999999999999999999;", "select 9999999999999999999"),
		formatsAs(
			"select substring('hello', -18446744073709551616, -18446744073709551616);",
			"select substring(hello, -18446744073709551616, -18446744073709551616)",
		),
		formatsAs(
			"select substring('hello', -18446744073709551616, 1);",
			"select substring(hello, -18446744073709551616, 1)",
		),
		formatsAs("select space(18446744073709551616);", "select space(18446744073709551616)"),
		formatsAs("select space(-18446744073709551616);", "select space(-18446744073709551616)"),
		formatsAs(
			"select ltrim(\"a\"),rtrim(\"a\"),trim(BOTH \"\" from \"a\"),trim(BOTH \" \" from \"a\");",
			"select ltrim(a), rtrim(a), trim(both  from a), trim(both   from a)",
		),
		formatsAs("SELECT (rpad(1.0, 2048,1)) IS NOT FALSE;", "select (rpad(1.0, 2048, 1)) is not false"),
		formatsAs("SELECT 1 is unknown;", "select 1 is unknown"),
		formatsAs("SELECT false is not unknown;", "select false is not unknown"),
		formatsAs("SELECT 1 is true;", "select 1 is true"),
		formatsAs("SELECT false is not true;", "select false is not true"),
		formatsAs("SELECT 1 is false;", "select 1 is false"),
		formatsAs("SELECT false is not false;", "select false is not false"),
		formatsAs(
			"SELECT FROM_UNIXTIME(99999999999999999999999999999999999999999999999999999999999999999);",
			"select FROM_UNIXTIME(99999999999999999999999999999999999999999999999999999999999999999)",
		),
		formatsAs(
			"SELECT FROM_UNIXTIME(2147483647) AS c1, FROM_UNIXTIME(2147483648) AS c2, FROM_UNIXTIME(2147483647.9999999) AS c3, FROM_UNIXTIME(32536771199) AS c4,FROM_UNIXTIME(32536771199.9999999) AS c5;",
			"select FROM_UNIXTIME(2147483647) as c1, FROM_UNIXTIME(2147483648) as c2, FROM_UNIXTIME(2147483647.9999999) as c3, FROM_UNIXTIME(32536771199) as c4, FROM_UNIXTIME(32536771199.9999999) as c5",
		),
		formatsAs(
			"select date_add(\"1997-12-31 23:59:59\",INTERVAL -100000 YEAR);",
			"select date_add(1997-12-31 23:59:59, INTERVAL -100000 year)",
		),
		formatsAs("SELECT ADDDATE(DATE'2021-01-01', INTERVAL 1 DAY);", "select ADDDATE(DATE(2021-01-01), INTERVAL 1 day)"),
		formatsAs(
			"SELECT DATE_ADD('2025-12-01', INTERVAL ((5*11)%180) DAY);",
			"select DATE_ADD(2025-12-01, INTERVAL ((5 * 11) % 180) day)",
		),
		formatsAs("select '2007-01-01' + interval a day from t1;", "select 2007-01-01 + INTERVAL a day from t1"),
		formatsAs(
			"SELECT CAST(COALESCE(t0.c0, -1) AS UNSIGNED) IS TRUE FROM t0;",
			"select cast(COALESCE(t0.c0, -1) as unsigned) is true from t0",
		),
		formatsAs(
			"select Fld1, variance(Fld2) as q from t1 group by Fld1 having q is not null;",
			"select Fld1, variance(Fld2) as q from t1 group by Fld1 having q is not null",
		),
		formatsAs("select variance(-99999999999999999.99999);", "select variance(-99999999999999999.99999)"),
		roundTripSQL("select Fld1, std(Fld2) from t1 group by Fld1 having variance(Fld2) is not null"),
		roundTripSQL("select Fld1, std(Fld2) from t1 group by Fld1 with rollup having variance(Fld2) is not null"),
		formatsAs(
			"select a.f1 as a, a.f1 > b.f1 as gt, a.f1 < b.f1 as lt, a.f1<=>b.f1 as eq from t1 a, t1 b;",
			"select a.f1 as a, a.f1 > b.f1 as gt, a.f1 < b.f1 as lt, a.f1 <=> b.f1 as eq from t1 as a cross join t1 as b",
		),
		formatsAs(
			"select var_samp(s) as '0.5', var_pop(s) as '0.25' from bug22555;",
			"select var_samp(s) as 0.5, var_pop(s) as 0.25 from bug22555",
		),
		formatsAs(
			"select var_samp(s) as 'null', var_pop(s) as 'null' from bug22555;",
			"select var_samp(s) as null, var_pop(s) as null from bug22555",
		),
		roundTripSQL("select cast(variance(ff) as decimal(10, 3)) from t2"),
		formatsAs("SELECT GROUP_CONCAT(DISTINCT 2) from t1", "select GROUP_CONCAT(distinct 2 separator ,) from t1"),
		formatsAs(
			"SELECT GROUP_CONCAT(DISTINCT a order by a) from t1",
			"select GROUP_CONCAT(distinct a order by a separator ,) from t1",
		),
		roundTripSQL("select variance(2) from t1"),
		formatsAs(
			"select SQL_BIG_RESULT bit_and(col), bit_or(col) from t1 group by col;",
			"select sql_big_result bit_and(col), bit_or(col) from t1 group by col",
		),
		roundTripSQL("select sql_small_result t2.id, avg(rating + 0.0e0) from t2 group by t2.id"),
		roundTripSQL("select sql_small_result t2.id, avg(rating) from t2 group by t2.id"),
		formatsAs(
			"select any_value(name), avg(value1), std(value1), variance(value1) from t1, t2 where t1.id = t2.id group by t1.id",
			"select any_value(name), avg(value1), std(value1), variance(value1) from t1 cross join t2 where t1.id = t2.id group by t1.id",
		),
		roundTripSQL("select id, avg(value1), std(value1), variance(value1) from t1 group by id"),
		roundTripSQL("select i, count(*), std(s1 / s2) from bug22555 group by i order by i"),
		roundTripSQL("select i, count(*), variance(s1 / s2) from bug22555 group by i order by i"),
		roundTripSQL("select i, count(*), variance(s1 / s2) from bug22555 group by i order by i"),
		formatsAs(
			"select name, avg(value1), std(value1), variance(value1) from t1, t2 where t1.id = t2.id group by t1.id",
			"select name, avg(value1), std(value1), variance(value1) from t1 cross join t2 where t1.id = t2.id group by t1.id",
		),
		formatsAs(
			"select sum(all a),count(all a),avg(all a),std(all a),variance(all a),bit_or(all a),bit_and(all a),min(all a),max(all a),min(all c),max(all c) from t",
			"select sum(all a), count(all a), avg(all a), std(all a), variance(all a), bit_or(all a), bit_and(all a), min(all a), max(all a), min(all c), max(all c) from t",
		),
		formatsAs(
			"insert into t1 values (date_add(NULL, INTERVAL 1 DAY));",
			"insert into t1 values (date_add(null, INTERVAL 1 day))",
		),
		formatsAs(
			"replace into t1 values (date_add(NULL, INTERVAL 1 DAY));",
			"replace into t1 values (date_add(null, INTERVAL 1 day))",
		),
		formatsAs("replace into t_table_dst table t_table_src;", "replace into t_table_dst select * from t_table_src"),
		formatsAs(
			"replace into t_table_dst (id, v) table t_table_src;",
			"replace into t_table_dst (id, v) select * from t_table_src",
		),
		formatsAs(
			"replace into t_table_dst table t_table_src order by id desc limit 1;",
			"replace into t_table_dst select * from t_table_src order by id desc limit 1",
		),
		formatsAs(
			"replace into t_table_dst (id, v) table t_table_src order by id limit 1 offset 1;",
			"replace into t_table_dst (id, v) select * from t_table_src order by id limit 1 offset 1",
		),
		formatsAs("replace low_priority into t_mod values(1, 20);", "replace into t_mod values (1, 20)"),
		formatsAs("replace delayed into t_mod values(1, 30);", "replace into t_mod values (1, 30)"),
		formatsAs(
			"replace low_priority into t_table_dst table t_table_src;",
			"replace into t_table_dst select * from t_table_src",
		),
		formatsAs(
			"SELECT DATE_ADD('2022-02-28 23:59:59.9999', INTERVAL 1 SECOND) '1 second later';",
			"select DATE_ADD(2022-02-28 23:59:59.9999, INTERVAL 1 second) as 1 second later",
		),
		formatsAs("SELECT sum(a) as 'hello' from t1;", "select sum(a) as hello from t1"),
		formatsAs("select stream from t1;", "select stream from t1"),
		formatsAs("SELECT DATE_ADD(\"2017-06-15\", INTERVAL -10 MONTH);", "select DATE_ADD(2017-06-15, INTERVAL -10 month)"),
		roundTripSQL("create table t1 (a varchar)"),
		formatsAs("SELECT (CAST(0x7FFFFFFFFFFFFFFF AS char));", "select (cast(0x7fffffffffffffff as varchar))"),
		formatsAs("select cast(-19999999999999999999 as signed);", "select cast(-19999999999999999999 as signed)"),
		formatsAs("select cast(19999999999999999999 as signed);", "select cast(19999999999999999999 as signed)"),
		formatsAs("select date_sub(now(), interval 1 day) from t1;", "select date_sub(now(), INTERVAL 1 day) from t1"),
		formatsAs("select date_sub(now(), interval '1' day) from t1;", "select date_sub(now(), INTERVAL 1 day) from t1"),
		formatsAs("select date_add(now(), interval '1' day) from t1;", "select date_add(now(), INTERVAL 1 day) from t1"),
		formatsAs("SELECT md.datname as `Database` FROM TT md", "select md.datname as Database from tt as md"),
		formatsAs("select * from t where a = `Hello`", "select * from t where a = Hello"),
		formatsAs(
			"CREATE VIEW v AS SELECT * FROM t WHERE t.id = f(t.name);",
			"create view v as select * from t where t.id = f(t.name)",
		),
		formatsAs(
			"ALTER VIEW v AS SELECT * FROM t WHERE t.id = f(t.name);",
			"alter view v as select * from t where t.id = f(t.name)",
		),
		formatsAs(
			"CREATE VIEW v AS SELECT qty, price, qty*price AS value FROM t;",
			"create view v as select qty, price, qty * price as value from t",
		),
		formatsAs(
			"ALTER VIEW v AS SELECT qty, price, qty*price AS value FROM t;",
			"alter view v as select qty, price, qty * price as value from t",
		),
		roundTripSQL("create view v_today (today) as select current_day from t"),
		roundTripSQL("alter view v_today (today) as select current_day from t"),
		roundTripSQL("explain (analyze true,verbose false) select * from emp"),
		roundTripSQL("select quarter from ontime limit 1"),
		roundTripSQL("select month from ontime limit 1"),
		roundTripSQL("with tw as (select * from t2), tf as (select * from t3) select * from tw where a > 1"),
		roundTripSQL("with tw as (select * from t2) select * from tw where a > 1"),
		formatsAs("create table t (a double(13))  // comment", "create table t (a double(13))"),
		formatsAs("create table t (a double(13))  -- comment", "create table t (a double(13))"),
		roundTripSQL("select a as promo_revenue from (select * from r) as c_orders(c_custkey, c_count)"),
		roundTripSQL("select extract(year from l_shipdate) as l_year from t"),
		formatsAs(
			"select * from R join S on R.uid = S.uid where l_shipdate <= date '1998-12-01' - interval '112' day",
			"select * from r inner join s on R.uid = S.uid where l_shipdate <= date(1998-12-01) - INTERVAL 112 day",
		),
		roundTripSQL("create table deci_table (a decimal(10, 5))"),
		roundTripSQL("create table deci_table (a decimal(20, 5))"),
		roundTripSQL("create table deci_table (a decimal(65, 30))"),
		formatsAs("create table deci_table (a decimal)", "create table deci_table (a decimal(10))"),
		formatsAs("create table deci_table (a numeric)", "create table deci_table (a numeric(10))"),
		roundTripSQL("create table deci_table (a decimal(20))"),
		roundTripSQL("select substr(name, 5) from t1"),
		roundTripSQL("select substring(name, 5) from t1"),
		roundTripSQL("select substr(name, 5, 3) from t1"),
		roundTripSQL("select substring(name, 5, 3) from t1"),
		formatsAs("select * from R join S on R.uid = S.uid", "select * from r inner join s on R.uid = S.uid"),
		formatsAs(
			"create table t (a int, b char, key idx1 type zonemap (a, b))",
			"create table t (a int, b char, index idx1 using zonemap (a, b))",
		),
		roundTripSQL("create table t (a int, index idx1 using zonemap (a))"),
		roundTripSQL("create table t (a int, index idx1 using bsi (a))"),
		formatsAs("set @@sql_mode ='TRADITIONAL'", "set sql_mode = TRADITIONAL"),
		formatsAs("set @@session.sql_mode ='TRADITIONAL'", "set sql_mode = TRADITIONAL"),
		formatsAs("set session sql_mode ='TRADITIONAL'", "set sql_mode = TRADITIONAL"),
		roundTripSQL("select @session.tx_isolation"),
		formatsAs("select @@session.tx_isolation", "select @@tx_isolation"),
		roundTripSQL("select @@tx_isolation"),
		formatsAs("select @@SESSION.tx_isolation", "select @@tx_isolation"),
		roundTripSQL("select @@global.tx_isolation"),
		formatsAs("select @@GLOBAL.tx_isolation", "select @@global.tx_isolation"),
		formatsAs(
			"/* mysql-connector-java-8.0.27 (Revision: e920b979015ae7117d60d72bcc8f077a839cd791) */SHOW VARIABLES;",
			"show variables",
		),
		roundTripSQL("create index idx1 using bsi on a (a)"),
		formatsAs(
			"INSERT INTO pet VALUES row('Sunsweet05','Dsant05','otter','f',30.11,2), row('Sunsweet06','Dsant06','otter','m',30.11,3);",
			"insert into pet values (Sunsweet05, Dsant05, otter, f, 30.11, 2), (Sunsweet06, Dsant06, otter, m, 30.11, 3)",
		),
		formatsAs(
			"INSERT INTO t1 SET f1 = -1.0e+30, f2 = 'exore', f3 = 123",
			"insert into t1 (f1, f2, f3) values (-1.0e+30, exore, 123)",
		),
		formatsAs("INSERT INTO t1 SET f1 = -1;", "insert into t1 (f1) values (-1)"),
		formatsAs(
			"INSERT INTO t1 (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=VALUES(a)+VALUES(b), b=VALUES(a)+VALUES(c);",
			"insert into t1 (a, b, c) values (1, 2, 3), (4, 5, 6) on duplicate key update c = VALUES(a) + VALUES(b), b = VALUES(a) + VALUES(c)",
		),
		formatsAs(
			"INSERT INTO t1 (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=2, b=3;",
			"insert into t1 (a, b, c) values (1, 2, 3), (4, 5, 6) on duplicate key update c = 2, b = 3",
		),
		formatsAs(
			"INSERT INTO t1 (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=2/2, b=3;",
			"insert into t1 (a, b, c) values (1, 2, 3), (4, 5, 6) on duplicate key update c = 2 / 2, b = 3",
		),
		formatsAs(
			"insert into t1 values (18446744073709551615), (0xFFFFFFFFFFFFFFFE), (18446744073709551613), (18446744073709551612)",
			"insert into t1 values (18446744073709551615), (0xfffffffffffffffe), (18446744073709551613), (18446744073709551612)",
		),
		formatsAs(
			"REPLACE INTO pet VALUES row('Sunsweet05','Dsant05','otter','f',30.11,2), row('Sunsweet06','Dsant06','otter','m',30.11,3);",
			"replace into pet values (Sunsweet05, Dsant05, otter, f, 30.11, 2), (Sunsweet06, Dsant06, otter, m, 30.11, 3)",
		),
		formatsAs(
			"REPLACE INTO t1 SET f1 = -1.0e+30, f2 = 'exore', f3 = 123",
			"replace into t1 (f1, f2, f3) values (-1.0e+30, exore, 123)",
		),
		formatsAs("REPLACE INTO t1 SET f1 = -1;", "replace into t1 (f1) values (-1)"),
		formatsAs(
			"replace into t1 values (18446744073709551615), (0xFFFFFFFFFFFFFFFE), (18446744073709551613), (18446744073709551612)",
			"replace into t1 values (18446744073709551615), (0xfffffffffffffffe), (18446744073709551613), (18446744073709551612)",
		),
		formatsAs(
			"create table t (a int) properties(\"host\" = \"127.0.0.1\", \"port\" = \"8239\", \"user\" = \"mysql_user\", \"password\" = \"mysql_passwd\")",
			"create table t (a int) properties('host' = '127.0.0.1', 'port' = '8239', 'user' = 'mysql_user', 'password' = 'mysql_passwd')",
		),
		roundTripSQL("create table t (a int) properties('a' = 'b')"),
		roundTripSQL("create table t (a int, b char, check (1 + 1) enforced)"),
		formatsAs(
			"create table t (a int, constraint positive_a check (a > 0))",
			"create table t (a int, constraint positive_a check (a > 0) enforced)",
		),
		roundTripSQL("create table t (a int, b char, foreign key sdf (a, b) references b(a asc, b desc))"),
		roundTripSQL("create table t (a int, b char, constraint sdf foreign key (a, b) references b(a asc, b desc))"),
		roundTripSQL("create table t (a int, b char, constraint sdf foreign key dddd (a, b) references b(a asc, b desc))"),
		roundTripSQL("create table t (a int, b char, unique key idx (a, b))"),
		roundTripSQL("create table t (a int, b char, index if not exists idx (a, b))"),
		formatsAs(
			"create table t (a int, b char, fulltext idx (a, b) async)",
			"create table t (a int, b char, fulltext idx (a, b) ASYNC )",
		),
		formatsAs(
			"create table t (a int, b char, constraint p1 primary key idx using hash (a, b))",
			"create table t (a int, b char, constraint p1 primary key idx using none (a, b))",
		),
		roundTripSQL("create table t (a int, b char, primary key idx (a, b))"),
		roundTripSQL("create external table t (a int) infile 'data.txt'"),
		roundTripSQL("create external table t (a int) infile {'filepath'='data.txt', 'compression'='none'}"),
		roundTripSQL("create external table t (a int) infile {'filepath'='data.txt', 'compression'='auto'}"),
		roundTripSQL("create external table t (a int) infile {'filepath'='data.txt', 'compression'='lz4'}"),
		formatsAs(
			"create external table t (a int) infile 'data.txt' FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY ''",
			"create external table t (a int) infile 'data.txt' fields terminated by '' optionally enclosed by '' lines terminated by ''",
		),
		formatsAs("SET NAMES 'utf8mb4' COLLATE 'utf8mb4_general_ci'", "set names = utf8mb4 utf8mb4_general_ci"),
		roundTripSQL("insert into cms values (null, default)"),
		roundTripSQL("replace into cms values (null, default)"),
		formatsAs("create database `show`", "create database show"),
		roundTripSQL("create table table16 (1a20 int, 1e int)"),
		roundTripSQL("insert into t2 values (-3, 2)"),
		roundTripSQL("replace into t2 values (-3, 2)"),
		formatsAs(
			"select spID,userID,score from t1 where spID>(userID-1);",
			"select spID, userID, score from t1 where spID > (userID - 1)",
		),
		formatsAs(
			"CREATE TABLE t2(product VARCHAR(32),country_id INTEGER NOT NULL,year INTEGER,profit INTEGER)",
			"create table t2 (product varchar(32), country_id integer not null, year integer, profit integer)",
		),
		roundTripSQL("insert into numtable values (255, 65535, 4294967295, 18446744073709551615)"),
		roundTripSQL("replace into numtable values (255, 65535, 4294967295, 18446744073709551615)"),
		roundTripSQL("create table numtable (a tinyint unsigned, b smallint unsigned, c int unsigned, d bigint unsigned)"),
		formatsAs(
			"SELECT userID as user, MAX(score) as max FROM t1 GROUP BY userID order by user",
			"select userID as user, MAX(score) as max from t1 group by userID order by user",
		),
		formatsAs(
			"load data infile 'test/loadfile5' ignore INTO TABLE T.A FIELDS TERMINATED BY  ',' (@,@,c,d,e,f)",
			"load data infile 'test/loadfile5' ignore into table t.a fields terminated by , (, , c, d, e, f)",
		),
		formatsAs(
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY '';",
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat fields terminated by '' optionally enclosed by '' lines terminated by ''",
		),
		roundTripSQL("load data local infile 'data' replace into table db.a (a, b, @vc, @vd) set a = @vc != 0, d = @vd != 1"),
		formatsAs(
			"load data local infile 'data' replace into table db.a lines starting by '#' terminated by '\t' ignore 2 lines",
			"load data local infile 'data' replace into table db.a lines starting by # terminated by \t ignore 2 lines",
		),
		formatsAs(
			"load data local infile 'data' replace into table db.a lines starting by '#' terminated by '\t' ignore 2 rows",
			"load data local infile 'data' replace into table db.a lines starting by # terminated by \t ignore 2 lines",
		),
		formatsAs(
			"load data local infile 'data' replace into table db.a lines terminated by '\t' starting by '#' ignore 2 lines",
			"load data local infile 'data' replace into table db.a lines starting by # terminated by \t ignore 2 lines",
		),
		formatsAs(
			"load data local infile 'data' replace into table db.a lines terminated by '\t' starting by '#' ignore 2 rows",
			"load data local infile 'data' replace into table db.a lines starting by # terminated by \t ignore 2 lines",
		),
		formatsAs(
			"load data infile 'data.txt' into table db.a fields terminated by '\t' escaped by '\t'",
			"load data infile 'data.txt' into table db.a fields terminated by \t escaped by \t",
		),
		formatsAs(
			"load data infile 'data.txt' into table db.a fields terminated by '\t' enclosed by '\t' escaped by '\t'",
			"load data infile 'data.txt' into table db.a fields terminated by \t enclosed by \t escaped by \t",
		),
		roundTripSQL("load data infile 'data.txt' into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='auto'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='none'} into table db.a"),
		roundTripSQL("create external table t (a int) infile 'data.txt'"),
		roundTripSQL("create external table t (a int) infile {'filepath'='data.txt', 'compression'='none'}"),
		roundTripSQL("create external table t (a int) infile {'filepath'='data.txt', 'compression'='auto'}"),
		roundTripSQL("create external table t (a int) infile {'filepath'='data.txt', 'compression'='lz4'}"),
		formatsAs(
			"create external table t (a int) infile 'data.txt' FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY ''",
			"create external table t (a int) infile 'data.txt' fields terminated by '' optionally enclosed by '' lines terminated by ''",
		),
		formatsAs(
			"create external table t (a int) URL s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
			"create external table t (a int) url s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
		),
		formatsAs(
			"load data infile 'test/loadfile5' ignore INTO TABLE T.A FIELDS TERMINATED BY  ',' (@,@,c,d,e,f)",
			"load data infile 'test/loadfile5' ignore into table t.a fields terminated by , (, , c, d, e, f)",
		),
		formatsAs(
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY '';",
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat fields terminated by '' optionally enclosed by '' lines terminated by ''",
		),
		formatsAs(
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY '' parallel 'true';",
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat fields terminated by '' optionally enclosed by '' lines terminated by '' parallel 'true' strict 'true' ",
		),
		formatsAs(
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY '' parallel 'true' strict 'true';",
			"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat fields terminated by '' optionally enclosed by '' lines terminated by '' parallel 'true' strict 'true' ",
		),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='auto'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='none'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='GZIP'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='BZIP2'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='FLATE'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='LZW'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='ZLIB'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='LZ4'} into table db.a"),
		formatsAs(
			"LOAD DATA URL s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} into table db.a",
			"load data url s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} into table db.a",
		),
		roundTripSQL(`load data url s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'} into table t1`),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='GZIP'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='BZIP2'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='FLATE'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='LZW'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='ZLIB'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='LZ4'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'format'='jsonline', 'jsondata'='array'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'format'='jsonline', 'jsondata'='object'} into table db.a"),
		roundTripSQL("load data infile {'filepath'='data.txt', 'compression'='BZIP2', 'format'='jsonline', 'jsondata'='object'} into table db.a"),
		roundTripSQL("load data inline format='jsonline', data='[1,2,3,4]', jsontype='array' into table t1"),
		formatsAs(
			"show tables from test01 where tables_in_test01 like '%t2%'",
			"show tables from test01 where tables_in_test01 like %t2%",
		),
		formatsAs(
			"select userID,MAX(score) max_score from t1 where userID <2 || userID > 3 group by userID order by max_score",
			"select userID, MAX(score) as max_score from t1 where userID < 2 or userID > 3 group by userID order by max_score",
		),
		roundTripSQL("select c1, -c2 from t2 order by -c1 desc"),
		formatsAs(
			"select * from t1 where spID>2 AND userID <2 || userID >=2 OR userID < 2 limit 3",
			"select * from t1 where spID > 2 and userID < 2 or userID >= 2 or userID < 2 limit 3",
		),
		formatsAs(
			"select * from t10 where (b='ba' or b='cb') and (c='dc' or c='ed');",
			"select * from t10 where (b = ba or b = cb) and (c = dc or c = ed)",
		),
		formatsAs(
			"select CAST(userID AS DOUBLE) cast_double, CAST(userID AS FLOAT(3)) cast_float , CAST(userID AS REAL) cast_real, CAST(userID AS SIGNED) cast_signed, CAST(userID AS UNSIGNED) cast_unsigned from t1 limit 2",
			"select cast(userID as double) as cast_double, cast(userID as float(3)) as cast_float, cast(userID as real) as cast_real, cast(userID as signed) as cast_signed, cast(userID as unsigned) as cast_unsigned from t1 limit 2",
		),
		roundTripSQL("select distinct name as name1 from t1"),
		formatsAs(
			"select userID, userID DIV 2 as user_dir, userID%2 as user_percent, userID MOD 2 as user_mod from t1",
			"select userID, userID div 2 as user_dir, userID % 2 as user_percent, userID % 2 as user_mod from t1",
		),
		formatsAs(
			"select sum(score) as sum from t1 where spID=6 group by score order by sum desc",
			"select sum(score) as sum from t1 where spID = 6 group by score order by sum desc",
		),
		formatsAs(
			"select userID,count(score) from t1 where userID>2 group by userID having count(score)>1",
			"select userID, count(score) from t1 where userID > 2 group by userID having count(score) > 1",
		),
		formatsAs(
			"SELECT product, SUM(profit),AVG(profit) FROM t2 where product<>'TV' GROUP BY product order by product asc",
			"select product, SUM(profit), AVG(profit) from t2 where product != TV group by product order by product asc",
		),
		formatsAs(
			"SELECT product, SUM(profit),AVG(profit) FROM t2 where product='Phone' GROUP BY product order by product asc",
			"select product, SUM(profit), AVG(profit) from t2 where product = Phone group by product order by product asc",
		),
		formatsAs(
			"select sum(col_1d),count(col_1d),avg(col_1d),min(col_1d),max(col_1d) from tbl1 group by col_1e",
			"select sum(col_1d), count(col_1d), avg(col_1d), min(col_1d), max(col_1d) from tbl1 group by col_1e",
		),
		formatsAs(
			"select u.a, (select t.a from sa.t, u) from u, (select t.a, u.a from sa.t, u where t.a = u.a) as t where (u.a, u.b, u.c) in (select t.a, u.a, t.b * u.b tubb from t)",
			"select u.a, (select t.a from sa.t cross join u) from u cross join (select t.a, u.a from sa.t cross join u where t.a = u.a) as t where (u.a, u.b, u.c) in (select t.a, u.a, t.b * u.b as tubb from t)",
		),
		formatsAs("select u.a, (select t.a from sa.t, u) from u", "select u.a, (select t.a from sa.t cross join u) from u"),
		formatsAs(
			"select t.a, u.a, t.b * u.b from sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000 order by t.a desc, u.a asc, v.d asc, tubb limit 200 offset 100",
			"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000 order by t.a desc, u.a asc, v.d asc, tubb limit 200 offset 100",
		),
		formatsAs(
			"select t.a, u.a, t.b * u.b from sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000",
			"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000",
		),
		formatsAs(
			"select t.a, u.a, t.b * u.b from sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b)",
			"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b)",
		),
		formatsAs(
			"SELECT t.a,u.a,t.b * u.b FROM sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b",
			"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b",
		),
		roundTripSQL("select avg(u.a), count(u.b), cast(u.c as varchar) from u"),
		roundTripSQL("select avg(u.a), count(*) from u"),
		roundTripSQL("select approx_count(*) from u"),
		roundTripSQL("select avg(u.a), count(u.b) from u"),
		roundTripSQL("select sum(col_1d) from tbl1 where col_1d < 13 group by col_1e"),
		formatsAs(
			"select sum(col_1a),count(col_1b),avg(col_1c),min(col_1d),max(col_1d) from tbl1",
			"select sum(col_1a), count(col_1b), avg(col_1c), min(col_1d), max(col_1d) from tbl1",
		),
		formatsAs("insert into tbl1 values (0,1,5,11, \"a\")", "insert into tbl1 values (0, 1, 5, 11, a)"),
		formatsAs("replace into tbl1 values (0,1,5,11, \"a\")", "replace into tbl1 values (0, 1, 5, 11, a)"),
		roundTripSQL("create table tbl1 (col_1a tinyint, col_1b smallint, col_1c int, col_1d bigint, col_1e char(10) not null)"),
		roundTripSQL("insert into numtable values (4, 1.234567891, 1.234567891)"),
		roundTripSQL("insert into numtable values (3, 1.234567, 1.234567)"),
		roundTripSQL("replace into numtable values (4, 1.234567891, 1.234567891)"),
		roundTripSQL("replace into numtable values (3, 1.234567, 1.234567)"),
		roundTripSQL("create table numtable (id int, fl float, dl double)"),
		roundTripSQL("drop table if exists numtable"),
		formatsAs("create table table17 (`index` int)", "create table table17 (index int)"),
		roundTripSQL("create table table19$ (a int)"),
		formatsAs(
			"create table `aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` (aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa int);",
			"create table aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa (aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa int)",
		),
		formatsAs("create table table12 (`a ` int)", "create table table12 (a  int)"),
		formatsAs("create table `table11 ` (a int)", "create table table11  (a int)"),
		formatsAs(
			"create table table10 (a int primary key, b varchar(10)) checksum=0 COMMENT=\"asdf\"",
			"create table table10 (a int primary key, b varchar(10)) checksum = 0 comment = 'asdf'",
		),
		formatsAs(
			"create temporary table table05 ( a int, b char(10));",
			"create temporary table table05 (a int, b char(10))",
		),
		formatsAs(
			"create table table15 (a varchar(5) default 'abcde')",
			"create table table15 (a varchar(5) default abcde)",
		),
		formatsAs(
			"create table table01 (a TINYINT primary key, b SMALLINT SIGNED, c INT UNSIGNED, d BIGINT not null , e FLOAT unique,f DOUBLE, g CHAR(10), h VARCHAR(20))",
			"create table table01 (a tinyint primary key, b smallint, c int unsigned, d bigint not null, e float unique, f double, g char(10), h varchar(20))",
		),
		formatsAs(
			"create database test04 CHARACTER SET=utf8 collate=utf8_general_ci ENCRYPTION='N'",
			"create database test04 character set utf8 collate utf8_general_ci encryption N",
		),
		formatsAs(
			"create database test03 DEFAULT CHARACTER SET utf8 collate utf8_general_ci ENCRYPTION 'Y'",
			"create database test03 default character set utf8 collate utf8_general_ci encryption Y",
		),
		roundTripSQL("drop database if exists t01234567890123456789012345678901234567890123456789012345678901234567890123456789"),
		roundTripSQL("select distinct a from t"),
		formatsAs("select * from t where a like 'a%'", "select * from t where a like a%"),
		roundTripSQL("select sysdate(), curtime(22) from t"),
		roundTripSQL("select sysdate(), curtime from t"),
		formatsAs(
			"select current_time(), current_timestamp, lacalTIMe(89), utc_time() from t",
			"select current_time(), current_timestamp(), lacalTIMe(89), utc_time() from t",
		),
		formatsAs(
			"select current_user(), current_role(), current_date, utc_date from t",
			"select current_user(), current_role(), current_date(), utc_date() from t",
		),
		roundTripSQL("select ascii(a), collation(b), hour(c), microsecond(d) from t"),
		formatsAs(
			"select dayofmonth('2001-11-00'), month('2005-00-00') from t",
			"select dayofmonth(2001-11-00), month(2005-00-00) from t",
		),
		roundTripSQL("select sum(distinct s) from tbl where 1"),
		formatsAs("select u.a, interval 1 second from t", "select u.a, INTERVAL 1 second from t"),
		formatsAs(
			"select u.a, (select t.a from sa.t, u) from t where (u.a, u.b, u.c) in (select * from t)",
			"select u.a, (select t.a from sa.t cross join u) from t where (u.a, u.b, u.c) in (select * from t)",
		),
		formatsAs(
			"select u.a, (select t.a from sa.t, u) from t where (u.a, u.b, u.c)",
			"select u.a, (select t.a from sa.t cross join u) from t where (u.a, u.b, u.c)",
		),
		formatsAs("select u.a, (select t.a from sa.t, u) from u", "select u.a, (select t.a from sa.t cross join u) from u"),
		formatsAs("select t.a from sa.t, u", "select t.a from sa.t cross join u"),
		roundTripSQL("select t.a from sa.t"),
		formatsAs(
			"create table k1 (id int not null primary key,name varchar(20)) partition by key() partitions 2",
			"create table k1 (id int not null primary key, name varchar(20)) partition by key algorithm = 2 partitions 2",
		),
		formatsAs(
			"create table k1 (id int not null,name varchar(20),unique key (id))partition by key() partitions 2",
			"create table k1 (id int not null, name varchar(20), unique key (id)) partition by key algorithm = 2 partitions 2",
		),
		formatsAs(
			"create table a (a int) partition by key (a, b, db.t.c) (partition xx (subpartition s1, subpartition s3 max_rows = 1000 min_rows = 100))",
			"create table a (a int) partition by key algorithm = 2 (a, b, db.t.c) (partition xx (subpartition s1, subpartition s3 max_rows = 1000 min_rows = 100))",
		),
		formatsAs(
			"create table a (a int) partition by key (a, b, db.t.c) (partition xx row_format = dynamic max_rows = 1000 min_rows = 100)",
			"create table a (a int) partition by key algorithm = 2 (a, b, db.t.c) (partition xx row_format = dynamic max_rows = 1000 min_rows = 100)",
		),
		formatsAs(
			"create table a (a int) engine = 'innodb' row_format = dynamic comment = 'table A' compression = 'lz4' data directory = '/data' index directory = '/index' max_rows = 1000 min_rows = 100",
			"create table a (a int) engine = innodb row_format = dynamic comment = 'table A' compression = 'lz4' data directory = '/data' index directory = '/index' max_rows = 1000 min_rows = 100",
		),
		roundTripSQL("create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) (partition xx values less than (1, 2, 323), partition yy)"),
		formatsAs(
			"create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) partitions 10 subpartition by key (a, b, db.t.c) subpartitions 10",
			"create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) partitions 10 subpartition by key algorithm = 2 (a, b, db.t.c) subpartitions 10",
		),
		roundTripSQL("create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) partitions 10"),
		roundTripSQL("create table a (a int) partition by linear hash (1 + 1234 / 32)"),
		roundTripSQL("create table a (a int) partition by linear key algorithm = 31 (a, b, db.t.c)"),
		formatsAs(
			"create table a (a int) partition by linear key (a, b, db.t.c)",
			"create table a (a int) partition by linear key algorithm = 2 (a, b, db.t.c)",
		),
		roundTripSQL("create table a (a int) partition by list columns (a, b, db.t.c)"),
		roundTripSQL("create table a (a int) partition by list columns (a, b, db.t.c)"),
		roundTripSQL("create table a (a int) partition by range columns (a, b, db.t.c)"),
		roundTripSQL("create table a (a int) partition by range (1 + 21)"),
		roundTripSQL("create table a (a int storage disk constraint cx check (b + c) enforced)"),
		roundTripSQL("create table a (a int storage disk, b int references b(a asc, b desc) match full on delete cascade on update restrict)"),
		roundTripSQL("create table a (a int storage disk, b int)"),
		roundTripSQL("create table a (a int not null default 1 auto_increment unique primary key collate utf8_bin storage disk)"),
		formatsAs(
			`CREATE TABLE tp1 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY(col3) PARTITIONS 4`,
			`create table tp1 (col1 int, col2 char(5), col3 date) partition by key algorithm = 2 (col3) partitions 4`,
		),
		formatsAs(
			`CREATE TABLE tp2 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY(col3)`,
			`create table tp2 (col1 int, col2 char(5), col3 date) partition by key algorithm = 2 (col3)`,
		),
		formatsAs(
			`CREATE TABLE tp3 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY LINEAR KEY(col3) PARTITIONS 5`,
			`create table tp3 (col1 int, col2 char(5), col3 date) partition by linear key algorithm = 2 (col3) partitions 5`,
		),
		formatsAs(
			`CREATE TABLE tp4 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY ALGORITHM = 1 (col3)`,
			`create table tp4 (col1 int, col2 char(5), col3 date) partition by key algorithm = 1 (col3)`,
		),
		formatsAs(
			`CREATE TABLE tp5 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY LINEAR KEY ALGORITHM = 1 (col3) PARTITIONS 5;`,
			`create table tp5 (col1 int, col2 char(5), col3 date) partition by linear key algorithm = 1 (col3) partitions 5`,
		),
		formatsAs(
			`CREATE TABLE tp6 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY(col1, col2) PARTITIONS 4`,
			`create table tp6 (col1 int, col2 char(5), col3 date) partition by key algorithm = 2 (col1, col2) partitions 4`,
		),
		formatsAs(
			`CREATE TABLE tp7 (col1 INT NOT NULL, col2 DATE NOT NULL, col3 INT NOT NULL, col4 INT NOT NULL, PRIMARY KEY (col1, col2)) PARTITION BY KEY(col1) PARTITIONS 4`,
			`create table tp7 (col1 int not null, col2 date not null, col3 int not null, col4 int not null, primary key (col1, col2)) partition by key algorithm = 2 (col1) partitions 4`,
		),
		formatsAs(
			`CREATE TABLE tp9 (col1 INT, col2 CHAR(5)) PARTITION BY HASH(col1) PARTITIONS 4`,
			`create table tp9 (col1 int, col2 char(5)) partition by hash (col1) partitions 4`,
		),
		formatsAs(
			`CREATE TABLE tp10 (col1 INT, col2 CHAR(5), col3 DATETIME) PARTITION BY HASH (YEAR(col3));`,
			`create table tp10 (col1 int, col2 char(5), col3 datetime) partition by hash (YEAR(col3))`,
		),
		formatsAs(
			`CREATE TABLE tp11 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY LINEAR HASH( YEAR(col3)) PARTITIONS 6`,
			`create table tp11 (col1 int, col2 char(5), col3 date) partition by linear hash (YEAR(col3)) partitions 6`,
		),
		formatsAs(
			`CREATE TABLE tp12 (col1 INT NOT NULL, col2 DATE NOT NULL, col3 INT NOT NULL, col4 INT NOT NULL, PRIMARY KEY (col1, col2)) PARTITION BY HASH(col1) PARTITIONS 4`,
			`create table tp12 (col1 int not null, col2 date not null, col3 int not null, col4 int not null, primary key (col1, col2)) partition by hash (col1) partitions 4`,
		),
		formatsAs(
			`CREATE TABLE tp13 (
					id INT NOT NULL,
					fname VARCHAR(30),
					lname VARCHAR(30),
					hired DATE NOT NULL DEFAULT '1970-01-01',
					separated DATE NOT NULL DEFAULT '9999-12-31',
					job_code INT,
					store_id INT
				)
				PARTITION BY RANGE ( YEAR(separated) ) (
					PARTITION p0 VALUES LESS THAN (1991),
					PARTITION p1 VALUES LESS THAN (1996),
					PARTITION p2 VALUES LESS THAN (2001),
					PARTITION p3 VALUES LESS THAN MAXVALUE
				);`,
			`create table tp13 (id int not null, fname varchar(30), lname varchar(30), hired date not null default 1970-01-01, separated date not null default 9999-12-31, job_code int, store_id int) partition by range (YEAR(separated)) (partition p0 values less than (1991), partition p1 values less than (1996), partition p2 values less than (2001), partition p3 values less than (MAXVALUE))`,
		),
		formatsAs(
			`CREATE TABLE tp14 (
					a INT NOT NULL,
					b INT NOT NULL
				)
				PARTITION BY RANGE COLUMNS(a,b) PARTITIONS 4 (
					PARTITION p0 VALUES LESS THAN (10,5),
					PARTITION p1 VALUES LESS THAN (20,10),
					PARTITION p2 VALUES LESS THAN (50,20),
					PARTITION p3 VALUES LESS THAN (65,30)
				)`,
			`create table tp14 (a int not null, b int not null) partition by range columns (a, b) partitions 4 (partition p0 values less than (10, 5), partition p1 values less than (20, 10), partition p2 values less than (50, 20), partition p3 values less than (65, 30))`,
		),
		formatsAs(
			`CREATE TABLE tp15 (
					id   INT PRIMARY KEY,
					name VARCHAR(35),
					age INT unsigned
				)
				PARTITION BY LIST (id) (
					PARTITION r0 VALUES IN (1, 5, 9, 13, 17, 21),
					PARTITION r1 VALUES IN (2, 6, 10, 14, 18, 22),
					PARTITION r2 VALUES IN (3, 7, 11, 15, 19, 23),
					PARTITION r3 VALUES IN (4, 8, 12, 16, 20, 24)
				);`,
			`create table tp15 (id int primary key, name varchar(35), age int unsigned) partition by list (id) (partition r0 values in (1, 5, 9, 13, 17, 21), partition r1 values in (2, 6, 10, 14, 18, 22), partition r2 values in (3, 7, 11, 15, 19, 23), partition r3 values in (4, 8, 12, 16, 20, 24))`,
		),
		formatsAs(
			`CREATE TABLE tp16 (
					a INT NULL,
					b INT NULL
				)
				PARTITION BY LIST COLUMNS(a,b) (
					PARTITION p0 VALUES IN( (0,0), (NULL,NULL) ),
					PARTITION p1 VALUES IN( (0,1), (0,2), (0,3), (1,1), (1,2) ),
					PARTITION p2 VALUES IN( (1,0), (2,0), (2,1), (3,0), (3,1) ),
					PARTITION p3 VALUES IN( (1,3), (2,2), (2,3), (3,2), (3,3) )
				)`,
			`create table tp16 (a int null, b int null) partition by list columns (a, b) (partition p0 values in ((0, 0), (null, null)), partition p1 values in ((0, 1), (0, 2), (0, 3), (1, 1), (1, 2)), partition p2 values in ((1, 0), (2, 0), (2, 1), (3, 0), (3, 1)), partition p3 values in ((1, 3), (2, 2), (2, 3), (3, 2), (3, 3)))`,
		),
		formatsAs(
			`CREATE TABLE tp17 (
					id INT NOT NULL PRIMARY KEY,
					fname VARCHAR(30),
					lname VARCHAR(30)
				)
				PARTITION BY RANGE (id) (
					PARTITION p0 VALUES LESS THAN (6),
					PARTITION p1 VALUES LESS THAN (11),
					PARTITION p2 VALUES LESS THAN (16),
					PARTITION p3 VALUES LESS THAN (21)
				);`,
			`create table tp17 (id int not null primary key, fname varchar(30), lname varchar(30)) partition by range (id) (partition p0 values less than (6), partition p1 values less than (11), partition p2 values less than (16), partition p3 values less than (21))`,
		),
		roundTripSQL("grant all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.a to u1, u2 with grant option"),
		roundTripSQL("grant proxy on u1 to u2, u3, u4 with grant option"),
		roundTripSQL("grant proxy on u1 to u2, u3, u4"),
		roundTripSQL("grant r1, r2, r3 to u1, u1, u3"),
		formatsAs("grant super(a, b, c) on procedure db.func to 'h3'", "grant super(a, b, c) on procedure db.func to h3"),
		formatsAs(
			"revoke all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.A from u1, u2",
			"revoke all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.a from u1, u2",
		),
		roundTripSQL("revoke r1, r2, r3 from u1, u2, u3"),
		roundTripSQL("revoke super(a, b, c) on procedure db.func from h3"),
		formatsAs("revoke all on table db.A from u1, u2", "revoke all on table db.a from u1, u2"),
		roundTripSQL("revoke all on table db.a from u1"),
		roundTripSQL("set default role r1, r2, r3 to u1, u2, u3"),
		roundTripSQL("set default role all to u1, u2, u3"),
		roundTripSQL("set default role none to u1, u2, u3"),
		formatsAs("set password = password('ppp')", "set password = ppp"),
		formatsAs("set password for u1@h1 = password('ppp')", "set password for u1@h1 = ppp"),
		formatsAs("set password for u1@h1 = 'ppp'", "set password for u1@h1 = ppp"),
		formatsAs("set @a = 0, @b = 1", "set a = 0, b = 1"),
		formatsAs(
			"set a = 0, session b = 1, @@session.c = 1, global d = 1, @@global.e = 1",
			"set a = 0, b = 1, c = 1, global d = 1, global e = 1",
		),
		formatsAs("set @@session.a = 1", "set a = 1"),
		formatsAs("set @@SESSION.a = 1", "set a = 1"),
		formatsAs("set @@global.a = 1", "set global a = 1"),
		formatsAs("set @@GLOBAL.a = 1", "set global a = 1"),
		roundTripSQL("set global a = 1"),
		formatsAs("set persist a = 1", "set global a = 1"),
		formatsAs("alter account config set MYSQL_COMPATIBILITY_MODE a = 1", "set global a = 1"),
		roundTripSQL("set a = 1"),
		roundTripSQL("rollback"),
		roundTripSQL("rollback and chain no release"),
		roundTripSQL("commit and chain no release"),
		roundTripSQL("commit"),
		roundTripSQL("start transaction read only"),
		roundTripSQL("start transaction read write"),
		roundTripSQL("start transaction"),
		roundTripSQL("use db1"),
		roundTripSQL("use"),
		roundTripSQL("update a as aa set a = 3, b = 4 where a != 0 order by b limit 1"),
		roundTripSQL("update a as aa set a = 3, b = 4"),
		roundTripSQL("explain insert into u (a, b, c, d) values (1, 2, 3, 4), (5, 6, 7, 8)"),
		roundTripSQL("explain replace into u (a, b, c, d) values (1, 2, 3, 4), (5, 6, 7, 8)"),
		roundTripSQL("explain delete from a where a != 0 order by b limit 1"),
		roundTripSQL("explain select a from a union select b from b"),
		roundTripSQL("explain select a from a intersect select b from b"),
		roundTripSQL("explain select a from a except select b from b"),
		roundTripSQL("explain select a from a minus select b from b"),
		roundTripSQL("explain select a from a"),
		formatsAs("explain (format text) select a from A", "explain (format text) select a from a"),
		formatsAs("explain analyze select * from t", "explain (analyze) select * from t"),
		roundTripSQL("explain format = 'tree' for connection 10"),
		roundTripSQL("explain for connection 10"),
		formatsAs("describe for connection 328", "explain for connection 328"),
		formatsAs("explain db.a", "show columns from db.a"),
		formatsAs("explain a", "show columns from a"),
		roundTripSQL("show index from t where true"),
		formatsAs("show databases like 'a%'", "show databases like a%"),
		roundTripSQL("show global status where 1 + 21 > 21"),
		roundTripSQL("show global variables"),
		roundTripSQL("show warnings"),
		roundTripSQL("show errors"),
		roundTripSQL("show full processlist"),
		roundTripSQL("show processlist"),
		formatsAs("show full tables from db1 like 'a%' where a != 0", "show full tables from db1 like a% where a != 0"),
		formatsAs("show open tables from db1 like 'a%' where a != 0", "show open tables from db1 like a% where a != 0"),
		formatsAs("show tables from db1 like 'a%' where a != 0", "show tables from db1 like a% where a != 0"),
		formatsAs("show databases like 'a%' where a != 0", "show databases like a% where a != 0"),
		roundTripSQL("show databases"),
		formatsAs(
			"show extended full columns from t from db like 'a%'",
			"show extended full columns from t from db like a%",
		),
		roundTripSQL("show extended full columns from t from db where a != 0"),
		roundTripSQL("show columns from t from db where a != 0"),
		roundTripSQL("show columns from t from db"),
		roundTripSQL("show create database if not exists db"),
		roundTripSQL("show create database db"),
		roundTripSQL("show create table db.t1"),
		roundTripSQL("show create table t1"),
		roundTripSQL("drop user if exists u1, u2, u3"),
		roundTripSQL("drop user u1"),
		roundTripSQL("drop role r1"),
		roundTripSQL("drop role if exists r1, r2, r3"),
		roundTripSQL("drop index if exists idx1 on db.t"),
		roundTripSQL("drop index idx1 on db.t"),
		roundTripSQL("drop table if exists t1, t2, db.t"),
		roundTripSQL("drop temporary table if exists t1, t2, db.t"),
		roundTripSQL("drop table db.t"),
		roundTripSQL("drop table if exists t"),
		roundTripSQL("drop database if exists t"),
		roundTripSQL("drop database t"),
		formatsAs("create role if not exists 'a', 'b'", "create role if not exists a, b"),
		formatsAs("create role if not exists 'webapp'", "create role if not exists webapp"),
		formatsAs("create role 'admin', 'developer'", "create role admin, developer"),
		roundTripSQL("alter role old_role rename to new_role"),
		roundTripSQL("alter role if exists old_role rename to new_role"),
		formatsAs("alter role 'old_role' rename to 'new_role'", "alter role old_role rename to new_role"),
		formatsAs(
			"create index idx1 on a (a) KEY_BLOCK_SIZE 10 with parser x comment 'x' invisible",
			"create index idx1 on a (a) KEY_BLOCK_SIZE 10 with parser x comment x invisible",
		),
		formatsAs(
			"create index idx1 using btree on A (a) KEY_BLOCK_SIZE 10 with parser x comment 'x' invisible",
			"create index idx1 using btree on a (a) KEY_BLOCK_SIZE 10 with parser x comment x invisible",
		),
		formatsAs("create index idx using ivfflat on A (a) LISTS 10", "create index idx using ivfflat on a (a) LISTS 10 "),
		formatsAs(
			"create index idx using ivfflat on A (a) LISTS 10 AUTO_UPDATE=TRUE DAY 10 HOUR 23",
			"create index idx using ivfflat on a (a) LISTS 10 AUTO_UPDATE=TRUE DAY 10 HOUR 23 ",
		),
		formatsAs(
			"create index idx using ivfflat on A (a) LISTS 10 AUTO_UPDATE=FALSE",
			"create index idx using ivfflat on a (a) LISTS 10 ",
		),
		formatsAs(
			"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops'",
			"create index idx using ivfflat on a (a) LISTS 10 OP_TYPE 'vector_l2_ops' ",
		),
		formatsAs(
			"create index idx using ivfflat on A (a) LISTS 10 INCLUDE (b, c)",
			"create index idx using ivfflat on a (a) LISTS 10 INCLUDE (b, c) ",
		),
		formatsAs(
			"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops' INCLUDE (b, c)",
			"create index idx using ivfflat on a (a) LISTS 10 OP_TYPE 'vector_l2_ops' INCLUDE (b, c) ",
		),
		formatsAs(
			"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops' async",
			"create index idx using ivfflat on a (a) LISTS 10 OP_TYPE 'vector_l2_ops' ASYNC ",
		),
		formatsAs(
			"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops' kmeans_train_percent 5 kmeans_max_iteration 30",
			"create index idx using ivfflat on a (a) LISTS 10 OP_TYPE 'vector_l2_ops' KMEANS_TRAIN_PERCENT 5 KMEANS_MAX_ITERATION 30 ",
		),
		formatsAs(
			"create index idx using ivfpq on A (a) LISTS 10 op_type 'vector_l2_ops' quantization 'int8' quantizer_train_limit 5000",
			"create index idx using ivfpq on a (a) LISTS 10 OP_TYPE 'vector_l2_ops' QUANTIZATION int8 QUANTIZER_TRAIN_LIMIT 5000 ",
		),
		formatsAs(
			"create index idx using hnsw on A (a) M 16 max_index_capacity = 500000",
			"create index idx using hnsw on a (a) M 16 MAX_INDEX_CAPACITY 500000 ",
		),
		formatsAs(
			"create index idx using hnsw on A (a) max_bad_records = 0",
			"create index idx using hnsw on a (a) MAX_BAD_RECORDS 0 ",
		),
		formatsAs(
			"create index idx using hnsw on A (a) M 16 max_bad_records 100",
			"create index idx using hnsw on a (a) M 16 MAX_BAD_RECORDS 100 ",
		),
		formatsAs(
			"create index idx using ivfpq on A (a) LISTS 8 kmeans_train_percent 7 max_index_capacity 2000",
			"create index idx using ivfpq on a (a) LISTS 8 KMEANS_TRAIN_PERCENT 7 MAX_INDEX_CAPACITY 2000 ",
		),
		formatsAs(
			"create fulltext2 index idx on A (a) max_index_capacity 500000 max_postings_capacity 8000000",
			"create fulltext2 index idx on a (a) MAX_INDEX_CAPACITY 500000 MAX_POSTINGS_CAPACITY 8000000 ",
		),
		formatsAs(
			"create fulltext2 index idx on A (a) with parser gojieba token_filter = 'stop'",
			"create fulltext2 index idx on a (a) with parser gojieba TOKEN_FILTER = 'stop' ",
		),
		formatsAs(
			"create fulltext2 index idx on A (a) with parser gojieba token_filter 'stop,synonym'",
			"create fulltext2 index idx on a (a) with parser gojieba TOKEN_FILTER = 'stop,synonym' ",
		),
		roundTripSQL("alter table t1 alter reindex idx1 fulltext2 max_postings_capacity = 4000000"),
		roundTripSQL("create index idx1 on a (a)"),
		formatsAs("create index idx using master on A (a,b,c)", "create index idx using master on a (a, b, c)"),
		roundTripSQL("create unique index idx1 using btree on a (a, b(10), (a + b), (a - b)) visible"),
		formatsAs(
			"create database test_db default collate 'utf8mb4_general_ci' collate utf8mb4_general_ci",
			"create database test_db default collate utf8mb4_general_ci collate utf8mb4_general_ci",
		),
		roundTripSQL("create database if not exists test_db character set geostd8"),
		roundTripSQL("create database test_db default collate utf8mb4_general_ci"),
		roundTripSQL("create database if not exists db"),
		roundTripSQL("create database db"),
		roundTripSQL("delete from a as aa"),
		roundTripSQL("delete from t where a > 1 order by b limit 1 offset 2"),
		roundTripSQL("delete from t where a = 1"),
		roundTripSQL("insert into u partition(p1, p2) (a, b, c, d) values (1, 2, 3, 4), (5, 6, 1, 0)"),
		formatsAs("insert into t values ('aa', 'bb', 'cc')", "insert into t values (aa, bb, cc)"),
		formatsAs("insert into t() values (1, 2, 3)", "insert into t values (1, 2, 3)"),
		roundTripSQL("insert into t (c1, c2, c3) values (1, 2, 3)"),
		roundTripSQL("insert into t (c1, c2, c3) select c1, c2, c3 from t1"),
		roundTripSQL("insert into t select c1, c2, c3 from t1"),
		roundTripSQL("insert into t values (1, 3, 4)"),
		roundTripSQL("replace into u partition(p1, p2) (a, b, c, d) values (1, 2, 3, 4), (5, 6, 1, 0)"),
		formatsAs("replace into t values ('aa', 'bb', 'cc')", "replace into t values (aa, bb, cc)"),
		formatsAs("replace into t() values (1, 2, 3)", "replace into t values (1, 2, 3)"),
		roundTripSQL("replace into t (c1, c2, c3) values (1, 2, 3)"),
		roundTripSQL("replace into t (c1, c2, c3) select c1, c2, c3 from t1"),
		roundTripSQL("replace into t select c1, c2, c3 from t1"),
		roundTripSQL("replace into t values (1, 3, 4)"),
		formatsAs("create table t1 (`show` bool(0));", "create table t1 (show bool(0))"),
		formatsAs("create table t1 (t bool(0));", "create table t1 (t bool(0))"),
		roundTripSQL("create table t1 (t char(0))"),
		roundTripSQL("create table t1 (t bool(20), b int, c char(20), d varchar(20))"),
		roundTripSQL("create table t (a int(20) not null)"),
		roundTripSQL("create table db.t (db.t.a int(20) null)"),
		roundTripSQL("create table t (a float(20, 20) not null, b int(20) null, c int(30) null)"),
		roundTripSQL("create table t1 (t time(3) null, dt datetime(6) null, ts timestamp(1) null)"),
		roundTripSQL("create table t1 (a int default 1 + 1 - 2 * 3 / 4 div 7 ^ 8 << 9 >> 10 % 11)"),
		roundTripSQL("create table t1 (t bool default -1 + +1)"),
		roundTripSQL("create table t (id int unique key)"),
		roundTripSQL("select * from t"),
		formatsAs(
			"select c1, c2, c3 from t1, t as t2 where t1.c1 = 1 group by c2 having c2 > 10",
			"select c1, c2, c3 from t1 cross join t as t2 where t1.c1 = 1 group by c2 having c2 > 10",
		),
		roundTripSQL("select a from t order by a desc limit 1 offset 2"),
		formatsAs("select a from t order by a desc limit 1, 2", "select a from t order by a desc limit 2 offset 1"),
		roundTripSQL("select * from t union select c from t1"),
		roundTripSQL("select * from t union all select c from t1"),
		roundTripSQL("select * from t union distinct select c from t1"),
		roundTripSQL("select * from t except select c from t1"),
		roundTripSQL("select * from t except all select c from t1"),
		roundTripSQL("select * from t except distinct select c from t1"),
		roundTripSQL("select * from t intersect select c from t1"),
		roundTripSQL("select * from t intersect all select c from t1"),
		roundTripSQL("select * from t intersect distinct select c from t1"),
		roundTripSQL("select * from t minus all select c from t1"),
		roundTripSQL("select * from t minus distinct select c from t1"),
		roundTripSQL("select * from t minus select c from t1"),
		roundTripSQL("select * from (select a from t) as t1"),
		formatsAs(
			"select * from (select a from t) as t1 join t2 on 1",
			"select * from (select a from t) as t1 inner join t2 on 1",
		),
		roundTripSQL("select * from (select a from t) as t1 inner join t2 using (a)"),
		roundTripSQL("select * from (select a from t) as t1 cross join t2"),
		formatsAs("select * from t1 join t2 using (a, b, c)", "select * from t1 inner join t2 using (a, b, c)"),
		roundTripSQL("select * from t1 straight_join t2 on 1 + 213"),
		roundTripSQL("select * from t1 straight_join t2 on col"),
		formatsAs("select * from t1 right outer join t2 on 123", "select * from t1 right join t2 on 123"),
		roundTripSQL("select * from t1 natural left join t2"),
		roundTripSQL("select 1"),
		roundTripSQL("select $ from t"),
		formatsAs("analyze table part (a,b )", "analyze table part(a, b)"),
		formatsAs(
			"select $ from t into outfile '/Users/tmp/test'",
			"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ','",
			"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'",
			"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'TRUE'",
			"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE'",
			"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false",
		),
		formatsAs(
			"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100",
			"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400",
		),
		formatsAs(
			"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100 FORCE_QUOTE (a, b)",
			"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400 force_quote a, b",
		),
		roundTripSQL("drop prepare stmt_name1"),
		roundTripSQL("deallocate prepare stmt_name1"),
		roundTripSQL("execute stmt_name1"),
		roundTripSQL("execute stmt_name1 using @var_name,@@sys_name"),
		roundTripSQL("prepare stmt_name1 from select * from t1"),
		roundTripSQL("prepare stmt_name1 from @user_var_name"),
		formatsAs("prepare stmt_name1 from 'select * from t1'", "prepare stmt_name1 from select * from t1"),
		roundTripSQL("prepare stmt_name1 from select * from t1 where a > ? or abs(b) < ?"),
		roundTripSQL("prepare stmt_name1 from replace into t1 values (?, ?)"),
		roundTripSQL("prepare stmt_name1 from replace into t1 (a, b) select a, b from t2 where a > ?"),
		formatsAs(
			"create account if not exists nihao admin_name 'admin' identified by '123' open comment 'new account'",
			"create account if not exists nihao admin_name 'admin' identified by '******' open comment 'new account'",
		),
		roundTripSQL("create account if not exists nihao admin_name 'admin' identified by random password"),
		formatsAs(
			"create account if not exists nihao admin_name 'admin' identified with '123'",
			"create account if not exists nihao admin_name 'admin' identified with '******'",
		),
		formatsAs(
			"create account nihao admin_name 'admin' identified by '123' open comment 'new account'",
			"create account nihao admin_name 'admin' identified by '******' open comment 'new account'",
		),
		roundTripSQL("create account nihao admin_name 'admin' identified by random password"),
		formatsAs(
			"create account nihao admin_name 'admin' identified with '123'",
			"create account nihao admin_name 'admin' identified with '******'",
		),
		formatsAs(
			"create account ? admin_name 'admin' identified with '123'",
			"create account ? admin_name 'admin' identified with '******'",
		),
		roundTripSQL("create account nihao admin_name ? identified by ?"),
		roundTripSQL("drop account if exists abc"),
		roundTripSQL("drop account ?"),
		formatsAs(
			"alter account if exists nihao admin_name 'admin' identified by '123' open comment 'new account'",
			"alter account if exists nihao admin_name 'admin' identified by '******' open comment 'new account'",
		),
		roundTripSQL("alter account if exists nihao admin_name 'admin' identified by random password"),
		formatsAs(
			"alter account if exists nihao admin_name 'admin' identified with '123'",
			"alter account if exists nihao admin_name 'admin' identified with '******'",
		),
		formatsAs(
			"alter account nihao admin_name 'admin' identified by '123' open comment 'new account'",
			"alter account nihao admin_name 'admin' identified by '******' open comment 'new account'",
		),
		roundTripSQL("alter account nihao admin_name 'admin' identified by random password"),
		formatsAs(
			"alter account nihao admin_name 'admin' identified with '123'",
			"alter account nihao admin_name 'admin' identified with '******'",
		),
		roundTripSQL("alter account ? admin_name ? identified with ?"),
		formatsAs(
			"create user if not exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '111' default role def_role "+
				"password expire "+
				"comment 'new comment'",
			"create user if not exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' default role def_role "+
				"password expire "+
				"comment 'new comment'",
		),
		formatsAs(
			"create user if not exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '111' default role de_role "+
				"lock "+
				"attribute 'new attribute'",
			"create user if not exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' default role de_role "+
				"lock "+
				"attribute 'new attribute'",
		),
		formatsAs(
			"create user if not exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '111', "+
				"abc4 identified by random password, "+
				"abc5 identified with '345' "+
				"default role de_role "+
				"attribute 'new attribute'",
			"create user if not exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******', "+
				"abc4 identified by random password, "+
				"abc5 identified with '******' "+
				"default role de_role "+
				"attribute 'new attribute'",
		),
		formatsAs(
			"create user if not exists abc1 identified by '111' "+
				"default role de_role "+
				"comment 'new comment'",
			"create user if not exists abc1 identified by '******' "+
				"default role de_role "+
				"comment 'new comment'",
		),
		formatsAs(
			"create user if not exists abc1 identified by '111' "+
				"default role de_role",
			"create user if not exists abc1 identified by '******' "+
				"default role de_role",
		),
		formatsAs(
			"create user if not exists abc1 identified by '123' "+
				"default role de_role",
			"create user if not exists abc1 identified by '******' "+
				"default role de_role",
		),
		formatsAs(
			"create user if not exists abc1 identified by '123' "+
				"default role de_role",
			"create user if not exists abc1 identified by '******' "+
				"default role de_role",
		),
		formatsAs(
			"create user abc1 identified by '123' "+
				"default role de_role",
			"create user abc1 identified by '******' "+
				"default role de_role",
		),
		formatsAs(
			"create user abc1 identified by '111' "+
				"default role de_role",
			"create user abc1 identified by '******' "+
				"default role de_role",
		),
		formatsAs("create user abc1 identified by 'a111'", "create user abc1 identified by '******'"),
		roundTripSQL("drop user if exists abc1, abc2, abc3"),
		roundTripSQL("drop user abc1, abc2, abc3"),
		roundTripSQL("drop user abc1"),
		formatsAs(
			"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' "+
				"default role de_role "+
				"lock "+
				"comment 'new comment'",
			"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' "+
				"default role de_role "+
				"lock "+
				"comment 'new comment'",
		),
		formatsAs(
			"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' "+
				"default role de_role "+
				"unlock "+
				"comment 'new comment'",
			"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' "+
				"default role de_role "+
				"unlock "+
				"comment 'new comment'",
		),
		formatsAs(
			"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' "+
				"default role de_role "+
				"password expire "+
				"attribute 'new attribute'",
			"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' "+
				"default role de_role "+
				"password expire "+
				"attribute 'new attribute'",
		),
		formatsAs(
			"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' "+
				"attribute 'new attribute'",
			"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' "+
				"attribute 'new attribute'",
		),
		formatsAs(
			"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123'",
			"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******'",
		),
		formatsAs(
			"alter user if exists abc1 identified by '123', abc2 identified with '234', abc3 identified with 'SSL'",
			"alter user if exists abc1 identified by '******', abc2 identified with '******', abc3 identified with '******'",
		),
		formatsAs("alter user if exists abc1 identified by '123'", "alter user if exists abc1 identified by '******'"),
		formatsAs("alter user if exists abc1 identified by '123'", "alter user if exists abc1 identified by '******'"),
		formatsAs("alter user abc1 identified by '123'", "alter user abc1 identified by '******'"),
		roundTripSQL("create role if not exists role1, role2, role2"),
		roundTripSQL("create role role1"),
		roundTripSQL("drop role if exists role1, role2, role2"),
		roundTripSQL("drop role if exists role1"),
		roundTripSQL("drop role role1"),
		roundTripSQL("alter role role1 rename to role2"),
		roundTripSQL("alter role if exists role1 rename to role2"),
		formatsAs("alter role 'role1' rename to 'role2'", "alter role role1 rename to role2"),
		formatsAs(
			`alter role role_name add rule "SELECT * FROM db1.tbl1 WHERE age > 28" on table db1.tbl1`,
			"alter role role_name add rule 'SELECT * FROM db1.tbl1 WHERE age > 28' on table db1.tbl1",
		),
		formatsAs(`alter role role_name drop rule on table db1.tbl1`, "alter role role_name drop rule on table db1.tbl1"),
		roundTripSQL("show rules on role role_name"),
		roundTripSQL("grant all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.a to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on table *.* to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on table db.a to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on table db.* to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on database * to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on table *.* to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on table db1.* to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on table db1.tb1 to u1, u2 with grant option"),
		roundTripSQL("grant all, all(a, b) on table tb1 to u1, u2 with grant option"),
		roundTripSQL("grant r1, r2 to u1, u2, r3 with grant option"),
		roundTripSQL("grant r1, r2 to u1, u2, r3"),
		roundTripSQL("grant r1, r2 to u1@h1, u2@h2, r3"),
		formatsAs(
			"revoke if exists all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.A from u1, u2",
			"revoke if exists all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.a from u1, u2",
		),
		roundTripSQL("revoke if exists r1, r2, r3 from u1, u2, u3"),
		roundTripSQL("revoke if exists super(a, b, c) on procedure db.func from h3"),
		formatsAs("revoke if exists all on table db.A from u1, u2", "revoke if exists all on table db.a from u1, u2"),
		roundTripSQL("revoke if exists all on table db.a from u1"),
		roundTripSQL("use db1"),
		roundTripSQL("set role r1"),
		roundTripSQL("set secondary role all"),
		roundTripSQL("set secondary role none"),
		formatsAs(`select json_extract('{"a":1,"b":2}', '$.b')`, `select json_extract({"a":1,"b":2}, $.b)`),
		formatsAs(`select json_extract(a, '$.b') from t`, `select json_extract(a, $.b) from t`),
		formatsAs(
			`select JSON_OBJECT('key', 'value') -> '$.key' AS result1`,
			`select json_extract(JSON_OBJECT(key, value), $.key) as result1`,
		),
		formatsAs(`select a -> '$.b' from t`, `select json_extract(a, $.b) from t`),
		formatsAs(
			`select JSON_OBJECT('key', 'value') ->> '$.key' AS result1`,
			`select json_unquote(json_extract(JSON_OBJECT(key, value), $.key)) as result1`,
		),
		formatsAs(`select a ->> '$.b' from t`, `select json_unquote(json_extract(a, $.b)) from t`),
		roundTripSQL(`create table t1 (a int, b uuid)`),
		roundTripSQL(`create table t2 (a uuid primary key, b varchar(10))`),
		roundTripSQL(`create table t3 (a int, b uuid, primary key idx (a, b))`),
		formatsAs(`DO SLEEP(5)`, `do SLEEP(5)`),
		formatsAs(`DECLARE a, b INT`, `declare a b int default null`),
		formatsAs(`DECLARE a, b INT DEFAULT 1`, `declare a b int default 1`),
		roundTripSQL("grant truncate on table *.* to r1"),
		roundTripSQL("grant reference on table *.* to r1"),
		formatsAs(`VALUES ROW(1,-2,3), ROW(5,7,9), ROW(4,6,8)`, `values row(1, -2, 3), row(5, 7, 9), row(4, 6, 8)`),
		formatsAs(
			`VALUES ROW(5,7,9), ROW(1,2,3), ROW(9,10,11) ORDER BY column_1`,
			`values row(5, 7, 9), row(1, 2, 3), row(9, 10, 11) order by column_1`,
		),
		formatsAs(
			`VALUES ROW(5,7,9), ROW(1,2,3), ROW(9,10,11) ORDER BY column_1 LIMIT 2`,
			`values row(5, 7, 9), row(1, 2, 3), row(9, 10, 11) order by column_1 limit 2`,
		),
		formatsAs(`select * from unnest("a") as f`, `select * from unnest(a) as f`),
		formatsAs(`select * from unnest("a", "b") as f`, `select * from unnest(a, b) as f`),
		formatsAs(`select * from unnest("a", "b", true) as f`, `select * from unnest(a, b, true) as f`),
		formatsAs(`select * from unnest("a")`, `select * from unnest(a)`),
		formatsAs(`select * from unnest("a", "b")`, `select * from unnest(a, b)`),
		formatsAs(`select * from unnest("a", "b", true)`, `select * from unnest(a, b, true)`),
		roundTripSQL(`select * from unnest(t.a)`),
		formatsAs(`select * from unnest(t.a, "$.b")`, `select * from unnest(t.a, $.b)`),
		formatsAs(`select * from unnest(t.a, "$.b", true)`, `select * from unnest(t.a, $.b, true)`),
		roundTripSQL(`select * from unnest(t.a) as f`),
		formatsAs(`select * from unnest(t.a, "$.b") as f`, `select * from unnest(t.a, $.b) as f`),
		formatsAs(`select * from unnest(t.a, "$.b", true) as f`, `select * from unnest(t.a, $.b, true) as f`),
		formatsAs(`select * from generate_series('1', '10', '1')`, `select * from generate_series(1, 10, 1)`),
		formatsAs(`select * from generate_series('1', '10', '1') g`, `select * from generate_series(1, 10, 1) as g`),
		roundTripSQL(`select * from generate_series(1, 10, 1)`),
		roundTripSQL(`select * from generate_series(1, 10, 1) as g`),
		roundTripSQL(`create table t1 (a int low_cardinality, b int not null low_cardinality)`),
		formatsAs(`select mo_show_visible_bin('a',0) as m`, `select mo_show_visible_bin(a, 0) as m`),
		//https://dev.mysql.com/doc/refman/8.0/en/window-functions-usage.html
		formatsAs(`select avg(a) over () from t1`, "select avg(a) over () from t1"),
		formatsAs(
			`select avg(a) over (partition by col1, col2) from t1`,
			"select avg(a) over (partition by col1, col2) from t1",
		),
		formatsAs(
			`select avg(a) over (partition by col1, col2 order by col3 desc) from t1`,
			"select avg(a) over (partition by col1, col2 order by col3 desc) from t1",
		),
		//https://dev.mysql.com/doc/refman/8.0/en/window-functions-frames.html
		formatsAs(
			`select count(a) over (partition by col1, col2 order by col3 desc rows 1 preceding) from t1`,
			"select count(a) over (partition by col1, col2 order by col3 desc rows 1 preceding) from t1",
		),
		roundTripSQL(`select sum(a) over (partition by col1, col2 order by col3 desc rows between 1 preceding and 20 following) from t1`),
		formatsAs(
			`select count(a) over (partition by col1, col2 order by col3 desc range unbounded preceding) from t1`,
			"select count(a) over (partition by col1, col2 order by col3 desc range unbounded preceding) from t1",
		),
		roundTripSQL("alter account if exists abc"),
		formatsAs(
			"alter account if exists abc admin_name 'root' identified by '111' open comment 'str'",
			"alter account if exists abc admin_name 'root' identified by '******' open comment 'str'",
		),
		roundTripSQL("alter account if exists abc open comment 'str'"),
		roundTripSQL("alter account if exists abc comment 'str'"),
		roundTripSQL("alter account if exists abc open"),
		roundTripSQL("alter account if exists abc restricted"),
		formatsAs(
			"alter account if exists abc admin_name 'root' identified by '111' open",
			"alter account if exists abc admin_name 'root' identified by '******' open",
		),
		formatsAs(
			"alter account if exists abc admin_name 'root' identified by '111' comment 'str'",
			"alter account if exists abc admin_name 'root' identified by '******' comment 'str'",
		),
		roundTripSQL(`create cluster table a (a int)`),
		roundTripSQL(`insert into a values (1, 2), (1, 2)`),
		roundTripSQL(`insert into a select a, b from a`),
		roundTripSQL(`insert into a (a, b) values (1, 2), (1, 2)`),
		formatsAs(`insert into a () values (1, 2), (1, 2)`, `insert into a values (1, 2), (1, 2)`),
		roundTripSQL(`insert into a (a, b) select a, b from a`),
		formatsAs(`insert into a set a = b, b = b + 1`, `insert into a (a, b) values (b, b + 1)`),
		formatsAs(
			"load data infile 'test/loadfile5' ignore INTO TABLE T.A FIELDS TERMINATED BY  ',' (@,@,c,d,e,f)",
			"load data infile 'test/loadfile5' ignore into table t.a fields terminated by , (, , c, d, e, f)",
		),
		formatsAs(
			"load data infile 'data.txt' into table db.a fields terminated by '\t' escaped by '\t'",
			"load data infile 'data.txt' into table db.a fields terminated by \t escaped by \t",
		),
		roundTripSQL(`create function helloworld () returns int language sql as 'select id from test_table limit 1'`),
		roundTripSQL(`create function twosum (x int, y int) returns int language sql as 'select $1 + $2'`),
		roundTripSQL(`create function charat (x int) returns char language sql as 'select $1'`),
		roundTripSQL(`create function charat (x int default 15) returns char language sql as 'select $1'`),
		roundTripSQL(`create function t.increment (x float) returns float language sql as 'select $1 + 1'`),
		roundTripSQL(`drop function helloworld ()`),
		roundTripSQL(`drop function charat (int)`),
		roundTripSQL(`drop function twosum (int, int)`),
		roundTripSQL(`drop function t.increment (float)`),
		formatsAs(
			`create extension python as strutil file 'stringutils.whl'`,
			`create extension python as strutil file stringutils.whl`,
		),
		roundTripSQL(`load strutil`),
		roundTripSQL(`select * from (values row(1, 2), row(3, 3)) as a`),
		roundTripSQL(`select t1.* from (values row(1, 1), row(3, 3)) as a(c1, c2) inner join t1 on a.c1 = t1.b`),
		formatsAs(
			"modump query_result '0adaxg' into '/Users/tmp/test'",
			"modump query_result 0adaxg into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			`modump query_result "queryId" into '/Users/tmp/test' FIELDS TERMINATED BY ','`,
			"modump query_result queryId into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			"modump query_result 'abcx' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'",
			"modump query_result abcx into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			"modump query_result '098e32' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'TRUE'",
			"modump query_result 098e32 into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
		),
		formatsAs(
			"modump query_result '09eqr' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE'",
			"modump query_result 09eqr into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false",
		),
		formatsAs(
			"modump query_result 'd097i7' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100",
			"modump query_result d097i7 into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400",
		),
		formatsAs(
			"modump query_result '09eqrteq' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100 FORCE_QUOTE (a, b)",
			"modump query_result 09eqrteq into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400 force_quote a, b",
		),
		roundTripSQL("show accounts"),
		formatsAs("show accounts like '%dafgda_'", "show accounts like %dafgda_"),
		formatsAs("create table test (`col` varchar(255) DEFAULT b'0')", "create table test (col varchar(255) default 0b0)"),
		roundTripSQL("select trim(a)"),
		roundTripSQL("select trim(a from a)"),
		roundTripSQL("select trim(leading a from b)"),
		roundTripSQL("select trim(trailing b from a)"),
		roundTripSQL("select trim(both a from b) from t"),
		formatsAs("LOCK TABLES t READ", "Lock Tables t READ"),
		formatsAs("LOCK TABLES t READ LOCAL", "Lock Tables t READ LOCAL"),
		formatsAs("LOCK TABLES t WRITE", "Lock Tables t WRITE"),
		formatsAs("LOCK TABLES t LOW_PRIORITY WRITE", "Lock Tables t LOW_PRIORITY WRITE"),
		formatsAs(
			"LOCK TABLES t LOW_PRIORITY WRITE, t1 READ, t2 WRITE",
			"Lock Tables t LOW_PRIORITY WRITE, t1 READ, t2 WRITE",
		),
		formatsAs("UNLOCK TABLES", "UnLock Tables"),
		roundTripSQL("create sequence s as smallint unsigned increment by 1 minvalue -100 maxvalue 100 start with -90 cycle"),
		formatsAs("ALTER SEQUENCE my_sequence START WITH 100;", "alter sequence my_sequence start with 100 "),
		formatsAs("ALTER SEQUENCE my_sequence INCREMENT BY 5;", "alter sequence my_sequence increment by 5 "),
		formatsAs(
			"ALTER SEQUENCE my_sequence MINVALUE 1 MAXVALUE 1000;",
			"alter sequence my_sequence minvalue 1 maxvalue 1000 ",
		),
		formatsAs("ALTER SEQUENCE my_sequence CYCLE;", "alter sequence my_sequence cycle"),
		roundTripSQL("alter table t1 modify column b int"),
		formatsAs("alter table t1 modify column b VARCHAR(20) first", "alter table t1 modify column b varchar(20) first"),
		formatsAs(
			"alter table t1 modify column b VARCHAR(20) after a",
			"alter table t1 modify column b varchar(20) after a",
		),
		formatsAs("alter table t1 modify b VARCHAR(20) after a", "alter table t1 modify column b varchar(20) after a"),
		roundTripSQL("alter table t1 change column a b int"),
		roundTripSQL("alter table t1 change column a b int first"),
		formatsAs("alter table t1 change a x varchar(20) after b", "alter table t1 change column a x varchar(20) after b"),
		roundTripSQL("alter table t1 change column a x varchar(20) after b"),
		roundTripSQL("alter table emp rename column deptno to deptid"),
		formatsAs("alter table t1 alter a set default 100", "alter table t1 alter column a set default 100"),
		roundTripSQL("alter table t1 alter column a drop default"),
		roundTripSQL("alter table t1 alter column b set visible"),
		formatsAs("alter table t1 order by a ASC, b DESC", "alter table t1 order by a asc, b desc"),
		formatsAs("alter table t1 order by a, b DESC", "alter table t1 order by a, b desc"),
		roundTripSQL("alter table tbl1 drop column col1"),
		roundTripSQL("alter table tbl1 drop column col1, drop column col2"),
		roundTripSQL("alter table tbl1 drop index idx_name"),
		roundTripSQL("alter table tbl1 drop index idx_name, drop key idx_name, drop column col1, drop primary key, comment = 'aa'"),
		roundTripSQL("alter table tbl1 drop key idx_name"),
		roundTripSQL("alter table tbl1 drop primary key"),
		roundTripSQL("alter table tbl1 drop foreign key fk_name"),
		roundTripSQL("alter table tbl1 add foreign key sdf (a, b) references b(a asc, b desc)"),
		formatsAs("alter table tbl1 checksum = 0, COMMENT = 'asdf'", "alter table tbl1 checksum = 0, comment = 'asdf'"),
		roundTripSQL("alter table t1 alter index c visible"),
		roundTripSQL("alter table t1 alter index c invisible"),
		roundTripSQL("alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 unique key (col3)"),
		formatsAs("alter table t1 add constraint unique key (col3, col4)", "alter table t1 add unique key (col3, col4)"),
		formatsAs(
			"alter table t1 add constraint unique key zxxxxxx (col3, col4)",
			"alter table t1 add unique key zxxxxxx (col3, col4)",
		),
		roundTripSQL("alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 unique key zxxxxx (col3)"),
		roundTripSQL("alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 unique key (col3)"),
		roundTripSQL("alter table t1 add constraint fk_6dotkott2kjsp8vw4d0m25fb7 foreign key fk1 (col4) references dept(deptno)"),
		roundTripSQL("alter table t1 add constraint fk_6dotkott2kjsp8vw4d0m25fb7 foreign key (col4) references dept(deptno)"),
		formatsAs(
			"alter table t1 add constraint foreign key fk1 (col4) references dept(deptno)",
			"alter table t1 add foreign key fk1 (col4) references dept(deptno)",
		),
		formatsAs(
			"alter table t1 add constraint foreign key (col4) references dept(deptno)",
			"alter table t1 add foreign key (col4) references dept(deptno)",
		),
		roundTripSQL("alter table t1 add constraint pk primary key pk1 (col1, col4)"),
		roundTripSQL("alter table t1 add constraint pk primary key (col4)"),
		roundTripSQL("alter table t1 add constraint pk primary key (col1, col4)"),
		roundTripSQL("alter table t1 add primary key (col1, col4)"),
		roundTripSQL("alter table t1 add primary key pk1 (col1, col4)"),
		formatsAs("alter table t1 comment 'abc'", "alter table t1 comment = 'abc'"),
		roundTripSQL("alter table t1 rename to t2"),
		roundTripSQL("alter table t1 add column a int, add column b int"),
		roundTripSQL("alter table t1 drop column a, drop column b"),
		formatsAs(
			"ALTER TABLE employees ADD PARTITION (PARTITION p05 VALUES LESS THAN (500001))",
			"alter table employees add partition (partition p05 values less than (500001))",
		),
		roundTripSQL("alter table t add partition (partition p4 values in (7), partition p5 values in (8, 9))"),
		formatsAs("ALTER TABLE t1 DROP PARTITION p1", "alter table t1 drop partition p1"),
		formatsAs("ALTER TABLE t1 DROP PARTITION p0, p1", "alter table t1 drop partition p0, p1"),
		formatsAs("ALTER TABLE t1 TRUNCATE PARTITION p0", "alter table t1 truncate partition p0"),
		formatsAs("ALTER TABLE t1 TRUNCATE PARTITION p0, p3", "alter table t1 truncate partition p0, p3"),
		formatsAs("ALTER TABLE t1 TRUNCATE PARTITION ALL", "alter table t1 truncate partition all"),
		formatsAs(
			"ALTER TABLE titles partition by range (to_days(from_date)) (partition p01 values less than (to_days('1985-12-31')), partition p02 values less than (to_days('1986-12-31')), partition p03 values less than (to_days('1987-12-31')))",
			"alter table titles partition by range (to_days(from_date)) (partition p01 values less than (to_days(1985-12-31)), partition p02 values less than (to_days(1986-12-31)), partition p03 values less than (to_days(1987-12-31)))",
		),
		formatsAs("Alter table nation rename to nations", "alter table nation rename to nations"),
		formatsAs("Rename table nation to nations", "rename table nation rename to nations"),
		formatsAs(
			"rename table rename_table_01 to rename01,rename_table_02 to rename02,rename_table_03 to rename03,rename_table_04 to rename04,rename_table_05 to rename05",
			"rename table rename_table_01 rename to rename01, rename_table_02 rename to rename02, rename_table_03 rename to rename03, rename_table_04 rename to rename04, rename_table_05 rename to rename05",
		),
		formatsAs(
			"create table pt2 (id int, date_column date) partition by range (year(date_column)) (partition p1 values less than (2010) comment 'p1 comment', partition p2 values less than maxvalue comment 'p3 comment')",
			"create table pt2 (id int, date_column date) partition by range (year(date_column)) (partition p1 values less than (2010) comment = 'p1 comment', partition p2 values less than (MAXVALUE) comment = 'p3 comment')",
		),
		roundTripSQL("create publication pub1 database db1 account all"),
		roundTripSQL("create publication pub1 database db1 account acc0"),
		roundTripSQL("create publication pub1 database db1 account acc0, acc1"),
		roundTripSQL("create publication pub1 database db1 account acc0, acc1, acc2 comment 'test'"),
		roundTripSQL("create publication pub1 database db1 account all comment 'test'"),
		roundTripSQL("create publication pub1 database db1 table t1 account all"),
		roundTripSQL("create publication pub1 database db1 table t1 account acc0"),
		roundTripSQL("create publication pub1 database db1 table t1 account acc0, acc1"),
		roundTripSQL("create publication pub1 database db1 table t1 account acc0, acc1, acc2 comment 'test'"),
		roundTripSQL("create publication pub1 database db1 table t1 account all comment 'test'"),
		formatsAs(
			"create publication pub1 database db1 table t1,t2 account all comment 'test'",
			"create publication pub1 database db1 table t1, t2 account all comment 'test'",
		),
		roundTripSQL("create publication pub1 database * account all"),
		roundTripSQL("create publication pub1 database * account acc0, acc1 comment 'account level publication'"),
		formatsAs("CREATE STAGE my_ext_stage URL='s3://load/files/'", "create stage my_ext_stage url='s3://load/files/'"),
		formatsAs(
			"CREATE STAGE my_ext_stage1 URL='s3://load/files/' CREDENTIALS={'AWS_KEY_ID'='1a2b3c' ,'AWS_SECRET_KEY'='4x5y6z'};",
			"create stage my_ext_stage1 url='s3://load/files/' crentiasl={'AWS_KEY_ID'='1a2b3c','AWS_SECRET_KEY'='4x5y6z'}",
		),
		formatsAs(
			"CREATE STAGE my_ext_stage1 URL='s3://load/files/' CREDENTIALS={'AWS_KEY_ID'='1a2b3c', 'AWS_SECRET_KEY'='4x5y6z'} ENABLE = TRUE;",
			"create stage my_ext_stage1 url='s3://load/files/' crentiasl={'AWS_KEY_ID'='1a2b3c','AWS_SECRET_KEY'='4x5y6z'} enabled",
		),
		formatsAs("DROP STAGE my_ext_stage1", "drop stage my_ext_stage1"),
		formatsAs("DROP STAGE if exists my_ext_stage1", "drop stage if not exists my_ext_stage1"),
		formatsAs(
			"REMOVE FILES FROM STAGE IF EXISTS 'stage://mystage/data_*.csv'",
			"remove files from stage if exists 'stage://mystage/data_*.csv'",
		),
		formatsAs(
			"ALTER STAGE my_ext_stage SET URL='s3://loading/files/new/'",
			"alter stage my_ext_stage set  url='s3://loading/files/new/'",
		),
		formatsAs(
			"ALTER STAGE my_ext_stage SET CREDENTIALS={'AWS_KEY_ID'='1a2b3c' ,'AWS_SECRET_KEY'='4x5y6z'};",
			"alter stage my_ext_stage set  crentiasl={'AWS_KEY_ID'='1a2b3c','AWS_SECRET_KEY'='4x5y6z'}",
		),
		formatsAs("SHOW STAGES LIKE 'my_stage'", "show stages like my_stage"),
		roundTripSQL("create database db1 from acc0 publication pub1"),
		roundTripSQL("create table t1 from acc0 publication pub1"),
		roundTripSQL("create temporary table t1 from acc0 publication pub1"),
		roundTripSQL("create table if not exists t1 from acc0 publication pub1"),
		roundTripSQL("create temporary table if not exists t1 from acc0 publication pub1"),
		roundTripSQL("drop publication pub1"),
		roundTripSQL("drop publication if exists pub1"),
		roundTripSQL("alter publication pub1 account all"),
		roundTripSQL("alter publication pub1 account acc0"),
		roundTripSQL("alter publication pub1 account acc0, acc1"),
		roundTripSQL("alter publication pub1 account add acc0"),
		roundTripSQL("alter publication pub1 account add acc0 database db1"),
		formatsAs(
			"alter publication pub1 account acc0 database db1 table t1,t2",
			"alter publication pub1 account acc0 database db1 table t1, t2",
		),
		roundTripSQL("create snapshot cluster_sp for cluster"),
		roundTripSQL("create snapshot snapshot_01 for account account_01"),
		roundTripSQL("create snapshot snapshot_01 for database db1"),
		roundTripSQL("create snapshot snapshot_01 for table db1 t1"),
		formatsAs(
			"select * from t1 {as of timestamp '2019-01-01 00:00:00'}",
			"select * from t1{as of timestamp 2019-01-01 00:00:00}",
		),
		formatsAs(
			"create table t1 as select * from t2 {as of timestamp '2019-01-01 00:00:00'}",
			"create table t1 as select * from t2{as of timestamp 2019-01-01 00:00:00}",
		),
		formatsAs(`restore cluster{snapshot="snapshot_01"}`, "restore cluster{snapshot=snapshot_01}"),
		formatsAs(
			"restore account account_01{snapshot=\"snapshot_01\"}",
			"restore account account_01{snapshot=snapshot_01}",
		),
		formatsAs(
			"restore database account_01.db1{snapshot='snapshot_01'}",
			"restore database account_01.db1{snapshot=snapshot_01}",
		),
		formatsAs(
			"restore database account_01.db1{snapshot=\"snapshot_01\"}",
			"restore database account_01.db1{snapshot=snapshot_01}",
		),
		formatsAs(
			"restore database account_01.db1{snapshot=\"snapshot_01\"} to account account_02",
			"restore database account_01.db1{snapshot=snapshot_01} to account account_02",
		),
		formatsAs(
			"restore table account_01.db1.t1{snapshot=\"snapshot_01\"}",
			"restore table account_01.db1.t1{snapshot=snapshot_01}",
		),
		formatsAs(
			"restore account account_01{snapshot=\"snapshot_01\"} to account account_02",
			"restore account account_01{snapshot=snapshot_01} to account account_02",
		),
		roundTripSQL(`create cdc test_create_task 'mysql://dump:111@127.0.0.1:6001' 'mysql' 'mysql://root:123456@127.0.0.1:3306' 'a,b' { "StartTS"='',"EndTS"='',"NoFull"='false',"FullConcurrency"='16',"IncrementalConcurrency"='16',"ConfigFile"='',"FullTaskRetry"='',"IncrementalTaskRetry"='',"FullDDLRetry"='0',"FullDMLRetry"='0',"IncrementalDDLRetry"='0',"IncrementalDMLRetry"='0'}`),
		roundTripSQL(`show cdc all;`),
		formatsAs(`show cdc;`, `show cdc all;`),
		roundTripSQL(`show cdc task t1;`),
		roundTripSQL(`drop cdc all;`),
		roundTripSQL(`drop cdc task t1;`),
		roundTripSQL(`drop cdc task internal;`),
		formatsAs(`drop cdc t1;`, `drop cdc task t1;`),
		formatsAs(`drop cdc internal;`, `drop cdc task internal;`),
		formatsAs(`drop cdc if exists t1;`, `drop cdc if exists task t1;`),
		roundTripSQL(`pause cdc all;`),
		roundTripSQL(`pause cdc task t1;`),
		roundTripSQL(`resume cdc task t1;`),
		roundTripSQL(`resume cdc task t1 'restart';`),
		roundTripSQL("alter publication pub1 account add acc0, acc1"),
		roundTripSQL("alter publication pub1 account drop acc0"),
		roundTripSQL("alter publication if exists pub1 account drop acc0, acc1"),
		roundTripSQL("alter publication pub1 account drop acc1 comment 'test'"),
		roundTripSQL("alter publication if exists pub1 account acc1 comment 'test'"),
		roundTripSQL("show create publication pub1"),
		roundTripSQL("show create function f1"),
		formatsAs("SHOW CREATE FUNCTION db1.F1", "show create function db1.f1"),
		roundTripSQL("show create procedure db1.p1"),
		roundTripSQL("show publications"),
		roundTripSQL("show subscriptions"),
		roundTripSQL("show subscriptions all"),
		formatsAs("show subscriptions all like '%pub'", "show subscriptions all like %pub"),
		formatsAs(
			"insert into tbl values ($$this is a dollar-quoted string$$)",
			"insert into tbl values (this is a dollar-quoted string)",
		),
		formatsAs("select $tag$this is a dollar-quoted string$tag$", "select this is a dollar-quoted string"),
		formatsAs("select $1 + $q$\\n\\t\\r\\b\\0\\_\\%\\\\$q$", "select $1 + \\\\n\\\\t\\\\r\\\\b\\\\0\\_\\%\\\\\\\\"),
		formatsAs("show table_size from test", "show table size from test"),
		formatsAs("show table_size from mo_role from mo_catalog", "show table size from mo_role from mo_catalog"),
		roundTripSQL("show roles"),
		formatsAs("show roles like '%dafgda_'", "show roles like %dafgda_"),
		formatsAs(
			"create procedure test1 (in param1 int) 'test test'",
			"create procedure test1 (in param1 int) language 'sql' 'test test'",
		),
		formatsAs(
			"create procedure test2 (param1 int, inout param2 char(5)) 'test test'",
			"create procedure test2 (in param1 int, inout param2 char(5)) language 'sql' 'test test'",
		),
		roundTripSQL("drop procedure test1"),
		roundTripSQL("call test1()"),
		roundTripSQL("call test1(@session, @increment)"),
		roundTripSQL("select cast(123 as binary)"),
		formatsAs("select BINARY 124", "select BINARY(124)"),
		formatsAs("set transaction isolation level read committed;", "set transaction isolation level read committed"),
		formatsAs(
			"set global transaction isolation level read committed , read write , isolation level read committed , read only;",
			"set global transaction isolation level read committed , read write , isolation level read committed , read only",
		),
		formatsAs(
			"set session transaction isolation level read committed , read write , isolation level read committed , read only;",
			"set session transaction isolation level read committed , read write , isolation level read committed , read only",
		),
		formatsAs(
			"set session transaction isolation level read committed , isolation level read uncommitted , isolation level repeatable read , isolation level serializable;",
			"set session transaction isolation level read committed , isolation level read uncommitted , isolation level repeatable read , isolation level serializable",
		),
		formatsAs("create table t1(a int) STORAGE DISK;", "create table t1 (a int) STORAGE DISK"),
		formatsAs("create table t1 (a int) STORAGE DISK;", "create table t1 (a int) STORAGE DISK"),
		roundTripSQL("create table t1 (a numeric(10, 2))"),
		roundTripSQL("create table t1 (a mediumint)"),
		formatsAs("drop schema if exists ssb", "drop database if exists ssb"),
		formatsAs("drop table if exists ssb RESTRICT", "drop table if exists ssb"),
		formatsAs("drop table if exists ssb CASCADE", "drop table if exists ssb"),
		formatsAs("drop view if exists ssb RESTRICT", "drop view if exists ssb"),
		formatsAs("drop view if exists ssb CASCADE", "drop view if exists ssb"),
		roundTripSQL("create table t1 (a int) AUTOEXTEND_SIZE = 10"),
		roundTripSQL("create table t1 (a int) ENGINE_ATTRIBUTE = 'abc'"),
		roundTripSQL("create table t1 (a int) INSERT_METHOD = NO"),
		roundTripSQL("create table t1 (a int) INSERT_METHOD = FIRST"),
		roundTripSQL("create table t1 (a int) INSERT_METHOD = LAST"),
		roundTripSQL("create table t1 (a int) START TRANSACTION"),
		roundTripSQL("create table t1 (a int) SECONDARY_ENGINE_ATTRIBUTE = 'abc'"),
		formatsAs("create table /*! if not exists */ t1 (a int)", "create table if not exists t1 (a int)"),
		formatsAs("create table /*!50100 if not exists */ t1 (a int)", "create table if not exists t1 (a int)"),
		formatsAs(
			"create table /*!50100 if not exists */ t1 (a int) /*!AUTOEXTEND_SIZE = 10*/",
			"create table if not exists t1 (a int) AUTOEXTEND_SIZE = 10",
		),
		formatsAs(
			"/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */",
			"set OLD_CHARACTER_SET_CLIENT = @@character_set_client",
		),
		formatsAs(
			"SET @@GLOBAL.GTID_PURGED=/*!80000 '+'*/ '65c4c218-d343-11eb-8106-525400f4f901:1-769275'",
			"set global gtid_purged = 65c4c218-d343-11eb-8106-525400f4f901:1-769275",
		),
		formatsAs(" /*!40103 SET TIME_ZONE='+00:00' */", "set time_zone = +00:00"),
		formatsAs(
			"/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */",
			"set OLD_CHARACTER_SET_CLIENT = @@character_set_client",
		),
		formatsAs("/*!40103 SET @OLD_TIME_ZONE=@@TIME_ZONE */", "set OLD_TIME_ZONE = @@time_zone"),
		formatsAs(
			"/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */",
			"set OLD_SQL_MODE = @@sql_mode, sql_mode = NO_AUTO_VALUE_ON_ZERO",
		),
		formatsAs(
			"/*!40111 SET @OLD_SQL_NOTES=@@SQL_NOTES, SQL_NOTES=0 */;",
			"set OLD_SQL_NOTES = @@sql_notes, sql_notes = 0",
		),
		formatsAs("SELECT /*+ RESOURCE_GROUP(resouce_group_name) */ * from table_name;", "select * from table_name"),
		formatsAs(
			"SELECT /*+ qb_name(viewSub, v@sel_1 . @sel_2) use_index(e3@viewSub, idx) hash_agg(viewSub) */ * FROM v;",
			"select * from v",
		),
		formatsAs(
			"SELECT * FROM t1 dt WHERE EXISTS( WITH RECURSIVE qn AS (SELECT a AS b UNION ALL SELECT b+1 FROM qn WHERE b=0 or b = 1) SELECT * FROM qn dtqn1 where exists (select /*+ NO_DECORRELATE() */ b from qn where dtqn1.b+1))",
			"select * from t1 as dt where exists (with recursive qn as (select a as b union all select b + 1 from qn where b = 0 or b = 1) select * from qn as dtqn1 where exists (select b from qn where dtqn1.b + 1))",
		),
		formatsAs("select /*+use_index(tmp1, code)*/ * from tmp1 where code > 1", "select * from tmp1 where code > 1"),
		formatsAs(
			"explain analyze select /*+ HASH_JOIN(t1, t2) */ t1.k from t t1, t t2 where t1.v = t2.v+1",
			"explain (analyze) select t1.k from t as t1 cross join t as t2 where t1.v = t2.v + 1",
		),
		formatsAs(
			"prepare stmt from 'select /*+ inl_join(t2) */ * from t t1 join t t2 on t1.a = t2.a and t1.c = t2.c where t2.a = 1 or t2.b = 1;';",
			"prepare stmt from select /*+ inl_join(t2) */ * from t t1 join t t2 on t1.a = t2.a and t1.c = t2.c where t2.a = 1 or t2.b = 1;",
		),
		formatsAs(
			"CREATE DATABASE /*!32312 IF NOT EXISTS*/ `ucl360_demo_v3` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */ /*!80016 DEFAULT ENCRYPTION='N' */;",
			"create database if not exists ucl360_demo_v3 default character set utf8mb4 collate utf8mb4_0900_ai_ci encryption N",
		),
		roundTripSQL("alter table t1 algorithm = DEFAULT"),
		roundTripSQL("alter table t1 algorithm = INSTANT"),
		roundTripSQL("alter table t1 algorithm = INPLACE"),
		roundTripSQL("alter table t1 algorithm = COPY"),
		formatsAs("alter table t1 default CHARACTER SET = a COLLATE = b", "alter table t1 charset = a collate = b"),
		formatsAs(
			"alter table t1 CONVERT TO CHARACTER SET a COLLATE b",
			"alter table t1 convert to character set a collate = b",
		),
		formatsAs("alter table t1 DISABLE KEYS", "alter table t1 charset = DISABLE"),
		formatsAs("alter table t1 ENABLE KEYS", "alter table t1 charset = ENABLE"),
		formatsAs("alter table t1 DISCARD TABLESPACE", "alter table t1 charset = DISCARD"),
		formatsAs("alter table t1 IMPORT TABLESPACE", "alter table t1 charset = IMPORT"),
		formatsAs("alter table t1 FORCE", "alter table t1 charset = FORCE"),
		formatsAs("alter table t1 LOCK = DEFAULT", "alter table t1 lock = DEFAULT"),
		formatsAs("alter table t1 LOCK = NONE", "alter table t1 lock = NONE"),
		formatsAs("alter table t1 LOCK = SHARED", "alter table t1 lock = SHARED"),
		formatsAs("alter table t1 LOCK = EXCLUSIVE", "alter table t1 lock = EXCLUSIVE"),
		formatsAs("alter table t1 WITHOUT VALIDATION", "alter table t1 charset = WITHOUT"),
		formatsAs("alter table t1 WITH VALIDATION", "alter table t1 charset = WITH"),
		formatsAs("alter table t1 alter CHECK a ENFORCED", "alter table t1 alter CHECK enforce"),
		formatsAs("alter table t1 alter CONSTRAINT a NOT ENFORCED", "alter table t1 alter CONSTRAINT not enforce"),
		formatsAs("create SQL SECURITY DEFINER VIEW t2 as select * from t1", "create view t2 as select * from t1"),
		formatsAs("create SQL SECURITY INVOKER VIEW t2 as select * from t1", "create view t2 as select * from t1"),
		formatsAs(
			"create VIEW t2 as select * from t1 WITH CASCADED CHECK OPTION",
			"create view t2 as select * from t1 with CASCADED check option",
		),
		formatsAs(
			"create VIEW t2 as select * from t1 WITH LOCAL CHECK OPTION",
			"create view t2 as select * from t1 with LOCAL check option",
		),
		formatsAs("insert into t1 values(_binary 0x123)", "insert into t1 values (0x123)"),
		formatsAs("backup '123' filesystem '/home/abc' parallelism '1'", "backup 123 filesystem /home/abc parallelism 1"),
		formatsAs(
			"backup '125' filesystem '/tmp/backup' parallelism '1';",
			"backup 125 filesystem /tmp/backup parallelism 1",
		),
		formatsAs(
			"backup '123' s3option {\"bucket\"='dan-test1', \"filepath\"='ex_table_dan_gzip.gz',\"role_arn\"='arn:aws:iam::468413122987:role/dev-cross-s3', \"external_id\"='5404f91c_4e59_4898_85b3', \"compression\"='auto'}",
			"backup 123 s3option {'bucket'='dan-test1', 'filepath'='ex_table_dan_gzip.gz', 'role_arn'='arn:aws:iam::468413122987:role/dev-cross-s3', 'external_id'='5404f91c_4e59_4898_85b3', 'compression'='auto'}",
		),
		formatsAs(
			"backup '123' s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
			"backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
		),
		formatsAs(
			"backup '123' s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
			"backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
		),
		formatsAs(
			`backup '123' s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'}`,
			`backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'}`,
		),
		formatsAs(
			"backup '123' filesystem '/home/abc' parallelism '1' type 'incremental' timestamp 'xxxxx-xxxxx'",
			"backup 123 filesystem /home/abc parallelism 1 backuptype incremental backupts xxxxx-xxxxx",
		),
		formatsAs(
			"backup '125' filesystem '/tmp/backup' parallelism '1' type 'incremental' timestamp 'xxxxx-xxxxx';",
			"backup 125 filesystem /tmp/backup parallelism 1 backuptype incremental backupts xxxxx-xxxxx",
		),
		formatsAs(
			"backup '123' s3option {\"bucket\"='dan-test1', \"filepath\"='ex_table_dan_gzip.gz',\"role_arn\"='arn:aws:iam::468413122987:role/dev-cross-s3', \"external_id\"='5404f91c_4e59_4898_85b3', \"compression\"='auto'} type 'incremental' timestamp 'xxxxx-xxxxx'",
			"backup 123 s3option {'bucket'='dan-test1', 'filepath'='ex_table_dan_gzip.gz', 'role_arn'='arn:aws:iam::468413122987:role/dev-cross-s3', 'external_id'='5404f91c_4e59_4898_85b3', 'compression'='auto'} backuptype incremental backupts xxxxx-xxxxx",
		),
		formatsAs(
			"backup '123' s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} type 'incremental' timestamp 'xxxxx-xxxxx'",
			"backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} backuptype incremental backupts xxxxx-xxxxx",
		),
		formatsAs(
			"backup '123' s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} type 'incremental' timestamp 'xxxxx-xxxxx'",
			"backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} backuptype incremental backupts xxxxx-xxxxx",
		),
		formatsAs(
			`backup '123' s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'} type 'incremental' timestamp 'xxxxx-xxxxx'`,
			`backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'} backuptype incremental backupts xxxxx-xxxxx`,
		),
		formatsAs(
			"/*!50001 CREATE ALGORITHM=UNDEFINED *//*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER *//*!50001 VIEW `pga0010` AS select distinct `a`.`FACDIV` AS `FACDIV`,`a`.`BLDCD` AS `BLDCD`,`a`.`PRDCD` AS `PRDCD`,`a`.`PRDNAM` AS `PRDNAM`,`a`.`PRDLNG` AS `PRDLNG`,`a`.`PRDWID` AS `PRDWID`,`a`.`PRDGAG` AS `PRDGAG`,`a`.`AREA` AS `AREA`,`a`.`GLZTYP` AS `GLZTYP`,`a`.`TECTYP` AS `TECTYP`,`a`.`PRDCATE` AS `PRDCATE`,`a`.`PRCCD` AS `PRCCD`,`a`.`PRCDSC` AS `PRCDSC`,`a`.`GLSSTR` AS `GLSSTR`,`a`.`REMARK` AS `REMARK`,`a`.`USEYN` AS `USEYN`,`a`.`ISMES` AS `ISMES` from (select 'N' AS `ISMES`,`skim`.`bga0010`.`USEYN` AS `USEYN`,`skim`.`bga0010`.`FACDIV` AS `FACDIV`,`skim`.`bga0010`.`BLDCDFATHER` AS `BLDCD`,substring_index(`skim`.`bga0010`.`PRDCD`,'-',1) AS `PRDCD`,`skim`.`bga0010`.`PRDNAM` AS `PRDNAM`,`skim`.`bga0010`.`PRDLNG` AS `PRDLNG`,`skim`.`bga0010`.`PRDWID` AS `PRDWID`,`skim`.`bga0010`.`PRDGAG` AS `PRDGAG`,`skim`.`bga0010`.`AREA` AS `AREA`,`skim`.`bga0010`.`GLZTYP` AS `GLZTYP`,`skim`.`bga0010`.`TECTYP` AS `TECTYP`,`skim`.`bga0010`.`PRDCATE` AS `PRDCATE`,`skim`.`bga0010`.`MATCST` AS `MATCST`,`skim`.`bga0010`.`PRCCD` AS `PRCCD`,`skim`.`bga0010`.`PRCDSC` AS `PRCDSC`,`skim`.`bga0010`.`GLSSTR` AS `GLSSTR`,`skim`.`bga0010`.`REMARK` AS `REMARK` from `skim`.`bga0010` where ((`skim`.`bga0010`.`ISMES` = 'Y') and (`skim`.`bga0010`.`USEYN` = 'Y') and (not(substring_index(`skim`.`bga0010`.`PRDCD`,'-',1) in (select `skim`.`bga0010`.`PRDCD` from `skim`.`bga0010` where ((`skim`.`bga0010`.`ISMES` = 'N') and (`skim`.`bga0010`.`USEYN` = 'Y')))))) union all select `skim`.`bga0010`.`ISMES` AS `ISMES`,`skim`.`bga0010`.`USEYN` AS `USEYN`,`skim`.`bga0010`.`FACDIV` AS `FACDIV`,`skim`.`bga0010`.`BLDCD` AS `BLDCD`,`skim`.`bga0010`.`PRDCD` AS `PRDCD`,`skim`.`bga0010`.`PRDNAM` AS `PRDNAM`,`skim`.`bga0010`.`PRDLNG` AS `PRDLNG`,`skim`.`bga0010`.`PRDWID` AS `PRDWID`,`skim`.`bga0010`.`PRDGAG` AS `PRDGAG`,`skim`.`bga0010`.`AREA` AS `AREA`,`skim`.`bga0010`.`GLZTYP` AS `GLZTYP`,`skim`.`bga0010`.`TECTYP` AS `TECTYP`,`skim`.`bga0010`.`PRDCATE` AS `PRDCATE`,`skim`.`bga0010`.`MATCST` AS `MATCST`,`skim`.`bga0010`.`PRCCD` AS `PRCCD`,`skim`.`bga0010`.`PRCDSC` AS `PRCDSC`,`skim`.`bga0010`.`GLSSTR` AS `GLSSTR`,`skim`.`bga0010`.`REMARK` AS `REMARK` from `skim`.`bga0010` where ((`skim`.`bga0010`.`ISMES` = 'N') and (`skim`.`bga0010`.`USEYN` = 'Y'))) `a` order by `a`.`BLDCD` */;",
			"create view pga0010 as select distinct a.FACDIV as FACDIV, a.BLDCD as BLDCD, a.PRDCD as PRDCD, a.PRDNAM as PRDNAM, a.PRDLNG as PRDLNG, a.PRDWID as PRDWID, a.PRDGAG as PRDGAG, a.AREA as AREA, a.GLZTYP as GLZTYP, a.TECTYP as TECTYP, a.PRDCATE as PRDCATE, a.PRCCD as PRCCD, a.PRCDSC as PRCDSC, a.GLSSTR as GLSSTR, a.REMARK as REMARK, a.USEYN as USEYN, a.ISMES as ISMES from (select N as ISMES, skim.bga0010.USEYN as USEYN, skim.bga0010.FACDIV as FACDIV, skim.bga0010.BLDCDFATHER as BLDCD, substring_index(skim.bga0010.PRDCD, -, 1) as PRDCD, skim.bga0010.PRDNAM as PRDNAM, skim.bga0010.PRDLNG as PRDLNG, skim.bga0010.PRDWID as PRDWID, skim.bga0010.PRDGAG as PRDGAG, skim.bga0010.AREA as AREA, skim.bga0010.GLZTYP as GLZTYP, skim.bga0010.TECTYP as TECTYP, skim.bga0010.PRDCATE as PRDCATE, skim.bga0010.MATCST as MATCST, skim.bga0010.PRCCD as PRCCD, skim.bga0010.PRCDSC as PRCDSC, skim.bga0010.GLSSTR as GLSSTR, skim.bga0010.REMARK as REMARK from skim.bga0010 where ((skim.bga0010.ISMES = Y) and (skim.bga0010.USEYN = Y) and (not (substring_index(skim.bga0010.PRDCD, -, 1) in (select skim.bga0010.PRDCD from skim.bga0010 where ((skim.bga0010.ISMES = N) and (skim.bga0010.USEYN = Y)))))) union all select skim.bga0010.ISMES as ISMES, skim.bga0010.USEYN as USEYN, skim.bga0010.FACDIV as FACDIV, skim.bga0010.BLDCD as BLDCD, skim.bga0010.PRDCD as PRDCD, skim.bga0010.PRDNAM as PRDNAM, skim.bga0010.PRDLNG as PRDLNG, skim.bga0010.PRDWID as PRDWID, skim.bga0010.PRDGAG as PRDGAG, skim.bga0010.AREA as AREA, skim.bga0010.GLZTYP as GLZTYP, skim.bga0010.TECTYP as TECTYP, skim.bga0010.PRDCATE as PRDCATE, skim.bga0010.MATCST as MATCST, skim.bga0010.PRCCD as PRCCD, skim.bga0010.PRCDSC as PRCDSC, skim.bga0010.GLSSTR as GLSSTR, skim.bga0010.REMARK as REMARK from skim.bga0010 where ((skim.bga0010.ISMES = N) and (skim.bga0010.USEYN = Y))) as a order by a.BLDCD",
		),
		formatsAs(
			"/*!50001 CREATE ALGORITHM=UNDEFINED *//*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER *//*!50001 VIEW `sale_employee` AS select `ct`.`ENTID` AS `ORGANIZATION_ID`,`cu`.`SYSUSERID` AS `SALE_EMPLOYEE_ID`,`cu`.`SYSUSERID` AS `EMPLOYEE_ID`,`cu`.`ACTIVED` AS `ISUSEABLE`,`cu`.`CREATOR` AS `CREATED_BY`,`cu`.`CREATETIME` AS `CREATION_DATE`,`cu`.`UPDATOR` AS `LAST_UPDATED_BY`,`cu`.`UPDATETIME` AS `LAST_UPDATE_DATE`,'' AS `ATTRIBUTE11`,'' AS `ATTRIBUTE21`,'' AS `ATTRIBUTE31`,0 AS `ATTRIBUTE41`,0 AS `ATTRIBUTE51`,0 AS `AREA_ID` from (`kaf_cpcuser` `cu` join `kaf_cpcent` `ct`) where (`cu`.`ISSALEEMPLOYEE` = 2) */;",
			"create view sale_employee as select ct.ENTID as ORGANIZATION_ID, cu.SYSUSERID as SALE_EMPLOYEE_ID, cu.SYSUSERID as EMPLOYEE_ID, cu.ACTIVED as ISUSEABLE, cu.CREATOR as CREATED_BY, cu.CREATETIME as CREATION_DATE, cu.UPDATOR as LAST_UPDATED_BY, cu.UPDATETIME as LAST_UPDATE_DATE,  as ATTRIBUTE11,  as ATTRIBUTE21,  as ATTRIBUTE31, 0 as ATTRIBUTE41, 0 as ATTRIBUTE51, 0 as AREA_ID from kaf_cpcuser as cu inner join kaf_cpcent as ct where (cu.ISSALEEMPLOYEE = 2)",
		),
		formatsAs(
			"/*!50001 CREATE ALGORITHM=UNDEFINED *//*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER *//*!50001 VIEW `xab0100` AS (select `a`.`SYSUSERID` AS `sysuserid`,`a`.`USERID` AS `userid`,`a`.`USERNAME` AS `usernm`,`a`.`PWDHASH` AS `userpwd`,`a`.`USERTYPE` AS `usertype`,`a`.`EMPID` AS `empid`,`a`.`EMAIL` AS `email`,`a`.`TELO` AS `telo`,`a`.`TELH` AS `telh`,`a`.`MOBIL` AS `mobil`,(case `a`.`ACTIVED` when '1' then 'N' when '2' then 'Y' else 'Y' end) AS `useyn`,`a`.`ENABLEPWD` AS `enablepwd`,`a`.`ENABLEMMSG` AS `enablemmsg`,`a`.`FEECENTER` AS `feecenter`,left(concat(ifnull(`c`.`ORGID`,''),'|'),(char_length(concat(ifnull(`c`.`ORGID`,''),'|')) - 1)) AS `orgid`,left(concat(ifnull(`c`.`ORGNAME`,''),'|'),(char_length(concat(ifnull(`c`.`ORGNAME`,''),'|')) - 1)) AS `orgname`,ifnull(`a`.`ISPLANNER`,'') AS `isplanner`,ifnull(`a`.`ISWHEMPLOYEE`,'') AS `iswhemployee`,ifnull(`a`.`ISBUYER`,'') AS `isbuyer`,ifnull(`a`.`ISQCEMPLOYEE`,'') AS `isqceemployee`,ifnull(`a`.`ISSALEEMPLOYEE`,'') AS `issaleemployee`,`a`.`SEX` AS `sex`,ifnull(`c`.`ENTID`,'3') AS `ORGANIZATION_ID`,ifnull(`a`.`NOTICEUSER`,'') AS `NOTICEUSER` from ((`kaf_cpcuser` `a` left join `kaf_cpcorguser` `b` on((`a`.`SYSUSERID` = `b`.`SYSUSERID`))) left join `kaf_cpcorg` `c` on((`b`.`ORGID` = `c`.`ORGID`))) order by `a`.`SYSUSERID`,`a`.`USERID`,`a`.`USERNAME`,`a`.`USERPASS`,`a`.`USERTYPE`,`a`.`EMPID`,`a`.`EMAIL`,`a`.`TELO`,`a`.`TELH`,`a`.`MOBIL`,`a`.`ACTIVED`,`a`.`ENABLEPWD`,`a`.`ENABLEMMSG`,`a`.`FEECENTER`,`a`.`ISPLANNER`,`a`.`ISWHEMPLOYEE`,`a`.`ISBUYER`,`a`.`ISQCEMPLOYEE`,`a`.`ISSALEEMPLOYEE`,`a`.`SEX`,`c`.`ENTID`) */;",
			"create view xab0100 as (select a.SYSUSERID as sysuserid, a.USERID as userid, a.USERNAME as usernm, a.PWDHASH as userpwd, a.USERTYPE as usertype, a.EMPID as empid, a.EMAIL as email, a.TELO as telo, a.TELH as telh, a.MOBIL as mobil, (case a.ACTIVED when 1 then N when 2 then Y else Y end) as useyn, a.ENABLEPWD as enablepwd, a.ENABLEMMSG as enablemmsg, a.FEECENTER as feecenter, left(concat(ifnull(c.ORGID, ), |), (char_length(concat(ifnull(c.ORGID, ), |)) - 1)) as orgid, left(concat(ifnull(c.ORGNAME, ), |), (char_length(concat(ifnull(c.ORGNAME, ), |)) - 1)) as orgname, ifnull(a.ISPLANNER, ) as isplanner, ifnull(a.ISWHEMPLOYEE, ) as iswhemployee, ifnull(a.ISBUYER, ) as isbuyer, ifnull(a.ISQCEMPLOYEE, ) as isqceemployee, ifnull(a.ISSALEEMPLOYEE, ) as issaleemployee, a.SEX as sex, ifnull(c.ENTID, 3) as ORGANIZATION_ID, ifnull(a.NOTICEUSER, ) as NOTICEUSER from kaf_cpcuser as a left join kaf_cpcorguser as b on ((a.SYSUSERID = b.SYSUSERID)) left join kaf_cpcorg as c on ((b.ORGID = c.ORGID)) order by a.SYSUSERID, a.USERID, a.USERNAME, a.USERPASS, a.USERTYPE, a.EMPID, a.EMAIL, a.TELO, a.TELH, a.MOBIL, a.ACTIVED, a.ENABLEPWD, a.ENABLEMMSG, a.FEECENTER, a.ISPLANNER, a.ISWHEMPLOYEE, a.ISBUYER, a.ISQCEMPLOYEE, a.ISSALEEMPLOYEE, a.SEX, c.ENTID)",
		),
		formatsAs(
			"CREATE TABLE `ecbase_push_log` (`id` bigint NOT NULL AUTO_INCREMENT COMMENT '主键',`create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间') ENGINE=InnoDB AUTO_INCREMENT=654 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='推送记录表'/*!50500 PARTITION BY RANGE  COLUMNS(create_time)(PARTITION p20240115 VALUES LESS THAN ('2024-01-15 00:00:00') ENGINE = InnoDB,PARTITION p20240116 VALUES LESS THAN ('2024-01-16 00:00:00') ENGINE = InnoDB,PARTITION p20240117 VALUES LESS THAN ('2024-01-17 00:00:00') ENGINE = InnoDB,PARTITION p20240118 VALUES LESS THAN ('2024-01-18 00:00:00') ENGINE = InnoDB,PARTITION p20240119 VALUES LESS THAN ('2024-01-19 00:00:00') ENGINE = InnoDB,PARTITION p20240120 VALUES LESS THAN ('2024-01-20 00:00:00') ENGINE = InnoDB,PARTITION p20240121 VALUES LESS THAN ('2024-01-21 00:00:00') ENGINE = InnoDB,PARTITION p20240122 VALUES LESS THAN ('2024-01-22 00:00:00') ENGINE = InnoDB,PARTITION p20240123 VALUES LESS THAN ('2024-01-23 00:00:00') ENGINE = InnoDB,PARTITION p20240124 VALUES LESS THAN ('2024-01-24 00:00:00') ENGINE = InnoDB,PARTITION p20240125 VALUES LESS THAN ('2024-01-25 00:00:00') ENGINE = InnoDB) */;",
			"create table ecbase_push_log (id bigint not null auto_increment comment 主键, create_time datetime not null default CURRENT_TIMESTAMP() comment 创建时间) engine = innodb auto_increment = 654 charset = utf8mb4 Collate = utf8mb4_general_ci comment = '推送记录表' partition by range columns (create_time) (partition p20240115 values less than (2024-01-15 00:00:00) engine = innodb, partition p20240116 values less than (2024-01-16 00:00:00) engine = innodb, partition p20240117 values less than (2024-01-17 00:00:00) engine = innodb, partition p20240118 values less than (2024-01-18 00:00:00) engine = innodb, partition p20240119 values less than (2024-01-19 00:00:00) engine = innodb, partition p20240120 values less than (2024-01-20 00:00:00) engine = innodb, partition p20240121 values less than (2024-01-21 00:00:00) engine = innodb, partition p20240122 values less than (2024-01-22 00:00:00) engine = innodb, partition p20240123 values less than (2024-01-23 00:00:00) engine = innodb, partition p20240124 values less than (2024-01-24 00:00:00) engine = innodb, partition p20240125 values less than (2024-01-25 00:00:00) engine = innodb)",
		),
		roundTripSQL("show index from t1 from db"),
		roundTripSQL("show index from t1"),
		roundTripSQL("show index from db.t1"),
		roundTripSQL("show index from db.t1 from db"),
		formatsAs("create table t1(a vecf32(3), b vecf64(3), c int)", "create table t1 (a vecf32(3), b vecf64(3), c int)"),
		roundTripSQL("create table t1 (id bigint primary key, embedding vecf32(3), payload json, tags array(varchar(20)))"),
		formatsAs(
			"create table t1(a vecbf16(3), b vecf16(3), c vecint8(3))",
			"create table t1 (a vecbf16(3), b vecf16(3), c vecint8(3))",
		),
		// #20567: scalar low-precision float types (no length option).
		formatsAs(
			"create table t1(a bf16, b float16, c float8, d float4)",
			"create table t1 (a bf16, b float16, c float8, d float4)",
		),
		formatsAs(
			"create table t1(a vecbf16(128), b vecf16(65535), c vecint8(1))",
			"create table t1 (a vecbf16(128), b vecf16(65535), c vecint8(1))",
		),
		formatsAs("create table t1(a vecuint8(3))", "create table t1 (a vecuint8(3))"),
		// #20567: block-scaled vecf8 (MXFP8) / vecf4 (NVFP4).
		formatsAs(
			"create table t1(a vecf8(3), b vecf4(1024), c vecf8(65535), d vecf4(1))",
			"create table t1 (a vecf8(3), b vecf4(1024), c vecf8(65535), d vecf4(1))",
		),
		formatsAs(
			"select cast('[1,2,3]' as vecf8(3)), cast(v as vecf4(3)) from t1",
			"select cast([1,2,3] as vecf8(3)), cast(v as vecf4(3)) from t1",
		),
		// vecf8/vecf4 are non-reserved keywords.
		roundTripSQL("create table vecf8 (vecf4 int)"),
		formatsAs(
			"create table t1(a vecuint8(128), b vecuint8(65535), c vecuint8(1))",
			"create table t1 (a vecuint8(128), b vecuint8(65535), c vecuint8(1))",
		),
		formatsAs("select cast('[1,2,3]' as vecbf16(3))", "select cast([1,2,3] as vecbf16(3))"),
		formatsAs("select cast('[1,2,3]' as vecf16(3))", "select cast([1,2,3] as vecf16(3))"),
		formatsAs("select cast('[1,2,3]' as vecint8(3))", "select cast([1,2,3] as vecint8(3))"),
		roundTripSQL("select cast(b as vecint8(3)) from t1"),
		formatsAs("select cast('[1,2,3]' as vecuint8(3))", "select cast([1,2,3] as vecuint8(3))"),
		roundTripSQL("select cast(b as vecuint8(3)) from t1"),
		roundTripSQL("select l2_distance(a, b) from t1"),
		roundTripSQL("alter table tbl1 drop constraint fk_name"),
		formatsAs("explain force execute st using @a", "explain execute st using @a"),
		formatsAs("explain analyze force execute st using @a", "explain (analyze) execute st using @a"),
		formatsAs("explain verbose force execute st using @a", "explain (verbose) execute st using @a"),
		formatsAs("explain analyze verbose force execute st using @a", "explain (analyze,verbose) execute st using @a"),
		formatsAs("explain force execute st", "explain execute st"),
		formatsAs("explain analyze force execute st", "explain (analyze) execute st"),
		formatsAs("explain verbose force execute st", "explain (verbose) execute st"),
		formatsAs("explain analyze verbose force execute st", "explain (analyze,verbose) execute st"),
		formatsAs("explain analyze verbose force execute st", "explain (analyze,verbose) execute st"),
		formatsAs("create pitr `pitr1` for cluster range 1 'd'", "create pitr pitr1 for cluster range 1  d"),
		formatsAs("create pitr `pitr2` for account acc01 range 1 'd'", "create pitr pitr2 for account acc01 range 1  d"),
		formatsAs("create pitr `pitr3` for account range 1 'h'", "create pitr pitr3 for account range 1  h"),
		formatsAs("create pitr `pitr4` for database db01 range 1 'h'", "create pitr pitr4 for database db01 range 1  h"),
		formatsAs("create pitr `pitr5` for table db01 t01 range 1 'h'", "create pitr pitr5 for table db01.t01 range 1  h"),
		formatsAs("create pitr `pitr3` range 1 'h'", "create pitr pitr3 for account range 1  h"),
		formatsAs(
			"create pitr `pitr5` for database db01 table t01 range 1 'h'",
			"create pitr pitr5 for table db01.t01 range 1  h",
		),
		roundTripSQL("show pitr"),
		formatsAs("drop pitr `pitr1`", "drop pitr pitr1"),
		formatsAs("drop pitr if exists `pitr2`", "drop pitr if exists pitr2"),
		formatsAs("alter pitr `pitr3` range 2 'h'", "alter pitr pitr3 range 2  h"),
		formatsAs("alter pitr if exists `pitr01` range 2 'h'", "alter pitr if exists pitr01 range 2  h"),
		formatsAs(
			"restore from pitr pitr01 '2021-01-01 00:00:00'",
			"restore self account from pitr pitr01 timestamp = 2021-01-01 00:00:00",
		),
		formatsAs(
			"restore database db01 from pitr pitr01 '2021-01-01 00:00:00'",
			"restore database db01 from pitr pitr01 timestamp = 2021-01-01 00:00:00",
		),
		formatsAs(
			"restore account acc01 database db01 from pitr pitr01 '2021-01-01 00:00:00'",
			"restore account acc01 database db01 from pitr pitr01 timestamp = 2021-01-01 00:00:00",
		),
		formatsAs(
			"restore database db01 table t01 from pitr pitr01 '2021-01-01 00:00:00'",
			"restore database db01 table t01 from pitr pitr01 timestamp = 2021-01-01 00:00:00",
		),
		formatsAs(
			"restore account acc01 database db01 table t01 from pitr pitr01 '2021-01-01 00:00:00'",
			"restore account acc01 database db01 table t01 from pitr pitr01 timestamp = 2021-01-01 00:00:00",
		),
		formatsAs(
			"restore account acc01 from pitr pitr01 '2021-01-01 00:00:00'",
			"restore account acc01 from pitr pitr01 timestamp = 2021-01-01 00:00:00",
		),
		formatsAs(
			"restore account acc01 from pitr pitr01 '2021-01-01 00:00:00' acc02",
			"restore account acc01 from pitr pitr01 timestamp = 2021-01-01 00:00:00 from account acc02",
		),
		formatsAs(
			"restore cluster from pitr pitr01 '2021-01-01 00:00:00'",
			"restore cluster from pitr pitr01 timestamp = 2021-01-01 00:00:00",
		),
		roundTripSQL("show recovery_window for account"),
		roundTripSQL("show recovery_window for database db01"),
		formatsAs("show recovery_window for table db01 t01", "show recovery_window for database db01 table t01"),
		roundTripSQL("show recovery_window for account acc01"),
		formatsAs("show create table t1 {snapshot = 'sp01'}", "show create table t1 {snapshot = sp01}"),
		formatsAs("show create view test_view {snapshot = 'sp01'}", "show create view test_view {snapshot = sp01}"),
		formatsAs("show create database db01 {snapshot = 'sp01'}", "show create database db01 {snapshot = sp01}"),
		formatsAs("show tables {snapshot = 'sp01'}", "show tables {snapshot = sp01}"),
		formatsAs("show databases {snapshot = 'sp01'}", "show databases {snapshot = sp01}"),
		roundTripSQL("select * from t1 where MATCH (body, title) AGAINST ('abc dfc ghc')"),
		roundTripSQL("select * from t1 where MATCH (body, title) AGAINST ('abc- +abc' IN BOOLEAN MODE)"),
		roundTripSQL("select * from t1 where MATCH (body, title) AGAINST ('abc%' IN NATURAL LANGUAGE MODE)"),
		roundTripSQL("select * from t1 where MATCH (body, title) AGAINST ('abc gg*' WITH QUERY EXPANSION)"),
		roundTripSQL("select * from t1 where MATCH (body, title) AGAINST ('abc' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION)"),
		roundTripSQL("select MATCH (body, title) AGAINST ('abc' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION) from t1"),
		formatsAs(
			"prepare st from 'select id from ft where MATCH (t) AGAINST (? IN BOOLEAN MODE)'",
			"prepare st from select id from ft where MATCH (t) AGAINST (? IN BOOLEAN MODE)",
		),
		roundTripSQL("alter user user1 unlock"),
		roundTripSQL("savepoint abc"),
		formatsAs("savepoint `abc.abc`", "savepoint abc.abc"),
		formatsAs("release savepoint `abc.abc`", "release savepoint abc.abc"),
		roundTripSQL("release savepoint abc"),
		roundTripSQL("rollback to savepoint abc"),
		formatsAs("rollback work to savepoint `abc`", "rollback to savepoint abc"),
		formatsAs("rollback work to `abc`", "rollback to savepoint abc"),
		formatsAs("rollback to `abc`", "rollback to savepoint abc"),
		formatsAs(
			"SELECT /*!40001 SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS */ * FROM `tbl_test`;",
			"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows * from tbl_test",
		),

		formatsAs(
			"SELECT SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS * FROM `tbl_test`;",
			"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows * from tbl_test",
		),
		formatsAs(
			"SELECT /*!40001 SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS */ abc FROM `tbl_test`;",
			"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc from tbl_test",
		),
		formatsAs(
			"SELECT SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS abc FROM `tbl_test`;",
			"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc from tbl_test",
		),

		formatsAs(
			"SELECT /*!40001 SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS */ abc, tbl_test.* FROM `tbl_test`;",
			"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc, tbl_test.* from tbl_test",
		),
		formatsAs(
			"SELECT SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS abc, tbl_test.* FROM `tbl_test`;",
			"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc, tbl_test.* from tbl_test",
		),
		formatsAs("use ", "use"),
		formatsAs(
			"create index idx using hnsw on A (a) M 4 ef_construction 100 ef_search 32 OP_TYPE 'VECTOR_L2_OPS'",
			"create index idx using hnsw on a (a) M 4 EF_CONSTRUCTION 100 EF_SEARCH 32 OP_TYPE 'VECTOR_L2_OPS' ",
		),
		formatsAs(
			"create index idx using hnsw on A (a) M 4 ef_construction 100 ef_search 32 OP_TYPE 'VECTOR_L2_OPS' ASYNC",
			"create index idx using hnsw on a (a) M 4 EF_CONSTRUCTION 100 EF_SEARCH 32 OP_TYPE 'VECTOR_L2_OPS' ASYNC ",
		),
		formatsAs(
			"CREATE TABLE `vector_index_01` ( `a` bigint NOT NULL, `b` vecf32(128) DEFAULT NULL, PRIMARY KEY (`a`), KEY `idx01` USING hnsw (`b`) m = 4  ef_search = 64 ef_construction = 100  op_type 'vector_l2_ops' )",
			"create table vector_index_01 (a bigint not null, b vecf32(128) default null, primary key (a), index idx01 using hnsw (b)  M 4 EF_CONSTRUCTION 100 EF_SEARCH 64 OP_TYPE 'vector_l2_ops' )",
		),
		roundTripSQL("alter table t1 alter reindex idx1 hnsw"),
		formatsAs(
			"select t.a from sa.t centroidx ('Vector_ip_ops') join u",
			"select t.a from sa.t centroidx ('vector_ip_ops') join u",
		),
		formatsAs(
			`select t.a from sa.t centroidx ('Vector_l2_ops', '{"quantization":"int8"}', '{"db":"D","ignored":"it''s"}') join u`,
			`select t.a from sa.t centroidx ('vector_l2_ops', '{"quantization":"int8"}', '{"db":"D","ignored":"it\'s"}') join u`,
		),
		roundTripSQL("alter user u1 lock"),
		roundTripSQL("create table t1 (a bigint(20) unsigned)"),
		formatsAs(
			"create cdc cdc_tpcc 'mysql://sys#dump:111@127.0.0.1:6001' 'matrixone' 'mysql://sys#dump:111@127.0.0.1:6001' 'test_cdc:t1' {'Level'='database'} internal;",
			"create cdc cdc_tpcc 'mysql://sys#dump:111@127.0.0.1:6001' 'matrixone' 'mysql://sys#dump:111@127.0.0.1:6001' 'test_cdc:t1' { \"Level\"='database'} internal",
		),
		formatsAs("select get_format(date, 'USA')", "select get_format(DATE, USA)"),
		formatsAs("select get_format(time, 'EUR')", "select get_format(TIME, EUR)"),
		formatsAs("select get_format(datetime, 'JIS')", "select get_format(DATETIME, JIS)"),
		formatsAs("select get_format(timestamp, 'ISO')", "select get_format(TIMESTAMP, ISO)"),
		formatsAs(
			"create index idx using cagra on A (a) intermediate_graph_degree = 4 graph_degree = 100 OP_TYPE 'VECTOR_L2_OPS' QUANTIZATION 'F16' DISTRIBUTION_MODE 'SINGLE_GPU' itopk_size = 512",
			"create index idx using cagra on a (a) OP_TYPE 'VECTOR_L2_OPS' INTERMEDIATE_GRAPH_DEGREE 4 GRAPH_DEGREE 100 QUANTIZATION F16 DISTRIBUTION_MODE SINGLE_GPU ITOPK_SIZE 512 ",
		),
		formatsAs(
			"create index idx using ivfpq on A (a) LISTS 4 BITS_PER_CODE 8 OP_TYPE 'VECTOR_L2_OPS' QUANTIZATION 'INT8' M 4",
			"create index idx using ivfpq on a (a) LISTS 4 M 4 OP_TYPE 'VECTOR_L2_OPS' QUANTIZATION INT8 BITS_PER_CODE 8 ",
		),
		formatsAs(
			"create index idx using cagra on A (a) INCLUDE (price)",
			"create index idx using cagra on a (a) INCLUDE (price) ",
		),
		formatsAs(
			"create index idx using cagra on A (a) INCLUDE (price, category_id)",
			"create index idx using cagra on a (a) INCLUDE (price, category_id) ",
		),
		formatsAs(
			"create index idx using cagra on A (a) OP_TYPE 'VECTOR_L2_OPS' INCLUDE (price, category_id)",
			"create index idx using cagra on a (a) OP_TYPE 'VECTOR_L2_OPS' INCLUDE (price, category_id) ",
		),
		formatsAs(
			"create index idx using ivfpq on A (a) LISTS 4 BITS_PER_CODE 8 INCLUDE (price)",
			"create index idx using ivfpq on a (a) LISTS 4 BITS_PER_CODE 8 INCLUDE (price) ",
		),
		// Issue #23122: ANALYZE TABLE multi-table
		formatsAs("analyze table t1 (a, b), t2 (c, d)", "analyze table t1(a, b), t2(c, d)"),
		roundTripSQL("analyze table company, company_patent"),
		roundTripSQL("analyze table t1"),
		formatsAs("analyze table t1 (a, b), t2 fullscan", "analyze table t1(a, b), t2 fullscan"),
		// Issue #23122: CHECK TABLE
		roundTripSQL("check table t1"),
		roundTripSQL("check table t1 extended"),
		roundTripSQL("check table t1, t2"),
		roundTripSQL("check table t1 for upgrade"),
		// Issue #23122: SHOW PROFILE
		roundTripSQL("show profile"),
		roundTripSQL("show profile for query 2"),
		roundTripSQL("show profile limit 10"),
		roundTripSQL("show profile for query 2 limit 10"),
		roundTripSQL("show profile for query 2 limit 10 offset 5"),
	} {
		tc.check(t, 1)
	}
}

func TestGroupConcatDeparseRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"select group_concat(v order by v) from t",
		"select group_concat(distinct v order by v desc separator '|') from t",
	} {
		ast := mustParseStatement(t, context.Background(), sql)

		fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		ast.Format(fmtCtx)
		formatted := fmtCtx.String()
		require.Contains(t, formatted, " separator ")

		roundTripped := mustParseStatement(t, context.Background(), formatted)
		roundTripFmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		roundTripped.Format(roundTripFmtCtx)
		require.Equal(t, formatted, roundTripFmtCtx.String())
	}
}

func TestOrderedSetAggregateDeparseRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"select group_concat(v) within group (order by k desc) from t",
		"select group_concat(v) within /* ordered-set */ group (order by k desc) from t",
		"select listagg(v, '|') within group (order by k desc) from t",
		"select listagg(distinct v) within group (order by k) from t",
		"select percentile_cont(0.95) within group (order by v) from t",
		"select percentile_cont(0.95) within /* ordered-set */ group (order by v) from t",
		"select percentile_disc(1) within group (order by v desc) from t",
		"select approx_percentile(0.95) within group (order by v desc) from t",
		"select median() within group (order by v desc) from t",
	} {
		ast := mustParseStatement(t, context.Background(), sql)

		fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		ast.Format(fmtCtx)
		formatted := fmtCtx.String()
		roundTripped := mustParseStatement(t, context.Background(), formatted)
		roundTripFmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		roundTripped.Format(roundTripFmtCtx)
		require.Equal(t, formatted, roundTripFmtCtx.String())
		require.Contains(t, strings.ToLower(formatted), "within group (order by")
	}
}

func TestArrayAggCompatibilityDeparseRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"select array_agg(v) from t",
		"select array_agg(distinct v) from t",
		"select array_agg(v) over (partition by g order by k) from t",
	} {
		ast := mustParseStatement(t, t.Context(), sql)

		formatted := tree.String(ast, dialect.MYSQL)
		require.Contains(t, strings.ToLower(formatted), "array_agg(")
		roundTripped := mustParseStatement(t, t.Context(), formatted)
		require.Equal(t, formatted, tree.String(roundTripped, dialect.MYSQL))
	}
}

func TestOrderedCollectionCompatibilityNamesRemainIdentifiers(t *testing.T) {
	for _, sql := range []string{
		"select listagg from t",
		"select array_agg from t",
	} {
		mustParseStatement(t, t.Context(), sql)
	}
}

func TestGroupConcatRejectsDoubleOrderBy(t *testing.T) {
	_, err := ParseOne(context.Background(),
		"select group_concat(v order by v) within group (order by k) from t", 1)
	require.ErrorContains(t, err, "group_concat cannot use both ORDER BY and WITHIN GROUP ORDER BY")
}

func TestListAggRejectsInvalidShape(t *testing.T) {
	for _, sql := range []string{
		"select listagg() from t",
		"select listagg(a, '|', '!') from t",
		"select listagg(a, lower('|')) from t",
	} {
		_, err := ParseOne(t.Context(), sql, 1)
		require.Error(t, err, sql)
	}
}

func TestWithinRemainsIdentifierCompatible(t *testing.T) {
	for _, sql := range []string{
		"select within from t",
		"select 1 as within group by 1",
		"create table t (within int)",
	} {
		mustParseStatement(t, context.Background(), sql)
	}
}

func TestOrderedSetPercentileWithoutWithinGroupParses(t *testing.T) {
	for _, sql := range []string{
		"select percentile_cont(0.95) from t",
		"select percentile_disc(0.95) from t",
	} {
		stmt := mustParseStatement(t, context.Background(), sql)
		selectStmt, ok := stmt.(*tree.Select)
		require.True(t, ok, sql)
		selectClause, ok := selectStmt.Select.(*tree.SelectClause)
		require.True(t, ok, sql)
		fn, ok := selectClause.Exprs[0].Expr.(*tree.FuncExpr)
		require.True(t, ok, sql)
		require.False(t, fn.WithinGroup, sql)
		require.Nil(t, fn.OrderBy, sql)
	}
}

func TestGroupingExtensionsDeparseRoundTrip(t *testing.T) {
	tests := []struct {
		name             string
		input            string
		want             string
		wantCube         bool
		wantGroupingSets bool
		wantRollup       bool
		wantSetWidths    []int
	}{
		{
			name:          "single-column cube",
			input:         "select count(*) from src group by cube(g)",
			want:          "select count(*) from src group by cube(g)",
			wantCube:      true,
			wantSetWidths: []int{1},
		},
		{
			name:          "multi-column cube",
			input:         "select count(*) from src group by cube(g, h)",
			want:          "select count(*) from src group by cube(g, h)",
			wantCube:      true,
			wantSetWidths: []int{2},
		},
		{
			name:             "single grouping set",
			input:            "select count(*) from src group by grouping sets ((g))",
			want:             "select count(*) from src group by grouping sets ((g))",
			wantGroupingSets: true,
			wantSetWidths:    []int{1},
		},
		{
			name:             "multiple grouping sets including empty set",
			input:            "select count(*) from src group by grouping sets ((g, h), (g), ())",
			want:             "select count(*) from src group by grouping sets ((g, h), (g), ())",
			wantGroupingSets: true,
			wantSetWidths:    []int{2, 1, 0},
		},
		{
			name:          "rollup control",
			input:         "select count(*) from src group by rollup(g, h)",
			want:          "select count(*) from src group by g, h with rollup",
			wantRollup:    true,
			wantSetWidths: []int{2},
		},
	}

	groupByOf := func(t *testing.T, stmt tree.Statement) *tree.GroupByClause {
		t.Helper()
		selectStmt, ok := stmt.(*tree.Select)
		require.True(t, ok, "expected *tree.Select, got %T", stmt)
		selectClause, ok := selectStmt.Select.(*tree.SelectClause)
		require.True(t, ok, "expected *tree.SelectClause, got %T", selectStmt.Select)
		require.NotNil(t, selectClause.GroupBy)
		return selectClause.GroupBy
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.input)
			t.Cleanup(stmt.Free)

			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, test.want, formatted)

			roundTripped := mustParseStatement(t, context.Background(), formatted)
			t.Cleanup(roundTripped.Free)

			groupBy := groupByOf(t, roundTripped)
			require.Equal(t, test.wantCube, groupBy.Cube)
			require.Equal(t, test.wantGroupingSets, groupBy.GroupingSets)
			require.Equal(t, test.wantRollup, groupBy.Rollup)
			require.Len(t, groupBy.GroupByExprsList, len(test.wantSetWidths))
			for i, width := range test.wantSetWidths {
				require.Len(t, groupBy.GroupByExprsList[i], width)
			}
		})
	}
}

func TestApartGroupingSetDeparse(t *testing.T) {
	stmt := mustParseStatement(t, context.Background(), "select count(*) from src group by grouping sets ((g), ())")
	t.Cleanup(stmt.Free)

	selectStmt, ok := stmt.(*tree.Select)
	require.True(t, ok, "expected *tree.Select, got %T", stmt)
	selectClause, ok := selectStmt.Select.(*tree.SelectClause)
	require.True(t, ok, "expected *tree.SelectClause, got %T", selectStmt.Select)
	groupBy := selectClause.GroupBy
	require.NotNil(t, groupBy)

	groupBy.Apart = true
	groupBy.GroupingSets = false
	groupBy.GroupingSet = groupBy.GroupByExprsList[0]
	require.Equal(t, "group by g", tree.String(groupBy, dialect.MYSQL))

	groupBy.GroupingSet = groupBy.GroupByExprsList[1]
	require.Empty(t, tree.String(groupBy, dialect.MYSQL))
}

// TestFullTextMatchDeparseRoundTrip is the #24823 regression on the DEFAULT tree.String path
// (not only the WithSingleQuoteString path): MATCH(...) AGAINST('...') must deparse to a
// quoted, re-parseable string literal so re-serialized statements (CREATE TABLE AS SELECT,
// view expansion, etc.) round-trip. Before the fix the default path emitted the pattern bare
// (AGAINST (防水 ...)) which is invalid SQL.
func TestFullTextMatchDeparseRoundTrip(t *testing.T) {
	ctx := context.TODO()
	cases := []string{
		"select * from t where MATCH (body) AGAINST ('防水' IN BOOLEAN MODE)",
		"select * from t where MATCH (a, b) AGAINST ('abc dfc')",
		"select MATCH (body) AGAINST ('abc%' IN NATURAL LANGUAGE MODE) from t",
		// embedded single quote must survive escaping on the default path
		"select * from t where MATCH (body) AGAINST ('it''s a test')",
	}
	for _, sql := range cases {
		ast := mustParseStatement(t, ctx, sql)

		// DEFAULT path (no WithSingleQuoteString / WithQuoteString).
		out := tree.String(ast, dialect.MYSQL)
		require.Contains(t, out, "AGAINST ('", "default deparse must quote the pattern, got: "+out)

		// The deparsed SQL must re-parse and be idempotent under further deparse.
		ast2, err := ParseOne(ctx, out, 1)
		require.NoError(t, err, "deparsed SQL must re-parse: "+out)
		require.Equal(t, out, tree.String(ast2, dialect.MYSQL), "deparse must be idempotent")
	}
}

func TestFullTextRoutineVariablePatternRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"select id from docs where match(body) against(q)",
		"select id from docs where match(body) against(q in boolean mode)",
		"select id from docs where match(body) against(`QueryTerm` in natural language mode)",
	} {
		stmt := mustParseStatement(t, context.Background(), sql)
		selectStmt := stmt.(*tree.Select).Select.(*tree.SelectClause)
		match := selectStmt.Where.Expr.(*tree.FullTextMatchExpr)
		name, ok := match.Pattern.(*tree.UnresolvedName)
		require.True(t, ok)
		require.Equal(t, 1, name.NumParts)

		formatted := tree.String(stmt, dialect.MYSQL)
		stmt.Free()
		reparsed := mustParseStatement(t, context.Background(), formatted)
		require.Equal(t, formatted, tree.String(reparsed, dialect.MYSQL))
		reparsed.Free()
	}

	for _, sql := range []string{
		"select id from docs where match(body) against(t.q)",
		"select id from docs where match(body) against(@q)",
		"select id from docs where match(body) against(concat('en', 'gine'))",
		"select id from docs where match(body) against(sum(id))",
		"select id from docs where match(body) against(rand())",
	} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}

func TestQuotedUnicodeIdentifierAliases(t *testing.T) {
	for _, sql := range []string{
		"SELECT 1 AS `الكمية`",
		"SELECT 1 AS `数量`",
		"SELECT 1 AS `\xe9`",
		"SELECT 1 AS `\xe9``name`",
		"SELECT 1 AS `\xf0\x9f\x98\x80`",
	} {
		t.Run(sql, func(t *testing.T) {
			mustParseStatement(t, context.Background(), sql)
		})
	}
}

func TestUnquotedExtendedIdentifiers(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "UTF-8 continuation",
			sql:  "CREATE TABLE t_ãg (a INT)",
			want: "create table t_ãg (a int)",
		},
		{
			name: "UTF-8 leading table and column",
			sql:  "CREATE TABLE 数量 (值 INT)",
			want: "create table 数量 (值 int)",
		},
		{
			name: "maximum BMP code point",
			sql:  "CREATE TABLE \uFFFF (a INT)",
			want: "create table \uFFFF (a int)",
		},
		{
			name: "digit leading",
			sql:  "CREATE TABLE 1数量 (a INT)",
			want: "create table 1数量 (a int)",
		},
		{
			name: "digit leading with exponent letter",
			sql:  "CREATE TABLE 1e数量 (a INT)",
			want: "create table 1e数量 (a int)",
		},
		{
			name: "digit leading raw latin1 client byte",
			sql:  "CREATE TABLE 1\xe9A (a INT)",
			want: "create table 1\xe9a (a int)",
		},
		{
			name: "raw latin1 client byte",
			sql:  "CREATE TABLE t_\xe9A (a INT)",
			want: "create table t_\xe9a (a int)",
		},
		{
			name: "charset prefix with BMP suffix",
			sql:  "CREATE TABLE _utf8mb4数量 (a INT)",
			want: "create table _utf8mb4数量 (a int)",
		},
		{
			name: "charset prefix with raw latin1 suffix",
			sql:  "CREATE TABLE _utf8mb4\xe9A (a INT)",
			want: "create table _utf8mb4\xe9a (a int)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()
			require.Equal(t, test.want, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestCharsetIntroducerParses(t *testing.T) {
	for _, sql := range []string{
		"SELECT _utf8mb4'test'",
		"SELECT _UTF8MB4'test'",
		"SELECT _UtF8mB4'test'",
		"SELECT DATE_FORMAT(CURRENT_DATE(), _UTF8MB4'%Y-%m')",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), sql)
			defer stmt.Free()
		})
	}
}

func TestCharsetIntroducerLiteralValue(t *testing.T) {
	// An unrecognized introducer would silently parse `_UTF8MB4` as a column
	// reference with 'test' as its alias instead of a string literal.
	stmt := mustParseStatement(t, context.Background(), "SELECT _UTF8MB4'test'")
	defer stmt.Free()
	clause, ok := stmt.(*tree.Select).Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, clause.Exprs, 1)
	literal, ok := clause.Exprs[0].Expr.(*tree.NumVal)
	require.True(t, ok)
	require.Equal(t, tree.P_char, literal.ValType)
	require.Equal(t, "test", literal.String())
	require.True(t, clause.Exprs[0].As.Empty())
}

func TestCharsetIntroducerHexLiteralValue(t *testing.T) {
	for _, mode := range []string{"", "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"} {
		for _, sql := range []string{
			"SELECT _utf8mb4 X'c3a95ce7958c'",
			"SELECT _utf8mb4 0xc3a95ce7958c",
			"SELECT _UTF8MB4 0XC3A95CE7958C",
		} {
			stmt, err := ParseOneWithSQLMode(context.Background(), sql, 1, mode)
			require.NoError(t, err, sql)
			func() {
				defer stmt.Free()
				literal := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.NumVal)
				require.Equal(t, tree.P_char, literal.ValType, sql)
				require.Equal(t, `é\界`, literal.String(), sql)
			}()
		}
	}
}

func TestUnquotedSupplementaryIdentifiersRejected(t *testing.T) {
	for _, sql := range []string{
		"CREATE TABLE 😀 (a INT)",
		"CREATE TABLE t😀 (a INT)",
		"CREATE TABLE 1😀 (a INT)",
		"CREATE TABLE \U00010000 (a INT)",
		"CREATE TABLE 0x😀 (a INT)",
		"CREATE TABLE 0b😀 (a INT)",
		"SELECT @😀",
		"SELECT @@😀",
		"SELECT _utf8mb4😀",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(context.Background(), sql, 1)
			require.Error(t, err)
		})
	}
}

func TestUnquotedIdentifiersRejectPunctuationBeforeUnicode(t *testing.T) {
	for _, sql := range []string{
		"CREATE TABLE 1.数量 (a INT)",
		"CREATE TABLE 1e+数量 (a INT)",
		"CREATE TABLE 1e-数量 (a INT)",
		"CREATE TABLE 0x.数量 (a INT)",
		"CREATE TABLE 0b+数量 (a INT)",
		"SELECT @+数量",
		"SELECT @@-数量",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(context.Background(), sql, 1)
			require.Error(t, err)
		})
	}
}

func TestShowVariablesGlobalFlag(t *testing.T) {
	ctx := context.TODO()
	stmt := mustParseStatement(t, ctx, "show global variables like 'interactive_timeout'")

	sv, ok := stmt.(*tree.ShowVariables)
	require.True(t, ok)
	require.True(t, sv.Global)
}

func TestSQLStringFmt(t *testing.T) {
	for _, tc := range []sqlFormatCase{

		roundTripSQL("select count(*) from t"),
		// #24823: MATCH ... AGAINST pattern must keep its quotes when the query is
		// re-serialized (e.g. CREATE TABLE AS SELECT), else the re-parse syntax-errors.
		roundTripSQL("select id, MATCH (body) AGAINST ('防水' IN BOOLEAN MODE) as sc from ft where MATCH (body) AGAINST ('防水' IN BOOLEAN MODE)"),
		// embedded single quote in the pattern must be escaped ('' ) on restore.
		roundTripSQL("select * from t where MATCH (body) AGAINST ('a''b')"),
		roundTripSQL("select count(*) as cnt, sum(a) from t group by b having count(*) > 1"),
		roundTripSQL("select approx_count(*) from t"),
		formatsAs(
			"create table pt1 (id int, category varchar(50)) partition by list columns (category) (partition p1 values in ('A', 'B') comment 'Category A and B', partition p2 values in ('C', 'D') comment 'Category C and D')",
			"create table pt1 (id int, category varchar(50)) partition by list columns (category) (partition p1 values in ('A', 'B') comment = 'Category A and B', partition p2 values in ('C', 'D') comment = 'Category C and D')",
		),
		roundTripSQL("create table titles (emp_no int not null, title varchar(50) not null, from_date date not null, to_date date, primary key (emp_no, title, from_date)) partition by range (to_days(from_date)) (partition p01 values less than (to_days('1985-12-31')), partition p02 values less than (to_days('1986-12-31')))"),
		formatsAs(
			"create table pt2 (id int, date_column date, value int) partition by range (year(date_column)) (partition p1 values less than (2010) comment 'Before 2010', partition p2 values less than (2020) comment '2010 - 2019', partition p3 values less than (MAXVALUE) comment '2020 and Beyond')",
			"create table pt2 (id int, date_column date, value int) partition by range (year(date_column)) (partition p1 values less than (2010) comment = 'Before 2010', partition p2 values less than (2020) comment = '2010 - 2019', partition p3 values less than (MAXVALUE) comment = '2020 and Beyond')",
		),
		roundTripSQL("select 'O''Brien'"),
	} {
		tc.check(t, 1, tree.WithSingleQuoteString())
	}
}

func TestTaskKeywordIsNonReservedForIdentifiers(t *testing.T) {
	for _, sql := range []string{
		"create table task (task int, id int)",
		"create table tasks (tasks int, id int)",
	} {
		stmt := mustParseStatement(t, context.TODO(), sql)

		createStmt, ok := stmt.(*tree.CreateTable)
		require.True(t, ok, sql)
		require.Len(t, createStmt.Defs, 2, sql)
	}
}

func TestAlterSQLTaskResetOneRun(t *testing.T) {
	stmt, err := ParseOne(context.Background(), "alter task `My Task` reset runs 42 force", 1)
	require.NoError(t, err)
	reset, ok := stmt.(*tree.AlterSQLTask)
	require.True(t, ok)
	require.Equal(t, tree.AlterTaskResetRun, reset.Action)
	require.EqualValues(t, 42, reset.RunID)
	for _, query := range []string{
		"alter task t reset runs 0 force",
		"alter task t reset runs -1 force",
		"alter task t reset runs 9223372036854775808 force",
		"alter task t reset runs 1",
	} {
		_, err = ParseOne(context.Background(), query, 1)
		require.Error(t, err, query)
	}
}

func TestCreateSQLTaskPreservesQuotedStrings(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(), "create task task_quotes when ('gate' = 'gate') as begin insert into gate_sink select 'gate-ok'; select case when 1 = 1 then 'PASS' else 'FAIL' end; end")

	createStmt, ok := stmt.(*tree.CreateSQLTask)
	require.True(t, ok)
	require.Contains(t, createStmt.GateCondition, "'gate'")
	require.Contains(t, createStmt.SQLBody, "'gate-ok'")
	require.Contains(t, createStmt.SQLBody, "'PASS'")
	require.Contains(t, createStmt.SQLBody, "'FAIL'")

	formatted := tree.String(createStmt, dialect.MYSQL)
	require.Contains(t, formatted, "'gate'")
	require.Contains(t, formatted, "'gate-ok'")
	require.Contains(t, formatted, "'PASS'")
	require.Contains(t, formatted, "'FAIL'")
}

func TestCreateSQLTaskCanonicalizesANSIQuotedIdentifiers(t *testing.T) {
	stmt, err := ParseOneWithSQLMode(
		context.Background(),
		`create task task_ansi as begin select "select" from "table"; end`,
		1,
		"ANSI_QUOTES",
	)
	require.NoError(t, err)
	defer stmt.Free()

	createStmt, ok := stmt.(*tree.CreateSQLTask)
	require.True(t, ok)
	require.Equal(t, "select `select` from `table`", createStmt.SQLBody)

	bodyStmt := mustParseStatement(t, context.Background(), createStmt.SQLBody)
	bodyStmt.Free()
}

func TestCreateSQLTaskPreservesTimestampUnits(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(), "create task task_time as begin select timestampdiff(hour, current_timestamp(), current_timestamp()); select extract(hour from current_timestamp()); select interval 1 hour; end")

	createStmt, ok := stmt.(*tree.CreateSQLTask)
	require.True(t, ok)
	require.Contains(t, createStmt.SQLBody, "timestampdiff(hour, current_timestamp(), current_timestamp())")
	require.Contains(t, createStmt.SQLBody, "extract(hour from current_timestamp())")
	require.Contains(t, createStmt.SQLBody, "INTERVAL 1 hour")

	formatted := tree.StringWithOpts(createStmt, dialect.MYSQL, tree.WithSingleQuoteString())
	require.Contains(t, formatted, "timestampdiff(hour, current_timestamp(), current_timestamp())")
	require.Contains(t, formatted, "extract(hour from current_timestamp())")
	require.Contains(t, formatted, "INTERVAL 1 hour")
}

func TestTemporalUnitSyntaxParseFormatParse(t *testing.T) {
	for _, test := range []struct {
		name     string
		sql      string
		contains []string
		rejects  []string
		opts     []tree.FmtCtxOption
	}{
		{
			name:     "nested timestampadd",
			sql:      "select timestampadd(microsecond, 1, timestampadd(hour, 2, ts)) from t",
			contains: []string{"timestampadd(microsecond, 1, timestampadd(hour, 2, ts))"},
			rejects:  []string{"'microsecond'", "'hour'"},
			opts:     []tree.FmtCtxOption{tree.WithSingleQuoteString()},
		},
		{
			name:     "extract from timestampadd",
			sql:      "select extract(microsecond from timestampadd(second, 3, ts)) from t",
			contains: []string{"extract(microsecond from timestampadd(second, 3, ts))"},
			rejects:  []string{"extract(microsecond,", "'second'"},
			opts:     []tree.FmtCtxOption{tree.WithSingleQuoteString()},
		},
		{
			name:     "quoted data and identifier",
			sql:      "select extract(hour from `from`), 'extract(day from x)' as `timestampadd` from t",
			contains: []string{"extract(hour from `from`)", "'extract(day from x)'", "`timestampadd`"},
			rejects:  []string{"extract(hour,"},
			opts:     []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithQuoteIdentifier()},
		},
		{
			name: "SQL_TSI aliases",
			sql: `select interval 1 SQL_TSI_SECOND, interval 2 SQL_TSI_MINUTE,
timestampadd(SQL_TSI_HOUR, 3, ts), timestampdiff(sQl_TsI_dAy, ts, te),
extract(SQL_TSI_WEEK from ts), interval 6 SQL_TSI_MONTH,
timestampadd(SQL_TSI_QUARTER, 7, ts), timestampdiff(SQL_TSI_YEAR, ts, te) as sql_tsi_day from t`,
			contains: []string{
				"INTERVAL 1 second,", "INTERVAL 2 minute,", "timestampadd(hour, 3, ts)",
				"timestampdiff(day, ts, te)", "extract(week from ts)", "INTERVAL 6 month,",
				"timestampadd(quarter, 7, ts)", "timestampdiff(year, ts, te) as sql_tsi_day",
			},
			opts: []tree.FmtCtxOption{tree.WithSingleQuoteString()},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), test.sql)
			defer stmt.Free()
			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, test.opts...)
			for _, fragment := range test.contains {
				require.Contains(t, formatted, fragment)
			}
			for _, fragment := range test.rejects {
				require.NotContains(t, formatted, fragment)
			}
			reparsed := mustParseStatement(t, context.Background(), formatted)
			defer reparsed.Free()
			require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, test.opts...))
		})
	}
}

func TestCharCharsetCastParseFormatParse(t *testing.T) {
	for _, sql := range []string{
		"select cast('a' as char character set utf8mb4)",
		"select cast('abc' as char(2) character set binary)",
		"select convert('abc', char(3) character set utf8mb3)",
		"select convert('abc', char character set utf8)",
		"select cast('abc' as char(2) character set '')",
		"select convert('abc', char(2) character set '')",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), sql)
			defer stmt.Free()

			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString())
			require.Contains(t, formatted, "character set")
			reparsed := mustParseStatement(t, context.Background(), formatted)
			defer reparsed.Free()
			require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, tree.WithSingleQuoteString()))
		})
	}
}

func TestCreateSQLTaskPreservesComplexTimestampUnits(t *testing.T) {
	stmt := mustParseStatement(t, context.TODO(), `create task task_time_complex as begin
insert into silver_fiix_offline_tracker
select
    work_order_id,
    hp_pump_code,
    min(offline_start) as offline_start,
    max(offline_end) as offline_end,
    timestampdiff(hour, min(offline_start), max(offline_end)) as downtime_hours
from t
group by work_order_id, hp_pump_code;

insert into gold_off_session_wo_match
with proximity_match as (
    select
        row_number() over (
            partition by s.pump, s.session_id
            order by abs(timestampdiff(minute, s.session_start, wo.dtm_date_created))
        ) as rn
    from t
    where abs(timestampdiff(hour, s.session_start, wo.dtm_date_created)) <= 4
)
select * from proximity_match;
end`)

	createStmt, ok := stmt.(*tree.CreateSQLTask)
	require.True(t, ok)
	require.NotContains(t, createStmt.SQLBody, "timestampdiff('hour'")
	require.NotContains(t, createStmt.SQLBody, "timestampdiff('minute'")
	require.Contains(t, createStmt.SQLBody, "timestampdiff(hour, min(`offline_start`), max(`offline_end`))")
	require.Contains(t, createStmt.SQLBody, "timestampdiff(minute, `s`.`session_start`, `wo`.`dtm_date_created`)")
	require.Contains(t, createStmt.SQLBody, "timestampdiff(hour, `s`.`session_start`, `wo`.`dtm_date_created`)")

	formatted := tree.StringWithOpts(createStmt, dialect.MYSQL, tree.WithSingleQuoteString())
	require.NotContains(t, formatted, "timestampdiff('hour'")
	require.NotContains(t, formatted, "timestampdiff('minute'")
	require.Contains(t, formatted, "timestampdiff(hour, min(`offline_start`), max(`offline_end`))")
	require.Contains(t, formatted, "timestampdiff(minute, `s`.`session_start`, `wo`.`dtm_date_created`)")
	require.Contains(t, formatted, "timestampdiff(hour, `s`.`session_start`, `wo`.`dtm_date_created`)")
}

func TestMulti(t *testing.T) {
	for _, tc := range []sqlFormatCase{
		formatsAs("use db1; select * from t;", "use db1; select * from t"),
		roundTripSQL("use db1; select * from t"),
		roundTripSQL("use db1; select * from t; use db2; select * from t2"),
		formatsAs(
			`BEGIN
					DECLARE x,y VARCHAR(10);
					DECLARE z INT;
					DECLARE fl FLOAT DEFAULT 1.0;
				END`,
			`begin declare x y varchar(10) default null; declare z int default null; declare fl float default 1.0; end`,
		),
		formatsAs(
			`BEGIN
					CASE v
						WHEN 2 THEN SELECT v;
						WHEN 3 THEN SELECT 0;
					ELSE
						BEGIN
							CASE v
								WHEN 4 THEN SELECT v;
								WHEN 5 THEN SELECT 0;
							ELSE
								BEGIN
								END
							END CASE;
						END
					END CASE; 
				END`,
			"begin case v when 2 then select v; when 3 then select 0; else begin case v when 4 then select v; when 5 then select 0; else begin end; end case; end; end case; end",
		),
		formatsAs(
			`BEGIN
					IF n > m THEN SET s = '>';
					ELSEIF n = m THEN SET s = '=';
					ELSE SET s = '<';
					END IF;
				END`,
			"begin if n > m then set s = >; elseif n = m then set s = =; else set s = <; end if; end",
		),
		formatsAs(
			"BEGIN\t\t\t\t\t"+`
					IF n = m THEN SET s = 'equals';
					ELSE
						IF n > m THEN SET s = 'greater';
						ELSE SET s = 'less';
						END IF;
						SET s = CONCAT('is ', s, ' than');
					END IF;
					SET s = CONCAT(n, ' ', s, ' ', m, '.');
				END`,
			"begin if n = m then set s = equals; else if n > m then set s = greater; else set s = less; end if; set s = CONCAT(is , s,  than); end if; set s = CONCAT(n,  , s,  , m, .); end",
		),
		formatsAs(
			"BEGIN\t\t\t\t\t"+`
					label1: LOOP
						SET p1 = p1 + 1;
						IF p1 < 10 THEN
							ITERATE label1;
						END IF;
						LEAVE label1;
					END LOOP label1;
					SET @x = p1;
				END`,
			"begin label1: loop set p1 = p1 + 1; if p1 < 10 then iterate label1; end if; leave label1; end loop label1; set x = p1; end",
		),
		formatsAs(
			`BEGIN
					SET @x = 0;
					REPEAT
						SET @x = @x + 1;
					UNTIL @x > p1 END REPEAT;
				END`,
			"begin set x = 0; repeat set x = @x + 1; until @x > p1 end repeat; end",
		),
		formatsAs(
			`BEGIN
					DECLARE v1 INT DEFAULT 5;
					WHILE v1 > 0 DO
						SET v1 = v1 - 1;
					END WHILE;
				END`,
			"begin declare v1 int default 5; while v1 > 0 do set v1 = v1 - 1; end while; end",
		),
	} {
		stmts, err := Parse(t.Context(), tc.input, 1)
		if err != nil {
			t.Errorf("Parse(%q): %v", tc.input, err)
			continue
		}
		parts := make([]string, len(stmts))
		for i, stmt := range stmts {
			parts[i] = tree.String(stmt, dialect.MYSQL)
			stmt.Free()
		}
		if got := strings.Join(parts, "; "); got != tc.output {
			t.Errorf("format %q: expected %q, got %q", tc.input, tc.output, got)
		}
	}
}

func TestLoopClosingLabel(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		loop    string
		label   tree.Identifier
		sqlMode string
	}{
		{"no labels", "loop select 1; end loop", "", ""},
		{"opening label only", "outer_label: loop leave outer_label; end loop", "outer_label", ""},
		{"both labels", "outer_label: loop leave outer_label; end loop outer_label", "outer_label", ""},
		{"quoted opening label", "`loop-name`: loop leave `loop-name`; end loop", "loop-name", ""},
		{"ANSI quoted labels", `"loop-name": loop leave "loop-name"; end loop "loop-name"`, "loop-name", "ANSI_QUOTES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOneWithSQLMode(ctx, "begin "+tc.loop+"; select 2; end", 1, tc.sqlMode)
			require.NoError(t, err)
			defer stmt.Free()

			block := stmt.(*tree.CompoundStmt)
			loop, ok := block.Stmts[0].(*tree.LoopStmt)
			require.True(t, ok)
			require.Equal(t, tc.label, loop.Name)
			require.IsType(t, &tree.Select{}, block.Stmts[1])
		})
	}

	_, err := ParseOne(ctx, "begin loop select 1; end loop outer_label; end", 1)
	require.Error(t, err)
}

// Fault tolerant use cases
var (
	invalidSQL = []struct {
		input string
	}{
		{
			input: "alter table t1 alter reindex idx1 ivfflat lists = 2, alter reindex idx1 ivfflat quantization 'float16'",
		},
		{
			input: "alter table t1 alter reindex idx1 ivfflat lists = 2, alter reindex idx2 ivfflat lists = 4",
		},
		{
			input: "alter table t1 alter reindex idx1 ivfflat lists = 2, add column c int",
		},
		{
			input: "alter table t1 add column c int, alter reindex idx1 ivfflat lists = 2",
		},
		{
			input: "alter table t1 add constraint index (col3, col4)",
		},
		{
			input: "alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 index (col3)",
		},
		{
			input: "alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 index zxxx (col3)",
		},
		{
			input: "create table t (a int, b char, constraint sdf index (a, b) )",
		},
		{
			input: "create table t (a int, b char, constraint sdf index idx(a, b) )",
		},
		{
			input: "create table t (a int, b char, constraint index idx(a, b) )",
		},
		{
			input: "ALTER TABLE t1 TRUNCATE PARTITION ALL, p0",
		},
		{
			input: "ALTER TABLE pt5 add column a INT NOT NULL, ADD PARTITION (PARTITION p4 VALUES LESS THAN (2022))",
		},
		{
			input: "ALTER TABLE pt5 ADD PARTITION (PARTITION p4 VALUES LESS THAN (2022)),add column a INT NOT NULL",
		},
		{
			input: "ALTER TABLE t1 ADD PARTITION (PARTITION p5 VALUES IN (15, 17)",
		},
		{
			// MySQL REPLACE does not allow HIGH_PRIORITY (only LOW_PRIORITY | DELAYED).
			input: "replace high_priority into t_mod values (1, 40)",
		},
	}
)

func TestFaultTolerance(t *testing.T) {
	ctx := context.TODO()
	for _, tcase := range invalidSQL {
		_, err := ParseOne(ctx, tcase.input, 1)
		if err == nil {
			t.Errorf("Fault tolerant ases (%q) should parse errors", tcase.input)
			continue
		}
	}
}

func TestOrderByRejectsNullsPosition(t *testing.T) {
	testCases := []struct {
		name    string
		sql     string
		message string
	}{
		{
			name:    "top-level NULLS FIRST",
			sql:     "select id, score from t order by score desc nulls first, id",
			message: "NULLS FIRST is not supported in MySQL syntax",
		},
		{
			name:    "top-level NULLS LAST",
			sql:     "select id, score from t order by score asc nulls last, id",
			message: "NULLS LAST is not supported in MySQL syntax",
		},
		{
			name:    "window NULLS LAST",
			sql:     "select sum(score) over (order by score nulls last) from t",
			message: "NULLS LAST is not supported in MySQL syntax",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := ParseOne(context.Background(), testCase.sql, 1)
			require.ErrorContains(t, err, testCase.message)
		})
	}
}

func TestLimitByRank(t *testing.T) {
	ctx := context.TODO()
	testCases := []struct {
		input   string
		output  string // expected output from tree.String
		checkFn func(*testing.T, tree.Statement)
	}{
		{
			input:  "SELECT a, b, c FROM T LIMIT 20 BY RANK WITH OPTION 'fudge_factor=3.0', 'nprobe=10'",
			output: "select a, b, c from t limit 20 by rank with option 'fudge_factor=3.0', 'nprobe=10'",
			checkFn: func(t *testing.T, stmt tree.Statement) {
				selectStmt, ok := stmt.(*tree.Select)
				require.True(t, ok)
				require.NotNil(t, selectStmt.Limit)
				require.NotNil(t, selectStmt.RankOption)
				require.NotNil(t, selectStmt.RankOption.Option)
				require.Equal(t, "3.0", selectStmt.RankOption.Option["fudge_factor"])
				require.Equal(t, "10", selectStmt.RankOption.Option["nprobe"])
			},
		},
		{
			input:  "SELECT * FROM T LIMIT 10 BY RANK WITH OPTION 'fudge_factor=2.5', 'mode=pre'",
			output: "select * from t limit 10 by rank with option 'fudge_factor=2.5', 'mode=pre'",
			checkFn: func(t *testing.T, stmt tree.Statement) {
				selectStmt, ok := stmt.(*tree.Select)
				require.True(t, ok)
				require.NotNil(t, selectStmt.Limit)
				require.NotNil(t, selectStmt.RankOption)
				require.NotNil(t, selectStmt.RankOption.Option)
				require.Equal(t, "2.5", selectStmt.RankOption.Option["fudge_factor"])
				require.Equal(t, "pre", selectStmt.RankOption.Option["mode"])
			},
		},
		{
			input:  "SELECT * FROM T LIMIT 10 BY RANK WITH OPTION 'fudge_factor=1.0', 'mode=post'",
			output: "select * from t limit 10 by rank with option 'fudge_factor=1.0', 'mode=post'",
			checkFn: func(t *testing.T, stmt tree.Statement) {
				selectStmt, ok := stmt.(*tree.Select)
				require.True(t, ok)
				require.NotNil(t, selectStmt.Limit)
				require.NotNil(t, selectStmt.RankOption)
				require.NotNil(t, selectStmt.RankOption.Option)
				require.Equal(t, "1.0", selectStmt.RankOption.Option["fudge_factor"])
				require.Equal(t, "post", selectStmt.RankOption.Option["mode"])
			},
		},
		{
			input:  "SELECT * FROM T LIMIT 5, 10 BY RANK WITH OPTION 'nprobe=20'",
			output: "select * from t limit 10 offset 5 by rank with option 'nprobe=20'",
			checkFn: func(t *testing.T, stmt tree.Statement) {
				selectStmt, ok := stmt.(*tree.Select)
				require.True(t, ok)
				require.NotNil(t, selectStmt.Limit)
				require.NotNil(t, selectStmt.RankOption)
				require.NotNil(t, selectStmt.RankOption.Option)
				require.Equal(t, "20", selectStmt.RankOption.Option["nprobe"])
				require.NotNil(t, selectStmt.Limit.Offset)
			},
		},
		{
			input:  "SELECT * FROM T LIMIT 10 OFFSET 5 BY RANK WITH OPTION 'fudge_factor=4.0'",
			output: "select * from t limit 10 offset 5 by rank with option 'fudge_factor=4.0'",
			checkFn: func(t *testing.T, stmt tree.Statement) {
				selectStmt, ok := stmt.(*tree.Select)
				require.True(t, ok)
				require.NotNil(t, selectStmt.Limit)
				require.NotNil(t, selectStmt.RankOption)
				require.NotNil(t, selectStmt.RankOption.Option)
				require.Equal(t, "4.0", selectStmt.RankOption.Option["fudge_factor"])
				require.NotNil(t, selectStmt.Limit.Offset)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.input, func(t *testing.T) {
			ast, err := ParseOne(ctx, tc.input, 1)
			require.NoError(t, err, "Failed to parse: %s", tc.input)
			if tc.checkFn != nil {
				tc.checkFn(t, ast)
			}
			// Test tree.String conversion
			if tc.output != "" {
				out := tree.String(ast, dialect.MYSQL)
				require.Equal(t, tc.output, out, "tree.String output mismatch for input: %s", tc.input)
			}
		})
	}
}

func TestLimitByRankOptionStructure(t *testing.T) {
	for _, option := range []string{"1", "NULL", "concat('nprobe=', '1')", "'nprobe'", "'nprobe=1=2'", "'=1'", "'nprobe='"} {
		t.Run(option, func(t *testing.T) {
			_, err := ParseOne(context.Background(), "SELECT 1 LIMIT 1 BY RANK WITH OPTION "+option, 1)
			require.Error(t, err)
			require.Contains(t, err.Error(), "rank options must")
		})
	}
	stmt := mustParseStatement(t, context.Background(), "SELECT 1 LIMIT 1 BY RANK WITH OPTION ' NPROBE = 1 ', 'nprobe=2'")
	defer stmt.Free()
	require.Equal(t, "2", stmt.(*tree.Select).RankOption.Option["nprobe"])
}

func TestOffsetWithoutLimit(t *testing.T) {
	testCases := []struct {
		name   string
		input  string
		output string
	}{
		{
			name:   "literal offset",
			input:  "SELECT id FROM t ORDER BY id OFFSET 1",
			output: "select id from t order by id offset 1",
		},
		{
			name:   "parenthesized literal offset",
			input:  "SELECT id FROM t OFFSET (1)",
			output: "select id from t offset (1)",
		},
		{
			name:   "offset after parenthesized expression",
			input:  "SELECT (1) OFFSET (c)",
			output: "select (1) offset (c)",
		},
		{
			name:   "prepared parameter",
			input:  "SELECT id FROM t ORDER BY id OFFSET ?",
			output: "select id from t order by id offset ?",
		},
		{
			name:   "parenthesized select",
			input:  "(SELECT 1) OFFSET 1",
			output: "(select 1) offset 1",
		},
		{
			name:   "parenthesized select with parenthesized identifier offset",
			input:  "(SELECT 1) OFFSET (c)",
			output: "(select 1) offset (c)",
		},
		{
			name:   "parenthesized select with cte",
			input:  "WITH cte AS (SELECT 1) (SELECT * FROM cte) OFFSET 1",
			output: "with cte as (select 1) (select * from cte) offset 1",
		},
		{
			name:   "parenthesized select with outer order",
			input:  "(SELECT 1) ORDER BY 1 OFFSET 1",
			output: "(select 1) order by 1 offset 1",
		},
		{
			name:   "parenthesized select with cte and outer order",
			input:  "WITH cte AS (SELECT 1) (SELECT * FROM cte) ORDER BY 1 OFFSET ?",
			output: "with cte as (select 1) (select * from cte) order by 1 offset ?",
		},
		{
			name:   "offset remains an identifier",
			input:  "SELECT offset FROM offset ORDER BY offset OFFSET 1",
			output: "select offset from offset order by offset offset 1",
		},
		{
			name:   "explicit offset alias",
			input:  "SELECT 1 AS offset OFFSET 1",
			output: "select 1 as offset offset 1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), tc.input)

			selectStmt, ok := stmt.(*tree.Select)
			require.True(t, ok)
			require.NotNil(t, selectStmt.Limit)
			require.Nil(t, selectStmt.Limit.Count)
			require.NotNil(t, selectStmt.Limit.Offset)
			require.Equal(t, tc.output, tree.String(stmt, dialect.MYSQL))
		})
	}

	aliases := []struct {
		name   string
		input  string
		output string
	}{
		{
			name:   "implicit projection alias",
			input:  "SELECT 1 offset",
			output: "select 1 as offset",
		},
		{
			name:   "implicit projection alias before from",
			input:  "SELECT 1 offset FROM t",
			output: "select 1 as offset from t",
		},
		{
			name:   "implicit table alias",
			input:  "SELECT * FROM t offset",
			output: "select * from t as offset",
		},
		{
			name:   "implicit projection alias before limit",
			input:  "SELECT 1 offset LIMIT 1",
			output: "select 1 as offset limit 1",
		},
		{
			name:   "implicit table alias before where",
			input:  "SELECT * FROM t offset WHERE true",
			output: "select * from t as offset where true",
		},
		{
			name:   "implicit projection alias before rank",
			input:  "SELECT 1 offset BY RANK WITH OPTION 'nprobe=1'",
			output: "select 1 as offset by rank with option 'nprobe=1'",
		},
		{
			name:   "implicit projection alias before interval",
			input:  "SELECT 1 offset INTERVAL(ts, 1, day)",
			output: "select 1 as offset interval(ts, 1, day)",
		},
		{
			name:   "implicit table alias before full join",
			input:  "SELECT * FROM t offset FULL JOIN u ON t.a = u.a",
			output: "select * from t as offset full join u on t.a = u.a",
		},
		{
			name:   "implicit table alias before full outer join",
			input:  "SELECT * FROM t offset FULL OUTER JOIN u ON t.a = u.a",
			output: "select * from t as offset full join u on t.a = u.a",
		},
		{
			name:   "implicit projection alias before comment and from",
			input:  "SELECT 1 offset /* comment */ FROM t",
			output: "select 1 as offset from t",
		},
		{
			name:   "offset remains a function name",
			input:  "SELECT offset(1)",
			output: "select offset(1)",
		},
		{
			name:   "offset remains a table name",
			input:  "SELECT * FROM offset",
			output: "select * from offset",
		},
		{
			name:   "implicit derived table alias",
			input:  "SELECT * FROM (SELECT 1) offset",
			output: "select * from (select 1) as offset",
		},
		{
			name:   "explicit derived table alias with columns",
			input:  "SELECT * FROM (SELECT 1) AS offset(c)",
			output: "select * from (select 1) as offset(c)",
		},
		{
			name:   "implicit derived table alias with spaced columns",
			input:  "SELECT * FROM (SELECT 1) offset (c)",
			output: "select * from (select 1) as offset(c)",
		},
		{
			name:   "implicit nested derived table alias with spaced columns",
			input:  "SELECT * FROM ((SELECT 1)) offset (c)",
			output: "select * from ((select 1)) as offset(c)",
		},
		{
			name:   "implicit comma derived table alias with spaced columns",
			input:  "SELECT * FROM t, (SELECT 1) offset (c)",
			output: "select * from t cross join (select 1) as offset(c)",
		},
	}

	for _, tc := range aliases {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), tc.input)
			require.Equal(t, tc.output, tree.String(stmt, dialect.MYSQL))
			selectStmt, ok := stmt.(*tree.Select)
			require.True(t, ok)
			if tc.name != "implicit projection alias before limit" {
				require.Nil(t, selectStmt.Limit)
			}
			if tc.name == "implicit projection alias before interval" {
				require.NotNil(t, selectStmt.TimeWindow)
			}
		})
	}
}

func TestParenthesizedTimeWindowPagination(t *testing.T) {
	testCases := []struct {
		name       string
		input      string
		output     string
		wantCount  bool
		wantOffset bool
		wantOrder  bool
	}{
		{
			name:      "limit",
			input:     "(SELECT 1) INTERVAL(ts, 1, day) LIMIT 1",
			output:    "(select 1) interval(ts, 1, day) limit 1",
			wantCount: true,
		},
		{
			name:       "offset without order",
			input:      "(SELECT 1) INTERVAL(ts, 1, day) OFFSET 1",
			output:     "(select 1) interval(ts, 1, day) offset 1",
			wantOffset: true,
		},
		{
			name:       "offset with order",
			input:      "(SELECT 1) INTERVAL(ts, 1, day) ORDER BY 1 OFFSET 1",
			output:     "(select 1) interval(ts, 1, day) order by 1 offset 1",
			wantOffset: true,
			wantOrder:  true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), tc.input)

			selectStmt, ok := stmt.(*tree.Select)
			require.True(t, ok)
			require.NotNil(t, selectStmt.TimeWindow)
			require.NotNil(t, selectStmt.Limit)
			require.Equal(t, tc.wantCount, selectStmt.Limit.Count != nil)
			require.Equal(t, tc.wantOffset, selectStmt.Limit.Offset != nil)
			require.Equal(t, tc.wantOrder, len(selectStmt.OrderBy) != 0)
			require.Equal(t, tc.output, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestOffsetContextReset(t *testing.T) {
	parser := &MySQLParser{}
	stmts, err := parser.Parse(context.Background(), "SELECT * FROM (SELECT 1) offset (c)", 1)
	require.NoError(t, err)
	require.Equal(t, "select * from (select 1) as offset(c)", tree.String(stmts[0], dialect.MYSQL))

	stmts, err = parser.Parse(context.Background(), "(SELECT 1) OFFSET (c)", 1)
	require.NoError(t, err)
	require.Equal(t, "(select 1) offset (c)", tree.String(stmts[0], dialect.MYSQL))
	selectStmt, ok := stmts[0].(*tree.Select)
	require.True(t, ok)
	require.NotNil(t, selectStmt.Limit)
}

// Test WITH clause support for INSERT statement (Issue #22583)
func TestWithInsert(t *testing.T) {
	tests := []struct {
		input  string
		output string
	}{
		{
			input:  "WITH cte AS (SELECT * FROM t1) INSERT INTO t2 SELECT * FROM cte",
			output: "with cte as (select * from t1) insert into t2 select * from cte",
		},
		{
			input:  "WITH cte AS (SELECT id, name FROM t1 WHERE id > 10) INSERT INTO t2 SELECT * FROM cte",
			output: "with cte as (select id, name from t1 where id > 10) insert into t2 select * from cte",
		},
		{
			input:  "WITH cte1 AS (SELECT * FROM t1), cte2 AS (SELECT * FROM cte1) INSERT INTO t2 SELECT * FROM cte2",
			output: "with cte1 as (select * from t1), cte2 as (select * from cte1) insert into t2 select * from cte2",
		},
		{
			input:  "WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM cte WHERE n < 10) INSERT INTO t SELECT * FROM cte",
			output: "with recursive cte as (select 1 as n union all select n + 1 from cte where n < 10) insert into t select * from cte",
		},
		{
			input:  "WITH cte AS (SELECT * FROM t1) INSERT INTO t2 (id, name) SELECT id, name FROM cte",
			output: "with cte as (select * from t1) insert into t2 (id, name) select id, name from cte",
		},
	}

	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			ast := mustParseStatement(t, context.TODO(), test.input)
			require.NotNil(t, ast)

			// Verify it's an INSERT statement
			ins, ok := ast.(*tree.Insert)
			require.True(t, ok, "Expected *tree.Insert, got %T", ast)

			// Verify WITH clause is present
			require.NotNil(t, ins.With, "INSERT.With should not be nil")
			require.Greater(t, len(ins.With.CTEs), 0, "WITH clause should have at least one CTE")

			// Verify the statement can be formatted back
			output := tree.String(ast, dialect.MYSQL)
			require.Equal(t, test.output, output)
		})
	}
}

// Test that WITH clause is properly passed to SELECT in INSERT
func TestWithInsertCTEPropagation(t *testing.T) {
	sql := "WITH cte AS (SELECT * FROM t1) INSERT INTO t2 SELECT * FROM cte"
	ast := mustParseStatement(t, context.TODO(), sql)

	ins, ok := ast.(*tree.Insert)
	require.True(t, ok)
	require.NotNil(t, ins.With)
	require.Equal(t, 1, len(ins.With.CTEs))
	require.Equal(t, "cte", string(ins.With.CTEs[0].Name.Alias))

	// Verify Rows is a SELECT statement
	require.NotNil(t, ins.Rows)
	require.NotNil(t, ins.Rows.Select)
}

func TestSpatialColumnTypes(t *testing.T) {
	tests := []struct {
		input  string
		output string
	}{
		{
			input:  "create table t (g geometry)",
			output: "create table t (g geometry)",
		},
		{
			input:  "create table t (g point)",
			output: "create table t (g point)",
		},
		{
			input:  "create table t (g linestring)",
			output: "create table t (g linestring)",
		},
		{
			input:  "create table t (g polygon)",
			output: "create table t (g polygon)",
		},
		{
			input:  "create table t (g geometrycollection)",
			output: "create table t (g geometrycollection)",
		},
		{
			input:  "create table t (g multipoint)",
			output: "create table t (g multipoint)",
		},
		{
			input:  "create table t (g multilinestring)",
			output: "create table t (g multilinestring)",
		},
		{
			input:  "create table t (g multipolygon)",
			output: "create table t (g multipolygon)",
		},
		{
			input:  "create table t (g point srid 4326)",
			output: "create table t (g point srid 4326)",
		},
		{
			input:  "create table t (g point not null srid 4326)",
			output: "create table t (g point not null srid 4326)",
		},
	}

	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			ast := mustParseStatement(t, context.TODO(), test.input)
			require.NotNil(t, ast)
			require.Equal(t, test.output, tree.String(ast, dialect.MYSQL))
		})
	}
}

func TestNonGeometrySRIDSyntaxRoundTrip(t *testing.T) {
	tests := []struct {
		input  string
		output string
	}{
		{
			input:  "create table t (a int srid 4326)",
			output: "create table t (a int srid 4326)",
		},
		{
			input:  "create table t (a varchar(20) srid 4326)",
			output: "create table t (a varchar(20) srid 4326)",
		},
		{
			input:  "create table t (a decimal(10,2) srid 4326)",
			output: "create table t (a decimal(10, 2) srid 4326)",
		},
		{
			input:  "alter table t add column a int srid 4326",
			output: "alter table t add column a int srid 4326",
		},
		{
			input:  "alter table t modify column a int srid 4326",
			output: "alter table t modify column a int srid 4326",
		},
	}

	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			ast := mustParseStatement(t, context.TODO(), test.input)
			require.NotNil(t, ast)
			require.Equal(t, test.output, tree.String(ast, dialect.MYSQL))
		})
	}
}

func TestAlterDatabaseCollationSyntax(t *testing.T) {
	for _, sql := range []string{
		"alter database d character set utf8mb4 collate utf8mb4_bin",
		"alter schema d default collate = utf8mb4_bin default character set = utf8mb4",
		"alter database collate utf8mb4_bin",
		"alter database d character set utf8mb4",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), sql)
			defer stmt.Free()
			formatted := tree.String(stmt, dialect.MYSQL)
			require.Contains(t, formatted, "alter database")
			reparsed := mustParseStatement(t, t.Context(), formatted)
			reparsed.Free()
		})
	}
}

func TestLexerErrorUTF8Excerpt(t *testing.T) {
	for _, tc := range []struct{ name, raw, want string }{
		{"empty", "", ""}, {"ASCII", "FROM bad", "FROM bad"},
		{"ASCII exact", strings.Repeat("a", 1024), strings.Repeat("a", 1024)},
		{"ASCII overflow", strings.Repeat("a", 1025), strings.Repeat("a", 1024)},
		{"two byte cut", strings.Repeat("a", 1023) + "¢", strings.Repeat("a", 1023)},
		{"two byte aligned", strings.Repeat("a", 1022) + "¢z", strings.Repeat("a", 1022) + "¢"},
		{"three byte cut", strings.Repeat("a", 1023) + "你", strings.Repeat("a", 1023)},
		{"three byte aligned", strings.Repeat("a", 1021) + "你z", strings.Repeat("a", 1021) + "你"},
		{"four byte cut", strings.Repeat("a", 1022) + "😀", strings.Repeat("a", 1022)},
		{"four byte aligned", strings.Repeat("a", 1020) + "😀z", strings.Repeat("a", 1020) + "😀"},
		{"malformed", "FROM \xff\xe4\xbd", "FROM ???"},
		{"literal replacement", "FROM �", "FROM �"},
		{"discarded malformed", strings.Repeat("a", 1024) + "\xff", strings.Repeat("a", 1024)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scanner := &Scanner{buf: "prefix" + tc.raw, PrePos: 6, Line: 3, Col: 7}
			lexer := &Lexer{scanner: scanner}
			lexer.Error("syntax error")
			err, ok := scanner.LastError.(PositionedErr)
			require.True(t, ok)
			require.Equal(t, tc.want, err.Near)
			require.True(t, utf8.ValidString(err.Error()))
			require.LessOrEqual(t, len(err.Near), 1024)
			require.Equal(t, 3, err.Line)
			require.Equal(t, 7, err.Col)
			require.Equal(t, "prefix"+tc.raw, scanner.buf)
			require.Equal(t, 6, scanner.PrePos)
			if len(tc.raw) <= 1024 {
				require.Empty(t, err.LenStr)
			} else {
				require.NotEmpty(t, err.LenStr)
			}
			if tc.name == "ASCII" {
				require.Equal(t, `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 4 column 7 near "FROM bad";`, err.Error())
			}
		})
	}
}

func TestAlterAddParenthesizedColumns(t *testing.T) {
	tests := []struct {
		sql       string
		wantNames []string
	}{
		{
			sql:       "alter table probe_add add column (added_tag longtext null)",
			wantNames: []string{"added_tag"},
		},
		{
			sql:       "alter table probe_add add column (added_tag longtext null, amount decimal(10, 2) default 1.25)",
			wantNames: []string{"added_tag", "amount"},
		},
	}

	for _, test := range tests {
		stmt := mustParseStatement(t, context.Background(), test.sql)
		alter, ok := stmt.(*tree.AlterTable)
		require.True(t, ok)
		require.Len(t, alter.Options, len(test.wantNames))

		for i, name := range test.wantNames {
			add, ok := alter.Options[i].(*tree.AlterAddCol)
			require.True(t, ok)
			require.Equal(t, name, add.Column.Name.ColName())
			require.Equal(t, tree.ColumnPositionNone, add.Position.Typ)
		}
		stmt.Free()
	}
}

func TestExtensionAndLoadStatementMetadata(t *testing.T) {
	for _, tc := range []struct {
		sql, name, query string
		output           tree.OutputType
		location         tree.ExecLocation
	}{
		{"load some_ext", "Load Extension", tree.QueryTypeOth, tree.OUTPUT_UNDEFINED, tree.EXEC_IN_FRONTEND},
		{"create extension pg as myext file '/missing.so'", "Create Extension", tree.QueryTypeDDL, tree.OUTPUT_UNDEFINED, tree.EXEC_IN_FRONTEND},
		{"select 1", "Select", tree.QueryTypeDQL, tree.OUTPUT_RESULT_ROW, tree.EXEC_IN_ENGINE},
		{"create database metadata_control", "Create Database", tree.QueryTypeDDL, tree.OUTPUT_STATUS, tree.EXEC_IN_ENGINE},
		{"load data infile '/missing.csv' into table t", "Load", tree.QueryTypeDML, tree.OUTPUT_STATUS, tree.EXEC_IN_ENGINE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), tc.sql)
			defer stmt.Free()
			require.Equal(t, tc.name, stmt.GetStatementType())
			require.Equal(t, tc.query, stmt.GetQueryType())
			require.Equal(t, tc.output, stmt.StmtKind().OutputType())
			require.Equal(t, tc.location, stmt.StmtKind().ExecLocation())
		})
	}
}

func TestFlushPrivilegesSyntax(t *testing.T) {
	for _, sql := range []string{"FLUSH PRIVILEGES", "flush privileges;"} {
		stmt := mustParseStatement(t, context.Background(), sql)
		require.IsType(t, &tree.FlushPrivileges{}, stmt)
		require.Equal(t, "flush privileges", tree.String(stmt, dialect.MYSQL))
		stmt.Free()
	}
	for _, sql := range []string{"select flush from flush", "create table flush (flush int)"} {
		stmt := mustParseStatement(t, context.Background(), sql)
		stmt.Free()
	}
	for _, sql := range []string{"flush tables", "flush privileges, tables", "flush", "flush privileges extra", "begin flush privileges; end", "with c as (flush privileges) select 1"} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}

func TestFlushKeywordPreservesIdentifierUses(t *testing.T) {
	for _, sql := range []string{
		"create role flush",
		"set role flush",
		"drop role flush",
		"select flush(1)",
		"select * from t for iceberg ref flush",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), sql)
			stmt.Free()
		})
	}
}

func TestEmptyRadixLiteralDeparseRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		sql, quoted string
		valType     tree.P_TYPE
	}{
		{"select cast(X'' as decimal(6,4))", "X''", tree.P_hexnum},
		{"select cast(B'' as decimal(6,4))", "B''", tree.P_bit},
		{"select cast((X'') as decimal(6,4))", "X''", tree.P_hexnum},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), tc.sql)
			defer stmt.Free()
			text := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString())
			require.Contains(t, text, tc.quoted)
			reparsed := mustParseStatement(t, t.Context(), text)
			defer reparsed.Free()
			cast := reparsed.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.CastExpr)
			num := cast.Expr.(*tree.NumVal)
			require.Equal(t, tc.valType, num.ValType)
			require.Equal(t, text, tree.StringWithOpts(reparsed, dialect.MYSQL, tree.WithSingleQuoteString()))
		})
	}
}

func TestDoExpressions(t *testing.T) {
	sql := "do @counter := 1 + 1, @next := @counter + 1, abs(-2)"
	stmt := mustParseStatement(t, t.Context(), sql)
	defer stmt.Free()

	do, ok := stmt.(*tree.Do)
	require.True(t, ok)
	require.Len(t, do.Exprs, 3)
	require.Equal(t, "counter", do.Exprs[0].Target.Name)
	require.Equal(t, "next", do.Exprs[1].Target.Name)
	require.Nil(t, do.Exprs[2].Target)
	require.Equal(t, sql, tree.String(do, dialect.MYSQL))

	for _, invalid := range []string{"do", "do 1,", "do @@autocommit := 1"} {
		_, err := ParseOne(t.Context(), invalid, 1)
		require.Error(t, err, invalid)
	}
}

func TestDoParameterMarkers(t *testing.T) {
	stmts, err := Parse(t.Context(), "do ?; do '?'; do (select ?); begin select ?; do 1; do (select ?); if ? = 1 then do 1; do (select 1 limit ?); end if; end; do 1", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	require.Len(t, stmts, 5)
	require.True(t, stmts[0].(*tree.Do).HasParameterMarkers)
	require.False(t, stmts[1].(*tree.Do).HasParameterMarkers)
	require.True(t, stmts[2].(*tree.Do).HasParameterMarkers)
	body := stmts[3].(*tree.CompoundStmt)
	require.False(t, body.Stmts[1].(*tree.Do).HasParameterMarkers)
	require.True(t, body.Stmts[2].(*tree.Do).HasParameterMarkers)
	ifStmt := body.Stmts[3].(*tree.IfStmt)
	require.False(t, ifStmt.Body[0].(*tree.Do).HasParameterMarkers)
	require.True(t, ifStmt.Body[1].(*tree.Do).HasParameterMarkers)
	require.False(t, stmts[4].(*tree.Do).HasParameterMarkers)
}

func TestUnpivotKeywordPreservesIdentifierUses(t *testing.T) {
	for _, sql := range []string{
		"select unpivot from unpivot",
		"select unpivot.c from t unpivot",
		"select unpivot(1)",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), sql)
			defer stmt.Free()
			require.IsType(t, &tree.Select{}, stmt)
		})
	}
}
