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
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type formatCase struct {
	input, want string
}

func unchanged(sql string) formatCase { return formatCase{sql, sql} }

func checkFormat(t *testing.T, tc formatCase, opts ...tree.FmtCtxOption) tree.Statement {
	t.Helper()
	stmt, err := ParseOne(context.Background(), tc.input, 1)
	if err != nil {
		t.Errorf("ParseOne(%q): %v", tc.input, err)
		return nil
	}
	if got := tree.StringWithOpts(stmt, dialect.MYSQL, opts...); got != tc.want {
		t.Errorf("format %q: got %q, want %q", tc.input, got, tc.want)
	}
	return stmt
}

func TestUseWithoutDatabase(t *testing.T) {
	checkFormat(t, formatCase{"use ", "use"})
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
		{name: "plain warnings", input: "show warnings", want: "show warnings"},
		{name: "plain errors", input: "show errors", want: "show errors", errors: true},
		{name: "warning count", input: "show count(*) warnings", want: "show count(*) warnings", count: true},
		{name: "error count", input: "show count(*) errors", want: "show count(*) errors", count: true, errors: true},
		{name: "warning limit", input: "show warnings limit 2", want: "show warnings limit 2", hasLimit: true},
		{name: "error comma limit", input: "show errors limit 1, 2", want: "show errors limit 2 offset 1", hasLimit: true, errors: true},
		{name: "warning offset limit", input: "show warnings limit 2 offset 1", want: "show warnings limit 2 offset 1", hasLimit: true},
		{name: "count limit rejected", input: "show count(*) warnings limit 1", wantError: true},
		{name: "error count limit rejected", input: "show count(*) errors limit 1", wantError: true},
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

func TestConfigIsContextualKeyword(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "unquoted JSON column",
			sql:  "CREATE TABLE config_probe(id INT,config JSON);",
		},
		{
			name: "unquoted integer column",
			sql:  "CREATE TABLE t(config INT)",
		},
		{
			name: "SHOW CONFIG remains a statement",
			sql:  "SHOW CONFIG",
		},
		{
			name: "config in SHOW filter remains an identifier",
			sql:  "SHOW CONFIG WHERE config = 1",
		},
		{
			name: "ALTER ACCOUNT CONFIG remains a statement",
			sql:  "ALTER ACCOUNT CONFIG test_account SET MYSQL_COMPATIBILITY_MODE='1'",
		},
		{
			name: "ALTER ACCOUNT CONFIG without account remains a statement",
			sql:  "ALTER ACCOUNT CONFIG SET MYSQL_COMPATIBILITY_MODE a = 1",
		},
		{
			name: "config remains an account name",
			sql:  "ALTER ACCOUNT config SUSPEND",
		},
		{
			name: "config remains a new account name",
			sql:  "CREATE ACCOUNT config admin_name = admin IDENTIFIED BY 'Passw0rd'",
		},
		{
			name: "config remains a select alias",
			sql:  "SELECT account config FROM t",
		},
		{
			name: "config remains a table alias after account",
			sql:  "UPDATE account config SET MYSQL_COMPATIBILITY_MODE = '1'",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)
			stmt.Free()
		})
	}
}

func TestConfigJSONColumnType(t *testing.T) {
	stmt, err := ParseOne(context.Background(), "CREATE TABLE config_probe(id INT,config JSON);", 1)
	require.NoError(t, err)
	defer stmt.Free()

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	require.Len(t, createTable.Defs, 2)
	configColumn, ok := createTable.Defs[1].(*tree.ColumnTableDef)
	require.True(t, ok)
	require.Equal(t, "config", configColumn.Name.ColName())
	require.Equal(t, tree.JsonFamily, configColumn.Type.(*tree.T).InternalType.Family)
}

func TestConfigContextIsResetWhenParserIsReused(t *testing.T) {
	parser := &MySQLParser{}
	ctx := context.Background()

	stmts, err := parser.Parse(ctx, "ALTER ACCOUNT CONFIG test_account SET MYSQL_COMPATIBILITY_MODE='1'", 1)
	require.NoError(t, err)
	for _, stmt := range stmts {
		stmt.Free()
	}

	stmts, err = parser.Parse(ctx, "CREATE TABLE config_probe(id INT,config JSON);", 1)
	require.NoError(t, err)
	for _, stmt := range stmts {
		stmt.Free()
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
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			drop, ok := stmt.(*tree.DropFunction)
			require.True(t, ok)
			require.Equal(t, test.ifExists, drop.IfExists)
			require.Equal(t, test.sql, tree.String(stmt, dialect.MYSQL))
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
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)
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
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			selectStmt, ok := stmt.(*tree.Select)
			require.True(t, ok)
			require.NotNil(t, selectStmt.SelectLockInfo)
			require.Equal(t, tree.SelectLockForShare, selectStmt.SelectLockInfo.LockType)
			require.Equal(t, test.want, tree.String(stmt, dialect.MYSQL))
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
	convertStmt, err := ParseOne(ctx, "select convert('1', json)", 1)
	require.NoError(t, err)
	defer convertStmt.Free()

	convert, ok := firstSelectExpr(t, convertStmt).(*tree.CastExpr)
	require.True(t, ok)
	convertType, ok := convert.Type.(*tree.T)
	require.True(t, ok)
	require.Equal(t, uint32(defines.MYSQL_TYPE_JSON), convertType.InternalType.Oid)

	castStmt, err := ParseOne(ctx, "select cast('1' as json)", 1)
	require.NoError(t, err)
	defer castStmt.Free()
	cast, ok := firstSelectExpr(t, castStmt).(*tree.CastExpr)
	require.True(t, ok)
	castType, ok := cast.Type.(*tree.T)
	require.True(t, ok)
	require.Equal(t, castType.InternalType, convertType.InternalType)

	usingStmt, err := ParseOne(ctx, "select convert('1' using utf8mb4)", 1)
	require.NoError(t, err)
	defer usingStmt.Free()
	_, isCast := firstSelectExpr(t, usingStmt).(*tree.CastExpr)
	require.False(t, isCast)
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
}

func TestParseCompoundStatementList(t *testing.T) {
	stmt, err := ParseOne(context.Background(), "begin select 1; end;", 1)
	require.NoError(t, err)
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
	stmt, err := ParseOne(context.Background(),
		"select sum(n_nationkey) over (order by n_nationkey rows between ? preceding and ? following) from nation",
		1)
	require.NoError(t, err)
	defer stmt.Free()

	window := extractFirstWindowSpec(t, stmt)
	require.IsType(t, &tree.ParamExpr{}, window.Frame.Start.Expr)
	require.IsType(t, &tree.ParamExpr{}, window.Frame.End.Expr)
}

func TestPreparedParameterMetadata(t *testing.T) {
	stmts, count, err := ParseWithSQLModeAndParamCount(context.Background(),
		"with unused as (select ? as v) select '?', ? /* ? */", 1, "")
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	require.Equal(t, 2, count)
	stmts[0].Free()

	parser := &MySQLParser{}
	for i := 0; i < 2; i++ {
		stmts, err = parser.Parse(context.Background(), "prepare a from select ?; prepare b from select ?, ?", 1)
		require.NoError(t, err)
		require.Len(t, stmts, 2)
		require.Equal(t, &tree.ParameterRange{First: 1, Count: 1}, stmts[0].(*tree.PrepareStmt).Parameters)
		require.Equal(t, &tree.ParameterRange{First: 2, Count: 2}, stmts[1].(*tree.PrepareStmt).Parameters)
		for _, stmt := range stmts {
			stmt.Free()
		}
	}
}

func TestVarianceWindowSpec(t *testing.T) {
	stmt, err := ParseOne(context.Background(),
		"select variance(amount) over (partition by customer_id) from orders",
		1)
	require.NoError(t, err)
	defer stmt.Free()

	window := extractFirstWindowSpec(t, stmt)
	require.Len(t, window.PartitionBy, 1)
}

func TestBitXorWindowSpec(t *testing.T) {
	stmt, err := ParseOne(context.Background(),
		"select bit_xor(v) over (partition by grp order by id rows between unbounded preceding and current row) from t",
		1)
	require.NoError(t, err)
	defer stmt.Free()

	fn, ok := firstSelectExpr(t, stmt).(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, "bit_xor", fn.Func.FunctionReference.(*tree.UnresolvedName).ColName())
	require.NotNil(t, fn.WindowSpec)
	require.Len(t, fn.WindowSpec.PartitionBy, 1)
	require.Len(t, fn.WindowSpec.OrderBy, 1)
	require.True(t, fn.WindowSpec.HasFrame)

	identifierStmt, err := ParseOne(context.Background(), "select bit_xor from t", 1)
	require.NoError(t, err)
	defer identifierStmt.Free()

	identifier, ok := firstSelectExpr(t, identifierStmt).(*tree.UnresolvedName)
	require.True(t, ok)
	require.Equal(t, "bit_xor", identifier.ColName())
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

var (
	orginSQL = struct {
		input  string
		output string
	}{
		input:  "select A from t1",
		output: "select A from t1",
	}
)

// character set latin1 NOT NULL default
func TestOriginSQL(t *testing.T) {
	if orginSQL.output == "" {
		orginSQL.output = orginSQL.input
	}
	ast, err := ParseOne(context.TODO(), orginSQL.input, 0)
	if err != nil {
		t.Errorf("Parse(%q) err: %v", orginSQL.input, err)
		return
	}
	out := tree.String(ast, dialect.MYSQL)
	if orginSQL.output != out {
		t.Errorf("Parsing failed. \nExpected/Got:\n%s\n%s", orginSQL.output, out)
	}
}

func TestPositionFunctionSyntax(t *testing.T) {
	tests := []string{
		"select position('y' in 'xyz')",
		"select position(substr in str) from t1",
	}
	for _, sql := range tests {
		_, err := ParseOne(context.TODO(), sql, 1)
		require.NoError(t, err, sql)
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
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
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

func TestOuterJoinRequiresCondition(t *testing.T) {
	for _, sql := range []string{
		"select * from t1 left join t2",
		"select * from t1 left outer join t2 where t1.id = 1",
		"select * from t1 right join (select * from t2) as sub",
		"select * from t1 right outer join t2 order by t1.id",
		"select * from t1 full join t2",
		"select * from t1 full outer join t2 limit 1",
		"select * from t1 left join t2 join t3",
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
			_, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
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
			stmt, err := ParseOne(context.Background(), test.in, 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, test.want, tree.String(stmt, dialect.MYSQL))
		})
	}

	_, err := ParseOne(context.Background(), "select * from { not_oj a join b on a.id = b.id }", 1)
	require.ErrorContains(t, err, "expected OJ in table reference escape")
}

func TestBinaryIntroducedHexLiteralHasDistinctType(t *testing.T) {
	stmt, err := ParseOne(context.TODO(), "select X'3132', _binary X'3132', _binary '1'", 1)
	require.NoError(t, err)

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
	stmt, err := ParseOne(
		context.TODO(),
		"create temporary table if not exists dst clone src copy grants to account acc",
		1,
	)
	require.NoError(t, err)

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

func TestCloneTableParseCopyGrantsWithoutToAccount(t *testing.T) {
	stmt, err := ParseOne(
		context.TODO(),
		"create table dst clone src copy grants",
		1,
	)
	require.NoError(t, err)

	cloneStmt, ok := stmt.(*tree.CloneTable)
	require.True(t, ok)
	require.True(t, cloneStmt.CopyGrants)
	require.Nil(t, cloneStmt.ToAccountOpt)
	require.Equal(t, "create table `dst` clone `src` copy grants", tree.StringWithOpts(cloneStmt, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()))
}

func TestCloneTableParseFormattedMoTimestamp(t *testing.T) {
	stmt, err := ParseOne(
		context.TODO(),
		"create table dst clone src{MO_TS = 123}",
		1,
	)
	require.NoError(t, err)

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
	}
	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)
			test.check(t, stmt)
		})
	}
}

func TestDataBranchCreateTableParsesWithLeadingComment(t *testing.T) {
	stmt, err := ParseOne(
		context.TODO(),
		"/* cloud_user */\n  data branch create table dst from src",
		1,
	)
	require.NoError(t, err)

	branchStmt, ok := stmt.(*tree.DataBranchCreateTable)
	require.True(t, ok)
	require.Equal(t, tree.Identifier("dst"), branchStmt.CreateTable.Table.ObjectName)
	require.Equal(t, tree.Identifier("src"), branchStmt.SrcTable.ObjectName)
}

func TestDataBranchCreateTablePreservesQuotedApostropheIdentifier(t *testing.T) {
	stmt, err := ParseOne(context.TODO(), "data branch create table `quote'dst` from `quote'src`", 1)
	require.NoError(t, err)

	branchStmt, ok := stmt.(*tree.DataBranchCreateTable)
	require.True(t, ok)
	require.Equal(t, tree.Identifier("quote'dst"), branchStmt.CreateTable.Table.ObjectName)
	require.Equal(t, tree.Identifier("quote'src"), branchStmt.SrcTable.ObjectName)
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
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, test.want, formatted)

			reparsed, err := ParseOne(context.Background(), formatted, 1)
			require.NoError(t, err)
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
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, test.want, formatted)

			reparsed, err := ParseOne(context.Background(), formatted, 1)
			require.NoError(t, err)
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

	stmt, err = ParseOne(context.TODO(), "data branch diff t1 against t2 output count", 1)
	require.NoError(t, err)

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
	stmt, err = ParseOne(context.TODO(), "data branch diff t1 against t2 columns (a, b, c) output limit 10", 1)
	require.NoError(t, err)
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Equal(t, tree.IdentifierList{tree.Identifier("a"), tree.Identifier("b"), tree.Identifier("c")}, diffStmt.Columns)
	require.NotNil(t, diffStmt.OutputOpt)
	require.NotNil(t, diffStmt.OutputOpt.Limit)
	require.Equal(t, int64(10), *diffStmt.OutputOpt.Limit)

	// COLUMNS with OUTPUT AS preserves both the projection and qualified result table.
	stmt, err = ParseOne(context.TODO(), "data branch diff t1 against t2 columns (name, id) output as out_db.diff_out", 1)
	require.NoError(t, err)
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Equal(t, tree.IdentifierList{tree.Identifier("name"), tree.Identifier("id")}, diffStmt.Columns)
	require.NotNil(t, diffStmt.OutputOpt)
	require.Equal(t, tree.Identifier("out_db"), diffStmt.OutputOpt.As.SchemaName)
	require.Equal(t, tree.Identifier("diff_out"), diffStmt.OutputOpt.As.ObjectName)

	// COLUMNS with snapshot and output file
	stmt, err = ParseOne(context.TODO(), `data branch diff t1{snapshot="sp1"} against t2{snapshot="sp2"} columns (x) output file '/tmp/'`, 1)
	require.NoError(t, err)
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Equal(t, tree.IdentifierList{tree.Identifier("x")}, diffStmt.Columns)
	require.NotNil(t, diffStmt.OutputOpt)
	require.Equal(t, "/tmp/", diffStmt.OutputOpt.DirPath)

	// No COLUMNS (backward compatible)
	stmt, err = ParseOne(context.TODO(), "data branch diff t1 against t2", 1)
	require.NoError(t, err)
	diffStmt, ok = stmt.(*tree.DataBranchDiff)
	require.True(t, ok)
	require.Nil(t, diffStmt.Columns)
	require.Nil(t, diffStmt.OutputOpt)
}

func TestQuoteIdentifier(t *testing.T) {
	checkFormat(t, formatCase{
		"create table `db_testalterpartitiontablewithaddcolumn_702488000`.`testalterpartitiontablewithaddcolumn_copy_01979b62-2421-7956-81bf-53bb3b5a0090` (`c` int default null comment 'abc', `b` int default null, `d` int default null) partition by hash (c) partitions 2",
		"create table `db_testalterpartitiontablewithaddcolumn_702488000`.`testalterpartitiontablewithaddcolumn_copy_01979b62-2421-7956-81bf-53bb3b5a0090` (`c` int default null comment abc, `b` int default null, `d` int default null) partition by hash (`c`) partitions 2",
	}, tree.WithQuoteIdentifier())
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
			ast, err := ParseOne(context.TODO(), test.sql, 1)
			require.NoError(t, err)
			require.Equal(
				t,
				test.want,
				tree.StringWithOpts(ast, dialect.MYSQL, tree.WithQuoteIdentifier()),
			)
		})
	}
}

var pitrSQLs = []formatCase{
	{"create pitr pitr_d for database db1 range 1 'd' internal", "create pitr pitr_d for database db1 range 1  d internal"},
	unchanged("drop pitr pitr_d internal"),
}

func TestPitrInternal(t *testing.T) {
	for _, tc := range pitrSQLs {
		if stmt := checkFormat(t, tc); stmt != nil {
			require.Equal(t, tree.EXEC_IN_ENGINE, stmt.StmtKind().ExecLocation(), tc.input)
		}
	}
}

var validSQL = []formatCase{
	unchanged("select period from t1"),
	{
		"create account 0b6d35cc_11ab_4da5_a5c5_c4c09917c11 admin_name='admin' identified by '123456';",
		"create account 0b6d35cc_11ab_4da5_a5c5_c4c09917c11 admin_name 'admin' identified by '******'",
	},
	{"select enable from t1;", "select enable from t1"},
	{
		"select _wstart(ts), _wend(ts), max(temperature), min(temperature) from sensor_data where ts > \"2023-08-01 00:00:00.000\" and ts < \"2023-08-01 00:50:00.000\" interval(ts, 10, minute) sliding(5, minute) fill(prev);",
		"select _wstart(ts), _wend(ts), max(temperature), min(temperature) from sensor_data where ts > 2023-08-01 00:00:00.000 and ts < 2023-08-01 00:50:00.000 interval(ts, 10, minute) sliding(5, minute) fill(prev)",
	},
	{"select cluster_centers(a) from t1;", "select cluster_centers(a, 1,vector_l2_ops,random,false) from t1"},
	{"select cluster_centers(a kmeans '5') from t1;", "select cluster_centers(a, 5) from t1"},
	{"select cluster_centers(a kmeans '5,vector_l2_ops') from t1;", "select cluster_centers(a, 5,vector_l2_ops) from t1"},
	{"select cluster_centers(a kmeans '5,vector_cosine_ops') from t1;", "select cluster_centers(a, 5,vector_cosine_ops) from t1"},
	{"select cluster_centers(a kmeans '5,vector_cosine_ops,kmeansplusplus') from t1;", "select cluster_centers(a, 5,vector_cosine_ops,kmeansplusplus) from t1"},
	{"select cluster_centers(a kmeans '5,vector_cosine_ops,random') from t1;", "select cluster_centers(a, 5,vector_cosine_ops,random) from t1"},
	{"select cluster_centers(a kmeans '5,vector_cosine_ops,random,true') from t1;", "select cluster_centers(a, 5,vector_cosine_ops,random,true) from t1"},
	{"alter table t1 alter reindex idx1 IVFFLAT lists = 5 force_sync", "alter table t1 alter reindex idx1 ivfflat lists = 5 force_sync"},
	{"alter table t1 alter reindex idx1 IVFFLAT force_sync", "alter table t1 alter reindex idx1 ivfflat force_sync"},
	{"alter table t1 alter reindex idx1 IVFPQ force_sync", "alter table t1 alter reindex idx1 ivfpq force_sync"},
	{"alter table t1 alter reindex idx1 IVFPQ lists = 4 force_sync", "alter table t1 alter reindex idx1 ivfpq lists = 4 force_sync"},
	{"alter table t1 alter reindex idx1 CAGRA", "alter table t1 alter reindex idx1 cagra"},
	{"alter table t1 alter reindex idx1 CAGRA force_sync", "alter table t1 alter reindex idx1 cagra force_sync"},
	// The REINDEX rule shares index_option_list with CREATE INDEX, so the
	// AST node carries the full option set and Format now reproduces it
	// (lowercase) for a lossless round-trip — the graph-degree options are
	// emitted, not dropped. force_sync is emitted last.
	{
		"alter table t1 alter reindex idx1 CAGRA intermediate_graph_degree = 8 graph_degree = 4 force_sync",
		"alter table t1 alter reindex idx1 cagra intermediate_graph_degree = 8 graph_degree = 4 force_sync",
	},
	{"alter table t1 alter reindex idx1 HNSW", "alter table t1 alter reindex idx1 hnsw"},
	// HNSW's REINDEX rule now takes an index_option_list (mysql_sql.y:
	// REINDEX ident HNSW index_option_list) so restore's RestoreInitSQL
	// can carry FORCE_SYNC, matching cagra/ivfpq/ivfflat.
	{"alter table t1 alter reindex idx1 HNSW force_sync", "alter table t1 alter reindex idx1 hnsw force_sync"},
	// Lossless round-trip of the per-index build options merged on reindex.
	{
		"alter table t1 alter reindex idx1 IVFFLAT lists = 4 kmeans_train_percent = 80 kmeans_max_iteration = 50",
		"alter table t1 alter reindex idx1 ivfflat lists = 4 kmeans_train_percent = 80 kmeans_max_iteration = 50",
	},
	{
		"alter table t1 alter reindex idx1 HNSW m = 32 ef_construction = 128 ef_search = 100 max_index_capacity = 100000",
		"alter table t1 alter reindex idx1 hnsw m = 32 ef_construction = 128 ef_search = 100 max_index_capacity = 100000",
	},
	// String options must round-trip quoted (the grammar takes a STRING);
	// op_type itself is rejected at compile for reindex, but Format stays
	// re-parseable. (Parses, formats, re-parses to the same tree.)
	{"alter table t1 alter reindex idx1 IVFFLAT op_type 'vector_l2_ops'", "alter table t1 alter reindex idx1 ivfflat op_type 'vector_l2_ops'"},
	{
		"alter table t1 alter index idx1 IVFFLAT auto_update = true day = 33 hour = 12",
		"alter table t1 alter index idx1 ivfflat auto_update = true day = 33 hour = 12",
	},
	{"alter table t1 alter index idx1 IVFFLAT auto_update = false", "alter table t1 alter index idx1 ivfflat auto_update = false"},
	unchanged("select row_number() over (partition by col1, col2 order by col3 desc range unbounded preceding) from t1"),
	unchanged("select dense_rank() over (partition by col1, col2 order by col3 desc range unbounded preceding) from t1"),
	{
		"select day_key,day_date,day,month,quarter,year,week,day_of_week from bi_date where 1=2;",
		"select day_key, day_date, day, month, quarter, year, week, day_of_week from bi_date where 1 = 2",
	},
	{
		"select sum(a) over(partition by a range between interval 1 day preceding and interval 2 day following) from t1",
		"select sum(a) over (partition by a range between INTERVAL 1 day preceding and INTERVAL 2 day following) from t1",
	},
	{
		"select rank() over(partition by a range between 1 preceding and current row) from t1",
		"select rank() over (partition by a range between 1 preceding and current row) from t1",
	},
	{"select rank() over(partition by a) from t1", "select rank() over (partition by a) from t1"},
	{"select rank() over(partition by a order by b desc) from t1", "select rank() over (partition by a order by b desc) from t1"},
	unchanged("select json_arrayagg(status) over (partition by customer_id order by id) from orders"),
	unchanged("select json_arrayagg(status) from orders"),
	unchanged("select json_objectagg(k, v) over (partition by c order by id) from t1"),
	unchanged("select json_objectagg(k, v) from t1"),
	unchanged("select json_arrayagg, json_objectagg from t1"),
	{
		"load data url s3option {\"bucket\"='dan-test1', \"filepath\"='ex_table_dan_gzip.gz',\"role_arn\"='arn:aws:iam::468413122987:role/dev-cross-s3', \"external_id\"='5404f91c_4e59_4898_85b3', \"compression\"='auto'} into table hx3.t2 fields terminated by ',' enclosed by '\\\"' lines terminated by '\\n';\n",
		"load data url s3option {'bucket'='dan-test1', 'filepath'='ex_table_dan_gzip.gz', 'role_arn'='arn:aws:iam::468413122987:role/dev-cross-s3', 'external_id'='5404f91c_4e59_4898_85b3', 'compression'='auto'} into table hx3.t2 fields terminated by , enclosed by \" lines terminated by \n",
	},
	{
		"load data url stageoption my_stage into table hx3.t2 fields terminated by ',' enclosed by '' lines terminated by '\\n';\n",
		"load data url from stage my_stage into table hx3.t2 fields terminated by , lines terminated by \n",
	},
	{"SHOW CREATE TABLE information_schema.PROCESSLIST;", "show create table information_schema.processlist"},
	{"create table t1 (a int comment '\"123123\\'')", "create table t1 (a int comment \"123123'')"},
	{"select * from t1 where a not ilike '%a'", "select * from t1 where a not ilike %a"},
	{"select * from t1 where a ilike '%a'", "select * from t1 where a ilike %a"},
	unchanged("select * from result_scan(query_id)"),
	{"select * from meta_scan('query_id');", "select * from meta_scan(query_id)"},
	{"show variables like 'sql_mode'", "show variables like sql_mode"},
	{"show global variables like 'interactive_timeout'", "show global variables like interactive_timeout"},
	unchanged("show index from t1 from db"),
	{"create table t2(a int, b datalink);", "create table t2 (a int, b datalink)"},
	{"select * from (SELECT * FROM (SELECT 1, 2, 3)) AS t1", "select * from (select * from (select 1, 2, 3)) as t1"},
	{
		"SELECT count(*) AS low_stock FROM (\nSELECT s_w_id, s_i_id, s_quantity\nFROM bmsql_stock\nWHERE s_w_id = 1 AND s_quantity < 1000 AND s_i_id IN (\nSELECT ol_i_id\nFROM bmsql_district\nJOIN bmsql_order_line ON ol_w_id = d_w_id\nAND ol_d_id = d_id\nAND ol_o_id >= d_next_o_id - 20\nAND ol_o_id < d_next_o_id\nWHERE d_w_id = 1 AND d_id = 1\n)\n);",
		"select count(*) as low_stock from (select s_w_id, s_i_id, s_quantity from bmsql_stock where s_w_id = 1 and s_quantity < 1000 and s_i_id in (select ol_i_id from bmsql_district inner join bmsql_order_line on ol_w_id = d_w_id and ol_d_id = d_id and ol_o_id >= d_next_o_id - 20 and ol_o_id < d_next_o_id where d_w_id = 1 and d_id = 1))",
	},
	{"create account `abc@124` admin_name `abc@124` identified by '111'", "create account abc@124 admin_name 'abc@124' identified by '******'"},
	{"create account account ADMIN_NAME 'root' IDENTIFIED BY '123456';", "create account account admin_name 'root' identified by '******'"},
	unchanged("drop table if exists history"),
	{"create user daisy@192.168.1.10 identified by '123456'", "create user daisy@192.168.1.10 identified by '******'"},
	unchanged("create table t0 (a float(255, 3))"),
	{
		"SELECT  id,name,view_type,attribute,attribute_filed,size,created_at,updated_at  FROM view_warehouse limit 0,10",
		"select id, name, view_type, attribute, attribute_filed, size, created_at, updated_at from view_warehouse limit 10 offset 0",
	},
	{
		"select algo_alarm_record.* from algo_alarm_record inner join (SELECT id FROM algo_alarm_record use index(algo_alarm_record_algo_id_first_id_created_at_index) WHERE first_id = 0 AND created_at >= '2022-09-18 00:00:00' AND created_at <= '2022-10-18 00:00:00' and algo_id not in (9808,9809) order by id desc limit 0,10 ) e on e.id = algo_alarm_record.id order by algo_alarm_record.id desc;",
		"select algo_alarm_record.* from algo_alarm_record inner join (select id from algo_alarm_record use index(algo_alarm_record_algo_id_first_id_created_at_index) where first_id = 0 and created_at >= 2022-09-18 00:00:00 and created_at <= 2022-10-18 00:00:00 and algo_id not in (9808, 9809) order by id desc limit 10 offset 0) as e on e.id = algo_alarm_record.id order by algo_alarm_record.id desc",
	},
	{"SELECT * FROM kv WHERE k = 1 FOR UPDATE", "select * from kv where k = 1 for update"},
	unchanged("select a from t1 use index(b)"),
	{"SELECT   id,cid,status,ip,streams   FROM camera     WHERE (cid_type = ?)", "select id, cid, status, ip, streams from camera where (cid_type = ?)"},
	{
		"CREATE  \nVIEW `xab0100` AS (\n  select `a`.`SYSUSERID` AS `sysuserid`,`a`.`USERID` AS `userid`,`a`.`USERNAME` AS `usernm`,`a`.`PWDHASH` AS `userpwd`,`a`.`USERTYPE` AS `usertype`,`a`.`EMPID` AS `empid`,`a`.`EMAIL` AS `email`,`a`.`TELO` AS `telo`,`a`.`TELH` AS `telh`,`a`.`MOBIL` AS `mobil`,(case `a`.`ACTIVED` when '1' then 'N' when '2' then 'Y' else 'Y' end) AS `useyn`,`a`.`ENABLEPWD` AS `enablepwd`,`a`.`ENABLEMMSG` AS `enablemmsg`,`a`.`FEECENTER` AS `feecenter`,left(concat(ifnull(`c`.`ORGID`,''),'|'),(char_length(concat(ifnull(`c`.`ORGID`,''),'|')) - 1)) AS `orgid`,left(concat(ifnull(`c`.`ORGNAME`,''),'|'),(char_length(concat(ifnull(`c`.`ORGNAME`,''),'|')) - 1)) AS `orgname`,ifnull(`a`.`ISPLANNER`,'') AS `isplanner`,ifnull(`a`.`ISWHEMPLOYEE`,'') AS `iswhemployee`,ifnull(`a`.`ISBUYER`,'') AS `isbuyer`,ifnull(`a`.`ISQCEMPLOYEE`,'') AS `isqceemployee`,ifnull(`a`.`ISSALEEMPLOYEE`,'') AS `issaleemployee`,`a`.`SEX` AS `sex`,ifnull(`c`.`ENTID`,'3') AS `ORGANIZATION_ID`,ifnull(`a`.`NOTICEUSER`,'') AS `NOTICEUSER` \n  from ((`kaf_cpcuser` `a` left join `kaf_cpcorguser` `b` on((`a`.`SYSUSERID` = `b`.`SYSUSERID`))) left join `kaf_cpcorg` `c` on((`b`.`ORGID` = `c`.`ORGID`))) \n  order by `a`.`SYSUSERID`,`a`.`USERID`,`a`.`USERNAME`,`a`.`USERPASS`,`a`.`USERTYPE`,`a`.`EMPID`,`a`.`EMAIL`,`a`.`TELO`,`a`.`TELH`,`a`.`MOBIL`,`a`.`ACTIVED`,`a`.`ENABLEPWD`,`a`.`ENABLEMMSG`,`a`.`FEECENTER`,`a`.`ISPLANNER`,`a`.`ISWHEMPLOYEE`,`a`.`ISBUYER`,`a`.`ISQCEMPLOYEE`,`a`.`ISSALEEMPLOYEE`,`a`.`SEX`,`c`.`ENTID`) ;\n",
		"create view xab0100 as (select a.SYSUSERID as sysuserid, a.USERID as userid, a.USERNAME as usernm, a.PWDHASH as userpwd, a.USERTYPE as usertype, a.EMPID as empid, a.EMAIL as email, a.TELO as telo, a.TELH as telh, a.MOBIL as mobil, (case a.ACTIVED when 1 then N when 2 then Y else Y end) as useyn, a.ENABLEPWD as enablepwd, a.ENABLEMMSG as enablemmsg, a.FEECENTER as feecenter, left(concat(ifnull(c.ORGID, ), |), (char_length(concat(ifnull(c.ORGID, ), |)) - 1)) as orgid, left(concat(ifnull(c.ORGNAME, ), |), (char_length(concat(ifnull(c.ORGNAME, ), |)) - 1)) as orgname, ifnull(a.ISPLANNER, ) as isplanner, ifnull(a.ISWHEMPLOYEE, ) as iswhemployee, ifnull(a.ISBUYER, ) as isbuyer, ifnull(a.ISQCEMPLOYEE, ) as isqceemployee, ifnull(a.ISSALEEMPLOYEE, ) as issaleemployee, a.SEX as sex, ifnull(c.ENTID, 3) as ORGANIZATION_ID, ifnull(a.NOTICEUSER, ) as NOTICEUSER from kaf_cpcuser as a left join kaf_cpcorguser as b on ((a.SYSUSERID = b.SYSUSERID)) left join kaf_cpcorg as c on ((b.ORGID = c.ORGID)) order by a.SYSUSERID, a.USERID, a.USERNAME, a.USERPASS, a.USERTYPE, a.EMPID, a.EMAIL, a.TELO, a.TELH, a.MOBIL, a.ACTIVED, a.ENABLEPWD, a.ENABLEMMSG, a.FEECENTER, a.ISPLANNER, a.ISWHEMPLOYEE, a.ISBUYER, a.ISQCEMPLOYEE, a.ISSALEEMPLOYEE, a.SEX, c.ENTID)",
	},
	{
		"ALTER  \nVIEW `xab0100` AS (\n  select `a`.`SYSUSERID` AS `sysuserid`,`a`.`USERID` AS `userid`,`a`.`USERNAME` AS `usernm`,`a`.`PWDHASH` AS `userpwd`,`a`.`USERTYPE` AS `usertype`,`a`.`EMPID` AS `empid`,`a`.`EMAIL` AS `email`,`a`.`TELO` AS `telo`,`a`.`TELH` AS `telh`,`a`.`MOBIL` AS `mobil`,(case `a`.`ACTIVED` when '1' then 'N' when '2' then 'Y' else 'Y' end) AS `useyn`,`a`.`ENABLEPWD` AS `enablepwd`,`a`.`ENABLEMMSG` AS `enablemmsg`,`a`.`FEECENTER` AS `feecenter`,left(concat(ifnull(`c`.`ORGID`,''),'|'),(char_length(concat(ifnull(`c`.`ORGID`,''),'|')) - 1)) AS `orgid`,left(concat(ifnull(`c`.`ORGNAME`,''),'|'),(char_length(concat(ifnull(`c`.`ORGNAME`,''),'|')) - 1)) AS `orgname`,ifnull(`a`.`ISPLANNER`,'') AS `isplanner`,ifnull(`a`.`ISWHEMPLOYEE`,'') AS `iswhemployee`,ifnull(`a`.`ISBUYER`,'') AS `isbuyer`,ifnull(`a`.`ISQCEMPLOYEE`,'') AS `isqceemployee`,ifnull(`a`.`ISSALEEMPLOYEE`,'') AS `issaleemployee`,`a`.`SEX` AS `sex`,ifnull(`c`.`ENTID`,'3') AS `ORGANIZATION_ID`,ifnull(`a`.`NOTICEUSER`,'') AS `NOTICEUSER` \n  from ((`kaf_cpcuser` `a` left join `kaf_cpcorguser` `b` on((`a`.`SYSUSERID` = `b`.`SYSUSERID`))) left join `kaf_cpcorg` `c` on((`b`.`ORGID` = `c`.`ORGID`))) \n  order by `a`.`SYSUSERID`,`a`.`USERID`,`a`.`USERNAME`,`a`.`USERPASS`,`a`.`USERTYPE`,`a`.`EMPID`,`a`.`EMAIL`,`a`.`TELO`,`a`.`TELH`,`a`.`MOBIL`,`a`.`ACTIVED`,`a`.`ENABLEPWD`,`a`.`ENABLEMMSG`,`a`.`FEECENTER`,`a`.`ISPLANNER`,`a`.`ISWHEMPLOYEE`,`a`.`ISBUYER`,`a`.`ISQCEMPLOYEE`,`a`.`ISSALEEMPLOYEE`,`a`.`SEX`,`c`.`ENTID`) ;\n",
		"alter view xab0100 as (select a.SYSUSERID as sysuserid, a.USERID as userid, a.USERNAME as usernm, a.PWDHASH as userpwd, a.USERTYPE as usertype, a.EMPID as empid, a.EMAIL as email, a.TELO as telo, a.TELH as telh, a.MOBIL as mobil, (case a.ACTIVED when 1 then N when 2 then Y else Y end) as useyn, a.ENABLEPWD as enablepwd, a.ENABLEMMSG as enablemmsg, a.FEECENTER as feecenter, left(concat(ifnull(c.ORGID, ), |), (char_length(concat(ifnull(c.ORGID, ), |)) - 1)) as orgid, left(concat(ifnull(c.ORGNAME, ), |), (char_length(concat(ifnull(c.ORGNAME, ), |)) - 1)) as orgname, ifnull(a.ISPLANNER, ) as isplanner, ifnull(a.ISWHEMPLOYEE, ) as iswhemployee, ifnull(a.ISBUYER, ) as isbuyer, ifnull(a.ISQCEMPLOYEE, ) as isqceemployee, ifnull(a.ISSALEEMPLOYEE, ) as issaleemployee, a.SEX as sex, ifnull(c.ENTID, 3) as ORGANIZATION_ID, ifnull(a.NOTICEUSER, ) as NOTICEUSER from kaf_cpcuser as a left join kaf_cpcorguser as b on ((a.SYSUSERID = b.SYSUSERID)) left join kaf_cpcorg as c on ((b.ORGID = c.ORGID)) order by a.SYSUSERID, a.USERID, a.USERNAME, a.USERPASS, a.USERTYPE, a.EMPID, a.EMAIL, a.TELO, a.TELH, a.MOBIL, a.ACTIVED, a.ENABLEPWD, a.ENABLEMMSG, a.FEECENTER, a.ISPLANNER, a.ISWHEMPLOYEE, a.ISBUYER, a.ISQCEMPLOYEE, a.ISSALEEMPLOYEE, a.SEX, c.ENTID)",
	},
	unchanged("select time from t1 as value"),
	{
		"alter database test set mysql_compatibility_mode = '{transaction_isolation: REPEATABLE-READ, lower_case_table_names: 0}'",
		"alter database configuration for test as {transaction_isolation: REPEATABLE-READ, lower_case_table_names: 0} ",
	},
	unchanged("show profiles"),
	{"CREATE TABLE new_t1 LIKE t1", "create table new_t1 like t1"},
	{"CREATE TABLE new_t1 LIKE test.t1", "create table new_t1 like test.t1"},
	// issue #25119: the IF NOT EXISTS clause must be preserved for the
	// CREATE TABLE ... LIKE form (it was previously dropped by the parser).
	{"CREATE TABLE IF NOT EXISTS new_t1 LIKE t1", "create table if not exists new_t1 like t1"},
	{"CREATE TEMPORARY TABLE IF NOT EXISTS new_t1 LIKE t1", "create temporary table if not exists new_t1 like t1"},
	unchanged("show privileges"),
	unchanged("show events from db1"),
	unchanged("show collation"),
	unchanged("show plugins"),
	unchanged("show procedure status"),
	unchanged("show triggers from db1 where 1"),
	unchanged("show engines"),
	unchanged("show config"),
	unchanged("show grants"),
	{"show grants for 'test'@'localhost'", "show grants for test@localhost"},
	unchanged("show table status from t1"),
	unchanged("grant connect on account * to role_r1"),
	unchanged("select password from t1"),
	unchanged("create table t1 (a datetime on update CURRENT_TIMESTAMP(1))"),
	{
		`create table table10 (a int primary key, b varchar(10)) checksum=0 COMMENT="asdf"`,
		"create table table10 (a int primary key, b varchar(10)) checksum = 0 comment = 'asdf'",
	},
	{"commit work", "commit"},
	unchanged("select * from tables"),
	unchanged("update t1 set a = default"),
	{"truncate t1", "truncate table t1"},
	unchanged("truncate table t1"),
	{"truncate db1.t1", "truncate table db1.t1"},
	unchanged("truncate table db1.t1"),
	unchanged("upgrade account all with retry 10"),
	unchanged("upgrade account all"),
	{"upgrade account 'acc1' with retry 5", "upgrade account acc1 with retry 5"},
	{"upgrade account 'acc1'", "upgrade account acc1"},
	unchanged("explain select * from emp"),
	{"explain verbose select * from emp", "explain (verbose) select * from emp"},
	{"explain analyze select * from emp", "explain (analyze) select * from emp"},
	{"explain analyze verbose select * from emp", "explain (analyze,verbose) select * from emp"},
	unchanged("explain (analyze true,verbose false) select * from emp"),
	unchanged("explain (analyze true,verbose false,format json) select * from emp"),
	{"explain phyplan select * from emp where sal > 3000", "explain (phyplan) select * from emp where sal > 3000"},
	{"explain phyplan verbose select * from emp", "explain (phyplan,verbose) select * from emp"},
	{"explain phyplan analyze select * from emp", "explain (phyplan,analyze) select * from emp"},
	unchanged("explain (phyplan true,verbose false) select * from emp"),
	unchanged("explain (phyplan true,verbose false,format json) select * from emp"),
	unchanged("explain (phyplan true,analyze true,verbose true) select * from emp"),
	{
		"with t11 as (select * from t1) update t11 join t2 on t11.a = t2.b set t11.b = 1 where t2.a > 1",
		"with t11 as (select * from t1) update t11 inner join t2 on t11.a = t2.b set t11.b = 1 where t2.a > 1",
	},
	{
		"UPDATE items,(SELECT id FROM items WHERE id IN (SELECT id FROM items WHERE retail / wholesale >= 1.3 AND quantity < 100)) AS discounted SET items.retail = items.retail * 0.9 WHERE items.id = discounted.id",
		"update items cross join (select id from items where id in (select id from items where retail / wholesale >= 1.3 and quantity < 100)) as discounted set items.retail = items.retail * 0.9 where items.id = discounted.id",
	},
	{"UPDATE IGNORE t SET a = 1 WHERE id = 2", "update ignore t set a = 1 where id = 2"},
	{"UPDATE t SET remark = c.province FROM company c WHERE c.id = t.company_id", "update t set remark = c.province from company as c where c.id = t.company_id"},
	{
		"UPDATE vec_join_case t SET remark = CONCAT('hot-', c.province) FROM company c WHERE c.id = t.company_id AND l2_distance(embedding, \"[0.2,0.2,0.3,0.3]\") < 0.35",
		"update vec_join_case as t set remark = CONCAT(hot-, c.province) from company as c where c.id = t.company_id and l2_distance(embedding, [0.2,0.2,0.3,0.3]) < 0.35",
	},
	{"UPDATE t SET a = b.x FROM b, c WHERE t.id = b.id AND b.k = c.k", "update t set a = b.x from b cross join c where t.id = b.id and b.k = c.k"},
	{
		"WITH cc AS (SELECT * FROM company) UPDATE t SET remark = c.province FROM cc c WHERE c.id = t.company_id",
		"with cc as (select * from company) update t set remark = c.province from cc as c where c.id = t.company_id",
	},
	{
		"UPDATE t1 JOIN t2 ON t1.k = t2.k SET t1.v = t2.v FROM t3 WHERE t3.id = t1.id",
		"update t1 inner join t2 on t1.k = t2.k set t1.v = t2.v from t3 where t3.id = t1.id",
	},
	// FROM b JOIN c ON ... — the FROM-clause join tree must keep its
	// grouping after Format so round-tripping does not change the
	// associativity. (Cross-joining target+source previously dropped
	// the parens and re-parsed as (t CROSS b) JOIN c.)
	{"UPDATE t SET v = c.v FROM b JOIN c ON b.k = c.k WHERE t.id = b.id", "update t set v = c.v from b inner join c on b.k = c.k where t.id = b.id"},
	{"UPDATE t SET v = c.v FROM b LEFT JOIN c ON b.k = c.k WHERE t.id = b.id", "update t set v = c.v from b left join c on b.k = c.k where t.id = b.id"},
	// FROM "b, c JOIN d ON ..." parses to b CROSS (c INNER d). Without
	// the right-operand paren the round-trip would re-parse as
	// (b CROSS c) INNER d, changing the ON's binding.
	{
		"UPDATE t SET v = d.v FROM b, c JOIN d ON c.k = d.k WHERE t.id = b.id AND b.k = c.k",
		"update t set v = d.v from b cross join (c inner join d on c.k = d.k) where t.id = b.id and b.k = c.k",
	},
	// Same shape but the inner join is LEFT, where the associativity
	// change is also a semantic change (which side is preserved).
	{
		"UPDATE t SET v = d.v FROM b, c LEFT JOIN d ON c.k = d.k WHERE t.id = b.id AND b.k = c.k",
		"update t set v = d.v from b cross join (c left join d on c.k = d.k) where t.id = b.id and b.k = c.k",
	},
	{
		"with t2 as (select * from t1) DELETE FROM a1, a2 USING t1 AS a1 INNER JOIN t2 AS a2 WHERE a1.id=a2.id;",
		"with t2 as (select * from t1) delete from a1, a2 using t1 as a1 inner join t2 as a2 where a1.id = a2.id",
	},
	{"DELETE FROM a1, a2 USING t1 AS a1 INNER JOIN t2 AS a2 WHERE a1.id=a2.id;", "delete from a1, a2 using t1 as a1 inner join t2 as a2 where a1.id = a2.id"},
	{"DELETE a1, a2 FROM t1 AS a1 INNER JOIN t2 AS a2 WHERE a1.id=a2.id", "delete from a1, a2 using t1 as a1 inner join t2 as a2 where a1.id = a2.id"},
	{
		"DELETE FROM t1, t2 USING t1 INNER JOIN t2 INNER JOIN t3 WHERE t1.id=t2.id AND t2.id=t3.id",
		"delete from t1, t2 using t1 inner join t2 inner join t3 where t1.id = t2.id and t2.id = t3.id",
	},
	{
		"DELETE t1, t2 FROM t1 INNER JOIN t2 INNER JOIN t3 WHERE t1.id=t2.id AND t2.id=t3.id",
		"delete from t1, t2 using t1 inner join t2 inner join t3 where t1.id = t2.id and t2.id = t3.id",
	},
	unchanged("select cast(false as varchar)"),
	unchanged("select cast(a as timestamp)"),
	{"select cast(\"2022-01-30\" as varchar);", "select cast(2022-01-30 as varchar)"},
	unchanged("select cast(b as timestamp) from t2"),
	{"select cast(\"2022-01-01 01:23:34\" as varchar)", "select cast(2022-01-01 01:23:34 as varchar)"},
	{"select 1.2::int;", "select cast(1.2 as int)"},
	unchanged("select serial_extract(col, 1 as varchar(3)) from t1"),
	{"select binary('Geeksforgeeks')", "select binary(Geeksforgeeks)"},
	{"show schemas where 1", "show databases where 1"},
	unchanged("select role from t1"),
	{"select a || 'hello' || 'world' from t1;", "select a or hello or world from t1"},
	{"select col || 'bar'", "select col or bar"},
	{"select 'foo' || 'bar'", "select foo or bar"},
	{"select 'a\\'b'", "select a'b"},
	{"select char_length('\\n\\t\\r\\b\\0\\_\\%\\\\');", "select char_length(\\n\\t\\r\\b\\0\\_\\%\\\\)"},
	{"select CAST('10 ' as unsigned);", "select cast(10  as unsigned)"},
	{"select CAST('10 ' as unsigned integer);", "select cast(10  as integer unsigned)"},
	// issue #25131: `cast(<col> as unsigned)` must render a stable
	// target type. A preceding column reference must not leak into the
	// cast's target type (previously rendered "as <col> unsigned"),
	// otherwise GROUP BY / ORDER BY fail to match the same expression.
	unchanged("select cast(vgpos as unsigned) from t group by cast(vgpos as unsigned) order by cast(vgpos as unsigned)"),
	unchanged("select cast(vgpos as signed) from t group by cast(vgpos as signed)"),
	{
		"SELECT ((+0) IN ((0b111111111111111111111111111111111111111111111111111),(rpad(1.0,2048,1)), (32767.1)));",
		"select ((+0) in ((0b111111111111111111111111111111111111111111111111111), (rpad(1.0, 2048, 1)), (32767.1)))",
	},
	unchanged("select 0b111111111111111111111111111111111111111111111111111"),
	{"select date,format,to_date(date, format) as to_date from t1;", "select date, format, to_date(date, format) as to_date from t1"},
	{"select date,format,concat_ws(',',to_date(date, format)) as con from t1;", "select date, format, concat_ws(,, to_date(date, format)) as con from t1"},
	{"select date,format,concat_ws(\" \",to_date(date, format),'') as con from t1;", "select date, format, concat_ws( , to_date(date, format), ) as con from t1"},
	unchanged("select schema()"),
	unchanged("select last_insert_id()"),
	{"show char set where charset = 'utf8mb4'", "show charset where charset = utf8mb4"},
	{"show charset where charset = 'utf8mb4'", "show charset where charset = utf8mb4"},
	{"show character set where charset = 'utf8mb4'", "show charset where charset = utf8mb4"},
	unchanged("show config where a > 1"),
	{"set @@a = b", "set a = b"},
	{"set @a = b", "set a = b"},
	{"CREATE TABLE t1 (datetime datetime, timestamp timestamp, date date)", "create table t1 (datetime datetime, timestamp timestamp, date date)"},
	{"SET timestamp=DEFAULT;", "set timestamp = default"},
	{"SET timestamp=UNIX_TIMESTAMP('2011-07-31 10:00:00')", "set timestamp = UNIX_TIMESTAMP(2011-07-31 10:00:00)"},
	{
		"select ltrim(\"a\"),rtrim(\"a\"),trim(BOTH \"\" from \"a\"),trim(BOTH \" \" from \"a\");",
		"select ltrim(a), rtrim(a), trim(both  from a), trim(both   from a)",
	},
	{"select rpad('hello', -18446744073709551616, '1');", "select rpad(hello, -18446744073709551616, 1)"},
	{
		"SELECT CONCAT_WS(1471290948102948112341241204312904-23412412-4141, \"a\", \"b\")",
		"select CONCAT_WS(1471290948102948112341241204312904 - 23412412 - 4141, a, b)",
	},
	{"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 UNION ( SELECT 1 UNION SELECT 1 ) );", "select * from t1 where a = any (select 1 union (select 1 union select 1))"},
	{
		"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 except ( SELECT 1 except SELECT 1 ) );",
		"select * from t1 where a = any (select 1 except (select 1 except select 1))",
	},
	{
		"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 intersect ( SELECT 1 intersect SELECT 1 ) );",
		"select * from t1 where a = any (select 1 intersect (select 1 intersect select 1))",
	},
	{"SELECT * FROM t1 WHERE a = ANY ( SELECT 1 minus ( SELECT 1 minus SELECT 1 ) );", "select * from t1 where a = any (select 1 minus (select 1 minus select 1))"},
	{"SELECT * FROM t1 WHERE (a,b) = ANY (SELECT a, max(b) FROM t1 GROUP BY a);", "select * from t1 where (a, b) = any (select a, max(b) from t1 group by a)"},
	{"select  (1,2) != ALL (select * from t1);", "select (1, 2) != all (select * from t1)"},
	{"select s1, s1 = ANY (SELECT s1 FROM t2) from t1;", "select s1, s1 = any (select s1 from t2) from t1"},
	{"select * from t3 where a >= some (select b from t2);", "select * from t3 where a >= some (select b from t2)"},
	{"select 9999999999999999999;", "select 9999999999999999999"},
	{"select substring('hello', -18446744073709551616, -18446744073709551616);", "select substring(hello, -18446744073709551616, -18446744073709551616)"},
	{"select substring('hello', -18446744073709551616, 1);", "select substring(hello, -18446744073709551616, 1)"},
	{"select space(18446744073709551616);", "select space(18446744073709551616)"},
	{"select space(-18446744073709551616);", "select space(-18446744073709551616)"},
	{"SELECT (rpad(1.0, 2048,1)) IS NOT FALSE;", "select (rpad(1.0, 2048, 1)) is not false"},
	{"SELECT 1 is unknown;", "select 1 is unknown"},
	{"SELECT false is not unknown;", "select false is not unknown"},
	{"SELECT 1 is true;", "select 1 is true"},
	{"SELECT false is not true;", "select false is not true"},
	{"SELECT 1 is false;", "select 1 is false"},
	{"SELECT false is not false;", "select false is not false"},
	{
		"SELECT FROM_UNIXTIME(99999999999999999999999999999999999999999999999999999999999999999);",
		"select FROM_UNIXTIME(99999999999999999999999999999999999999999999999999999999999999999)",
	},
	{
		"SELECT FROM_UNIXTIME(2147483647) AS c1, FROM_UNIXTIME(2147483648) AS c2, FROM_UNIXTIME(2147483647.9999999) AS c3, FROM_UNIXTIME(32536771199) AS c4,FROM_UNIXTIME(32536771199.9999999) AS c5;",
		"select FROM_UNIXTIME(2147483647) as c1, FROM_UNIXTIME(2147483648) as c2, FROM_UNIXTIME(2147483647.9999999) as c3, FROM_UNIXTIME(32536771199) as c4, FROM_UNIXTIME(32536771199.9999999) as c5",
	},
	{"select date_add(\"1997-12-31 23:59:59\",INTERVAL -100000 YEAR);", "select date_add(1997-12-31 23:59:59, INTERVAL -100000 year)"},
	{"SELECT ADDDATE(DATE'2021-01-01', INTERVAL 1 DAY);", "select ADDDATE(DATE(2021-01-01), INTERVAL 1 day)"},
	{"SELECT DATE_ADD('2025-12-01', INTERVAL ((5*11)%180) DAY);", "select DATE_ADD(2025-12-01, INTERVAL ((5 * 11) % 180) day)"},
	{"select '2007-01-01' + interval a day from t1;", "select 2007-01-01 + INTERVAL a day from t1"},
	{"SELECT CAST(COALESCE(t0.c0, -1) AS UNSIGNED) IS TRUE FROM t0;", "select cast(COALESCE(t0.c0, -1) as unsigned) is true from t0"},
	{"select Fld1, variance(Fld2) as q from t1 group by Fld1 having q is not null;", "select Fld1, variance(Fld2) as q from t1 group by Fld1 having q is not null"},
	{"select variance(-99999999999999999.99999);", "select variance(-99999999999999999.99999)"},
	unchanged("select Fld1, std(Fld2) from t1 group by Fld1 having variance(Fld2) is not null"),
	unchanged("select Fld1, std(Fld2) from t1 group by Fld1 with rollup having variance(Fld2) is not null"),
	{
		"select a.f1 as a, a.f1 > b.f1 as gt, a.f1 < b.f1 as lt, a.f1<=>b.f1 as eq from t1 a, t1 b;",
		"select a.f1 as a, a.f1 > b.f1 as gt, a.f1 < b.f1 as lt, a.f1 <=> b.f1 as eq from t1 as a cross join t1 as b",
	},
	{"select var_samp(s) as '0.5', var_pop(s) as '0.25' from bug22555;", "select var_samp(s) as 0.5, var_pop(s) as 0.25 from bug22555"},
	{"select var_samp(s) as 'null', var_pop(s) as 'null' from bug22555;", "select var_samp(s) as null, var_pop(s) as null from bug22555"},
	unchanged("select cast(variance(ff) as decimal(10, 3)) from t2"),
	{"SELECT GROUP_CONCAT(DISTINCT 2) from t1", "select GROUP_CONCAT(distinct 2 separator ,) from t1"},
	{"SELECT GROUP_CONCAT(DISTINCT a order by a) from t1", "select GROUP_CONCAT(distinct a order by a separator ,) from t1"},
	unchanged("select variance(2) from t1"),
	{"select SQL_BIG_RESULT bit_and(col), bit_or(col) from t1 group by col;", "select sql_big_result bit_and(col), bit_or(col) from t1 group by col"},
	unchanged("select sql_small_result t2.id, avg(rating + 0.0e0) from t2 group by t2.id"),
	unchanged("select sql_small_result t2.id, avg(rating) from t2 group by t2.id"),
	{
		"select any_value(name), avg(value1), std(value1), variance(value1) from t1, t2 where t1.id = t2.id group by t1.id",
		"select any_value(name), avg(value1), std(value1), variance(value1) from t1 cross join t2 where t1.id = t2.id group by t1.id",
	},
	unchanged("select id, avg(value1), std(value1), variance(value1) from t1 group by id"),
	unchanged("select i, count(*), std(s1 / s2) from bug22555 group by i order by i"),
	unchanged("select i, count(*), variance(s1 / s2) from bug22555 group by i order by i"),
	{
		"select name, avg(value1), std(value1), variance(value1) from t1, t2 where t1.id = t2.id group by t1.id",
		"select name, avg(value1), std(value1), variance(value1) from t1 cross join t2 where t1.id = t2.id group by t1.id",
	},
	{
		"select sum(all a),count(all a),avg(all a),std(all a),variance(all a),bit_or(all a),bit_and(all a),min(all a),max(all a),min(all c),max(all c) from t",
		"select sum(all a), count(all a), avg(all a), std(all a), variance(all a), bit_or(all a), bit_and(all a), min(all a), max(all a), min(all c), max(all c) from t",
	},
	{"insert into t1 values (date_add(NULL, INTERVAL 1 DAY));", "insert into t1 values (date_add(null, INTERVAL 1 day))"},
	{"replace into t1 values (date_add(NULL, INTERVAL 1 DAY));", "replace into t1 values (date_add(null, INTERVAL 1 day))"},
	{"replace into t_table_dst table t_table_src;", "replace into t_table_dst select * from t_table_src"},
	{"replace into t_table_dst (id, v) table t_table_src;", "replace into t_table_dst (id, v) select * from t_table_src"},
	{"replace into t_table_dst table t_table_src order by id desc limit 1;", "replace into t_table_dst select * from t_table_src order by id desc limit 1"},
	{
		"replace into t_table_dst (id, v) table t_table_src order by id limit 1 offset 1;",
		"replace into t_table_dst (id, v) select * from t_table_src order by id limit 1 offset 1",
	},
	{"replace low_priority into t_mod values(1, 20);", "replace into t_mod values (1, 20)"},
	{"replace delayed into t_mod values(1, 30);", "replace into t_mod values (1, 30)"},
	{"replace low_priority into t_table_dst table t_table_src;", "replace into t_table_dst select * from t_table_src"},
	{
		"SELECT DATE_ADD('2022-02-28 23:59:59.9999', INTERVAL 1 SECOND) '1 second later';",
		"select DATE_ADD(2022-02-28 23:59:59.9999, INTERVAL 1 second) as 1 second later",
	},
	{"SELECT sum(a) as 'hello' from t1;", "select sum(a) as hello from t1"},
	{"select stream from t1;", "select stream from t1"},
	{"SELECT DATE_ADD(\"2017-06-15\", INTERVAL -10 MONTH);", "select DATE_ADD(2017-06-15, INTERVAL -10 month)"},
	unchanged("create table t1 (a varchar)"),
	{"SELECT (CAST(0x7FFFFFFFFFFFFFFF AS char));", "select (cast(0x7fffffffffffffff as varchar))"},
	{"select cast(-19999999999999999999 as signed);", "select cast(-19999999999999999999 as signed)"},
	{"select cast(19999999999999999999 as signed);", "select cast(19999999999999999999 as signed)"},
	{"select date_sub(now(), interval 1 day) from t1;", "select date_sub(now(), INTERVAL 1 day) from t1"},
	{"select date_sub(now(), interval '1' day) from t1;", "select date_sub(now(), INTERVAL 1 day) from t1"},
	{"select date_add(now(), interval '1' day) from t1;", "select date_add(now(), INTERVAL 1 day) from t1"},
	{"SELECT md.datname as `Database` FROM TT md", "select md.datname as Database from tt as md"},
	{"select * from t where a = `Hello`", "select * from t where a = Hello"},
	{"CREATE VIEW v AS SELECT * FROM t WHERE t.id = f(t.name);", "create view v as select * from t where t.id = f(t.name)"},
	{"ALTER VIEW v AS SELECT * FROM t WHERE t.id = f(t.name);", "alter view v as select * from t where t.id = f(t.name)"},
	{"CREATE VIEW v AS SELECT qty, price, qty*price AS value FROM t;", "create view v as select qty, price, qty * price as value from t"},
	{"ALTER VIEW v AS SELECT qty, price, qty*price AS value FROM t;", "alter view v as select qty, price, qty * price as value from t"},
	unchanged("create view v_today (today) as select current_day from t"),
	unchanged("alter view v_today (today) as select current_day from t"),
	unchanged("select quarter from ontime limit 1"),
	unchanged("select month from ontime limit 1"),
	unchanged("with tw as (select * from t2), tf as (select * from t3) select * from tw where a > 1"),
	unchanged("with tw as (select * from t2) select * from tw where a > 1"),
	{"create table t (a double(13))  // comment", "create table t (a double(13))"},
	{"create table t (a double(13))  -- comment", "create table t (a double(13))"},
	unchanged("select a as promo_revenue from (select * from r) as c_orders(c_custkey, c_count)"),
	{"select extract(year from l_shipdate) as l_year from t", "select extract(year, l_shipdate) as l_year from t"},
	{
		"select * from R join S on R.uid = S.uid where l_shipdate <= date '1998-12-01' - interval '112' day",
		"select * from r inner join s on R.uid = S.uid where l_shipdate <= date(1998-12-01) - INTERVAL 112 day",
	},
	unchanged("create table deci_table (a decimal(10, 5))"),
	unchanged("create table deci_table (a decimal(20, 5))"),
	unchanged("create table deci_table (a decimal(65, 30))"),
	{"create table deci_table (a decimal)", "create table deci_table (a decimal(38))"},
	unchanged("create table deci_table (a decimal(20))"),
	unchanged("select substr(name, 5) from t1"),
	unchanged("select substring(name, 5) from t1"),
	unchanged("select substr(name, 5, 3) from t1"),
	unchanged("select substring(name, 5, 3) from t1"),
	{"select * from R join S on R.uid = S.uid", "select * from r inner join s on R.uid = S.uid"},
	{"create table t (a int, b char, key idx1 type zonemap (a, b))", "create table t (a int, b char, index idx1 using zonemap (a, b))"},
	unchanged("create table t (a int, index idx1 using zonemap (a))"),
	unchanged("create table t (a int, index idx1 using bsi (a))"),
	{"set @@sql_mode ='TRADITIONAL'", "set sql_mode = TRADITIONAL"},
	{"set @@session.sql_mode ='TRADITIONAL'", "set sql_mode = TRADITIONAL"},
	{"set session sql_mode ='TRADITIONAL'", "set sql_mode = TRADITIONAL"},
	unchanged("select @session.tx_isolation"),
	{"select @@session.tx_isolation", "select @@tx_isolation"},
	unchanged("select @@tx_isolation"),
	{"select @@SESSION.tx_isolation", "select @@tx_isolation"},
	unchanged("select @@global.tx_isolation"),
	{"select @@GLOBAL.tx_isolation", "select @@global.tx_isolation"},
	{"/* mysql-connector-java-8.0.27 (Revision: e920b979015ae7117d60d72bcc8f077a839cd791) */SHOW VARIABLES;", "show variables"},
	unchanged("create index idx1 using bsi on a (a)"),
	{
		"INSERT INTO pet VALUES row('Sunsweet05','Dsant05','otter','f',30.11,2), row('Sunsweet06','Dsant06','otter','m',30.11,3);",
		"insert into pet values (Sunsweet05, Dsant05, otter, f, 30.11, 2), (Sunsweet06, Dsant06, otter, m, 30.11, 3)",
	},
	{"INSERT INTO t1 SET f1 = -1.0e+30, f2 = 'exore', f3 = 123", "insert into t1 (f1, f2, f3) values (-1.0e+30, exore, 123)"},
	{"INSERT INTO t1 SET f1 = -1;", "insert into t1 (f1) values (-1)"},
	{
		"INSERT INTO t1 (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=VALUES(a)+VALUES(b), b=VALUES(a)+VALUES(c);",
		"insert into t1 (a, b, c) values (1, 2, 3), (4, 5, 6) on duplicate key update c = VALUES(a) + VALUES(b), b = VALUES(a) + VALUES(c)",
	},
	{
		"INSERT INTO t1 (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=2, b=3;",
		"insert into t1 (a, b, c) values (1, 2, 3), (4, 5, 6) on duplicate key update c = 2, b = 3",
	},
	{
		"INSERT INTO t1 (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=2/2, b=3;",
		"insert into t1 (a, b, c) values (1, 2, 3), (4, 5, 6) on duplicate key update c = 2 / 2, b = 3",
	},
	{
		"insert into t1 values (18446744073709551615), (0xFFFFFFFFFFFFFFFE), (18446744073709551613), (18446744073709551612)",
		"insert into t1 values (18446744073709551615), (0xfffffffffffffffe), (18446744073709551613), (18446744073709551612)",
	},
	{
		"REPLACE INTO pet VALUES row('Sunsweet05','Dsant05','otter','f',30.11,2), row('Sunsweet06','Dsant06','otter','m',30.11,3);",
		"replace into pet values (Sunsweet05, Dsant05, otter, f, 30.11, 2), (Sunsweet06, Dsant06, otter, m, 30.11, 3)",
	},
	{"REPLACE INTO t1 SET f1 = -1.0e+30, f2 = 'exore', f3 = 123", "replace into t1 (f1, f2, f3) values (-1.0e+30, exore, 123)"},
	{"REPLACE INTO t1 SET f1 = -1;", "replace into t1 (f1) values (-1)"},
	{
		"replace into t1 values (18446744073709551615), (0xFFFFFFFFFFFFFFFE), (18446744073709551613), (18446744073709551612)",
		"replace into t1 values (18446744073709551615), (0xfffffffffffffffe), (18446744073709551613), (18446744073709551612)",
	},
	{
		"create table t (a int) properties(\"host\" = \"127.0.0.1\", \"port\" = \"8239\", \"user\" = \"mysql_user\", \"password\" = \"mysql_passwd\")",
		"create table t (a int) properties(host = 127.0.0.1, port = 8239, user = mysql_user, password = mysql_passwd)",
	},
	{"create table t (a int) properties('a' = 'b')", "create table t (a int) properties(a = b)"},
	unchanged("create table t (a int, b char, check (1 + 1) enforced)"),
	{"create table t (a int, constraint positive_a check (a > 0))", "create table t (a int, constraint positive_a check (a > 0) enforced)"},
	unchanged("create table t (a int, b char, foreign key sdf (a, b) references b(a asc, b desc))"),
	unchanged("create table t (a int, b char, constraint sdf foreign key (a, b) references b(a asc, b desc))"),
	unchanged("create table t (a int, b char, constraint sdf foreign key dddd (a, b) references b(a asc, b desc))"),
	unchanged("create table t (a int, b char, unique key idx (a, b))"),
	unchanged("create table t (a int, b char, index if not exists idx (a, b))"),
	{"create table t (a int, b char, fulltext idx (a, b) async)", "create table t (a int, b char, fulltext idx (a, b) ASYNC )"},
	{
		"create table t (a int, b char, constraint p1 primary key idx using hash (a, b))",
		"create table t (a int, b char, constraint p1 primary key idx using none (a, b))",
	},
	unchanged("create table t (a int, b char, primary key idx (a, b))"),
	unchanged("create external table t (a int) infile 'data.txt'"),
	unchanged("create external table t (a int) infile {'filepath'='data.txt', 'compression'='none'}"),
	unchanged("create external table t (a int) infile {'filepath'='data.txt', 'compression'='auto'}"),
	unchanged("create external table t (a int) infile {'filepath'='data.txt', 'compression'='lz4'}"),
	{
		"create external table t (a int) infile 'data.txt' FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY ''",
		"create external table t (a int) infile 'data.txt' fields terminated by '' optionally enclosed by '' lines terminated by ''",
	},
	{"SET NAMES 'utf8mb4' COLLATE 'utf8mb4_general_ci'", "set names = utf8mb4 utf8mb4_general_ci"},
	unchanged("insert into cms values (null, default)"),
	unchanged("replace into cms values (null, default)"),
	{"create database `show`", "create database show"},
	unchanged("create table table16 (1a20 int, 1e int)"),
	unchanged("insert into t2 values (-3, 2)"),
	unchanged("replace into t2 values (-3, 2)"),
	{"select spID,userID,score from t1 where spID>(userID-1);", "select spID, userID, score from t1 where spID > (userID - 1)"},
	{
		"CREATE TABLE t2(product VARCHAR(32),country_id INTEGER NOT NULL,year INTEGER,profit INTEGER)",
		"create table t2 (product varchar(32), country_id integer not null, year integer, profit integer)",
	},
	unchanged("insert into numtable values (255, 65535, 4294967295, 18446744073709551615)"),
	unchanged("replace into numtable values (255, 65535, 4294967295, 18446744073709551615)"),
	unchanged("create table numtable (a tinyint unsigned, b smallint unsigned, c int unsigned, d bigint unsigned)"),
	{
		"SELECT userID as user, MAX(score) as max FROM t1 GROUP BY userID order by user",
		"select userID as user, MAX(score) as max from t1 group by userID order by user",
	},
	{
		"load data infile 'test/loadfile5' ignore INTO TABLE T.A FIELDS TERMINATED BY  ',' (@,@,c,d,e,f)",
		"load data infile test/loadfile5 ignore into table t.a fields terminated by , (, , c, d, e, f)",
	},
	{
		"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY '';",
		"load data infile /root/lineorder_flat_10.tbl into table lineorder_flat fields terminated by '' optionally enclosed by '' lines terminated by ''",
	},
	{
		"load data local infile 'data' replace into table db.a (a, b, @vc, @vd) set a = @vc != 0, d = @vd != 1",
		"load data local infile data replace into table db.a (a, b, @vc, @vd) set a = @vc != 0, d = @vd != 1",
	},
	{
		"load data local infile 'data' replace into table db.a lines starting by '#' terminated by '\t' ignore 2 lines",
		"load data local infile data replace into table db.a lines starting by # terminated by \t ignore 2 lines",
	},
	{
		"load data local infile 'data' replace into table db.a lines starting by '#' terminated by '\t' ignore 2 rows",
		"load data local infile data replace into table db.a lines starting by # terminated by \t ignore 2 lines",
	},
	{
		"load data local infile 'data' replace into table db.a lines terminated by '\t' starting by '#' ignore 2 lines",
		"load data local infile data replace into table db.a lines starting by # terminated by \t ignore 2 lines",
	},
	{
		"load data local infile 'data' replace into table db.a lines terminated by '\t' starting by '#' ignore 2 rows",
		"load data local infile data replace into table db.a lines starting by # terminated by \t ignore 2 lines",
	},
	{
		"load data infile 'data.txt' into table db.a fields terminated by '\t' escaped by '\t'",
		"load data infile data.txt into table db.a fields terminated by \t escaped by \t",
	},
	{
		"load data infile 'data.txt' into table db.a fields terminated by '\t' enclosed by '\t' escaped by '\t'",
		"load data infile data.txt into table db.a fields terminated by \t enclosed by \t escaped by \t",
	},
	{"load data infile 'data.txt' into table db.a", "load data infile data.txt into table db.a"},
	unchanged("load data infile {'filepath'='data.txt', 'compression'='auto'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'compression'='none'} into table db.a"),
	{
		"create external table t (a int) URL s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
		"create external table t (a int) url s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
	},
	{
		"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY '' parallel 'true';",
		"load data infile /root/lineorder_flat_10.tbl into table lineorder_flat fields terminated by '' optionally enclosed by '' lines terminated by '' parallel true strict true ",
	},
	{
		"load data infile '/root/lineorder_flat_10.tbl' into table lineorder_flat FIELDS TERMINATED BY '' OPTIONALLY ENCLOSED BY '' LINES TERMINATED BY '' parallel 'true' strict 'true';",
		"load data infile /root/lineorder_flat_10.tbl into table lineorder_flat fields terminated by '' optionally enclosed by '' lines terminated by '' parallel true strict true ",
	},
	unchanged("load data infile {'filepath'='data.txt', 'compression'='GZIP'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'compression'='BZIP2'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'compression'='FLATE'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'compression'='LZW'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'compression'='ZLIB'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'compression'='LZ4'} into table db.a"),
	{
		"LOAD DATA URL s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} into table db.a",
		"load data url s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} into table db.a",
	},
	unchanged(`load data url s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'} into table t1`),
	unchanged("load data infile {'filepath'='data.txt', 'format'='jsonline', 'jsondata'='array'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'format'='jsonline', 'jsondata'='object'} into table db.a"),
	unchanged("load data infile {'filepath'='data.txt', 'compression'='BZIP2', 'format'='jsonline', 'jsondata'='object'} into table db.a"),
	unchanged("load data inline format='jsonline', data='[1,2,3,4]', jsontype='array' into table t1"),
	{"show tables from test01 where tables_in_test01 like '%t2%'", "show tables from test01 where tables_in_test01 like %t2%"},
	{
		"select userID,MAX(score) max_score from t1 where userID <2 || userID > 3 group by userID order by max_score",
		"select userID, MAX(score) as max_score from t1 where userID < 2 or userID > 3 group by userID order by max_score",
	},
	unchanged("select c1, -c2 from t2 order by -c1 desc"),
	{
		"select * from t1 where spID>2 AND userID <2 || userID >=2 OR userID < 2 limit 3",
		"select * from t1 where spID > 2 and userID < 2 or userID >= 2 or userID < 2 limit 3",
	},
	{"select * from t10 where (b='ba' or b='cb') and (c='dc' or c='ed');", "select * from t10 where (b = ba or b = cb) and (c = dc or c = ed)"},
	{
		"select CAST(userID AS DOUBLE) cast_double, CAST(userID AS FLOAT(3)) cast_float , CAST(userID AS REAL) cast_real, CAST(userID AS SIGNED) cast_signed, CAST(userID AS UNSIGNED) cast_unsigned from t1 limit 2",
		"select cast(userID as double) as cast_double, cast(userID as float(3)) as cast_float, cast(userID as real) as cast_real, cast(userID as signed) as cast_signed, cast(userID as unsigned) as cast_unsigned from t1 limit 2",
	},
	unchanged("select distinct name as name1 from t1"),
	{
		"select userID, userID DIV 2 as user_dir, userID%2 as user_percent, userID MOD 2 as user_mod from t1",
		"select userID, userID div 2 as user_dir, userID % 2 as user_percent, userID % 2 as user_mod from t1",
	},
	{
		"select sum(score) as sum from t1 where spID=6 group by score order by sum desc",
		"select sum(score) as sum from t1 where spID = 6 group by score order by sum desc",
	},
	{
		"select userID,count(score) from t1 where userID>2 group by userID having count(score)>1",
		"select userID, count(score) from t1 where userID > 2 group by userID having count(score) > 1",
	},
	{
		"SELECT product, SUM(profit),AVG(profit) FROM t2 where product<>'TV' GROUP BY product order by product asc",
		"select product, SUM(profit), AVG(profit) from t2 where product != TV group by product order by product asc",
	},
	{
		"SELECT product, SUM(profit),AVG(profit) FROM t2 where product='Phone' GROUP BY product order by product asc",
		"select product, SUM(profit), AVG(profit) from t2 where product = Phone group by product order by product asc",
	},
	{
		"select sum(col_1d),count(col_1d),avg(col_1d),min(col_1d),max(col_1d) from tbl1 group by col_1e",
		"select sum(col_1d), count(col_1d), avg(col_1d), min(col_1d), max(col_1d) from tbl1 group by col_1e",
	},
	{
		"select u.a, (select t.a from sa.t, u) from u, (select t.a, u.a from sa.t, u where t.a = u.a) as t where (u.a, u.b, u.c) in (select t.a, u.a, t.b * u.b tubb from t)",
		"select u.a, (select t.a from sa.t cross join u) from u cross join (select t.a, u.a from sa.t cross join u where t.a = u.a) as t where (u.a, u.b, u.c) in (select t.a, u.a, t.b * u.b as tubb from t)",
	},
	{"select u.a, (select t.a from sa.t, u) from u", "select u.a, (select t.a from sa.t cross join u) from u"},
	{
		"select t.a, u.a, t.b * u.b from sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000 order by t.a desc, u.a asc, v.d asc, tubb limit 200 offset 100",
		"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000 order by t.a desc, u.a asc, v.d asc, tubb limit 200 offset 100",
	},
	{
		"select t.a, u.a, t.b * u.b from sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000",
		"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b) having t.a = 11 and v.c > 1000",
	},
	{
		"select t.a, u.a, t.b * u.b from sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b)",
		"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b group by t.a, u.a, (t.a + u.b + v.b)",
	},
	{
		"SELECT t.a,u.a,t.b * u.b FROM sa.t join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b",
		"select t.a, u.a, t.b * u.b from sa.t inner join u on t.c = u.c or t.d != u.d where t.a = u.a and t.b > u.b",
	},
	unchanged("select avg(u.a), count(u.b), cast(u.c as varchar) from u"),
	unchanged("select avg(u.a), count(*) from u"),
	unchanged("select approx_count(*) from u"),
	unchanged("select avg(u.a), count(u.b) from u"),
	unchanged("select sum(col_1d) from tbl1 where col_1d < 13 group by col_1e"),
	{
		"select sum(col_1a),count(col_1b),avg(col_1c),min(col_1d),max(col_1d) from tbl1",
		"select sum(col_1a), count(col_1b), avg(col_1c), min(col_1d), max(col_1d) from tbl1",
	},
	{"insert into tbl1 values (0,1,5,11, \"a\")", "insert into tbl1 values (0, 1, 5, 11, a)"},
	{"replace into tbl1 values (0,1,5,11, \"a\")", "replace into tbl1 values (0, 1, 5, 11, a)"},
	unchanged("create table tbl1 (col_1a tinyint, col_1b smallint, col_1c int, col_1d bigint, col_1e char(10) not null)"),
	unchanged("insert into numtable values (4, 1.234567891, 1.234567891)"),
	unchanged("insert into numtable values (3, 1.234567, 1.234567)"),
	unchanged("replace into numtable values (4, 1.234567891, 1.234567891)"),
	unchanged("replace into numtable values (3, 1.234567, 1.234567)"),
	unchanged("create table numtable (id int, fl float, dl double)"),
	unchanged("drop table if exists numtable"),
	{"create table table17 (`index` int)", "create table table17 (index int)"},
	unchanged("create table table19$ (a int)"),
	{
		"create table `aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` (aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa int);",
		"create table aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa (aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa int)",
	},
	{"create table table12 (`a ` int)", "create table table12 (a  int)"},
	{"create table `table11 ` (a int)", "create table table11  (a int)"},
	{"create temporary table table05 ( a int, b char(10));", "create temporary table table05 (a int, b char(10))"},
	{"create table table15 (a varchar(5) default 'abcde')", "create table table15 (a varchar(5) default abcde)"},
	{
		"create table table01 (a TINYINT primary key, b SMALLINT SIGNED, c INT UNSIGNED, d BIGINT not null , e FLOAT unique,f DOUBLE, g CHAR(10), h VARCHAR(20))",
		"create table table01 (a tinyint primary key, b smallint, c int unsigned, d bigint not null, e float unique, f double, g char(10), h varchar(20))",
	},
	{
		"create database test04 CHARACTER SET=utf8 collate=utf8_general_ci ENCRYPTION='N'",
		"create database test04 character set utf8 collate utf8_general_ci encryption N",
	},
	{
		"create database test03 DEFAULT CHARACTER SET utf8 collate utf8_general_ci ENCRYPTION 'Y'",
		"create database test03 default character set utf8 collate utf8_general_ci encryption Y",
	},
	unchanged("drop database if exists t01234567890123456789012345678901234567890123456789012345678901234567890123456789"),
	unchanged("select distinct a from t"),
	{"select * from t where a like 'a%'", "select * from t where a like a%"},
	unchanged("select sysdate(), curtime(22) from t"),
	unchanged("select sysdate(), curtime from t"),
	{"select current_time(), current_timestamp, lacalTIMe(89), utc_time() from t", "select current_time(), current_timestamp(), lacalTIMe(89), utc_time() from t"},
	{"select current_user(), current_role(), current_date, utc_date from t", "select current_user(), current_role(), current_date(), utc_date() from t"},
	unchanged("select ascii(a), collation(b), hour(c), microsecond(d) from t"),
	{"select dayofmonth('2001-11-00'), month('2005-00-00') from t", "select dayofmonth(2001-11-00), month(2005-00-00) from t"},
	unchanged("select sum(distinct s) from tbl where 1"),
	{"select u.a, interval 1 second from t", "select u.a, INTERVAL 1 second from t"},
	{
		"select u.a, (select t.a from sa.t, u) from t where (u.a, u.b, u.c) in (select * from t)",
		"select u.a, (select t.a from sa.t cross join u) from t where (u.a, u.b, u.c) in (select * from t)",
	},
	{"select u.a, (select t.a from sa.t, u) from t where (u.a, u.b, u.c)", "select u.a, (select t.a from sa.t cross join u) from t where (u.a, u.b, u.c)"},
	{"select t.a from sa.t, u", "select t.a from sa.t cross join u"},
	unchanged("select t.a from sa.t"),
	{
		"create table k1 (id int not null primary key,name varchar(20)) partition by key() partitions 2",
		"create table k1 (id int not null primary key, name varchar(20)) partition by key algorithm = 2 partitions 2",
	},
	{
		"create table k1 (id int not null,name varchar(20),unique key (id))partition by key() partitions 2",
		"create table k1 (id int not null, name varchar(20), unique key (id)) partition by key algorithm = 2 partitions 2",
	},
	{
		"create table a (a int) partition by key (a, b, db.t.c) (partition xx (subpartition s1, subpartition s3 max_rows = 1000 min_rows = 100))",
		"create table a (a int) partition by key algorithm = 2 (a, b, db.t.c) (partition xx (subpartition s1, subpartition s3 max_rows = 1000 min_rows = 100))",
	},
	{
		"create table a (a int) partition by key (a, b, db.t.c) (partition xx row_format = dynamic max_rows = 1000 min_rows = 100)",
		"create table a (a int) partition by key algorithm = 2 (a, b, db.t.c) (partition xx row_format = dynamic max_rows = 1000 min_rows = 100)",
	},
	{
		"create table a (a int) engine = 'innodb' row_format = dynamic comment = 'table A' compression = 'lz4' data directory = '/data' index directory = '/index' max_rows = 1000 min_rows = 100",
		"create table a (a int) engine = innodb row_format = dynamic comment = 'table A' compression = lz4 data directory = /data index directory = /index max_rows = 1000 min_rows = 100",
	},
	unchanged("create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) (partition xx values less than (1, 2, 323), partition yy)"),
	{
		"create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) partitions 10 subpartition by key (a, b, db.t.c) subpartitions 10",
		"create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) partitions 10 subpartition by key algorithm = 2 (a, b, db.t.c) subpartitions 10",
	},
	unchanged("create table a (a int) partition by linear key algorithm = 3221 (a, b, db.t.c) partitions 10"),
	unchanged("create table a (a int) partition by linear hash (1 + 1234 / 32)"),
	unchanged("create table a (a int) partition by linear key algorithm = 31 (a, b, db.t.c)"),
	{"create table a (a int) partition by linear key (a, b, db.t.c)", "create table a (a int) partition by linear key algorithm = 2 (a, b, db.t.c)"},
	unchanged("create table a (a int) partition by list columns (a, b, db.t.c)"),
	unchanged("create table a (a int) partition by range columns (a, b, db.t.c)"),
	unchanged("create table a (a int) partition by range (1 + 21)"),
	unchanged("create table a (a int storage disk constraint cx check (b + c) enforced)"),
	unchanged("create table a (a int storage disk, b int references b(a asc, b desc) match full on delete cascade on update restrict)"),
	unchanged("create table a (a int storage disk, b int)"),
	unchanged("create table a (a int not null default 1 auto_increment unique primary key collate utf8_bin storage disk)"),
	{
		`CREATE TABLE tp1 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY(col3) PARTITIONS 4`,
		`create table tp1 (col1 int, col2 char(5), col3 date) partition by key algorithm = 2 (col3) partitions 4`,
	},
	{
		`CREATE TABLE tp2 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY(col3)`,
		`create table tp2 (col1 int, col2 char(5), col3 date) partition by key algorithm = 2 (col3)`,
	},
	{
		`CREATE TABLE tp3 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY LINEAR KEY(col3) PARTITIONS 5`,
		`create table tp3 (col1 int, col2 char(5), col3 date) partition by linear key algorithm = 2 (col3) partitions 5`,
	},
	{
		`CREATE TABLE tp4 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY ALGORITHM = 1 (col3)`,
		`create table tp4 (col1 int, col2 char(5), col3 date) partition by key algorithm = 1 (col3)`,
	},
	{
		`CREATE TABLE tp5 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY LINEAR KEY ALGORITHM = 1 (col3) PARTITIONS 5;`,
		`create table tp5 (col1 int, col2 char(5), col3 date) partition by linear key algorithm = 1 (col3) partitions 5`,
	},
	{
		`CREATE TABLE tp6 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY KEY(col1, col2) PARTITIONS 4`,
		`create table tp6 (col1 int, col2 char(5), col3 date) partition by key algorithm = 2 (col1, col2) partitions 4`,
	},
	{
		`CREATE TABLE tp7 (col1 INT NOT NULL, col2 DATE NOT NULL, col3 INT NOT NULL, col4 INT NOT NULL, PRIMARY KEY (col1, col2)) PARTITION BY KEY(col1) PARTITIONS 4`,
		`create table tp7 (col1 int not null, col2 date not null, col3 int not null, col4 int not null, primary key (col1, col2)) partition by key algorithm = 2 (col1) partitions 4`,
	},
	{
		`CREATE TABLE tp9 (col1 INT, col2 CHAR(5)) PARTITION BY HASH(col1) PARTITIONS 4`,
		`create table tp9 (col1 int, col2 char(5)) partition by hash (col1) partitions 4`,
	},
	{
		`CREATE TABLE tp10 (col1 INT, col2 CHAR(5), col3 DATETIME) PARTITION BY HASH (YEAR(col3));`,
		`create table tp10 (col1 int, col2 char(5), col3 datetime) partition by hash (YEAR(col3))`,
	},
	{
		`CREATE TABLE tp11 (col1 INT, col2 CHAR(5), col3 DATE) PARTITION BY LINEAR HASH( YEAR(col3)) PARTITIONS 6`,
		`create table tp11 (col1 int, col2 char(5), col3 date) partition by linear hash (YEAR(col3)) partitions 6`,
	},
	{
		`CREATE TABLE tp12 (col1 INT NOT NULL, col2 DATE NOT NULL, col3 INT NOT NULL, col4 INT NOT NULL, PRIMARY KEY (col1, col2)) PARTITION BY HASH(col1) PARTITIONS 4`,
		`create table tp12 (col1 int not null, col2 date not null, col3 int not null, col4 int not null, primary key (col1, col2)) partition by hash (col1) partitions 4`,
	},
	{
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
	},
	{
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
	},
	{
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
	},
	{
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
	},
	{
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
	},
	unchanged("grant all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.a to u1, u2 with grant option"),
	unchanged("grant proxy on u1 to u2, u3, u4 with grant option"),
	unchanged("grant proxy on u1 to u2, u3, u4"),
	unchanged("grant r1, r2, r3 to u1, u1, u3"),
	{"grant super(a, b, c) on procedure db.func to 'h3'", "grant super(a, b, c) on procedure db.func to h3"},
	{
		"revoke all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.A from u1, u2",
		"revoke all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.a from u1, u2",
	},
	unchanged("revoke r1, r2, r3 from u1, u2, u3"),
	unchanged("revoke super(a, b, c) on procedure db.func from h3"),
	{"revoke all on table db.A from u1, u2", "revoke all on table db.a from u1, u2"},
	unchanged("revoke all on table db.a from u1"),
	unchanged("set default role r1, r2, r3 to u1, u2, u3"),
	unchanged("set default role all to u1, u2, u3"),
	unchanged("set default role none to u1, u2, u3"),
	{"set password = password('ppp')", "set password = ppp"},
	{"set password for u1@h1 = password('ppp')", "set password for u1@h1 = ppp"},
	{"set password for u1@h1 = 'ppp'", "set password for u1@h1 = ppp"},
	{"set @a = 0, @b = 1", "set a = 0, b = 1"},
	{"set a = 0, session b = 1, @@session.c = 1, global d = 1, @@global.e = 1", "set a = 0, b = 1, c = 1, global d = 1, global e = 1"},
	{"set @@session.a = 1", "set a = 1"},
	{"set @@SESSION.a = 1", "set a = 1"},
	{"set @@global.a = 1", "set global a = 1"},
	{"set @@GLOBAL.a = 1", "set global a = 1"},
	unchanged("set global a = 1"),
	{"set persist a = 1", "set global a = 1"},
	{"alter account config set MYSQL_COMPATIBILITY_MODE a = 1", "set global a = 1"},
	unchanged("set a = 1"),
	unchanged("rollback"),
	{"rollback and chain no release", "rollback"},
	{"commit and chain no release", "commit"},
	unchanged("commit"),
	unchanged("start transaction read only"),
	unchanged("start transaction read write"),
	unchanged("start transaction"),
	unchanged("use db1"),
	unchanged("use"),
	unchanged("update a as aa set a = 3, b = 4 where a != 0 order by b limit 1"),
	unchanged("update a as aa set a = 3, b = 4"),
	unchanged("explain insert into u (a, b, c, d) values (1, 2, 3, 4), (5, 6, 7, 8)"),
	unchanged("explain replace into u (a, b, c, d) values (1, 2, 3, 4), (5, 6, 7, 8)"),
	unchanged("explain delete from a where a != 0 order by b limit 1"),
	unchanged("explain select a from a union select b from b"),
	unchanged("explain select a from a intersect select b from b"),
	unchanged("explain select a from a except select b from b"),
	unchanged("explain select a from a minus select b from b"),
	unchanged("explain select a from a"),
	{"explain (format text) select a from A", "explain (format text) select a from a"},
	{"explain analyze select * from t", "explain (analyze) select * from t"},
	{"explain format = 'tree' for connection 10", "explain format = tree for connection 10"},
	{"explain db.a", "show columns from db.a"},
	{"explain a", "show columns from a"},
	unchanged("show index from t where true"),
	{"show databases like 'a%'", "show databases like a%"},
	unchanged("show global status where 1 + 21 > 21"),
	unchanged("show global variables"),
	unchanged("show warnings"),
	unchanged("show errors"),
	unchanged("show full processlist"),
	unchanged("show processlist"),
	{"show full tables from db1 like 'a%' where a != 0", "show full tables from db1 like a% where a != 0"},
	{"show open tables from db1 like 'a%' where a != 0", "show open tables from db1 like a% where a != 0"},
	{"show tables from db1 like 'a%' where a != 0", "show tables from db1 like a% where a != 0"},
	{"show databases like 'a%' where a != 0", "show databases like a% where a != 0"},
	unchanged("show databases"),
	{"show extended full columns from t from db like 'a%'", "show extended full columns from t from db like a%"},
	unchanged("show extended full columns from t from db where a != 0"),
	unchanged("show columns from t from db where a != 0"),
	unchanged("show columns from t from db"),
	unchanged("show create database if not exists db"),
	unchanged("show create database db"),
	unchanged("show create table db.t1"),
	unchanged("show create table t1"),
	unchanged("drop user if exists u1, u2, u3"),
	unchanged("drop user u1"),
	unchanged("drop role r1"),
	unchanged("drop role if exists r1, r2, r3"),
	unchanged("drop index if exists idx1 on db.t"),
	unchanged("drop index idx1 on db.t"),
	unchanged("drop table if exists t1, t2, db.t"),
	unchanged("drop temporary table if exists t1, t2, db.t"),
	unchanged("drop table db.t"),
	unchanged("drop table if exists t"),
	unchanged("drop database if exists t"),
	unchanged("drop database t"),
	{"create role if not exists 'a', 'b'", "create role if not exists a, b"},
	{"create role if not exists 'webapp'", "create role if not exists webapp"},
	{"create role 'admin', 'developer'", "create role admin, developer"},
	unchanged("alter role old_role rename to new_role"),
	unchanged("alter role if exists old_role rename to new_role"),
	{"alter role 'old_role' rename to 'new_role'", "alter role old_role rename to new_role"},
	{
		"create index idx1 on a (a) KEY_BLOCK_SIZE 10 with parser x comment 'x' invisible",
		"create index idx1 on a (a) KEY_BLOCK_SIZE 10 with parser x comment x invisible",
	},
	{
		"create index idx1 using btree on A (a) KEY_BLOCK_SIZE 10 with parser x comment 'x' invisible",
		"create index idx1 using btree on a (a) KEY_BLOCK_SIZE 10 with parser x comment x invisible",
	},
	{"create index idx using ivfflat on A (a) LISTS 10", "create index idx using ivfflat on a (a) LISTS 10 "},
	{
		"create index idx using ivfflat on A (a) LISTS 10 AUTO_UPDATE=TRUE DAY 10 HOUR 23",
		"create index idx using ivfflat on a (a) LISTS 10 AUTO_UPDATE=TRUE DAY 10 HOUR 23 ",
	},
	{"create index idx using ivfflat on A (a) LISTS 10 AUTO_UPDATE=FALSE", "create index idx using ivfflat on a (a) LISTS 10 "},
	{"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops'", "create index idx using ivfflat on a (a) LISTS 10 OP_TYPE vector_l2_ops "},
	{"create index idx using ivfflat on A (a) LISTS 10 INCLUDE (b, c)", "create index idx using ivfflat on a (a) LISTS 10 INCLUDE (b, c) "},
	{
		"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops' INCLUDE (b, c)",
		"create index idx using ivfflat on a (a) LISTS 10 OP_TYPE vector_l2_ops INCLUDE (b, c) ",
	},
	{
		"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops' async",
		"create index idx using ivfflat on a (a) LISTS 10 OP_TYPE vector_l2_ops ASYNC ",
	},
	{
		"create index idx using ivfflat on A (a) LISTS 10 op_type 'vector_l2_ops' kmeans_train_percent 5 kmeans_max_iteration 30",
		"create index idx using ivfflat on a (a) LISTS 10 OP_TYPE vector_l2_ops KMEANS_TRAIN_PERCENT 5 KMEANS_MAX_ITERATION 30 ",
	},
	{
		"create index idx using ivfpq on A (a) LISTS 10 op_type 'vector_l2_ops' quantization 'int8' quantizer_train_limit 5000",
		"create index idx using ivfpq on a (a) LISTS 10 OP_TYPE vector_l2_ops QUANTIZATION int8 QUANTIZER_TRAIN_LIMIT 5000 ",
	},
	{"create index idx using hnsw on A (a) M 16 max_index_capacity = 500000", "create index idx using hnsw on a (a) M 16 MAX_INDEX_CAPACITY 500000 "},
	{
		"create index idx using ivfpq on A (a) LISTS 8 kmeans_train_percent 7 max_index_capacity 2000",
		"create index idx using ivfpq on a (a) LISTS 8 KMEANS_TRAIN_PERCENT 7 MAX_INDEX_CAPACITY 2000 ",
	},
	{
		"create fulltext2 index idx on A (a) max_index_capacity 500000 max_postings_capacity 8000000",
		"create fulltext2 index idx on a (a) MAX_INDEX_CAPACITY 500000 MAX_POSTINGS_CAPACITY 8000000 ",
	},
	unchanged("alter table t1 alter reindex idx1 fulltext2 max_postings_capacity = 4000000"),
	unchanged("create index idx1 on a (a)"),
	{"create index idx using master on A (a,b,c)", "create index idx using master on a (a, b, c)"},
	unchanged("create unique index idx1 using btree on a (a, b(10), (a + b), (a - b)) visible"),
	{
		"create database test_db default collate 'utf8mb4_general_ci' collate utf8mb4_general_ci",
		"create database test_db default collate utf8mb4_general_ci collate utf8mb4_general_ci",
	},
	unchanged("create database if not exists test_db character set geostd8"),
	unchanged("create database test_db default collate utf8mb4_general_ci"),
	unchanged("create database if not exists db"),
	unchanged("create database db"),
	unchanged("delete from a as aa"),
	unchanged("delete from t where a > 1 order by b limit 1 offset 2"),
	unchanged("delete from t where a = 1"),
	unchanged("insert into u partition(p1, p2) (a, b, c, d) values (1, 2, 3, 4), (5, 6, 1, 0)"),
	{"insert into t values ('aa', 'bb', 'cc')", "insert into t values (aa, bb, cc)"},
	{"insert into t() values (1, 2, 3)", "insert into t values (1, 2, 3)"},
	unchanged("insert into t (c1, c2, c3) values (1, 2, 3)"),
	unchanged("insert into t (c1, c2, c3) select c1, c2, c3 from t1"),
	unchanged("insert into t select c1, c2, c3 from t1"),
	unchanged("insert into t values (1, 3, 4)"),
	unchanged("replace into u partition(p1, p2) (a, b, c, d) values (1, 2, 3, 4), (5, 6, 1, 0)"),
	{"replace into t values ('aa', 'bb', 'cc')", "replace into t values (aa, bb, cc)"},
	{"replace into t() values (1, 2, 3)", "replace into t values (1, 2, 3)"},
	unchanged("replace into t (c1, c2, c3) values (1, 2, 3)"),
	unchanged("replace into t (c1, c2, c3) select c1, c2, c3 from t1"),
	unchanged("replace into t select c1, c2, c3 from t1"),
	unchanged("replace into t values (1, 3, 4)"),
	{"create table t1 (`show` bool(0));", "create table t1 (show bool(0))"},
	{"create table t1 (t bool(0));", "create table t1 (t bool(0))"},
	unchanged("create table t1 (t char(0))"),
	unchanged("create table t1 (t bool(20), b int, c char(20), d varchar(20))"),
	unchanged("create table t (a int(20) not null)"),
	unchanged("create table db.t (db.t.a int(20) null)"),
	unchanged("create table t (a float(20, 20) not null, b int(20) null, c int(30) null)"),
	unchanged("create table t1 (t time(3) null, dt datetime(6) null, ts timestamp(1) null)"),
	unchanged("create table t1 (a int default 1 + 1 - 2 * 3 / 4 div 7 ^ 8 << 9 >> 10 % 11)"),
	unchanged("create table t1 (t bool default -1 + +1)"),
	unchanged("create table t (id int unique key)"),
	unchanged("select * from t"),
	{
		"select c1, c2, c3 from t1, t as t2 where t1.c1 = 1 group by c2 having c2 > 10",
		"select c1, c2, c3 from t1 cross join t as t2 where t1.c1 = 1 group by c2 having c2 > 10",
	},
	unchanged("select a from t order by a desc limit 1 offset 2"),
	{"select a from t order by a desc limit 1, 2", "select a from t order by a desc limit 2 offset 1"},
	unchanged("select * from t union select c from t1"),
	unchanged("select * from t union all select c from t1"),
	unchanged("select * from t union distinct select c from t1"),
	unchanged("select * from t except select c from t1"),
	unchanged("select * from t except all select c from t1"),
	unchanged("select * from t except distinct select c from t1"),
	unchanged("select * from t intersect select c from t1"),
	unchanged("select * from t intersect all select c from t1"),
	unchanged("select * from t intersect distinct select c from t1"),
	unchanged("select * from t minus all select c from t1"),
	unchanged("select * from t minus distinct select c from t1"),
	unchanged("select * from t minus select c from t1"),
	unchanged("select * from (select a from t) as t1"),
	{"select * from (select a from t) as t1 join t2 on 1", "select * from (select a from t) as t1 inner join t2 on 1"},
	unchanged("select * from (select a from t) as t1 inner join t2 using (a)"),
	unchanged("select * from (select a from t) as t1 cross join t2"),
	{"select * from t1 join t2 using (a, b, c)", "select * from t1 inner join t2 using (a, b, c)"},
	unchanged("select * from t1 straight_join t2 on 1 + 213"),
	unchanged("select * from t1 straight_join t2 on col"),
	{"select * from t1 right outer join t2 on 123", "select * from t1 right join t2 on 123"},
	unchanged("select * from t1 natural left join t2"),
	unchanged("select 1"),
	unchanged("select $ from t"),
	{"analyze table part (a,b )", "analyze table part(a, b)"},
	{
		"select $ from t into outfile '/Users/tmp/test'",
		"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ','",
		"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'",
		"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'TRUE'",
		"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE'",
		"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false",
	},
	{
		"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100",
		"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400",
	},
	{
		"select $ from t into outfile '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100 FORCE_QUOTE (a, b)",
		"select $ from t into outfile /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400 force_quote a, b",
	},
	unchanged("drop prepare stmt_name1"),
	unchanged("deallocate prepare stmt_name1"),
	unchanged("execute stmt_name1"),
	unchanged("execute stmt_name1 using @var_name,@@sys_name"),
	unchanged("prepare stmt_name1 from select * from t1"),
	unchanged("prepare stmt_name1 from @user_var_name"),
	{"prepare stmt_name1 from 'select * from t1'", "prepare stmt_name1 from select * from t1"},
	unchanged("prepare stmt_name1 from select * from t1 where a > ? or abs(b) < ?"),
	unchanged("prepare stmt_name1 from replace into t1 values (?, ?)"),
	unchanged("prepare stmt_name1 from replace into t1 (a, b) select a, b from t2 where a > ?"),
	{
		"create account if not exists nihao admin_name 'admin' identified by '123' open comment 'new account'",
		"create account if not exists nihao admin_name 'admin' identified by '******' open comment 'new account'",
	},
	unchanged("create account if not exists nihao admin_name 'admin' identified by random password"),
	{
		"create account if not exists nihao admin_name 'admin' identified with '123'",
		"create account if not exists nihao admin_name 'admin' identified with '******'",
	},
	{
		"create account nihao admin_name 'admin' identified by '123' open comment 'new account'",
		"create account nihao admin_name 'admin' identified by '******' open comment 'new account'",
	},
	unchanged("create account nihao admin_name 'admin' identified by random password"),
	{"create account nihao admin_name 'admin' identified with '123'", "create account nihao admin_name 'admin' identified with '******'"},
	{"create account ? admin_name 'admin' identified with '123'", "create account ? admin_name 'admin' identified with '******'"},
	unchanged("create account nihao admin_name ? identified by ?"),
	unchanged("drop account if exists abc"),
	unchanged("drop account ?"),
	{
		"alter account if exists nihao admin_name 'admin' identified by '123' open comment 'new account'",
		"alter account if exists nihao admin_name 'admin' identified by '******' open comment 'new account'",
	},
	unchanged("alter account if exists nihao admin_name 'admin' identified by random password"),
	{"alter account if exists nihao admin_name 'admin' identified with '123'", "alter account if exists nihao admin_name 'admin' identified with '******'"},
	{
		"alter account nihao admin_name 'admin' identified by '123' open comment 'new account'",
		"alter account nihao admin_name 'admin' identified by '******' open comment 'new account'",
	},
	unchanged("alter account nihao admin_name 'admin' identified by random password"),
	{"alter account nihao admin_name 'admin' identified with '123'", "alter account nihao admin_name 'admin' identified with '******'"},
	unchanged("alter account ? admin_name ? identified with ?"),
	{
		"create user if not exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '111' default role def_role " +
			"password expire " +
			"comment 'new comment'",
		"create user if not exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' default role def_role " +
			"password expire " +
			"comment 'new comment'",
	},
	{
		"create user if not exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '111' default role de_role " +
			"lock " +
			"attribute 'new attribute'",
		"create user if not exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' default role de_role " +
			"lock " +
			"attribute 'new attribute'",
	},
	{
		"create user if not exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '111', " +
			"abc4 identified by random password, " +
			"abc5 identified with '345' " +
			"default role de_role " +
			"attribute 'new attribute'",
		"create user if not exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******', " +
			"abc4 identified by random password, " +
			"abc5 identified with '******' " +
			"default role de_role " +
			"attribute 'new attribute'",
	},
	{
		"create user if not exists abc1 identified by '111' " +
			"default role de_role " +
			"comment 'new comment'",
		"create user if not exists abc1 identified by '******' " +
			"default role de_role " +
			"comment 'new comment'",
	},
	{
		"create user if not exists abc1 identified by '111' " +
			"default role de_role",
		"create user if not exists abc1 identified by '******' " +
			"default role de_role",
	},
	{
		"create user if not exists abc1 identified by '123' " +
			"default role de_role",
		"create user if not exists abc1 identified by '******' " +
			"default role de_role",
	},
	{"create user abc1 identified by '123' " +
		"default role de_role", "create user abc1 identified by '******' " +
		"default role de_role"},
	{"create user abc1 identified by '111' " +
		"default role de_role", "create user abc1 identified by '******' " +
		"default role de_role"},
	{"create user abc1 identified by 'a111'", "create user abc1 identified by '******'"},
	unchanged("drop user if exists abc1, abc2, abc3"),
	unchanged("drop user abc1, abc2, abc3"),
	unchanged("drop user abc1"),
	{
		"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' " +
			"default role de_role " +
			"lock " +
			"comment 'new comment'",
		"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' " +
			"default role de_role " +
			"lock " +
			"comment 'new comment'",
	},
	{
		"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' " +
			"default role de_role " +
			"unlock " +
			"comment 'new comment'",
		"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' " +
			"default role de_role " +
			"unlock " +
			"comment 'new comment'",
	},
	{
		"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' " +
			"default role de_role " +
			"password expire " +
			"attribute 'new attribute'",
		"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' " +
			"default role de_role " +
			"password expire " +
			"attribute 'new attribute'",
	},
	{
		"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123' " +
			"attribute 'new attribute'",
		"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******' " +
			"attribute 'new attribute'",
	},
	{
		"alter user if exists abc1 identified by '123', abc2 identified by '234', abc3 identified by '123'",
		"alter user if exists abc1 identified by '******', abc2 identified by '******', abc3 identified by '******'",
	},
	{
		"alter user if exists abc1 identified by '123', abc2 identified with '234', abc3 identified with 'SSL'",
		"alter user if exists abc1 identified by '******', abc2 identified with '******', abc3 identified with '******'",
	},
	{"alter user if exists abc1 identified by '123'", "alter user if exists abc1 identified by '******'"},
	{"alter user abc1 identified by '123'", "alter user abc1 identified by '******'"},
	unchanged("create role if not exists role1, role2, role2"),
	unchanged("create role role1"),
	unchanged("drop role if exists role1, role2, role2"),
	unchanged("drop role if exists role1"),
	unchanged("drop role role1"),
	unchanged("alter role role1 rename to role2"),
	unchanged("alter role if exists role1 rename to role2"),
	{"alter role 'role1' rename to 'role2'", "alter role role1 rename to role2"},
	{
		`alter role role_name add rule "SELECT * FROM db1.tbl1 WHERE age > 28" on table db1.tbl1`,
		"alter role role_name add rule 'SELECT * FROM db1.tbl1 WHERE age > 28' on table db1.tbl1",
	},
	unchanged(`alter role role_name drop rule on table db1.tbl1`),
	unchanged("show rules on role role_name"),
	unchanged("grant all, all(a, b) on table *.* to u1, u2 with grant option"),
	unchanged("grant all, all(a, b) on table db.a to u1, u2 with grant option"),
	unchanged("grant all, all(a, b) on table db.* to u1, u2 with grant option"),
	unchanged("grant all, all(a, b) on database * to u1, u2 with grant option"),
	unchanged("grant all, all(a, b) on table db1.* to u1, u2 with grant option"),
	unchanged("grant all, all(a, b) on table db1.tb1 to u1, u2 with grant option"),
	unchanged("grant all, all(a, b) on table tb1 to u1, u2 with grant option"),
	unchanged("grant r1, r2 to u1, u2, r3 with grant option"),
	unchanged("grant r1, r2 to u1, u2, r3"),
	unchanged("grant r1, r2 to u1@h1, u2@h2, r3"),
	{
		"revoke if exists all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.A from u1, u2",
		"revoke if exists all, all(a, b), create(a, b), select(a, b), super(a, b, c) on table db.a from u1, u2",
	},
	unchanged("revoke if exists r1, r2, r3 from u1, u2, u3"),
	unchanged("revoke if exists super(a, b, c) on procedure db.func from h3"),
	{"revoke if exists all on table db.A from u1, u2", "revoke if exists all on table db.a from u1, u2"},
	unchanged("revoke if exists all on table db.a from u1"),
	unchanged("set role r1"),
	unchanged("set secondary role all"),
	unchanged("set secondary role none"),
	{`select json_extract('{"a":1,"b":2}', '$.b')`, `select json_extract({"a":1,"b":2}, $.b)`},
	{`select json_extract(a, '$.b') from t`, `select json_extract(a, $.b) from t`},
	{`select JSON_OBJECT('key', 'value') -> '$.key' AS result1`, `select json_extract(JSON_OBJECT(key, value), $.key) as result1`},
	{`select a -> '$.b' from t`, `select json_extract(a, $.b) from t`},
	{`select JSON_OBJECT('key', 'value') ->> '$.key' AS result1`, `select json_unquote(json_extract(JSON_OBJECT(key, value), $.key)) as result1`},
	{`select a ->> '$.b' from t`, `select json_unquote(json_extract(a, $.b)) from t`},
	unchanged(`create table t1 (a int, b uuid)`),
	unchanged(`create table t2 (a uuid primary key, b varchar(10))`),
	unchanged(`create table t3 (a int, b uuid, primary key idx (a, b))`),
	{`DO SLEEP(5)`, `do SLEEP(5)`},
	{`DECLARE a, b INT`, `declare a b int default null`},
	{`DECLARE a, b INT DEFAULT 1`, `declare a b int default 1`},
	unchanged("grant truncate on table *.* to r1"),
	unchanged("grant reference on table *.* to r1"),
	{`VALUES ROW(1,-2,3), ROW(5,7,9), ROW(4,6,8)`, `values row(1, -2, 3), row(5, 7, 9), row(4, 6, 8)`},
	{`VALUES ROW(5,7,9), ROW(1,2,3), ROW(9,10,11) ORDER BY column_1`, `values row(5, 7, 9), row(1, 2, 3), row(9, 10, 11) order by column_1`},
	{`VALUES ROW(5,7,9), ROW(1,2,3), ROW(9,10,11) ORDER BY column_1 LIMIT 2`, `values row(5, 7, 9), row(1, 2, 3), row(9, 10, 11) order by column_1 limit 2`},
	{`select * from unnest("a") as f`, `select * from unnest(a) as f`},
	{`select * from unnest("a", "b") as f`, `select * from unnest(a, b) as f`},
	{`select * from unnest("a", "b", true) as f`, `select * from unnest(a, b, true) as f`},
	{`select * from unnest("a")`, `select * from unnest(a)`},
	{`select * from unnest("a", "b")`, `select * from unnest(a, b)`},
	{`select * from unnest("a", "b", true)`, `select * from unnest(a, b, true)`},
	unchanged(`select * from unnest(t.a)`),
	{`select * from unnest(t.a, "$.b")`, `select * from unnest(t.a, $.b)`},
	{`select * from unnest(t.a, "$.b", true)`, `select * from unnest(t.a, $.b, true)`},
	unchanged(`select * from unnest(t.a) as f`),
	{`select * from unnest(t.a, "$.b") as f`, `select * from unnest(t.a, $.b) as f`},
	{`select * from unnest(t.a, "$.b", true) as f`, `select * from unnest(t.a, $.b, true) as f`},
	{`select * from generate_series('1', '10', '1')`, `select * from generate_series(1, 10, 1)`},
	{`select * from generate_series('1', '10', '1') g`, `select * from generate_series(1, 10, 1) as g`},
	unchanged(`select * from generate_series(1, 10, 1)`),
	unchanged(`select * from generate_series(1, 10, 1) as g`),
	unchanged(`create table t1 (a int low_cardinality, b int not null low_cardinality)`),
	{`select mo_show_visible_bin('a',0) as m`, `select mo_show_visible_bin(a, 0) as m`},
	// https://dev.mysql.com/doc/refman/8.0/en/window-functions-usage.html
	unchanged(`select avg(a) over () from t1`),
	unchanged(`select avg(a) over (partition by col1, col2) from t1`),
	unchanged(`select avg(a) over (partition by col1, col2 order by col3 desc) from t1`),
	// https://dev.mysql.com/doc/refman/8.0/en/window-functions-frames.html
	unchanged(`select count(a) over (partition by col1, col2 order by col3 desc rows 1 preceding) from t1`),
	unchanged(`select sum(a) over (partition by col1, col2 order by col3 desc rows between 1 preceding and 20 following) from t1`),
	unchanged(`select count(a) over (partition by col1, col2 order by col3 desc range unbounded preceding) from t1`),
	unchanged("alter account if exists abc"),
	{
		"alter account if exists abc admin_name 'root' identified by '111' open comment 'str'",
		"alter account if exists abc admin_name 'root' identified by '******' open comment 'str'",
	},
	unchanged("alter account if exists abc open comment 'str'"),
	unchanged("alter account if exists abc comment 'str'"),
	unchanged("alter account if exists abc open"),
	unchanged("alter account if exists abc restricted"),
	{"alter account if exists abc admin_name 'root' identified by '111' open", "alter account if exists abc admin_name 'root' identified by '******' open"},
	{
		"alter account if exists abc admin_name 'root' identified by '111' comment 'str'",
		"alter account if exists abc admin_name 'root' identified by '******' comment 'str'",
	},
	unchanged(`create cluster table a (a int)`),
	unchanged(`insert into a values (1, 2), (1, 2)`),
	unchanged(`insert into a select a, b from a`),
	unchanged(`insert into a (a, b) values (1, 2), (1, 2)`),
	{`insert into a () values (1, 2), (1, 2)`, `insert into a values (1, 2), (1, 2)`},
	unchanged(`insert into a (a, b) select a, b from a`),
	{`insert into a set a = b, b = b + 1`, `insert into a (a, b) values (b, b + 1)`},
	unchanged(`create function helloworld () returns int language sql as 'select id from test_table limit 1'`),
	unchanged(`create function twosum (x int, y int) returns int language sql as 'select $1 + $2'`),
	unchanged(`create function charat (x int) returns char language sql as 'select $1'`),
	unchanged(`create function charat (x int default 15) returns char language sql as 'select $1'`),
	unchanged(`create function t.increment (x float) returns float language sql as 'select $1 + 1'`),
	unchanged(`drop function helloworld ()`),
	unchanged(`drop function charat (int)`),
	unchanged(`drop function twosum (int, int)`),
	unchanged(`drop function t.increment (float)`),
	{`create extension python as strutil file 'stringutils.whl'`, `create extension python as strutil file stringutils.whl`},
	unchanged(`load strutil`),
	unchanged(`select * from (values row(1, 2), row(3, 3)) as a`),
	unchanged(`select t1.* from (values row(1, 1), row(3, 3)) as a(c1, c2) inner join t1 on a.c1 = t1.b`),
	{
		"modump query_result '0adaxg' into '/Users/tmp/test'",
		"modump query_result 0adaxg into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		`modump query_result "queryId" into '/Users/tmp/test' FIELDS TERMINATED BY ','`,
		"modump query_result queryId into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		"modump query_result 'abcx' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'",
		"modump query_result abcx into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		"modump query_result '098e32' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'TRUE'",
		"modump query_result 098e32 into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header true",
	},
	{
		"modump query_result '09eqr' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE'",
		"modump query_result 09eqr into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false",
	},
	{
		"modump query_result 'd097i7' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100",
		"modump query_result d097i7 into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400",
	},
	{
		"modump query_result '09eqrteq' into '/Users/tmp/test' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' header 'FALSE' MAX_FILE_SIZE 100 FORCE_QUOTE (a, b)",
		"modump query_result 09eqrteq into /Users/tmp/test fields terminated by , enclosed by \" lines terminated by \n header false max_file_size 102400 force_quote a, b",
	},
	unchanged("show accounts"),
	{"show accounts like '%dafgda_'", "show accounts like %dafgda_"},
	{"create table test (`col` varchar(255) DEFAULT b'0')", "create table test (col varchar(255) default 0b0)"},
	unchanged("select trim(a)"),
	unchanged("select trim(a from a)"),
	unchanged("select trim(leading a from b)"),
	unchanged("select trim(trailing b from a)"),
	unchanged("select trim(both a from b) from t"),
	{"LOCK TABLES t READ", "Lock Tables t READ"},
	{"LOCK TABLES t READ LOCAL", "Lock Tables t READ LOCAL"},
	{"LOCK TABLES t WRITE", "Lock Tables t WRITE"},
	{"LOCK TABLES t LOW_PRIORITY WRITE", "Lock Tables t LOW_PRIORITY WRITE"},
	{"LOCK TABLES t LOW_PRIORITY WRITE, t1 READ, t2 WRITE", "Lock Tables t LOW_PRIORITY WRITE, t1 READ, t2 WRITE"},
	{"UNLOCK TABLES", "UnLock Tables"},
	unchanged("create sequence s as smallint unsigned increment by 1 minvalue -100 maxvalue 100 start with -90 cycle"),
	{"ALTER SEQUENCE my_sequence START WITH 100;", "alter sequence my_sequence start with 100 "},
	{"ALTER SEQUENCE my_sequence INCREMENT BY 5;", "alter sequence my_sequence increment by 5 "},
	{"ALTER SEQUENCE my_sequence MINVALUE 1 MAXVALUE 1000;", "alter sequence my_sequence minvalue 1 maxvalue 1000 "},
	{"ALTER SEQUENCE my_sequence CYCLE;", "alter sequence my_sequence cycle"},
	unchanged("alter table t1 modify column b int"),
	{"alter table t1 modify column b VARCHAR(20) first", "alter table t1 modify column b varchar(20) first"},
	{"alter table t1 modify column b VARCHAR(20) after a", "alter table t1 modify column b varchar(20) after a"},
	{"alter table t1 modify b VARCHAR(20) after a", "alter table t1 modify column b varchar(20) after a"},
	unchanged("alter table t1 change column a b int"),
	unchanged("alter table t1 change column a b int first"),
	{"alter table t1 change a x varchar(20) after b", "alter table t1 change column a x varchar(20) after b"},
	unchanged("alter table t1 change column a x varchar(20) after b"),
	unchanged("alter table emp rename column deptno to deptid"),
	{"alter table t1 alter a set default 100", "alter table t1 alter column a set default 100"},
	unchanged("alter table t1 alter column a drop default"),
	unchanged("alter table t1 alter column b set visible"),
	{"alter table t1 order by a ASC, b DESC", "alter table t1 order by a asc, b desc"},
	{"alter table t1 order by a, b DESC", "alter table t1 order by a, b desc"},
	unchanged("alter table tbl1 drop column col1"),
	unchanged("alter table tbl1 drop column col1, drop column col2"),
	unchanged("alter table tbl1 drop index idx_name"),
	unchanged("alter table tbl1 drop index idx_name, drop key idx_name, drop column col1, drop primary key, comment = 'aa'"),
	unchanged("alter table tbl1 drop key idx_name"),
	unchanged("alter table tbl1 drop primary key"),
	unchanged("alter table tbl1 drop foreign key fk_name"),
	unchanged("alter table tbl1 add foreign key sdf (a, b) references b(a asc, b desc)"),
	{"alter table tbl1 checksum = 0, COMMENT = 'asdf'", "alter table tbl1 checksum = 0, comment = 'asdf'"},
	unchanged("alter table t1 alter index c visible"),
	unchanged("alter table t1 alter index c invisible"),
	unchanged("alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 unique key (col3)"),
	{"alter table t1 add constraint unique key (col3, col4)", "alter table t1 add unique key (col3, col4)"},
	{"alter table t1 add constraint unique key zxxxxxx (col3, col4)", "alter table t1 add unique key zxxxxxx (col3, col4)"},
	unchanged("alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 unique key zxxxxx (col3)"),
	unchanged("alter table t1 add constraint fk_6dotkott2kjsp8vw4d0m25fb7 foreign key fk1 (col4) references dept(deptno)"),
	unchanged("alter table t1 add constraint fk_6dotkott2kjsp8vw4d0m25fb7 foreign key (col4) references dept(deptno)"),
	{"alter table t1 add constraint foreign key fk1 (col4) references dept(deptno)", "alter table t1 add foreign key fk1 (col4) references dept(deptno)"},
	{"alter table t1 add constraint foreign key (col4) references dept(deptno)", "alter table t1 add foreign key (col4) references dept(deptno)"},
	unchanged("alter table t1 add constraint pk primary key pk1 (col1, col4)"),
	unchanged("alter table t1 add constraint pk primary key (col4)"),
	unchanged("alter table t1 add constraint pk primary key (col1, col4)"),
	unchanged("alter table t1 add primary key (col1, col4)"),
	unchanged("alter table t1 add primary key pk1 (col1, col4)"),
	{"alter table t1 comment 'abc'", "alter table t1 comment = 'abc'"},
	unchanged("alter table t1 rename to t2"),
	unchanged("alter table t1 add column a int, add column b int"),
	unchanged("alter table t1 drop column a, drop column b"),
	{
		"ALTER TABLE employees ADD PARTITION (PARTITION p05 VALUES LESS THAN (500001))",
		"alter table employees add partition (partition p05 values less than (500001))",
	},
	unchanged("alter table t add partition (partition p4 values in (7), partition p5 values in (8, 9))"),
	{"ALTER TABLE t1 DROP PARTITION p1", "alter table t1 drop partition p1"},
	{"ALTER TABLE t1 DROP PARTITION p0, p1", "alter table t1 drop partition p0, p1"},
	{"ALTER TABLE t1 TRUNCATE PARTITION p0", "alter table t1 truncate partition p0"},
	{"ALTER TABLE t1 TRUNCATE PARTITION p0, p3", "alter table t1 truncate partition p0, p3"},
	{"ALTER TABLE t1 TRUNCATE PARTITION ALL", "alter table t1 truncate partition all"},
	{
		"ALTER TABLE titles partition by range (to_days(from_date)) (partition p01 values less than (to_days('1985-12-31')), partition p02 values less than (to_days('1986-12-31')), partition p03 values less than (to_days('1987-12-31')))",
		"alter table titles partition by range (to_days(from_date)) (partition p01 values less than (to_days(1985-12-31)), partition p02 values less than (to_days(1986-12-31)), partition p03 values less than (to_days(1987-12-31)))",
	},
	{"Alter table nation rename to nations", "alter table nation rename to nations"},
	{"Rename table nation to nations", "rename table nation rename to nations"},
	{
		"rename table rename_table_01 to rename01,rename_table_02 to rename02,rename_table_03 to rename03,rename_table_04 to rename04,rename_table_05 to rename05",
		"rename table rename_table_01 rename to rename01, rename_table_02 rename to rename02, rename_table_03 rename to rename03, rename_table_04 rename to rename04, rename_table_05 rename to rename05",
	},
	{
		"create table pt2 (id int, date_column date) partition by range (year(date_column)) (partition p1 values less than (2010) comment 'p1 comment', partition p2 values less than maxvalue comment 'p3 comment')",
		"create table pt2 (id int, date_column date) partition by range (year(date_column)) (partition p1 values less than (2010) comment = 'p1 comment', partition p2 values less than (MAXVALUE) comment = 'p3 comment')",
	},
	unchanged("create publication pub1 database db1 account all"),
	unchanged("create publication pub1 database db1 account acc0"),
	unchanged("create publication pub1 database db1 account acc0, acc1"),
	unchanged("create publication pub1 database db1 account acc0, acc1, acc2 comment 'test'"),
	unchanged("create publication pub1 database db1 account all comment 'test'"),
	unchanged("create publication pub1 database db1 table t1 account all"),
	unchanged("create publication pub1 database db1 table t1 account acc0"),
	unchanged("create publication pub1 database db1 table t1 account acc0, acc1"),
	unchanged("create publication pub1 database db1 table t1 account acc0, acc1, acc2 comment 'test'"),
	unchanged("create publication pub1 database db1 table t1 account all comment 'test'"),
	{"create publication pub1 database db1 table t1,t2 account all comment 'test'", "create publication pub1 database db1 table t1, t2 account all comment 'test'"},
	unchanged("create publication pub1 database * account all"),
	unchanged("create publication pub1 database * account acc0, acc1 comment 'account level publication'"),
	{"CREATE STAGE my_ext_stage URL='s3://load/files/'", "create stage my_ext_stage url='s3://load/files/'"},
	{
		"CREATE STAGE my_ext_stage1 URL='s3://load/files/' CREDENTIALS={'AWS_KEY_ID'='1a2b3c' ,'AWS_SECRET_KEY'='4x5y6z'};",
		"create stage my_ext_stage1 url='s3://load/files/' crentiasl={'AWS_KEY_ID'='1a2b3c','AWS_SECRET_KEY'='4x5y6z'}",
	},
	{
		"CREATE STAGE my_ext_stage1 URL='s3://load/files/' CREDENTIALS={'AWS_KEY_ID'='1a2b3c', 'AWS_SECRET_KEY'='4x5y6z'} ENABLE = TRUE;",
		"create stage my_ext_stage1 url='s3://load/files/' crentiasl={'AWS_KEY_ID'='1a2b3c','AWS_SECRET_KEY'='4x5y6z'} enabled",
	},
	{"DROP STAGE my_ext_stage1", "drop stage my_ext_stage1"},
	{"DROP STAGE if exists my_ext_stage1", "drop stage if not exists my_ext_stage1"},
	{"REMOVE FILES FROM STAGE IF EXISTS 'stage://mystage/data_*.csv'", "remove files from stage if exists 'stage://mystage/data_*.csv'"},
	{"ALTER STAGE my_ext_stage SET URL='s3://loading/files/new/'", "alter stage my_ext_stage set  url='s3://loading/files/new/'"},
	{
		"ALTER STAGE my_ext_stage SET CREDENTIALS={'AWS_KEY_ID'='1a2b3c' ,'AWS_SECRET_KEY'='4x5y6z'};",
		"alter stage my_ext_stage set  crentiasl={'AWS_KEY_ID'='1a2b3c','AWS_SECRET_KEY'='4x5y6z'}",
	},
	{"SHOW STAGES LIKE 'my_stage'", "show stages like my_stage"},
	unchanged("create database db1 from acc0 publication pub1"),
	unchanged("create table t1 from acc0 publication pub1"),
	unchanged("create temporary table t1 from acc0 publication pub1"),
	unchanged("create table if not exists t1 from acc0 publication pub1"),
	unchanged("create temporary table if not exists t1 from acc0 publication pub1"),
	unchanged("drop publication pub1"),
	unchanged("drop publication if exists pub1"),
	unchanged("alter publication pub1 account all"),
	unchanged("alter publication pub1 account acc0"),
	unchanged("alter publication pub1 account acc0, acc1"),
	unchanged("alter publication pub1 account add acc0"),
	unchanged("alter publication pub1 account add acc0 database db1"),
	{"alter publication pub1 account acc0 database db1 table t1,t2", "alter publication pub1 account acc0 database db1 table t1, t2"},
	unchanged("create snapshot cluster_sp for cluster"),
	unchanged("create snapshot snapshot_01 for account account_01"),
	unchanged("create snapshot snapshot_01 for database db1"),
	{"create snapshot snapshot_01 for table db1 t1", "create snapshot snapshot_01 for table db1.t1"},
	{"select * from t1 {as of timestamp '2019-01-01 00:00:00'}", "select * from t1{as of timestamp 2019-01-01 00:00:00}"},
	{"create table t1 as select * from t2 {as of timestamp '2019-01-01 00:00:00'}", "create table t1 as select * from t2{as of timestamp 2019-01-01 00:00:00}"},
	{`restore cluster{snapshot="snapshot_01"}`, "restore cluster{snapshot=snapshot_01}"},
	{"restore account account_01{snapshot=\"snapshot_01\"}", "restore account account_01{snapshot=snapshot_01}"},
	{"restore database account_01.db1{snapshot='snapshot_01'}", "restore database account_01.db1{snapshot=snapshot_01}"},
	{"restore database account_01.db1{snapshot=\"snapshot_01\"}", "restore database account_01.db1{snapshot=snapshot_01}"},
	{
		"restore database account_01.db1{snapshot=\"snapshot_01\"} to account account_02",
		"restore database account_01.db1{snapshot=snapshot_01} to account account_02",
	},
	{"restore table account_01.db1.t1{snapshot=\"snapshot_01\"}", "restore table account_01.db1.t1{snapshot=snapshot_01}"},
	{"restore account account_01{snapshot=\"snapshot_01\"} to account account_02", "restore account account_01{snapshot=snapshot_01} to account account_02"},
	unchanged(`create cdc test_create_task 'mysql://dump:111@127.0.0.1:6001' 'mysql' 'mysql://root:123456@127.0.0.1:3306' 'a,b' { "StartTS"='',"EndTS"='',"NoFull"='false',"FullConcurrency"='16',"IncrementalConcurrency"='16',"ConfigFile"='',"FullTaskRetry"='',"IncrementalTaskRetry"='',"FullDDLRetry"='0',"FullDMLRetry"='0',"IncrementalDDLRetry"='0',"IncrementalDMLRetry"='0'}`),
	unchanged(`show cdc all;`),
	{`show cdc;`, `show cdc all;`},
	unchanged(`show cdc task t1;`),
	unchanged(`drop cdc all;`),
	unchanged(`drop cdc task t1;`),
	unchanged(`drop cdc task internal;`),
	{`drop cdc t1;`, `drop cdc task t1;`},
	{`drop cdc internal;`, `drop cdc task internal;`},
	{`drop cdc if exists t1;`, `drop cdc if exists task t1;`},
	unchanged(`pause cdc all;`),
	unchanged(`pause cdc task t1;`),
	unchanged(`resume cdc task t1;`),
	unchanged(`resume cdc task t1 'restart';`),
	unchanged("alter publication pub1 account add acc0, acc1"),
	unchanged("alter publication pub1 account drop acc0"),
	unchanged("alter publication if exists pub1 account drop acc0, acc1"),
	unchanged("alter publication pub1 account drop acc1 comment 'test'"),
	unchanged("alter publication if exists pub1 account acc1 comment 'test'"),
	unchanged("show create publication pub1"),
	unchanged("show publications"),
	unchanged("show subscriptions"),
	unchanged("show subscriptions all"),
	{"show subscriptions all like '%pub'", "show subscriptions all like %pub"},
	{"insert into tbl values ($$this is a dollar-quoted string$$)", "insert into tbl values (this is a dollar-quoted string)"},
	{"select $tag$this is a dollar-quoted string$tag$", "select this is a dollar-quoted string"},
	{"select $1 + $q$\\n\\t\\r\\b\\0\\_\\%\\\\$q$", "select $1 + \\\\n\\\\t\\\\r\\\\b\\\\0\\_\\%\\\\\\\\"},
	{"show table_size from test", "show table size from test"},
	{"show table_size from mo_role from mo_catalog", "show table size from mo_role from mo_catalog"},
	unchanged("show roles"),
	{"show roles like '%dafgda_'", "show roles like %dafgda_"},
	{"create procedure test1 (in param1 int) 'test test'", "create procedure test1 (in param1 int) language 'sql' 'test test'"},
	{
		"create procedure test2 (param1 int, inout param2 char(5)) 'test test'",
		"create procedure test2 (in param1 int, inout param2 char(5)) language 'sql' 'test test'",
	},
	unchanged("drop procedure test1"),
	unchanged("call test1()"),
	unchanged("call test1(@session, @increment)"),
	unchanged("select cast(123 as binary)"),
	{"select BINARY 124", "select BINARY(124)"},
	{"set transaction isolation level read committed;", "set transaction isolation level read committed"},
	{
		"set global transaction isolation level read committed , read write , isolation level read committed , read only;",
		"set global transaction isolation level read committed , read write , isolation level read committed , read only",
	},
	{
		"set session transaction isolation level read committed , read write , isolation level read committed , read only;",
		"set session transaction isolation level read committed , read write , isolation level read committed , read only",
	},
	{
		"set session transaction isolation level read committed , isolation level read uncommitted , isolation level repeatable read , isolation level serializable;",
		"set session transaction isolation level read committed , isolation level read uncommitted , isolation level repeatable read , isolation level serializable",
	},
	{"create table t1(a int) STORAGE DISK;", "create table t1 (a int) tablespace =  STORAGE DISK"},
	{"create table t1 (a int) STORAGE DISK;", "create table t1 (a int) tablespace =  STORAGE DISK"},
	unchanged("create table t1 (a numeric(10, 2))"),
	unchanged("create table t1 (a mediumint)"),
	{"drop schema if exists ssb", "drop database if exists ssb"},
	{"drop table if exists ssb RESTRICT", "drop table if exists ssb"},
	{"drop table if exists ssb CASCADE", "drop table if exists ssb"},
	unchanged("create table t1 (a int) AUTOEXTEND_SIZE = 10"),
	{"create table t1 (a int) ENGINE_ATTRIBUTE = 'abc'", "create table t1 (a int) ENGINE_ATTRIBUTE = abc"},
	unchanged("create table t1 (a int) INSERT_METHOD = NO"),
	unchanged("create table t1 (a int) INSERT_METHOD = FIRST"),
	unchanged("create table t1 (a int) INSERT_METHOD = LAST"),
	unchanged("create table t1 (a int) START TRANSACTION"),
	{"create table t1 (a int) SECONDARY_ENGINE_ATTRIBUTE = 'abc'", "create table t1 (a int) SECONDARY_ENGINE_ATTRIBUTE = abc"},
	{"create table /*! if not exists */ t1 (a int)", "create table if not exists t1 (a int)"},
	{"create table /*!50100 if not exists */ t1 (a int)", "create table if not exists t1 (a int)"},
	{"create table /*!50100 if not exists */ t1 (a int) /*!AUTOEXTEND_SIZE = 10*/", "create table if not exists t1 (a int) AUTOEXTEND_SIZE = 10"},
	{"/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */", "set OLD_CHARACTER_SET_CLIENT = @@character_set_client"},
	{
		"SET @@GLOBAL.GTID_PURGED=/*!80000 '+'*/ '65c4c218-d343-11eb-8106-525400f4f901:1-769275'",
		"set global gtid_purged = 65c4c218-d343-11eb-8106-525400f4f901:1-769275",
	},
	{" /*!40103 SET TIME_ZONE='+00:00' */", "set time_zone = +00:00"},
	{"/*!40103 SET @OLD_TIME_ZONE=@@TIME_ZONE */", "set OLD_TIME_ZONE = @@time_zone"},
	{"/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */", "set OLD_SQL_MODE = @@sql_mode, sql_mode = NO_AUTO_VALUE_ON_ZERO"},
	{"/*!40111 SET @OLD_SQL_NOTES=@@SQL_NOTES, SQL_NOTES=0 */;", "set OLD_SQL_NOTES = @@sql_notes, sql_notes = 0"},
	{"SELECT /*+ RESOURCE_GROUP(resouce_group_name) */ * from table_name;", "select * from table_name"},
	{"SELECT /*+ qb_name(viewSub, v@sel_1 . @sel_2) use_index(e3@viewSub, idx) hash_agg(viewSub) */ * FROM v;", "select * from v"},
	{
		"SELECT * FROM t1 dt WHERE EXISTS( WITH RECURSIVE qn AS (SELECT a AS b UNION ALL SELECT b+1 FROM qn WHERE b=0 or b = 1) SELECT * FROM qn dtqn1 where exists (select /*+ NO_DECORRELATE() */ b from qn where dtqn1.b+1))",
		"select * from t1 as dt where exists (with recursive qn as (select a as b union all select b + 1 from qn where b = 0 or b = 1) select * from qn as dtqn1 where exists (select b from qn where dtqn1.b + 1))",
	},
	{"select /*+use_index(tmp1, code)*/ * from tmp1 where code > 1", "select * from tmp1 where code > 1"},
	{
		"explain analyze select /*+ HASH_JOIN(t1, t2) */ t1.k from t t1, t t2 where t1.v = t2.v+1",
		"explain (analyze) select t1.k from t as t1 cross join t as t2 where t1.v = t2.v + 1",
	},
	{
		"prepare stmt from 'select /*+ inl_join(t2) */ * from t t1 join t t2 on t1.a = t2.a and t1.c = t2.c where t2.a = 1 or t2.b = 1;';",
		"prepare stmt from select /*+ inl_join(t2) */ * from t t1 join t t2 on t1.a = t2.a and t1.c = t2.c where t2.a = 1 or t2.b = 1;",
	},
	{
		"CREATE DATABASE /*!32312 IF NOT EXISTS*/ `ucl360_demo_v3` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */ /*!80016 DEFAULT ENCRYPTION='N' */;",
		"create database if not exists ucl360_demo_v3 default character set utf8mb4 collate utf8mb4_0900_ai_ci encryption N",
	},
	unchanged("alter table t1 algorithm = DEFAULT"),
	unchanged("alter table t1 algorithm = INSTANT"),
	unchanged("alter table t1 algorithm = INPLACE"),
	unchanged("alter table t1 algorithm = COPY"),
	{"alter table t1 default CHARACTER SET = a COLLATE = b", "alter table t1 charset = a"},
	{"alter table t1 CONVERT TO CHARACTER SET a COLLATE b", "alter table t1 charset = a"},
	{"alter table t1 DISABLE KEYS", "alter table t1 charset = DISABLE"},
	{"alter table t1 ENABLE KEYS", "alter table t1 charset = ENABLE"},
	{"alter table t1 DISCARD TABLESPACE", "alter table t1 charset = DISCARD"},
	{"alter table t1 IMPORT TABLESPACE", "alter table t1 charset = IMPORT"},
	{"alter table t1 FORCE", "alter table t1 charset = FORCE"},
	{"alter table t1 LOCK = DEFAULT", "alter table t1 lock = DEFAULT"},
	{"alter table t1 LOCK = NONE", "alter table t1 lock = NONE"},
	{"alter table t1 LOCK = SHARED", "alter table t1 lock = SHARED"},
	{"alter table t1 LOCK = EXCLUSIVE", "alter table t1 lock = EXCLUSIVE"},
	{"alter table t1 WITHOUT VALIDATION", "alter table t1 charset = WITHOUT"},
	{"alter table t1 WITH VALIDATION", "alter table t1 charset = WITH"},
	{"alter table t1 alter CHECK a ENFORCED", "alter table t1 alter CHECK a enforced"},
	{"alter table t1 alter CONSTRAINT a NOT ENFORCED", "alter table t1 alter CONSTRAINT a not enforced"},
	{"create SQL SECURITY DEFINER VIEW t2 as select * from t1", "create view t2 as select * from t1"},
	{"create SQL SECURITY INVOKER VIEW t2 as select * from t1", "create view t2 as select * from t1"},
	{"create VIEW t2 as select * from t1 WITH CASCADED CHECK OPTION", "create view t2 as select * from t1"},
	{"create VIEW t2 as select * from t1 WITH LOCAL CHECK OPTION", "create view t2 as select * from t1"},
	{"insert into t1 values(_binary 0x123)", "insert into t1 values (0x123)"},
	{"backup '123' filesystem '/home/abc' parallelism '1'", "backup 123 filesystem /home/abc parallelism 1"},
	{"backup '125' filesystem '/tmp/backup' parallelism '1';", "backup 125 filesystem /tmp/backup parallelism 1"},
	{
		"backup '123' s3option {\"bucket\"='dan-test1', \"filepath\"='ex_table_dan_gzip.gz',\"role_arn\"='arn:aws:iam::468413122987:role/dev-cross-s3', \"external_id\"='5404f91c_4e59_4898_85b3', \"compression\"='auto'}",
		"backup 123 s3option {'bucket'='dan-test1', 'filepath'='ex_table_dan_gzip.gz', 'role_arn'='arn:aws:iam::468413122987:role/dev-cross-s3', 'external_id'='5404f91c_4e59_4898_85b3', 'compression'='auto'}",
	},
	{
		"backup '123' s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
		"backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'}",
	},
	{
		`backup '123' s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'}`,
		`backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'}`,
	},
	{
		"backup '123' filesystem '/home/abc' parallelism '1' type 'incremental' timestamp 'xxxxx-xxxxx'",
		"backup 123 filesystem /home/abc parallelism 1 backuptype incremental backupts xxxxx-xxxxx",
	},
	{
		"backup '125' filesystem '/tmp/backup' parallelism '1' type 'incremental' timestamp 'xxxxx-xxxxx';",
		"backup 125 filesystem /tmp/backup parallelism 1 backuptype incremental backupts xxxxx-xxxxx",
	},
	{
		"backup '123' s3option {\"bucket\"='dan-test1', \"filepath\"='ex_table_dan_gzip.gz',\"role_arn\"='arn:aws:iam::468413122987:role/dev-cross-s3', \"external_id\"='5404f91c_4e59_4898_85b3', \"compression\"='auto'} type 'incremental' timestamp 'xxxxx-xxxxx'",
		"backup 123 s3option {'bucket'='dan-test1', 'filepath'='ex_table_dan_gzip.gz', 'role_arn'='arn:aws:iam::468413122987:role/dev-cross-s3', 'external_id'='5404f91c_4e59_4898_85b3', 'compression'='auto'} backuptype incremental backupts xxxxx-xxxxx",
	},
	{
		"backup '123' s3option{'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='XXX', 'secret_access_key'='XXX', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} type 'incremental' timestamp 'xxxxx-xxxxx'",
		"backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='*.txt', 'region'='us-west-2'} backuptype incremental backupts xxxxx-xxxxx",
	},
	{
		`backup '123' s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'} type 'incremental' timestamp 'xxxxx-xxxxx'`,
		`backup 123 s3option {'endpoint'='s3.us-west-2.amazonaws.com', 'access_key_id'='******', 'secret_access_key'='******', 'bucket'='test', 'filepath'='jsonline/jsonline_object.jl', 'region'='us-west-2', 'compression'='none', 'format'='jsonline', 'jsondata'='object'} backuptype incremental backupts xxxxx-xxxxx`,
	},
	{
		"/*!50001 CREATE ALGORITHM=UNDEFINED *//*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER *//*!50001 VIEW `pga0010` AS select distinct `a`.`FACDIV` AS `FACDIV`,`a`.`BLDCD` AS `BLDCD`,`a`.`PRDCD` AS `PRDCD`,`a`.`PRDNAM` AS `PRDNAM`,`a`.`PRDLNG` AS `PRDLNG`,`a`.`PRDWID` AS `PRDWID`,`a`.`PRDGAG` AS `PRDGAG`,`a`.`AREA` AS `AREA`,`a`.`GLZTYP` AS `GLZTYP`,`a`.`TECTYP` AS `TECTYP`,`a`.`PRDCATE` AS `PRDCATE`,`a`.`PRCCD` AS `PRCCD`,`a`.`PRCDSC` AS `PRCDSC`,`a`.`GLSSTR` AS `GLSSTR`,`a`.`REMARK` AS `REMARK`,`a`.`USEYN` AS `USEYN`,`a`.`ISMES` AS `ISMES` from (select 'N' AS `ISMES`,`skim`.`bga0010`.`USEYN` AS `USEYN`,`skim`.`bga0010`.`FACDIV` AS `FACDIV`,`skim`.`bga0010`.`BLDCDFATHER` AS `BLDCD`,substring_index(`skim`.`bga0010`.`PRDCD`,'-',1) AS `PRDCD`,`skim`.`bga0010`.`PRDNAM` AS `PRDNAM`,`skim`.`bga0010`.`PRDLNG` AS `PRDLNG`,`skim`.`bga0010`.`PRDWID` AS `PRDWID`,`skim`.`bga0010`.`PRDGAG` AS `PRDGAG`,`skim`.`bga0010`.`AREA` AS `AREA`,`skim`.`bga0010`.`GLZTYP` AS `GLZTYP`,`skim`.`bga0010`.`TECTYP` AS `TECTYP`,`skim`.`bga0010`.`PRDCATE` AS `PRDCATE`,`skim`.`bga0010`.`MATCST` AS `MATCST`,`skim`.`bga0010`.`PRCCD` AS `PRCCD`,`skim`.`bga0010`.`PRCDSC` AS `PRCDSC`,`skim`.`bga0010`.`GLSSTR` AS `GLSSTR`,`skim`.`bga0010`.`REMARK` AS `REMARK` from `skim`.`bga0010` where ((`skim`.`bga0010`.`ISMES` = 'Y') and (`skim`.`bga0010`.`USEYN` = 'Y') and (not(substring_index(`skim`.`bga0010`.`PRDCD`,'-',1) in (select `skim`.`bga0010`.`PRDCD` from `skim`.`bga0010` where ((`skim`.`bga0010`.`ISMES` = 'N') and (`skim`.`bga0010`.`USEYN` = 'Y')))))) union all select `skim`.`bga0010`.`ISMES` AS `ISMES`,`skim`.`bga0010`.`USEYN` AS `USEYN`,`skim`.`bga0010`.`FACDIV` AS `FACDIV`,`skim`.`bga0010`.`BLDCD` AS `BLDCD`,`skim`.`bga0010`.`PRDCD` AS `PRDCD`,`skim`.`bga0010`.`PRDNAM` AS `PRDNAM`,`skim`.`bga0010`.`PRDLNG` AS `PRDLNG`,`skim`.`bga0010`.`PRDWID` AS `PRDWID`,`skim`.`bga0010`.`PRDGAG` AS `PRDGAG`,`skim`.`bga0010`.`AREA` AS `AREA`,`skim`.`bga0010`.`GLZTYP` AS `GLZTYP`,`skim`.`bga0010`.`TECTYP` AS `TECTYP`,`skim`.`bga0010`.`PRDCATE` AS `PRDCATE`,`skim`.`bga0010`.`MATCST` AS `MATCST`,`skim`.`bga0010`.`PRCCD` AS `PRCCD`,`skim`.`bga0010`.`PRCDSC` AS `PRCDSC`,`skim`.`bga0010`.`GLSSTR` AS `GLSSTR`,`skim`.`bga0010`.`REMARK` AS `REMARK` from `skim`.`bga0010` where ((`skim`.`bga0010`.`ISMES` = 'N') and (`skim`.`bga0010`.`USEYN` = 'Y'))) `a` order by `a`.`BLDCD` */;",
		"create view pga0010 as select distinct a.FACDIV as FACDIV, a.BLDCD as BLDCD, a.PRDCD as PRDCD, a.PRDNAM as PRDNAM, a.PRDLNG as PRDLNG, a.PRDWID as PRDWID, a.PRDGAG as PRDGAG, a.AREA as AREA, a.GLZTYP as GLZTYP, a.TECTYP as TECTYP, a.PRDCATE as PRDCATE, a.PRCCD as PRCCD, a.PRCDSC as PRCDSC, a.GLSSTR as GLSSTR, a.REMARK as REMARK, a.USEYN as USEYN, a.ISMES as ISMES from (select N as ISMES, skim.bga0010.USEYN as USEYN, skim.bga0010.FACDIV as FACDIV, skim.bga0010.BLDCDFATHER as BLDCD, substring_index(skim.bga0010.PRDCD, -, 1) as PRDCD, skim.bga0010.PRDNAM as PRDNAM, skim.bga0010.PRDLNG as PRDLNG, skim.bga0010.PRDWID as PRDWID, skim.bga0010.PRDGAG as PRDGAG, skim.bga0010.AREA as AREA, skim.bga0010.GLZTYP as GLZTYP, skim.bga0010.TECTYP as TECTYP, skim.bga0010.PRDCATE as PRDCATE, skim.bga0010.MATCST as MATCST, skim.bga0010.PRCCD as PRCCD, skim.bga0010.PRCDSC as PRCDSC, skim.bga0010.GLSSTR as GLSSTR, skim.bga0010.REMARK as REMARK from skim.bga0010 where ((skim.bga0010.ISMES = Y) and (skim.bga0010.USEYN = Y) and (not (substring_index(skim.bga0010.PRDCD, -, 1) in (select skim.bga0010.PRDCD from skim.bga0010 where ((skim.bga0010.ISMES = N) and (skim.bga0010.USEYN = Y)))))) union all select skim.bga0010.ISMES as ISMES, skim.bga0010.USEYN as USEYN, skim.bga0010.FACDIV as FACDIV, skim.bga0010.BLDCD as BLDCD, skim.bga0010.PRDCD as PRDCD, skim.bga0010.PRDNAM as PRDNAM, skim.bga0010.PRDLNG as PRDLNG, skim.bga0010.PRDWID as PRDWID, skim.bga0010.PRDGAG as PRDGAG, skim.bga0010.AREA as AREA, skim.bga0010.GLZTYP as GLZTYP, skim.bga0010.TECTYP as TECTYP, skim.bga0010.PRDCATE as PRDCATE, skim.bga0010.MATCST as MATCST, skim.bga0010.PRCCD as PRCCD, skim.bga0010.PRCDSC as PRCDSC, skim.bga0010.GLSSTR as GLSSTR, skim.bga0010.REMARK as REMARK from skim.bga0010 where ((skim.bga0010.ISMES = N) and (skim.bga0010.USEYN = Y))) as a order by a.BLDCD",
	},
	{
		"/*!50001 CREATE ALGORITHM=UNDEFINED *//*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER *//*!50001 VIEW `sale_employee` AS select `ct`.`ENTID` AS `ORGANIZATION_ID`,`cu`.`SYSUSERID` AS `SALE_EMPLOYEE_ID`,`cu`.`SYSUSERID` AS `EMPLOYEE_ID`,`cu`.`ACTIVED` AS `ISUSEABLE`,`cu`.`CREATOR` AS `CREATED_BY`,`cu`.`CREATETIME` AS `CREATION_DATE`,`cu`.`UPDATOR` AS `LAST_UPDATED_BY`,`cu`.`UPDATETIME` AS `LAST_UPDATE_DATE`,'' AS `ATTRIBUTE11`,'' AS `ATTRIBUTE21`,'' AS `ATTRIBUTE31`,0 AS `ATTRIBUTE41`,0 AS `ATTRIBUTE51`,0 AS `AREA_ID` from (`kaf_cpcuser` `cu` join `kaf_cpcent` `ct`) where (`cu`.`ISSALEEMPLOYEE` = 2) */;",
		"create view sale_employee as select ct.ENTID as ORGANIZATION_ID, cu.SYSUSERID as SALE_EMPLOYEE_ID, cu.SYSUSERID as EMPLOYEE_ID, cu.ACTIVED as ISUSEABLE, cu.CREATOR as CREATED_BY, cu.CREATETIME as CREATION_DATE, cu.UPDATOR as LAST_UPDATED_BY, cu.UPDATETIME as LAST_UPDATE_DATE,  as ATTRIBUTE11,  as ATTRIBUTE21,  as ATTRIBUTE31, 0 as ATTRIBUTE41, 0 as ATTRIBUTE51, 0 as AREA_ID from kaf_cpcuser as cu inner join kaf_cpcent as ct where (cu.ISSALEEMPLOYEE = 2)",
	},
	{
		"/*!50001 CREATE ALGORITHM=UNDEFINED *//*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER *//*!50001 VIEW `xab0100` AS (select `a`.`SYSUSERID` AS `sysuserid`,`a`.`USERID` AS `userid`,`a`.`USERNAME` AS `usernm`,`a`.`PWDHASH` AS `userpwd`,`a`.`USERTYPE` AS `usertype`,`a`.`EMPID` AS `empid`,`a`.`EMAIL` AS `email`,`a`.`TELO` AS `telo`,`a`.`TELH` AS `telh`,`a`.`MOBIL` AS `mobil`,(case `a`.`ACTIVED` when '1' then 'N' when '2' then 'Y' else 'Y' end) AS `useyn`,`a`.`ENABLEPWD` AS `enablepwd`,`a`.`ENABLEMMSG` AS `enablemmsg`,`a`.`FEECENTER` AS `feecenter`,left(concat(ifnull(`c`.`ORGID`,''),'|'),(char_length(concat(ifnull(`c`.`ORGID`,''),'|')) - 1)) AS `orgid`,left(concat(ifnull(`c`.`ORGNAME`,''),'|'),(char_length(concat(ifnull(`c`.`ORGNAME`,''),'|')) - 1)) AS `orgname`,ifnull(`a`.`ISPLANNER`,'') AS `isplanner`,ifnull(`a`.`ISWHEMPLOYEE`,'') AS `iswhemployee`,ifnull(`a`.`ISBUYER`,'') AS `isbuyer`,ifnull(`a`.`ISQCEMPLOYEE`,'') AS `isqceemployee`,ifnull(`a`.`ISSALEEMPLOYEE`,'') AS `issaleemployee`,`a`.`SEX` AS `sex`,ifnull(`c`.`ENTID`,'3') AS `ORGANIZATION_ID`,ifnull(`a`.`NOTICEUSER`,'') AS `NOTICEUSER` from ((`kaf_cpcuser` `a` left join `kaf_cpcorguser` `b` on((`a`.`SYSUSERID` = `b`.`SYSUSERID`))) left join `kaf_cpcorg` `c` on((`b`.`ORGID` = `c`.`ORGID`))) order by `a`.`SYSUSERID`,`a`.`USERID`,`a`.`USERNAME`,`a`.`USERPASS`,`a`.`USERTYPE`,`a`.`EMPID`,`a`.`EMAIL`,`a`.`TELO`,`a`.`TELH`,`a`.`MOBIL`,`a`.`ACTIVED`,`a`.`ENABLEPWD`,`a`.`ENABLEMMSG`,`a`.`FEECENTER`,`a`.`ISPLANNER`,`a`.`ISWHEMPLOYEE`,`a`.`ISBUYER`,`a`.`ISQCEMPLOYEE`,`a`.`ISSALEEMPLOYEE`,`a`.`SEX`,`c`.`ENTID`) */;",
		"create view xab0100 as (select a.SYSUSERID as sysuserid, a.USERID as userid, a.USERNAME as usernm, a.PWDHASH as userpwd, a.USERTYPE as usertype, a.EMPID as empid, a.EMAIL as email, a.TELO as telo, a.TELH as telh, a.MOBIL as mobil, (case a.ACTIVED when 1 then N when 2 then Y else Y end) as useyn, a.ENABLEPWD as enablepwd, a.ENABLEMMSG as enablemmsg, a.FEECENTER as feecenter, left(concat(ifnull(c.ORGID, ), |), (char_length(concat(ifnull(c.ORGID, ), |)) - 1)) as orgid, left(concat(ifnull(c.ORGNAME, ), |), (char_length(concat(ifnull(c.ORGNAME, ), |)) - 1)) as orgname, ifnull(a.ISPLANNER, ) as isplanner, ifnull(a.ISWHEMPLOYEE, ) as iswhemployee, ifnull(a.ISBUYER, ) as isbuyer, ifnull(a.ISQCEMPLOYEE, ) as isqceemployee, ifnull(a.ISSALEEMPLOYEE, ) as issaleemployee, a.SEX as sex, ifnull(c.ENTID, 3) as ORGANIZATION_ID, ifnull(a.NOTICEUSER, ) as NOTICEUSER from kaf_cpcuser as a left join kaf_cpcorguser as b on ((a.SYSUSERID = b.SYSUSERID)) left join kaf_cpcorg as c on ((b.ORGID = c.ORGID)) order by a.SYSUSERID, a.USERID, a.USERNAME, a.USERPASS, a.USERTYPE, a.EMPID, a.EMAIL, a.TELO, a.TELH, a.MOBIL, a.ACTIVED, a.ENABLEPWD, a.ENABLEMMSG, a.FEECENTER, a.ISPLANNER, a.ISWHEMPLOYEE, a.ISBUYER, a.ISQCEMPLOYEE, a.ISSALEEMPLOYEE, a.SEX, c.ENTID)",
	},
	{
		"CREATE TABLE `ecbase_push_log` (`id` bigint NOT NULL AUTO_INCREMENT COMMENT '主键',`create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间') ENGINE=InnoDB AUTO_INCREMENT=654 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='推送记录表'/*!50500 PARTITION BY RANGE  COLUMNS(create_time)(PARTITION p20240115 VALUES LESS THAN ('2024-01-15 00:00:00') ENGINE = InnoDB,PARTITION p20240116 VALUES LESS THAN ('2024-01-16 00:00:00') ENGINE = InnoDB,PARTITION p20240117 VALUES LESS THAN ('2024-01-17 00:00:00') ENGINE = InnoDB,PARTITION p20240118 VALUES LESS THAN ('2024-01-18 00:00:00') ENGINE = InnoDB,PARTITION p20240119 VALUES LESS THAN ('2024-01-19 00:00:00') ENGINE = InnoDB,PARTITION p20240120 VALUES LESS THAN ('2024-01-20 00:00:00') ENGINE = InnoDB,PARTITION p20240121 VALUES LESS THAN ('2024-01-21 00:00:00') ENGINE = InnoDB,PARTITION p20240122 VALUES LESS THAN ('2024-01-22 00:00:00') ENGINE = InnoDB,PARTITION p20240123 VALUES LESS THAN ('2024-01-23 00:00:00') ENGINE = InnoDB,PARTITION p20240124 VALUES LESS THAN ('2024-01-24 00:00:00') ENGINE = InnoDB,PARTITION p20240125 VALUES LESS THAN ('2024-01-25 00:00:00') ENGINE = InnoDB) */;",
		"create table ecbase_push_log (id bigint not null auto_increment comment 主键, create_time datetime not null default CURRENT_TIMESTAMP() comment 创建时间) engine = innodb auto_increment = 654 charset = utf8mb4 Collate = utf8mb4_general_ci comment = '推送记录表' partition by range columns (create_time) (partition p20240115 values less than (2024-01-15 00:00:00) engine = innodb, partition p20240116 values less than (2024-01-16 00:00:00) engine = innodb, partition p20240117 values less than (2024-01-17 00:00:00) engine = innodb, partition p20240118 values less than (2024-01-18 00:00:00) engine = innodb, partition p20240119 values less than (2024-01-19 00:00:00) engine = innodb, partition p20240120 values less than (2024-01-20 00:00:00) engine = innodb, partition p20240121 values less than (2024-01-21 00:00:00) engine = innodb, partition p20240122 values less than (2024-01-22 00:00:00) engine = innodb, partition p20240123 values less than (2024-01-23 00:00:00) engine = innodb, partition p20240124 values less than (2024-01-24 00:00:00) engine = innodb, partition p20240125 values less than (2024-01-25 00:00:00) engine = innodb)",
	},
	unchanged("show index from t1"),
	unchanged("show index from db.t1"),
	unchanged("show index from db.t1 from db"),
	{"create table t1(a vecf32(3), b vecf64(3), c int)", "create table t1 (a vecf32(3), b vecf64(3), c int)"},
	unchanged("create table t1 (id bigint primary key, embedding vecf32(3), payload json, tags array(varchar(20)))"),
	{"create table t1(a vecbf16(3), b vecf16(3), c vecint8(3))", "create table t1 (a vecbf16(3), b vecf16(3), c vecint8(3))"},
	{"create table t1(a vecbf16(128), b vecf16(65535), c vecint8(1))", "create table t1 (a vecbf16(128), b vecf16(65535), c vecint8(1))"},
	{"create table t1(a vecuint8(3))", "create table t1 (a vecuint8(3))"},
	{"create table t1(a vecuint8(128), b vecuint8(65535), c vecuint8(1))", "create table t1 (a vecuint8(128), b vecuint8(65535), c vecuint8(1))"},
	{"select cast('[1,2,3]' as vecbf16(3))", "select cast([1,2,3] as vecbf16(3))"},
	{"select cast('[1,2,3]' as vecf16(3))", "select cast([1,2,3] as vecf16(3))"},
	{"select cast('[1,2,3]' as vecint8(3))", "select cast([1,2,3] as vecint8(3))"},
	unchanged("select cast(b as vecint8(3)) from t1"),
	{"select cast('[1,2,3]' as vecuint8(3))", "select cast([1,2,3] as vecuint8(3))"},
	unchanged("select cast(b as vecuint8(3)) from t1"),
	unchanged("select l2_distance(a, b) from t1"),
	{"alter table tbl1 drop constraint fk_name", "alter table tbl1 drop foreign key fk_name"},
	{"explain force execute st using @a", "explain execute st using @a"},
	{"explain analyze force execute st using @a", "explain (analyze) execute st using @a"},
	{"explain verbose force execute st using @a", "explain (verbose) execute st using @a"},
	{"explain analyze verbose force execute st using @a", "explain (analyze,verbose) execute st using @a"},
	{"explain force execute st", "explain execute st"},
	{"explain analyze force execute st", "explain (analyze) execute st"},
	{"explain verbose force execute st", "explain (verbose) execute st"},
	{"explain analyze verbose force execute st", "explain (analyze,verbose) execute st"},
	{"create pitr `pitr1` for cluster range 1 'd'", "create pitr pitr1 for cluster range 1  d"},
	{"create pitr `pitr2` for account acc01 range 1 'd'", "create pitr pitr2 for account acc01 range 1  d"},
	{"create pitr `pitr3` for account range 1 'h'", "create pitr pitr3 for account range 1  h"},
	{"create pitr `pitr4` for database db01 range 1 'h'", "create pitr pitr4 for database db01 range 1  h"},
	{"create pitr `pitr5` for table db01 t01 range 1 'h'", "create pitr pitr5 for table db01.t01 range 1  h"},
	{"create pitr `pitr3` range 1 'h'", "create pitr pitr3 for account range 1  h"},
	{"create pitr `pitr5` for database db01 table t01 range 1 'h'", "create pitr pitr5 for table db01.t01 range 1  h"},
	unchanged("show pitr"),
	{"drop pitr `pitr1`", "drop pitr pitr1"},
	{"drop pitr if exists `pitr2`", "drop pitr if exists pitr2"},
	{"alter pitr `pitr3` range 2 'h'", "alter pitr pitr3 range 2  h"},
	{"alter pitr if exists `pitr01` range 2 'h'", "alter pitr if exists pitr01 range 2  h"},
	{"restore from pitr pitr01 '2021-01-01 00:00:00'", "restore self account from pitr pitr01 timestamp = 2021-01-01 00:00:00"},
	{"restore database db01 from pitr pitr01 '2021-01-01 00:00:00'", "restore database db01 from pitr pitr01 timestamp = 2021-01-01 00:00:00"},
	{
		"restore account acc01 database db01 from pitr pitr01 '2021-01-01 00:00:00'",
		"restore account acc01 database db01 from pitr pitr01 timestamp = 2021-01-01 00:00:00",
	},
	{"restore database db01 table t01 from pitr pitr01 '2021-01-01 00:00:00'", "restore database db01 table t01 from pitr pitr01 timestamp = 2021-01-01 00:00:00"},
	{
		"restore account acc01 database db01 table t01 from pitr pitr01 '2021-01-01 00:00:00'",
		"restore account acc01 database db01 table t01 from pitr pitr01 timestamp = 2021-01-01 00:00:00",
	},
	{"restore account acc01 from pitr pitr01 '2021-01-01 00:00:00'", "restore account acc01 from pitr pitr01 timestamp = 2021-01-01 00:00:00"},
	{
		"restore account acc01 from pitr pitr01 '2021-01-01 00:00:00' acc02",
		"restore account acc01 from pitr pitr01 timestamp = 2021-01-01 00:00:00 from account acc02",
	},
	{"restore cluster from pitr pitr01 '2021-01-01 00:00:00'", "restore cluster from pitr pitr01 timestamp = 2021-01-01 00:00:00"},
	unchanged("show recovery_window for account"),
	unchanged("show recovery_window for database db01"),
	{"show recovery_window for table db01 t01", "show recovery_window for database db01 table t01"},
	unchanged("show recovery_window for account acc01"),
	{"show create table t1 {snapshot = 'sp01'}", "show create table t1 {snapshot = sp01}"},
	{"show create view test_view {snapshot = 'sp01'}", "show create view test_view {snapshot = sp01}"},
	{"show create database db01 {snapshot = 'sp01'}", "show create database db01 {snapshot = sp01}"},
	{"show tables {snapshot = 'sp01'}", "show tables {snapshot = sp01}"},
	{"show databases {snapshot = 'sp01'}", "show databases {snapshot = sp01}"},
	unchanged("select * from t1 where MATCH (body, title) AGAINST ('abc dfc ghc')"),
	unchanged("select * from t1 where MATCH (body, title) AGAINST ('abc- +abc' IN BOOLEAN MODE)"),
	unchanged("select * from t1 where MATCH (body, title) AGAINST ('abc%' IN NATURAL LANGUAGE MODE)"),
	unchanged("select * from t1 where MATCH (body, title) AGAINST ('abc gg*' WITH QUERY EXPANSION)"),
	unchanged("select * from t1 where MATCH (body, title) AGAINST ('abc' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION)"),
	unchanged("select MATCH (body, title) AGAINST ('abc' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION) from t1"),
	{
		"prepare st from 'select id from ft where MATCH (t) AGAINST (? IN BOOLEAN MODE)'",
		"prepare st from select id from ft where MATCH (t) AGAINST (? IN BOOLEAN MODE)",
	},
	unchanged("alter user user1 unlock"),
	unchanged("savepoint abc"),
	{"savepoint `abc.abc`", "savepoint abc.abc"},
	{"release savepoint `abc.abc`", "release savepoint abc.abc"},
	unchanged("release savepoint abc"),
	unchanged("rollback to savepoint abc"),
	{"rollback work to savepoint `abc`", "rollback to savepoint abc"},
	{"rollback work to `abc`", "rollback to savepoint abc"},
	{"rollback to `abc`", "rollback to savepoint abc"},
	{
		"SELECT /*!40001 SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS */ * FROM `tbl_test`;",
		"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows * from tbl_test",
	},
	{
		"SELECT SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS * FROM `tbl_test`;",
		"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows * from tbl_test",
	},
	{
		"SELECT /*!40001 SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS */ abc FROM `tbl_test`;",
		"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc from tbl_test",
	},
	{
		"SELECT SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS abc FROM `tbl_test`;",
		"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc from tbl_test",
	},
	{
		"SELECT /*!40001 SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS */ abc, tbl_test.* FROM `tbl_test`;",
		"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc, tbl_test.* from tbl_test",
	},
	{
		"SELECT SQL_NO_CACHE HIGH_PRIORITY STRAIGHT_JOIN SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CALC_FOUND_ROWS abc, tbl_test.* FROM `tbl_test`;",
		"select high_priority straight_join sql_small_result sql_big_result sql_buffer_result sql_no_cache sql_calc_found_rows abc, tbl_test.* from tbl_test",
	},
	{"use ", "use"},
	{
		"create index idx using hnsw on A (a) M 4 ef_construction 100 ef_search 32 OP_TYPE 'VECTOR_L2_OPS'",
		"create index idx using hnsw on a (a) M 4 EF_CONSTRUCTION 100 EF_SEARCH 32 OP_TYPE VECTOR_L2_OPS ",
	},
	{
		"create index idx using hnsw on A (a) M 4 ef_construction 100 ef_search 32 OP_TYPE 'VECTOR_L2_OPS' ASYNC",
		"create index idx using hnsw on a (a) M 4 EF_CONSTRUCTION 100 EF_SEARCH 32 OP_TYPE VECTOR_L2_OPS ASYNC ",
	},
	{
		"CREATE TABLE `vector_index_01` ( `a` bigint NOT NULL, `b` vecf32(128) DEFAULT NULL, PRIMARY KEY (`a`), KEY `idx01` USING hnsw (`b`) m = 4  ef_search = 64 ef_construction = 100  op_type 'vector_l2_ops' )",
		"create table vector_index_01 (a bigint not null, b vecf32(128) default null, primary key (a), index idx01 using hnsw (b)  M 4 EF_CONSTRUCTION 100 EF_SEARCH 64 OP_TYPE vector_l2_ops )",
	},
	unchanged("alter table t1 alter reindex idx1 hnsw"),
	{"select t.a from sa.t centroidx ('Vector_ip_ops') join u", "select t.a from sa.t centroidx ('vector_ip_ops') join u"},
	unchanged("alter user u1 lock"),
	unchanged("create table t1 (a bigint(20) unsigned)"),
	{
		"create cdc cdc_tpcc 'mysql://sys#dump:111@127.0.0.1:6001' 'matrixone' 'mysql://sys#dump:111@127.0.0.1:6001' 'test_cdc:t1' {'Level'='database'} internal;",
		"create cdc cdc_tpcc 'mysql://sys#dump:111@127.0.0.1:6001' 'matrixone' 'mysql://sys#dump:111@127.0.0.1:6001' 'test_cdc:t1' { \"Level\"='database'} internal",
	},
	{"select get_format(date, 'USA')", "select get_format(DATE, USA)"},
	{"select get_format(time, 'EUR')", "select get_format(TIME, EUR)"},
	{"select get_format(datetime, 'JIS')", "select get_format(DATETIME, JIS)"},
	{"select get_format(timestamp, 'ISO')", "select get_format(TIMESTAMP, ISO)"},
	{
		"create index idx using cagra on A (a) intermediate_graph_degree = 4 graph_degree = 100 OP_TYPE 'VECTOR_L2_OPS' QUANTIZATION 'F16' DISTRIBUTION_MODE 'SINGLE_GPU' itopk_size = 512",
		"create index idx using cagra on a (a) OP_TYPE VECTOR_L2_OPS INTERMEDIATE_GRAPH_DEGREE 4 GRAPH_DEGREE 100 QUANTIZATION F16 DISTRIBUTION_MODE SINGLE_GPU ITOPK_SIZE 512 ",
	},
	{
		"create index idx using ivfpq on A (a) LISTS 4 BITS_PER_CODE 8 OP_TYPE 'VECTOR_L2_OPS' QUANTIZATION 'INT8' M 4",
		"create index idx using ivfpq on a (a) LISTS 4 M 4 OP_TYPE VECTOR_L2_OPS QUANTIZATION INT8 BITS_PER_CODE 8 ",
	},
	{"create index idx using cagra on A (a) INCLUDE (price)", "create index idx using cagra on a (a) INCLUDE (price) "},
	{"create index idx using cagra on A (a) INCLUDE (price, category_id)", "create index idx using cagra on a (a) INCLUDE (price, category_id) "},
	{
		"create index idx using cagra on A (a) OP_TYPE 'VECTOR_L2_OPS' INCLUDE (price, category_id)",
		"create index idx using cagra on a (a) OP_TYPE VECTOR_L2_OPS INCLUDE (price, category_id) ",
	},
	{
		"create index idx using ivfpq on A (a) LISTS 4 BITS_PER_CODE 8 INCLUDE (price)",
		"create index idx using ivfpq on a (a) LISTS 4 BITS_PER_CODE 8 INCLUDE (price) ",
	},
	// Issue #23122: ANALYZE TABLE multi-table
	{"analyze table t1 (a, b), t2 (c, d)", "analyze table t1(a, b), t2(c, d)"},
	unchanged("analyze table company, company_patent"),
	unchanged("analyze table t1"),
	// Issue #23122: CHECK TABLE
	unchanged("check table t1"),
	unchanged("check table t1 extended"),
	unchanged("check table t1, t2"),
	unchanged("check table t1 for upgrade"),
	// Issue #23122: SHOW PROFILE
	unchanged("show profile"),
	unchanged("show profile for query 2"),
	unchanged("show profile limit 10"),
	unchanged("show profile for query 2 limit 10"),
	unchanged("show profile for query 2 limit 10 offset 5"),
}

func TestAlterCheckNames(t *testing.T) {
	sql := "alter table t alter /* a */ check `First``Check` not enforced, alter constraint StockQty enforced; " +
		"alter table t alter check `x y` enforced"
	stmts, err := Parse(t.Context(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 2)
	for _, stmt := range stmts {
		defer stmt.Free()
	}
	first := stmts[0].(*tree.AlterTable)
	require.Len(t, first.Options, 2)
	require.Equal(t, tree.Identifier("First`Check"), first.Options[0].(*tree.AlterOptionAlterCheck).Name)
	require.False(t, first.Options[0].(*tree.AlterOptionAlterCheck).Enforce)
	require.Equal(t, tree.Identifier("StockQty"), first.Options[1].(*tree.AlterOptionAlterCheck).Name)
	require.True(t, first.Options[1].(*tree.AlterOptionAlterCheck).Enforce)
	second := stmts[1].(*tree.AlterTable)
	require.Equal(t, tree.Identifier("x y"), second.Options[0].(*tree.AlterOptionAlterCheck).Name)
}

func TestValid(t *testing.T) {
	for _, tc := range validSQL {
		if stmt := checkFormat(t, tc); stmt != nil {
			stmt.StmtKind()
		}
	}
}

func TestGroupConcatDeparseRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"select group_concat(v order by v) from t",
		"select group_concat(distinct v order by v desc separator '|') from t",
	} {
		ast, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err)

		fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		ast.Format(fmtCtx)
		formatted := fmtCtx.String()
		require.Contains(t, formatted, " separator ")

		roundTripped, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, formatted)
		roundTripFmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		roundTripped.Format(roundTripFmtCtx)
		require.Equal(t, formatted, roundTripFmtCtx.String())
	}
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
		ast, err := ParseOne(ctx, sql, 1)
		require.NoError(t, err, sql)

		// DEFAULT path (no WithSingleQuoteString / WithQuoteString).
		out := tree.String(ast, dialect.MYSQL)
		require.Contains(t, out, "AGAINST ('", "default deparse must quote the pattern, got: "+out)

		// The deparsed SQL must re-parse and be idempotent under further deparse.
		ast2, err := ParseOne(ctx, out, 1)
		require.NoError(t, err, "deparsed SQL must re-parse: "+out)
		require.Equal(t, out, tree.String(ast2, dialect.MYSQL), "deparse must be idempotent")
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
			_, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
		})
	}
}

func TestShowVariablesGlobalFlag(t *testing.T) {
	ctx := context.TODO()
	stmt, err := ParseOne(ctx, "show global variables like 'interactive_timeout'", 1)
	require.NoError(t, err)

	sv, ok := stmt.(*tree.ShowVariables)
	require.True(t, ok)
	require.True(t, sv.Global)
}

var validStrSQL = []formatCase{
	unchanged("select count(*) from t"),
	// #24823: MATCH ... AGAINST pattern must keep its quotes when the query is
	// re-serialized (e.g. CREATE TABLE AS SELECT), else the re-parse syntax-errors.
	unchanged("select id, MATCH (body) AGAINST ('防水' IN BOOLEAN MODE) as sc from ft where MATCH (body) AGAINST ('防水' IN BOOLEAN MODE)"),
	// embedded single quote in the pattern must be escaped (” ) on restore.
	unchanged("select * from t where MATCH (body) AGAINST ('a''b')"),
	unchanged("select count(*) as cnt, sum(a) from t group by b having count(*) > 1"),
	unchanged("select approx_count(*) from t"),
	{
		"create table pt1 (id int, category varchar(50)) partition by list columns (category) (partition p1 values in ('A', 'B') comment 'Category A and B', partition p2 values in ('C', 'D') comment 'Category C and D')",
		"create table pt1 (id int, category varchar(50)) partition by list columns (category) (partition p1 values in ('A', 'B') comment = 'Category A and B', partition p2 values in ('C', 'D') comment = 'Category C and D')",
	},
	unchanged("create table titles (emp_no int not null, title varchar(50) not null, from_date date not null, to_date date, primary key (emp_no, title, from_date)) partition by range (to_days(from_date)) (partition p01 values less than (to_days('1985-12-31')), partition p02 values less than (to_days('1986-12-31')))"),
	{
		"create table pt2 (id int, date_column date, value int) partition by range (year(date_column)) (partition p1 values less than (2010) comment 'Before 2010', partition p2 values less than (2020) comment '2010 - 2019', partition p3 values less than (MAXVALUE) comment '2020 and Beyond')",
		"create table pt2 (id int, date_column date, value int) partition by range (year(date_column)) (partition p1 values less than (2010) comment = 'Before 2010', partition p2 values less than (2020) comment = '2010 - 2019', partition p3 values less than (MAXVALUE) comment = '2020 and Beyond')",
	},
	unchanged("select 'O''Brien'"),
}

func TestSQLStringFmt(t *testing.T) {
	for _, tc := range validStrSQL {
		checkFormat(t, tc, tree.WithSingleQuoteString())
	}
}

func TestFieldsAndLinesSingleQuoteFormattingRoundTrip(t *testing.T) {
	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
		for _, delimiter := range []string{",", `a\b`, "a'b"} {
			opts := []tree.FmtCtxOption{tree.WithSingleQuoteString()}
			if mode != "" {
				opts = append(opts, tree.WithNoBackslashEscape())
			}
			formatted := tree.NewFmtCtx(dialect.MYSQL, opts...)
			(&tree.Fields{Terminated: &tree.Terminated{Value: delimiter}}).Format(formatted)
			formatted.WriteByte(' ')
			(&tree.Lines{StartingBy: `#\`, TerminatedBy: &tree.Terminated{Value: delimiter}}).Format(formatted)
			stmt, err := ParseOneWithSQLMode(context.Background(),
				"load data infile 'data' into table t "+formatted.String(), 1, mode)
			require.NoError(t, err, "mode %q: %s", mode, formatted.String())
			load, ok := stmt.(*tree.Load)
			require.True(t, ok)
			require.Equal(t, delimiter, load.Param.Tail.Fields.Terminated.Value)
			require.Equal(t, `#\`, load.Param.Tail.Lines.StartingBy)
			require.Equal(t, delimiter, load.Param.Tail.Lines.TerminatedBy.Value)
			stmt.Free()
		}
	}
}

func TestTaskKeywordIsNonReservedForIdentifiers(t *testing.T) {
	for _, sql := range []string{
		"create table task (task int, id int)",
		"create table tasks (tasks int, id int)",
	} {
		stmt, err := ParseOne(context.TODO(), sql, 1)
		require.NoError(t, err, sql)

		createStmt, ok := stmt.(*tree.CreateTable)
		require.True(t, ok, sql)
		require.Len(t, createStmt.Defs, 2, sql)
	}
}

func TestCreateSQLTaskPreservesQuotedStrings(t *testing.T) {
	stmt, err := ParseOne(context.TODO(), "create task task_quotes when ('gate' = 'gate') as begin insert into gate_sink select 'gate-ok'; select case when 1 = 1 then 'PASS' else 'FAIL' end; end", 1)
	require.NoError(t, err)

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

	bodyStmt, err := ParseOne(context.Background(), createStmt.SQLBody, 1)
	require.NoError(t, err)
	bodyStmt.Free()
}

func TestCreateSQLTaskPreservesTimestampUnits(t *testing.T) {
	stmt, err := ParseOne(context.TODO(), "create task task_time as begin select timestampdiff(hour, current_timestamp(), current_timestamp()); select extract(hour from current_timestamp()); select interval 1 hour; end", 1)
	require.NoError(t, err)

	createStmt, ok := stmt.(*tree.CreateSQLTask)
	require.True(t, ok)
	require.Contains(t, createStmt.SQLBody, "timestampdiff(hour, current_timestamp(), current_timestamp())")
	require.Contains(t, createStmt.SQLBody, "extract(hour, current_timestamp())")
	require.Contains(t, createStmt.SQLBody, "INTERVAL 1 hour")

	formatted := tree.StringWithOpts(createStmt, dialect.MYSQL, tree.WithSingleQuoteString())
	require.Contains(t, formatted, "timestampdiff(hour, current_timestamp(), current_timestamp())")
	require.Contains(t, formatted, "extract(hour, current_timestamp())")
	require.Contains(t, formatted, "INTERVAL 1 hour")
}

func TestTimestampAddUnitRoundTrip(t *testing.T) {
	for _, unit := range []string{"MICROSECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR"} {
		t.Run(unit, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), "select timestampadd("+unit+", -offmin, ts), 'marker' from p", 1)
			require.NoError(t, err)
			defer stmt.Free()

			prefix := "timestampadd(" + strings.ToLower(unit) + ","
			require.Contains(t, tree.String(stmt, dialect.MYSQL), prefix)
			for _, mode := range []struct {
				name    string
				option  tree.FmtCtxOption
				literal string
			}{
				{"double_quotes", tree.WithQuoteString(true), `"marker"`},
				{"single_quotes", tree.WithSingleQuoteString(), "'marker'"},
			} {
				t.Run(mode.name, func(t *testing.T) {
					formatted := tree.StringWithOpts(stmt, dialect.MYSQL, mode.option, tree.WithQuoteIdentifier())
					require.Contains(t, formatted, prefix)
					require.Contains(t, formatted, mode.literal)
					reparsed, err := ParseOne(t.Context(), formatted, 1)
					require.NoError(t, err, "%s", formatted)
					defer reparsed.Free()
					require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, mode.option, tree.WithQuoteIdentifier()))
				})
			}
		})
	}
}

func TestCreateSQLTaskPreservesComplexTimestampUnits(t *testing.T) {
	stmt, err := ParseOne(context.TODO(), `create task task_time_complex as begin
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
end`, 1)
	require.NoError(t, err)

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

var multiSQL = []formatCase{
	{"use db1; select * from t;", "use db1; select * from t"},
	unchanged("use db1; select * from t"),
	unchanged("use db1; select * from t; use db2; select * from t2"),
	{
		`BEGIN
					DECLARE x,y VARCHAR(10);
					DECLARE z INT;
					DECLARE fl FLOAT DEFAULT 1.0;
				END`,
		`begin declare x y varchar(10) default null; declare z int default null; declare fl float default 1.0; end`,
	},
	{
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
	},
	{
		`BEGIN
					IF n > m THEN SET s = '>';
					ELSEIF n = m THEN SET s = '=';
					ELSE SET s = '<';
					END IF;
				END`,
		"begin if n > m then set s = >; elseif n = m then set s = =; else set s = <; end if; end",
	},
	{
		"BEGIN\t\t\t\t\t" + `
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
	},
	{
		"BEGIN\t\t\t\t\t" + `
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
	},
	{
		`BEGIN
					SET @x = 0;
					REPEAT
						SET @x = @x + 1;
					UNTIL @x > p1 END REPEAT;
				END`,
		"begin set x = 0; repeat set x = @x + 1; until @x > p1 end repeat; end",
	},
	{
		`BEGIN
					DECLARE v1 INT DEFAULT 5;
					WHILE v1 > 0 DO
						SET v1 = v1 - 1;
					END WHILE;
				END`,
		"begin declare v1 int default 5; while v1 > 0 do set v1 = v1 - 1; end while; end",
	},
}

func TestMulti(t *testing.T) {
	for _, tc := range multiSQL {
		stmts, err := Parse(context.Background(), tc.input, 1)
		if err != nil {
			t.Errorf("Parse(%q): %v", tc.input, err)
			continue
		}
		var out strings.Builder
		for i, stmt := range stmts {
			if i > 0 {
				out.WriteString("; ")
			}
			out.WriteString(tree.String(stmt, dialect.MYSQL))
		}
		if got := out.String(); got != tc.want {
			t.Errorf("format %q: got %q, want %q", tc.input, got, tc.want)
		}
	}
}

// Fault tolerant use cases
var invalidSQL = []string{
	"alter table t1 add constraint index (col3, col4)",
	"alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 index (col3)",
	"alter table t1 add constraint uk_6dotkott2kjsp8vw4d0m25fb7 index zxxx (col3)",
	"create table t (a int, b char, constraint sdf index (a, b) )",
	"create table t (a int, b char, constraint sdf index idx(a, b) )",
	"create table t (a int, b char, constraint index idx(a, b) )",
	"ALTER TABLE t1 TRUNCATE PARTITION ALL, p0",
	"ALTER TABLE pt5 add column a INT NOT NULL, ADD PARTITION (PARTITION p4 VALUES LESS THAN (2022))",
	"ALTER TABLE pt5 ADD PARTITION (PARTITION p4 VALUES LESS THAN (2022)),add column a INT NOT NULL",
	"ALTER TABLE t1 ADD PARTITION (PARTITION p5 VALUES IN (15, 17)",
	// MySQL REPLACE does not allow HIGH_PRIORITY (only LOW_PRIORITY | DELAYED).
	"replace high_priority into t_mod values (1, 40)",
}

func TestFaultTolerance(t *testing.T) {
	for _, sql := range invalidSQL {
		if _, err := ParseOne(context.Background(), sql, 1); err == nil {
			t.Errorf("ParseOne(%q) unexpectedly succeeded", sql)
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
			ast, err := ParseOne(context.TODO(), test.input, 1)
			require.NoError(t, err)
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
	ast, err := ParseOne(context.TODO(), sql, 1)
	require.NoError(t, err)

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
			ast, err := ParseOne(context.TODO(), test.input, 1)
			require.NoError(t, err)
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
			ast, err := ParseOne(context.TODO(), test.input, 1)
			require.NoError(t, err)
			require.NotNil(t, ast)
			require.Equal(t, test.output, tree.String(ast, dialect.MYSQL))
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
	stmt, err := ParseOne(context.Background(), "SELECT 1 LIMIT 1 BY RANK WITH OPTION ' NPROBE = 1 ', 'nprobe=2'", 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, "2", stmt.(*tree.Select).RankOption.Option["nprobe"])
}

func TestShowGrantsCurrentUserUsingRoundTrip(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "show grants for current_user() using 'r1', r2", 1)
	require.NoError(t, err)
	defer stmt.Free()
	formatted := tree.String(stmt, dialect.MYSQL)
	require.Equal(t, "show grants for current_user using r1, r2", formatted)
	reparsed, err := ParseOne(t.Context(), formatted, 1)
	require.NoError(t, err)
	defer reparsed.Free()
	grants := reparsed.(*tree.ShowGrants)
	require.True(t, grants.CurrentUser)
	require.Len(t, grants.Roles, 2)
	require.Equal(t, "r1", grants.Roles[0].UserName)
	require.Equal(t, "r2", grants.Roles[1].UserName)
}

func TestExplicitPrivilegeTargets(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "GRANT SELECT, UPDATE ON app.* TO 'reader'@'localhost', 'writer'@'%'", 1)
	require.NoError(t, err)
	g := stmt.(*tree.Grant).GrantPrivilege
	require.Equal(t, tree.OBJECT_TYPE_TABLE, g.ObjType)
	require.Equal(t, tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR, g.Level.Level)
	require.Equal(t, "app", g.Level.DbName)
	require.Len(t, g.Roles, 2)
	require.Equal(t, "localhost", *g.Roles[0].UserHost)
	require.Equal(t, "%", *g.Roles[1].UserHost)
	stmt, err = ParseOne(t.Context(), "REVOKE SELECT ON TABLE app.t FROM legacy_role, 'reader'@'localhost'", 1)
	require.NoError(t, err)
	r := stmt.(*tree.Revoke).RevokePrivilege
	require.Nil(t, r.Roles[0].UserHost)
	require.Equal(t, "localhost", *r.Roles[1].UserHost)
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
			stmt, err := ParseOne(context.Background(), test.sql, 1)
			require.NoError(t, err)

			grants, ok := stmt.(*tree.ShowGrants)
			require.True(t, ok)
			require.True(t, grants.CurrentUser)
			require.Empty(t, grants.Username)
			require.Empty(t, grants.Hostname)
			require.Equal(t, "show grants for current_user", tree.String(stmt, dialect.MYSQL))
		})
	}
}
func TestSetNamesCollateDefault(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want tree.Expr
	}{
		{"set names utf8mb4", nil},
		{"set names utf8mb4 collate default", &tree.DefaultVal{}},
		{"set names utf8mb4 collate utf8mb4_bin", &tree.NumVal{}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			assign := stmt.(*tree.SetVar).Assignments[0]
			require.True(t, assign.SetNames)
			require.IsType(t, tc.want, assign.Reserved)
		})
	}
}

func TestDoExpressions(t *testing.T) {
	sql := "do @counter := 1 + 1, @next := @counter + 1, abs(-2)"
	stmt, err := ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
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

func TestForUpdateSkipLocked(t *testing.T) {
	sql := "select locked from t for update skip locked; select * from t for update"
	stmts, err := Parse(context.Background(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 2)
	defer stmts[0].Free()
	defer stmts[1].Free()
	require.Equal(t, tree.SelectLockForUpdateSkipLocked, stmts[0].(*tree.Select).SelectLockInfo.LockType)
	require.Equal(t, tree.SelectLockForUpdate, stmts[1].(*tree.Select).SelectLockInfo.LockType)
	for _, suffix := range []string{"skip", "skip other", "skip `locked`", "skip locked extra"} {
		_, err := ParseOne(context.Background(), "select * from t for update "+suffix, 1)
		require.Error(t, err, suffix)
	}
}

func TestForUpdateAndShareNoWait(t *testing.T) {
	sql := "select * from t for update nowait; select * from t for update; " +
		"select * from t for share nowait; select * from t for share; " +
		"select * from t for update /* comment */ NoWait; " +
		"select * from t for share\nNOWAIT"
	stmts, err := Parse(context.Background(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 6)
	for _, stmt := range stmts {
		defer stmt.Free()
	}
	want := []tree.SelectLockType{
		tree.SelectLockForUpdateNoWait,
		tree.SelectLockForUpdate,
		tree.SelectLockForShareNoWait,
		tree.SelectLockForShare,
		tree.SelectLockForUpdateNoWait,
		tree.SelectLockForShareNoWait,
	}
	for i, w := range want {
		sel := stmts[i].(*tree.Select)
		require.NotNil(t, sel.SelectLockInfo, "stmt %d", i)
		require.Equal(t, w, sel.SelectLockInfo.LockType, "stmt %d", i)
		formatted := tree.String(sel, dialect.MYSQL)
		reparsed, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, "reparse %q", formatted)
		require.Equal(t, w, reparsed.(*tree.Select).SelectLockInfo.LockType, "reparsed %q", formatted)
		reparsed.Free()
	}

	// Unquoted nowait must remain a valid identifier everywhere outside FOR UPDATE/SHARE.
	for _, validSQL := range []string{
		"select nowait, nowait as nowait from nowait where nowait = 1 order by nowait",
		"select * from t as nowait for update nowait",
		"select * from t nowait for share nowait",
		"with c as (select id from t) select id from c for update nowait",
		"select id from t where id = (select id from t2 for share nowait) for update nowait",
		"create view v as select id from t for update nowait",
		"prepare p from 'select id from t where id = ? for update nowait'",
		"select * from t order by id limit 1 for update nowait",
	} {
		stmt, err := ParseOne(context.Background(), validSQL, 1)
		require.NoError(t, err, validSQL)
		stmt.Free()
	}

	// Nested subquery FOR SHARE NOWAIT must not leak modifier to outer FOR UPDATE.
	nested, err := ParseOne(context.Background(), "select id from t where id in (select id from t2 for share nowait) for update", 1)
	require.NoError(t, err)
	require.Equal(t, tree.SelectLockForUpdate, nested.(*tree.Select).SelectLockInfo.LockType)
	nested.Free()

	// Quoted modifiers, extra trailing tokens, OF tbl_name, LOCK IN SHARE MODE NOWAIT, and FOR SHARE SKIP LOCKED fail closed.
	for _, invalidSQL := range []string{
		"select * from t for update `nowait`",
		"select * from t for share `nowait`",
		"select * from t for update nowait extra",
		"select * from t for share nowait extra",
		"select * from t for update of t nowait",
		"select * from t for share of t nowait",
		"select * from t lock in share mode nowait",
		"select * from t for share skip locked",
	} {
		_, err := ParseOne(context.Background(), invalidSQL, 1)
		require.Error(t, err, invalidSQL)
	}
}

func TestDescribeColumnFilter(t *testing.T) {
	for sql, pattern := range map[string]string{
		"describe m id": "id",
		"desc m 'am%'":  "am%",
	} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		require.IsType(t, &tree.ShowColumns{}, stmt, sql)
		filter := stmt.(*tree.ShowColumns).Like
		require.NotNil(t, filter)
		require.Equal(t, tree.ILIKE, filter.Op)
		require.Equal(t, pattern, filter.Right.(*tree.NumVal).String())
	}
}

func TestCharUsingBuildsConvertExpr(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "select char(65, 66 using utf8mb4)", 1)
	require.NoError(t, err)
	defer stmt.Free()

	convert, ok := firstSelectExpr(t, stmt).(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, "convert", convert.FuncName.Origin())
	require.Len(t, convert.Exprs, 3)
	char, ok := convert.Exprs[0].(*tree.FuncExpr)
	require.True(t, ok)
	require.Equal(t, "char", char.FuncName.Origin())
	require.Len(t, char.Exprs, 2)
	require.Equal(t, "utf8mb4", convert.Exprs[1].(*tree.NumVal).String())

	for _, rendered := range []string{
		tree.String(stmt, dialect.MYSQL),
		tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString()),
		tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteString(true)),
	} {
		require.Contains(t, rendered, "char(65, 66 using utf8mb4)")
		reparsed, err := ParseOne(t.Context(), rendered, 1)
		require.NoError(t, err, rendered)
		require.Len(t, firstSelectExpr(t, reparsed).(*tree.FuncExpr).Exprs, 3)
		reparsed.Free()
	}
}

func TestSelectIntoUserVariables(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "select id, total into @i, @t from bills where id = 1 order by id limit 1", 1)
	require.NoError(t, err)
	defer stmt.Free()
	vars := stmt.(*tree.Select).IntoVariables()
	require.Len(t, vars, 2)
	require.Equal(t, "i", vars[0].Name)
	require.Equal(t, "t", vars[1].Name)
	sql := tree.String(stmt, dialect.MYSQL)
	again, err := ParseOne(t.Context(), sql, 1)
	require.NoError(t, err, sql)
	defer again.Free()
	require.Len(t, again.(*tree.Select).IntoVariables(), 2)
	_, err = ParseOne(t.Context(), "select (select 1 into @x)", 1)
	require.Error(t, err)
}

func TestPrepareSelectIntoUserVariables(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "prepare capture from select total into @amount from bills where id = ?", 1)
	require.NoError(t, err)
	defer stmt.Free()
	prepare := stmt.(*tree.PrepareStmt)
	require.NotNil(t, prepare.Parameters)
	require.Equal(t, 1, prepare.Parameters.Count)
	vars := prepare.Stmt.(*tree.Select).IntoVariables()
	require.Len(t, vars, 1)
	require.Equal(t, "amount", vars[0].Name)
}

func TestProjectionAssignmentRoundTrip(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "select @v := 1 + 2", 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, "v", stmt.(*tree.Select).AssignmentTarget())
	sql := tree.String(stmt, dialect.MYSQL)
	again, err := ParseOne(t.Context(), sql, 1)
	require.NoError(t, err, sql)
	defer again.Free()
	require.Equal(t, "v", again.(*tree.Select).AssignmentTarget())
	for _, bad := range []string{"select @v := 1 into @other", "select @v := 1 union select 2", "select @v :="} {
		_, err := ParseOne(t.Context(), bad, 1)
		require.Error(t, err, bad)
	}
}

func TestLiteralCollateRoundTrip(t *testing.T) {
	for _, name := range []string{"utf8mb4_unicode_ci", "utf8mb4_bin", "utf8mb4_general_ci"} {
		stmt, err := ParseOne(t.Context(), "select 'Apple' collate "+name, 1)
		require.NoError(t, err)
		require.Equal(t, name, firstSelectExpr(t, stmt).(*tree.NumVal).ExplicitCollation)
		require.Contains(t, tree.String(stmt, dialect.MYSQL), " collate "+name)
		stmt.Free()
	}
}

func TestInheritedResultCollateRoundTrip(t *testing.T) {
	for _, expr := range []string{"(lower(v))", "case when i = 1 then v else lower(v) end"} {
		t.Run(expr, func(t *testing.T) {
			const name = "utf8mb4_bin"
			format := func(query string) string {
				t.Helper()
				stmt, err := ParseOne(t.Context(), query, 1)
				require.NoError(t, err)
				defer stmt.Free()
				return tree.String(stmt, dialect.MYSQL)
			}
			query := format("select " + expr + " collate " + name)
			require.Equal(t, 1, strings.Count(query, " collate "+name), query)
			require.Equal(t, query, format(query))
		})
	}
}

func TestLikeOperandCollateRoundTrip(t *testing.T) {
	for _, operand := range []string{"p", "?"} {
		query := "select v like ((" + operand + ") collate UTF8MB4_0900_AS_CS)"
		for range 2 {
			stmt, err := ParseOne(t.Context(), query, 1)
			require.NoError(t, err)
			query = tree.String(stmt, dialect.MYSQL)
			stmt.Free()
			require.Equal(t, "select v like (("+operand+" collate utf8mb4_0900_as_cs))", query)
		}
	}
}

func TestParenthesizedLiteralCollateRoundTrip(t *testing.T) {
	for _, expr := range []string{"('apple')", "(('apple'))"} {
		t.Run(expr, func(t *testing.T) {
			const collation = "utf8mb4_unicode_ci"
			query := "select 'Apple' regexp " + expr + " collate " + collation
			checkAndFormat := func(query string) string {
				stmt, err := ParseOne(t.Context(), query, 1)
				require.NoError(t, err)
				defer stmt.Free()
				comparison := firstSelectExpr(t, stmt).(*tree.ComparisonExpr)
				pattern := comparison.Right
				for nesting := strings.Count(expr, "("); nesting > 0; nesting-- {
					paren, ok := pattern.(*tree.ParenExpr)
					require.True(t, ok, "unexpected pattern node %T", pattern)
					pattern = paren.Expr
				}
				require.Equal(t, collation, pattern.(*tree.NumVal).ExplicitCollation)
				return tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithReplayableComparisonOps())
			}
			checkAndFormat(checkAndFormat(query))
		})
	}
}

func TestPreparedDescribeColumns(t *testing.T) {
	for _, sql := range []string{"desc m", "describe m amount", "desc m 'am%'"} {
		stmt, err := ParseOne(t.Context(), "prepare st from "+sql, 1)
		require.NoError(t, err)
		require.IsType(t, &tree.ShowColumns{}, stmt.(*tree.PrepareStmt).Stmt)
		stmt.Free()
	}
}

func TestNamedWindowClause(t *testing.T) {
	sql := "select sum(v) over win, rank() over (base_win order by v) from t " +
		"window win as (partition by g order by v), base_win as (partition by g)"
	stmt, err := ParseOne(context.Background(), sql, 1)
	require.NoError(t, err)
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

	// SELECT ... INTO @v ... WINDOW w AS (...) parses and round-trips.
	intoSQL := "select sum(v) over w into @total from t window w as (partition by g)"
	intoStmt, err := ParseOne(context.Background(), intoSQL, 1)
	require.NoError(t, err)
	defer intoStmt.Free()
	require.Equal(t, intoSQL, tree.String(intoStmt, dialect.MYSQL))
}

func TestRangeRemainsNonReservedWithWindowClauses(t *testing.T) {
	tests := []string{
		"select 1 as query, 1 as query_result, 1 as random, 1 as range, 1 as read, 1 as real, 1 as redundant, 1 as reference, 1 as release, 1 as reload",
		"select sum(v) over (order by v range between unbounded preceding and current row) from t",
		"select sum(v) over win from t window win as (order by v range between unbounded preceding and current row)",
		"select sum(v) over `range` from t window `range` as (partition by g order by v)",
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
			stmt.Free()
		})
	}
}

func TestNamedWindowR2LegacyUnquotedIdentifiers(t *testing.T) {
	tests := []string{
		"select 1 as window",
		"select 1 window",
		"create table window (window int)",
		"create table t (window int as (1))",
		"create table t (a int, window int as (1))",
		"alter table t add window int as (1)",
		"alter table t add column window int as (1)",
		"alter table t modify window int as (1)",
		"alter table t change old_col window int as (1)",
		"alter table t change column old_col window int as (1)",
		"alter table t change t.old_col window int as (1)",
		"select window from window",
		"select window from window window",
		"select window from window window window window as (order by window)",
		"select 1 from t window window w as ()",
		"select 1 window w as ()",
		"with window as (select 1) select * from window",
		"create view v as select 1 as window",
		"select row_number() over window from t window window as (order by a)",
		"select row_number() over (window) from t window window as (order by a)",
		"select row_number() over window window window as ()",
		"select 1 from t window /* c */ w /* c */ as /* c */ ()",
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, "sql: %s", sql)
			stmt.Free()
		})
	}

	// Verify table alias + WINDOW clause parses both the alias and the window declaration.
	stmt, err := ParseOne(context.Background(), "select window.a, row_number() over w from t window window w as (order by window.a)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
	require.Len(t, clause.Windows, 1)
	require.Equal(t, "w", clause.Windows[0].Name.Compare())
	require.Equal(t,
		"select window.a, row_number() over w from t as window window w as (order by window.a)",
		tree.String(stmt, dialect.MYSQL),
	)
}

func TestNamedWindowR2FormatReparseQuotedNames(t *testing.T) {
	quoteIdent := func(name string) string {
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	}

	roundTrip := func(t *testing.T, sql string) string {
		t.Helper()
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, "initial parse failed: %s", sql)
		formatted := tree.String(stmt, dialect.MYSQL)
		stmt.Free()

		reparsed, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, "reparse failed for %q (from %q)", formatted, sql)
		reformatted := tree.String(reparsed, dialect.MYSQL)
		reparsed.Free()
		require.Equal(t, formatted, reformatted, "format not idempotent for %q", sql)
		return formatted
	}

	// Ordinary identifiers stay unquoted; special and contextual names keep required quotes.
	require.Equal(t,
		"select row_number() over win from t window win as ()",
		roundTrip(t, "select row_number() over win from t window win as ()"),
	)
	require.Equal(t,
		"select row_number() over (`range`) from t window range as ()",
		roundTrip(t, "select row_number() over (`range`) from t window `range` as ()"),
	)
	require.Equal(t,
		"select row_number() over `select` from t window `select` as ()",
		roundTrip(t, "select row_number() over `select` from t window `select` as ()"),
	)
	require.Equal(t,
		"select row_number() over `my win` from t window `my win` as ()",
		roundTrip(t, "select row_number() over `my win` from t window `my win` as ()"),
	)
	require.Equal(t,
		"select row_number() over `a``b` from t window `a``b` as ()",
		roundTrip(t, "select row_number() over `a``b` from t window `a``b` as ()"),
	)

	// Exhaustively verify every parser keyword and special name across all three window-name positions.
	candidates := make([]string, 0, len(keywords)+8)
	for kw := range keywords {
		candidates = append(candidates, kw)
	}
	candidates = append(candidates, "window", "range", "select", "my win", "a`b", "123", "win", "ordered_win")

	for _, name := range candidates {
		q := quoteIdent(name)
		roundTrip(t, "select row_number() over "+q+" from t window "+q+" as ()")
		roundTrip(t, "select row_number() over "+q+" window "+q+" as ()")
		roundTrip(t, "select row_number() over ("+q+") from t window "+q+" as ()")
		roundTrip(t, "select row_number() over ("+q+" order by a) from t window "+q+" as ()")
	}
}

func TestColumnCollateRoundTrip(t *testing.T) {
	for _, sql := range []string{"select t.k collate utf8mb4_bin", "select (t.k) collate utf8mb4_bin"} {
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		formatted := tree.String(stmt, dialect.MYSQL)
		stmt.Free()
		require.Contains(t, formatted, "t.k collate utf8mb4_bin")
	}
}

func TestPreparedTruncateTable(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "prepare st from truncate table d.t", 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.IsType(t, &tree.TruncateTable{}, stmt.(*tree.PrepareStmt).Stmt)
}

func TestComputedLikeCollateRoundTrip(t *testing.T) {
	query := "select v like (concat(p,p) collate utf8mb4_0900_as_cs)"
	for i := 0; i < 2; i++ {
		stmt, err := ParseOne(t.Context(), query, 1)
		require.NoError(t, err)
		comparison := firstSelectExpr(t, stmt).(*tree.ComparisonExpr)
		pattern := comparison.Right
		for {
			group, ok := pattern.(*tree.ParenExpr)
			require.True(t, ok, "missing computed COLLATE in %s", query)
			pattern = group.Expr
			if group.ExplicitCollation != "" {
				require.Equal(t, "utf8mb4_0900_as_cs", group.ExplicitCollation)
				require.IsType(t, (*tree.FuncExpr)(nil), pattern)
				break
			}
		}
		query = tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithReplayableComparisonOps())
		stmt.Free()
	}
}

func TestRejectUnsupportedAutoRandom(t *testing.T) {
	for _, sql := range []string{"create table t (v bigint auto_random)", "alter table t add column v bigint auto_random(5)"} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.ErrorContains(t, err, "AUTO_RANDOM")
	}
	for _, sql := range []string{"select 1 as auto_random", "create table t (auto_random int)"} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err)
		stmt.Free()
	}
}
