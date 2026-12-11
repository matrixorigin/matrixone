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

package mysql

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestJSONValueClausesParseAndFormat(t *testing.T) {
	_, err := ParseOne(context.Background(), "select json_value(doc, '$')", 1)
	require.NoError(t, err)
	stmt, err := ParseOne(context.Background(),
		"select json_value(doc, ? returning char(12) character set utf8mb4 default 'x' on empty error on error)", 1)
	require.NoError(t, err)
	formatted := tree.String(stmt, dialect.MYSQL)
	require.Contains(t, formatted, "json_value(doc, ? returning char(12) character set utf8mb4 default 'x' on empty error on error)")

	_, err = ParseOne(context.Background(), "select json_value(doc, '$' null on error null on empty)", 1)
	require.Error(t, err)
	_, err = ParseOne(context.Background(), "select json_value(doc, '$' default null on error)", 1)
	require.Error(t, err)
	_, err = ParseOne(context.Background(), "select json_value(doc, '$' default -null on error)", 1)
	require.Error(t, err)
	view, err := ParseOne(context.Background(),
		"create view json_value_view as select json_value(doc, '$') as extracted", 1)
	require.NoError(t, err)
	require.Contains(t, tree.String(view, dialect.MYSQL),
		"json_value(doc, $)")

	// Both functions use the same EMPTY/ERROR keywords in one statement.
	combined, err := ParseOne(context.Background(),
		"select json_value(j.doc, '$.n' returning signed null on empty error on error) from json_table('[{}]', '$[*]' columns(doc json path '$' null on empty error on error)) as j", 1)
	require.NoError(t, err)
	combinedSQL := tree.String(combined, dialect.MYSQL)
	_, err = ParseOne(context.Background(), combinedSQL, 1)
	require.NoError(t, err)
	require.Contains(t, combinedSQL, "null on empty error on error")

	t.Run("view metadata preserves both formatters", func(t *testing.T) {
		stmt, err := ParseOne(context.Background(),
			`select json_value(name_const('doc', '{"a":"x\\\\y"}'), '$.a' returning char) as extracted, name_const('label', 'x\\y')`, 1)
		require.NoError(t, err)
		defer stmt.Free()
		formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithViewDefinition())
		require.Contains(t, formatted, "json_value(")
		require.Contains(t, formatted, "returning char")
		require.NotContains(t, formatted, "name_const(")
		reparsed, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, formatted)
		defer reparsed.Free()
		require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, tree.WithViewDefinition()))
	})
}

func TestJSONValueDefaultInPersistedCheck(t *testing.T) {
	ctx := t.Context()
	stmt, err := ParseOne(ctx, `select json_value(doc, '$.x' default 'a\\b''c' on empty)`, 1)
	require.NoError(t, err)
	defer stmt.Free()

	opts := []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithQuoteIdentifier(), tree.WithModeIndependentStringLiterals()}
	sql := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
	reparsed, err := ParseOne(ctx, sql, 1)
	require.NoError(t, err, sql)
	defer reparsed.Free()
	node := reparsed.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.FuncExpr)
	value := node.JsonValue.OnEmpty.Default.(*tree.NumVal)
	require.Equal(t, tree.P_char, value.ValType)
	require.Equal(t, `a\b'c`, value.String())
}

func TestJSONValueReturningTypesParse(t *testing.T) {
	for _, returning := range []string{
		"signed", "unsigned", "signed int", "signed integer", "unsigned int", "unsigned integer", "decimal(10,2)", "float", "double", "date",
		"time(3)", "datetime(6)", "year", "char", "char(12)",
		"char character set utf8mb4", "char(12) character set utf8mb4",
		"char charset utf8mb4", "char(12) charset utf8mb4", "binary(12)", "binary", "json",
	} {
		t.Run(returning, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(),
				"select json_value(doc, '$' returning "+returning+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteString(true))
			reparsed, err := ParseOne(context.Background(), formatted, 1)
			require.NoError(t, err, formatted)
			defer reparsed.Free()
			require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, tree.WithQuoteString(true)))
			before := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.FuncExpr)
			after := reparsed.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.FuncExpr)
			if returning == "char" || returning == "char character set utf8mb4" || returning == "char charset utf8mb4" ||
				returning == "char(12)" || returning == "char(12) character set utf8mb4" || returning == "char(12) charset utf8mb4" {
				require.Equal(t, before.JsonValue.Returning, after.JsonValue.Returning)
			}
		})
	}
}

func TestJSONValueAndConvertCharsetSynonyms(t *testing.T) {
	var canonical string
	for _, keyword := range []string{"character set", "charset"} {
		sql := "select convert('a', char(5) " + keyword + " utf8mb4), " +
			"json_value(doc, '$.a' returning char(12) " + keyword + " utf8mb4 error on error)"
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		exprs := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs
		jsonValue := exprs[1].Expr.(*tree.FuncExpr)
		require.Equal(t, "utf8mb4", jsonValue.JsonValue.Returning.Charset)
		formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteString(true))
		if canonical == "" {
			canonical = formatted
		} else {
			require.Equal(t, canonical, formatted)
		}
		reparsed, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, formatted)
		defer reparsed.Free()
		require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, tree.WithQuoteString(true)))
	}
}

func TestJSONValueAndSerialKeywordComposition(t *testing.T) {
	for _, sql := range []string{
		"select serial(1, 2), json_value(doc, '$.a' returning char(12) charset utf8mb4) from serial",
		"select json_value(doc, '$.a'), serial_extract(serial(x'4142'), 0 as binary(255)) from serial",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, sql)
			defer stmt.Free()
			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteString(true))
			require.Contains(t, formatted, "json_value(")
			require.Contains(t, formatted, "serial(")
			reparsed, err := ParseOne(context.Background(), formatted, 1)
			require.NoError(t, err, formatted)
			defer reparsed.Free()
			require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, tree.WithQuoteString(true)))
		})
	}
}

func TestJSONValueDefaultLiteralAndClauseRejections(t *testing.T) {
	for _, sql := range []string{
		"select json_value(doc, '$' null on error null on empty)",
		"select json_value(doc, '$' null on empty null on empty)",
		"select json_value(doc, '$' default null on error)",
		"select json_value(doc, '$' default -null on error)",
		"select json_value(doc, '$' default doc on error)",
		"select json_value(doc, '$' default length('x') on error)",
		"select json_value(doc, '$' default ? on error)",
		"select json_value(doc, '$' default -'12' on error)",
		"select error('x')",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(context.Background(), sql, 1)
			require.Error(t, err)
		})
	}
}

func TestJSONValueKeywordsPreserveExistingEmptyCalls(t *testing.T) {
	for _, sql := range []string{
		"select empty(''), empty('text')",
		"select empty(instr('a', 'b'))",
		"create table output as select empty(col) from input",
		"select empty(json_value(doc, '$' default '' on empty error on error)) from input",
		"select empty, error from empty as error",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
		})
	}
}

func TestJSONValueWithConstraintNamesAndStatementFragments(t *testing.T) {
	const sql = "create table t (doc json, k int, " +
		"constraint ChK_Mixed check (json_value(doc, '$.x' returning signed default 1 on empty error on error) >= 0), " +
		"constraint UnQ_Mixed unique (k)); " +
		"select json_value(doc, '$.a;b' returning char null on empty) from t"
	for _, tc := range []struct {
		name      string
		lower     int64
		checkName string
	}{
		{"case sensitive", 0, "chk_mixed"},
		{"case insensitive", 1, "chk_mixed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parser := &MySQLParser{}
			stmts, fragments, err := parser.ParseWithSQLModeAndFragments(context.Background(), sql, tc.lower, "")
			require.NoError(t, err)
			for _, stmt := range stmts {
				defer stmt.Free()
			}
			require.Len(t, stmts, 2)
			require.Len(t, fragments, 2)
			require.True(t, fragments[0].MatchesSource(sql))
			require.True(t, fragments[1].MatchesSource(sql))
			require.Contains(t, fragments[1].SQL, "'$.a;b'")

			create, ok := stmts[0].(*tree.CreateTable)
			require.True(t, ok)
			require.Len(t, create.Defs, 4)
			check, ok := create.Defs[2].(*tree.CheckIndex)
			require.True(t, ok)
			require.Equal(t, tc.checkName, check.ConstraintSymbol)
			comparison, ok := check.Expr.(*tree.ComparisonExpr)
			require.True(t, ok)
			value, ok := comparison.Left.(*tree.FuncExpr)
			require.True(t, ok)
			require.NotNil(t, value.JsonValue)
			require.Equal(t, tree.JsonValueDefaultResponse, value.JsonValue.OnEmpty.Mode)
			require.Equal(t, tree.JsonValueErrorResponse, value.JsonValue.OnError.Mode)
			unique, ok := create.Defs[3].(*tree.UniqueIndex)
			require.True(t, ok)
			require.Equal(t, "UnQ_Mixed", unique.ConstraintSymbol)
		})
	}
}
