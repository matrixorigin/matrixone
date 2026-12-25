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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

type collateTestVisitor struct {
	skipChildren bool
	stopAtInner  bool
	entered      int
	exited       int
}

func (v *collateTestVisitor) Enter(in tree.Expr) (tree.Expr, bool) {
	v.entered++
	if v.skipChildren && v.entered == 1 {
		return in, true
	}
	return in, false
}

func (v *collateTestVisitor) Exit(in tree.Expr) (tree.Expr, bool) {
	v.exited++
	if v.stopAtInner && v.exited == 1 {
		return in, false
	}
	return in, true
}

func TestCollateExprControls(t *testing.T) {
	for _, name := range []string{"utf8mb4_general_ci", "utf8mb4_bin", "utf8mb4_unicode_ci"} {
		stmt, err := ParseOne(t.Context(), "SELECT 'a' COLLATE "+name, 1)
		require.NoError(t, err)
		lit, ok := firstSelectExpr(t, stmt).(*tree.NumVal)
		require.True(t, ok)
		require.Equal(t, name, lit.ExplicitCollation)
		stmt.Free()
	}
}

func TestCollateExprRoundTripAndAccept(t *testing.T) {
	t.Run("literal 0900_ai_ci", func(t *testing.T) {
		stmt, err := ParseOne(t.Context(), "SELECT 'a' COLLATE utf8mb4_0900_ai_ci", 1)
		require.NoError(t, err)
		defer stmt.Free()
		lit, ok := firstSelectExpr(t, stmt).(*tree.NumVal)
		require.True(t, ok)
		require.Equal(t, "utf8mb4_0900_ai_ci", lit.ExplicitCollation)
		formatted := tree.String(stmt, dialect.MYSQL)
		require.Contains(t, strings.ToLower(formatted), "collate utf8mb4_0900_ai_ci")
	})

	for _, tc := range []struct {
		name      string
		sql       string
		collation string
	}{
		{
			name:      "convert 0900_ai_ci",
			sql:       "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ''",
			collation: "utf8mb4_0900_ai_ci",
		},
		{
			name:      "convert unicode_ci",
			sql:       "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_unicode_ci) = ''",
			collation: "utf8mb4_unicode_ci",
		},
		{
			name:      "convert general_ci",
			sql:       "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_general_ci) = ''",
			collation: "utf8mb4_general_ci",
		},
		{
			name:      "convert bin",
			sql:       "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_bin) = ''",
			collation: "utf8mb4_bin",
		},
		{
			name:      "char using 0900_ai_ci",
			sql:       "SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ''",
			collation: "utf8mb4_0900_ai_ci",
		},
		{
			name:      "column unparenthesized",
			sql:       "SELECT c COLLATE utf8mb4_0900_ai_ci FROM t",
			collation: "utf8mb4_0900_ai_ci",
		},
		{
			name:      "column parenthesized",
			sql:       "SELECT (c) COLLATE utf8mb4_unicode_ci FROM t",
			collation: "utf8mb4_unicode_ci",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithReplayableComparisonOps())
			require.Contains(t, strings.ToLower(formatted), "collate "+tc.collation, formatted)

			reparsed, err := ParseOne(t.Context(), formatted, 1)
			require.NoError(t, err, formatted)
			defer reparsed.Free()
			require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithReplayableComparisonOps()))
		})
	}

	t.Run("visitor accept", func(t *testing.T) {
		stmt, err := ParseOne(t.Context(), "SELECT c COLLATE utf8mb4_0900_ai_ci FROM t", 1)
		require.NoError(t, err)
		defer stmt.Free()
		expr := firstSelectExpr(t, stmt)
		require.Contains(t, strings.ToLower(tree.String(expr, dialect.MYSQL)), "collate utf8mb4_0900_ai_ci")

		full := &collateTestVisitor{}
		_, ok := expr.Accept(full)
		require.True(t, ok)
		require.GreaterOrEqual(t, full.entered, 2)
		require.Equal(t, full.entered, full.exited)

		skip := &collateTestVisitor{skipChildren: true}
		_, ok = expr.Accept(skip)
		require.True(t, ok)
		require.Equal(t, 1, skip.entered)
		require.Equal(t, 1, skip.exited)

		abort := &collateTestVisitor{stopAtInner: true}
		_, ok = expr.Accept(abort)
		require.False(t, ok)
		require.Equal(t, 1, abort.exited)
	})

	t.Run("quoted unknown keyword and chained collate roundtrip", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			sql     string
			sqlMode string
			noSlash bool
		}{
			{
				name: "non-identifier space name",
				sql:  "SELECT CONCAT('a', 'b') COLLATE 'not a collation'",
			},
			{
				name: "sql keyword collation name",
				sql:  "SELECT c COLLATE 'select' FROM t",
			},
			{
				name: "embedded single quote",
				sql:  "SELECT c COLLATE 'a''b' FROM t",
			},
			{
				name: "embedded backslash default mode",
				sql:  `SELECT c COLLATE 'a\\b' FROM t`,
			},
			{
				name:    "embedded backslash no_backslash_escapes",
				sql:     `SELECT c COLLATE 'a\b' FROM t`,
				sqlMode: "NO_BACKSLASH_ESCAPES",
				noSlash: true,
			},
			{
				name: "chained collate clauses",
				sql:  "SELECT c COLLATE utf8mb4_bin COLLATE utf8mb4_0900_ai_ci FROM t",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stmt, err := ParseOneWithSQLMode(t.Context(), tc.sql, 1, tc.sqlMode)
				require.NoError(t, err, tc.sql)
				defer stmt.Free()

				opts := []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithReplayableComparisonOps()}
				if tc.noSlash {
					opts = append(opts, tree.WithNoBackslashEscape())
				}
				formatted := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
				reparsed, err := ParseOneWithSQLMode(t.Context(), formatted, 1, tc.sqlMode)
				require.NoError(t, err, "reparse failed for %q", formatted)
				defer reparsed.Free()
				require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, opts...))
			})
		}
	})
}
