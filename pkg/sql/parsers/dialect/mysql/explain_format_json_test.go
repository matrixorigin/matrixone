// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestExplainFormatJSONGrammarAndRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"EXPLAIN FORMAT=JSON SELECT 1",
		"explain format = 'json' select 1",
		"EXPLAIN FORMAT = \"JSON\" SELECT 1",
		"EXPLAIN (FORMAT JSON) SELECT 1",
	} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)

		explainStmt, ok := stmt.(*tree.ExplainStmt)
		require.True(t, ok, sql)
		require.Len(t, explainStmt.Options, 1)
		require.Equal(t, tree.FormatOption, strings.ToLower(explainStmt.Options[0].Name))
		require.Equal(t, "json", strings.ToLower(strings.Trim(explainStmt.Options[0].Value, "'")))

		formatted := tree.String(stmt, dialect.MYSQL)
		roundTrip, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, formatted)
		roundTripExplain, ok := roundTrip.(*tree.ExplainStmt)
		require.True(t, ok, formatted)
		require.Equal(t, strings.ToLower(explainStmt.Options[0].Value),
			strings.ToLower(roundTripExplain.Options[0].Value))
	}
}

func TestExplainAnalyzeJSONAndAnalyzeFalseAST(t *testing.T) {
	stmt, err := ParseOne(context.Background(),
		"EXPLAIN ANALYZE FORMAT=JSON SELECT 1", 1)
	require.NoError(t, err)
	analyze, ok := stmt.(*tree.ExplainAnalyze)
	require.True(t, ok)
	require.Len(t, analyze.Options, 2)

	stmt, err = ParseOne(context.Background(),
		"EXPLAIN PHYPLAN FORMAT=JSON SELECT 1", 1)
	require.NoError(t, err)
	phyplan, ok := stmt.(*tree.ExplainPhyPlan)
	require.True(t, ok)
	require.Len(t, phyplan.Options, 2)

	stmt, err = ParseOne(context.Background(),
		"EXPLAIN (ANALYZE FALSE, FORMAT JSON) SELECT 1", 1)
	require.NoError(t, err)
	regular, ok := stmt.(*tree.ExplainStmt)
	require.True(t, ok)
	require.Len(t, regular.Options, 2)
}

func TestExplainFormatJSONRejectsOutOfScopeFormat(t *testing.T) {
	for _, sql := range []string{
		"EXPLAIN FORMAT=XML SELECT 1",
		"EXPLAIN (FORMAT XML) SELECT 1",
		"EXPLAIN ANALYZE FORMAT=XML SELECT 1",
	} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}

func TestExplainFormatTreeAndTraditionalGrammarAndRoundTrip(t *testing.T) {
	cases := []struct {
		sql    string
		format string
		isAnz  bool
	}{
		{sql: "EXPLAIN FORMAT=TREE SELECT 1", format: "tree"},
		{sql: "explain format = 'tree' select 1", format: "tree"},
		{sql: `EXPLAIN FORMAT = "TREE" SELECT 1`, format: "tree"},
		{sql: "EXPLAIN (FORMAT TREE) SELECT 1", format: "tree"},
		{sql: "EXPLAIN (FORMAT 'TrEe') SELECT 1", format: "tree"},
		{sql: "EXPLAIN ANALYZE FORMAT=TREE SELECT 1", format: "tree", isAnz: true},
		{sql: "EXPLAIN ANALYZE FORMAT='tree' SELECT 1", format: "tree", isAnz: true},
		{sql: "EXPLAIN (ANALYZE, FORMAT TREE) SELECT 1", format: "tree", isAnz: true},
		{sql: "EXPLAIN (ANALYZE TRUE, FORMAT TREE) SELECT 1", format: "tree", isAnz: true},
		{sql: "EXPLAIN (ANALYZE FALSE, FORMAT TREE) SELECT 1", format: "tree"},
		{sql: "EXPLAIN (VERBOSE, FORMAT TREE) SELECT 1", format: "tree"},
		{sql: "EXPLAIN FORMAT=TRADITIONAL SELECT 1", format: "traditional"},
		{sql: "explain format = 'traditional' select 1", format: "traditional"},
		{sql: `EXPLAIN FORMAT = "TRADITIONAL" SELECT 1`, format: "traditional"},
		{sql: "EXPLAIN (FORMAT TRADITIONAL) SELECT 1", format: "traditional"},
		{sql: "EXPLAIN (FORMAT 'TrAdItIoNaL') SELECT 1", format: "traditional"},
		{sql: "EXPLAIN (ANALYZE FALSE, FORMAT TRADITIONAL) SELECT 1", format: "traditional"},
		{sql: "EXPLAIN ANALYZE FORMAT=TRADITIONAL SELECT 1", format: "traditional", isAnz: true},
		{sql: "EXPLAIN (ANALYZE, FORMAT TRADITIONAL) SELECT 1", format: "traditional", isAnz: true},
	}

	extractFormat := func(options []tree.OptionElem) string {
		for _, opt := range options {
			if strings.EqualFold(opt.Name, tree.FormatOption) {
				return strings.ToLower(opt.Value)
			}
		}
		return ""
	}

	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), tc.sql, 1)
			require.NoError(t, err, tc.sql)

			if tc.isAnz {
				analyzeStmt, ok := stmt.(*tree.ExplainAnalyze)
				require.True(t, ok, tc.sql)
				require.Equal(t, tc.format, extractFormat(analyzeStmt.Options))
			} else {
				explainStmt, ok := stmt.(*tree.ExplainStmt)
				require.True(t, ok, tc.sql)
				require.Equal(t, tc.format, extractFormat(explainStmt.Options))
			}

			formatted := tree.String(stmt, dialect.MYSQL)
			roundTrip, err := ParseOne(context.Background(), formatted, 1)
			require.NoError(t, err, formatted)
			if tc.isAnz {
				rtAnalyze, ok := roundTrip.(*tree.ExplainAnalyze)
				require.True(t, ok, formatted)
				require.Equal(t, tc.format, extractFormat(rtAnalyze.Options))
			} else {
				rtExplain, ok := roundTrip.(*tree.ExplainStmt)
				require.True(t, ok, formatted)
				require.Equal(t, tc.format, extractFormat(rtExplain.Options))
			}
		})
	}

	for _, prepSQL := range []string{
		"PREPARE s FROM EXPLAIN FORMAT=TREE SELECT ?",
		"PREPARE s FROM EXPLAIN ANALYZE FORMAT=TREE SELECT ?",
		"PREPARE s FROM EXPLAIN FORMAT=TRADITIONAL SELECT ?",
		"PREPARE s FROM EXPLAIN (FORMAT TRADITIONAL) SELECT ?",
	} {
		prepStmt, err := ParseOne(context.Background(), prepSQL, 1)
		require.NoError(t, err, prepSQL)
		_, ok := prepStmt.(*tree.PrepareStmt)
		require.True(t, ok, prepSQL)
	}
}

func TestExplainTreeAndTraditionalNonReservedIdentifiers(t *testing.T) {
	queries := []string{
		"CREATE TABLE tree (traditional INT, tree VARCHAR(20))",
		"CREATE TABLE traditional (tree INT, traditional INT)",
		"SELECT tree, traditional FROM tree WHERE traditional = 1",
		"SELECT 1 tree, 2 traditional",
		"SELECT 1 AS tree, 2 AS traditional",
		"SELECT tree.traditional FROM tree AS traditional",
		"SELECT t.a FROM tbl tree JOIN tbl traditional ON tree.a = traditional.a",
		"WITH tree AS (SELECT 1 AS traditional) SELECT traditional FROM tree",
		"WITH traditional AS (SELECT 1 AS tree) SELECT tree FROM traditional",
		"SELECT SUM(a) OVER tree, COUNT(*) OVER traditional FROM t WINDOW tree AS (ORDER BY a), traditional AS (PARTITION BY b)",
		"SET @tree = 1, @traditional = 2",
		"SELECT @tree, @traditional",
		"INSERT INTO tree (tree, traditional) VALUES ('x', 1)",
		"UPDATE traditional SET tree = 2 WHERE traditional = 1",
		"DELETE FROM tree WHERE traditional = 1",
		// Direct ID-only grammar contexts (roles, named Iceberg refs, unqualified generic functions).
		"CREATE ROLE tree",
		"CREATE ROLE traditional",
		"SET ROLE tree",
		"SET ROLE traditional",
		"DROP ROLE tree",
		"DROP ROLE traditional",
		"GRANT SELECT ON TABLE t TO tree",
		"REVOKE SELECT ON TABLE t FROM traditional",
		"SHOW RULES ON ROLE tree",
		"SHOW RULES ON ROLE traditional",
		"SELECT * FROM gold_orders FOR ICEBERG REF tree",
		"SELECT * FROM gold_orders FOR ICEBERG REF traditional",
		"SELECT tree(1)",
		"SELECT traditional(1)",
	}
	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, sql)
			require.NotNil(t, stmt)
		})
	}
}

func TestExplainOptionLiteralQuotesPreservedAndRejectedByValidation(t *testing.T) {
	ctx := context.Background()

	// Valid quoted SQL strings have outer delimiters stripped by the lexer and pass validation.
	for _, tc := range []struct {
		sql        string
		wantFormat string
		wantAnz    bool
	}{
		{sql: "EXPLAIN (ANALYZE, FORMAT 'TREE') SELECT 1", wantFormat: "tree", wantAnz: true},
		{sql: `EXPLAIN (ANALYZE true, FORMAT "TREE") SELECT 1`, wantFormat: "tree", wantAnz: true},
		{sql: "EXPLAIN FORMAT=TRADITIONAL SELECT 1", wantFormat: "traditional", wantAnz: false},
		{sql: "EXPLAIN FORMAT='traditional' SELECT 1", wantFormat: "traditional", wantAnz: false},
	} {
		t.Run("valid_"+tc.sql, func(t *testing.T) {
			stmt, err := ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			var opts []tree.OptionElem
			mode := ""
			switch s := stmt.(type) {
			case *tree.ExplainStmt:
				opts = s.Options
			case *tree.ExplainAnalyze:
				opts = s.Options
				mode = "ANALYZE"
			default:
				t.Fatalf("unexpected statement type %T", stmt)
			}
			parsed, err := tree.ParseExplainOptions(ctx, opts, mode)
			require.NoError(t, err)
			require.Equal(t, tc.wantFormat, parsed.Format)
			require.Equal(t, tc.wantAnz, parsed.Analyze)
		})
	}

	// Malformed literal quotes or whitespace inside SQL string literals remain in
	// OptionElem.Value after scanning, survive AST Format -> reparse losslessly
	// across default/procedure/NO_BACKSLASH_ESCAPES formatting modes, and must be
	// rejected by tree.ParseExplainOptions before and after reparsing.
	extractExplainOpts := func(t *testing.T, stmt tree.Statement) ([]tree.OptionElem, string) {
		t.Helper()
		if prep, ok := stmt.(*tree.PrepareStmt); ok {
			stmt = prep.Stmt
		}
		switch s := stmt.(type) {
		case *tree.ExplainStmt:
			return s.Options, ""
		case *tree.ExplainAnalyze:
			return s.Options, "ANALYZE"
		case *tree.ExplainPhyPlan:
			return s.Options, "PHYPLAN"
		default:
			t.Fatalf("unexpected statement type %T", stmt)
			return nil, ""
		}
	}

	for _, tc := range []struct {
		sql     string
		errText string
	}{
		{sql: `EXPLAIN (ANALYZE, FORMAT 'TREE"') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE, FORMAT '"TREE') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE, FORMAT '"TREE"') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE, FORMAT '''TREE''') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE, FORMAT '""TREE""') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE, FORMAT ' TREE ') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE, FORMAT '') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE, FORMAT 'a\\b') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `EXPLAIN (ANALYZE ' TRUE ', FORMAT TREE) DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'analyze'"},
		{sql: `EXPLAIN (ANALYZE '"TRUE"', FORMAT TREE) DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'analyze'"},
		{sql: `EXPLAIN (ANALYZE 'TRUE"', FORMAT TREE) DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'analyze'"},
		{sql: `EXPLAIN (ANALYZE 'FALSE"', FORMAT TREE) DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'analyze'"},
		{sql: `EXPLAIN (VERBOSE ' TRUE ') SELECT 1`, errText: "invalid explain option 'verbose'"},
		{sql: `EXPLAIN (VERBOSE 'TRUE"') SELECT 1`, errText: "invalid explain option 'verbose'"},
		{sql: `EXPLAIN (PHYPLAN ' TRUE ') SELECT 1`, errText: "invalid explain option 'phyplan'"},
		{sql: `EXPLAIN (PHYPLAN 'TRUE"') SELECT 1`, errText: "invalid explain option 'phyplan'"},
		{sql: `PREPARE p_bad FROM EXPLAIN (ANALYZE, FORMAT ' TREE ') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
		{sql: `PREPARE p_bad FROM EXPLAIN (ANALYZE, FORMAT '"TREE"') DELETE FROM t WHERE id = 1`, errText: "invalid explain option 'format'"},
	} {
		t.Run("reject_"+tc.sql, func(t *testing.T) {
			stmt, err := ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			opts, mode := extractExplainOpts(t, stmt)
			_, err = tree.ParseExplainOptions(ctx, opts, mode)
			require.Error(t, err)
			require.Contains(t, strings.ToLower(err.Error()), tc.errText)

			// Verify AST Format -> reparse preserves exact OptionElem payloads across
			// default formatting, stored-procedure formatting (WithQuoteString(true)),
			// and NO_BACKSLASH_ESCAPES formatting.
			for _, fm := range []struct {
				name      string
				fmtOpts   []tree.FmtCtxOption
				parseMode string
			}{
				{name: "default", fmtOpts: nil, parseMode: ""},
				{name: "procedure_quote_string", fmtOpts: []tree.FmtCtxOption{tree.WithQuoteString(true)}, parseMode: ""},
				{name: "no_backslash_escapes", fmtOpts: []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithNoBackslashEscape()}, parseMode: "NO_BACKSLASH_ESCAPES"},
			} {
				formatted := tree.StringWithOpts(stmt, dialect.MYSQL, fm.fmtOpts...)
				reparsed, err := ParseOneWithSQLMode(ctx, formatted, 1, fm.parseMode)
				require.NoError(t, err, "mode=%s formatted=%s", fm.name, formatted)
				rtOpts, rtMode := extractExplainOpts(t, reparsed)
				require.Equal(t, opts, rtOpts, "mode=%s formatted=%s", fm.name, formatted)
				require.Equal(t, mode, rtMode, "mode=%s formatted=%s", fm.name, formatted)
				_, err = tree.ParseExplainOptions(ctx, rtOpts, rtMode)
				require.Error(t, err, "mode=%s formatted=%s", fm.name, formatted)
				require.Contains(t, strings.ToLower(err.Error()), tc.errText)
			}
		})
	}

	// CHECK JSON payload also round-trips losslessly through AST Format -> reparse.
	checkStmt, err := ParseOne(ctx, `EXPLAIN (CHECK '["Project", "Table Scan"]') SELECT 1`, 1)
	require.NoError(t, err)
	checkOpts, checkMode := extractExplainOpts(t, checkStmt)
	checkFormatted := tree.StringWithOpts(checkStmt, dialect.MYSQL, tree.WithQuoteString(true))
	checkReparsed, err := ParseOne(ctx, checkFormatted, 1)
	require.NoError(t, err, checkFormatted)
	rtCheckOpts, rtCheckMode := extractExplainOpts(t, checkReparsed)
	require.Equal(t, checkOpts, rtCheckOpts)
	require.Equal(t, checkMode, rtCheckMode)
	parsedCheck, err := tree.ParseExplainOptions(ctx, rtCheckOpts, rtCheckMode)
	require.NoError(t, err)
	require.Equal(t, []string{"Project", "Table Scan"}, parsedCheck.CheckExpr)
}
