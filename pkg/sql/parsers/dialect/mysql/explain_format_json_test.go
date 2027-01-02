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
		checkExplainFormatRoundTrip(t, sql, "json")
	}
}

func TestExplainFormatTreeGrammarAndRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"EXPLAIN FORMAT=TREE SELECT 1",
		"EXPLAIN FORMAT=TrEe SELECT 1 AS tree",
		"EXPLAIN FORMAT='tree' SELECT 1",
		"EXPLAIN FORMAT=\"TREE\" SELECT 1",
		"EXPLAIN (FORMAT TREE) SELECT 1",
	} {
		checkExplainFormatRoundTrip(t, sql, "tree")
	}
	stmt := mustParseStatement(t, context.Background(), "EXPLAIN (ANALYZE FALSE, FORMAT TREE) SELECT 1")
	require.IsType(t, &tree.ExplainStmt{}, stmt)

	analyzeStmt := mustParseStatement(t, context.Background(), "EXPLAIN ANALYZE FORMAT=TREE SELECT 1")
	require.IsType(t, &tree.ExplainAnalyze{}, analyzeStmt)

	phyStmt := mustParseStatement(t, context.Background(), "EXPLAIN PHYPLAN FORMAT=TREE SELECT 1")
	require.IsType(t, &tree.ExplainPhyPlan{}, phyStmt)

	_, err := ParseOne(context.Background(),
		"EXPLAIN FORMAT=TREE SELECT 1 INTO @explain_tree_source UNION SELECT 1", 1)
	require.Error(t, err)
}

func TestSignedIntegerCastReplayFormatPreservesInt64Target(t *testing.T) {
	castType := func(stmt tree.Statement) *tree.InternalType {
		sel := stmt.(*tree.Select).Select.(*tree.SelectClause)
		cast := sel.Exprs[0].Expr.(*tree.CastExpr)
		return &cast.Type.(*tree.T).InternalType
	}

	for _, tc := range []struct {
		sql         string
		wantHeading string
		wantReplay  string
		wantWidth   int32
	}{
		{
			"SELECT CAST(0xffffffffffffffff AS SIGNED INTEGER)",
			"select cast(0xffffffffffffffff as integer)",
			"select cast(0xffffffffffffffff as signed integer)", 64,
		},
		{
			"SELECT CAST(0xffffffffffffffff AS SIGNED INT)",
			"select cast(0xffffffffffffffff as int)",
			"select cast(0xffffffffffffffff as signed int)", 64,
		},
		{
			"SELECT CONVERT(-0x8000000000000000, SIGNED INTEGER)",
			"select cast(-0x8000000000000000 as integer)",
			"select cast(-0x8000000000000000 as signed integer)", 64,
		},
		{
			"SELECT CAST(_binary X'ffffffffffffffff' AS SIGNED INTEGER)",
			"select cast(0xffffffffffffffff as integer)",
			"select cast(_binary 0xffffffffffffffff as signed integer)", 64,
		},
		{
			"SELECT CONVERT(_binary X'', SIGNED INT)",
			"select cast(0x as int)",
			"select cast(_binary X'' as signed int)", 64,
		},
		{"SELECT CAST(X'' AS SIGNED)", "select cast(0x as signed)", "select cast(X'' as signed)", 64},
		{"SELECT CAST(B'' AS SIGNED)", "select cast(0b as signed)", "select cast(B'' as signed)", 64},
		{"SELECT 1::SIGNED INT", "select cast(1 as int)", "select cast(1 as signed int)", 64},
		{"SELECT CAST(1 AS SIGNED)", "select cast(1 as signed)", "select cast(1 as signed)", 64},
		{"SELECT CAST(1 AS INTEGER)", "select cast(1 as integer)", "select cast(1 as integer)", 32},
		{"SELECT CAST(1 AS INT)", "select cast(1 as int)", "select cast(1 as int)", 32},
		{"SELECT CAST(1 AS BIGINT)", "select cast(1 as bigint)", "select cast(1 as bigint)", 64},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, context.Background(), tc.sql)
			defer stmt.Free()
			heading := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithResultHeading())
			require.Equal(t, tc.wantHeading, heading)

			replay := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, tc.wantReplay, replay)
			for _, opt := range []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithQuoteString(true)} {
				require.Equal(t, replay, tree.StringWithOpts(stmt, dialect.MYSQL, opt))
			}

			// Width alone cannot distinguish SIGNED INT from SIGNED INTEGER.
			before := castType(stmt)
			roundTrip := mustParseStatement(t, context.Background(), replay)
			defer roundTrip.Free()
			after := castType(roundTrip)
			require.Equal(t, tc.wantWidth, after.Width)
			require.Equal(t, before.Oid, after.Oid)
			require.Equal(t, before.Unsigned, after.Unsigned)
			require.Equal(t, strings.ToLower(before.FamilyString), strings.ToLower(after.FamilyString))
		})
	}
}

func checkExplainFormatRoundTrip(t *testing.T, sql, format string) {
	t.Helper()
	stmt := mustParseStatement(t, context.Background(), sql)

	explainStmt, ok := stmt.(*tree.ExplainStmt)
	require.True(t, ok, sql)
	require.Len(t, explainStmt.Options, 1)
	require.Equal(t, tree.FormatOption, strings.ToLower(explainStmt.Options[0].Name))
	require.Equal(t, format, strings.ToLower(strings.Trim(explainStmt.Options[0].Value, "'")))

	formatted := tree.String(stmt, dialect.MYSQL)
	roundTrip := mustParseStatement(t, context.Background(), formatted)
	roundTripExplain, ok := roundTrip.(*tree.ExplainStmt)
	require.True(t, ok, formatted)
	require.Equal(t, strings.ToLower(explainStmt.Options[0].Value),
		strings.ToLower(roundTripExplain.Options[0].Value))
}

func TestExplainAnalyzeJSONAndAnalyzeFalseAST(t *testing.T) {
	stmt, err := ParseOne(context.Background(),
		"EXPLAIN ANALYZE FORMAT=JSON SELECT 1", 1)
	require.NoError(t, err)
	analyze, ok := stmt.(*tree.ExplainAnalyze)
	require.True(t, ok)
	require.Len(t, analyze.Options, 2)

	stmt = mustParseStatement(t, context.Background(),
		"EXPLAIN (ANALYZE FALSE, FORMAT JSON) SELECT 1")
	regular, ok := stmt.(*tree.ExplainStmt)
	require.True(t, ok)
	require.Len(t, regular.Options, 2)
}

func TestExplainFormatJSONPreservesSelectIntoValidation(t *testing.T) {
	_, err := ParseOne(context.Background(),
		"EXPLAIN FORMAT=JSON SELECT 1 INTO @explain_json_source", 1)
	require.NoError(t, err)

	_, err = ParseOne(context.Background(),
		"EXPLAIN FORMAT=JSON SELECT 1 INTO @explain_json_source UNION SELECT 1", 1)
	require.Error(t, err)
}

func TestExplainFormatRejectsOutOfScopeFormat(t *testing.T) {
	for _, format := range []string{"TRADITIONAL", "XML"} {
		_, err := ParseOne(context.Background(), "EXPLAIN FORMAT="+format+" SELECT 1", 1)
		require.Error(t, err)
	}
}
