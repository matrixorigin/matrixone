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
	for _, tc := range []struct {
		sql           string
		wantHeading   string
		wantReplay    string
		wantReparsedT int32
	}{
		{
			sql:           "SELECT CAST(0xffffffffffffffff AS SIGNED INTEGER)",
			wantHeading:   "select cast(0xffffffffffffffff as integer)",
			wantReplay:    "select cast(0xffffffffffffffff as signed)",
			wantReparsedT: 64,
		},
		{
			sql:           "SELECT CAST(0xffffffffffffffff AS SIGNED INT)",
			wantHeading:   "select cast(0xffffffffffffffff as int)",
			wantReplay:    "select cast(0xffffffffffffffff as signed)",
			wantReparsedT: 64,
		},
		{
			sql:           "SELECT CONVERT(-0x8000000000000000, SIGNED INTEGER)",
			wantHeading:   "select cast(-0x8000000000000000 as integer)",
			wantReplay:    "select cast(-0x8000000000000000 as signed)",
			wantReparsedT: 64,
		},
		{
			sql:           "SELECT CAST(1 AS INTEGER)",
			wantHeading:   "select cast(1 as integer)",
			wantReplay:    "select cast(1 as integer)",
			wantReparsedT: 32,
		},
		{
			sql:           "SELECT CAST(1 AS INT)",
			wantHeading:   "select cast(1 as int)",
			wantReplay:    "select cast(1 as int)",
			wantReparsedT: 32,
		},
		{
			sql:           "SELECT CAST(1 AS BIGINT)",
			wantHeading:   "select cast(1 as bigint)",
			wantReplay:    "select cast(1 as bigint)",
			wantReparsedT: 64,
		},
	} {
		stmt := mustParseStatement(t, context.Background(), tc.sql)
		require.Equal(t, tc.wantHeading, tree.String(stmt, dialect.MYSQL), tc.sql)

		for _, opt := range []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithQuoteString(true)} {
			replay := tree.StringWithOpts(stmt, dialect.MYSQL, opt)
			require.Equal(t, tc.wantReplay, replay, tc.sql)

			roundTrip := mustParseStatement(t, context.Background(), replay)
			sel := roundTrip.(*tree.Select).Select.(*tree.SelectClause)
			cast := sel.Exprs[0].Expr.(*tree.CastExpr)
			require.Equal(t, tc.wantReparsedT, cast.Type.(*tree.T).InternalType.Width, tc.sql)
		}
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
