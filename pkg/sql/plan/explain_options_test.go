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

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestValidateExplainOptionsBeforePlan(t *testing.T) {
	tests := []struct {
		name    string
		options []tree.OptionElem
		mode    string
		wantErr bool
	}{
		{
			name: "analyze false JSON remains ordinary",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.AnalyzeOption, "FALSE"),
				tree.MakeOptionElem(tree.FormatOption, "JSON"),
			},
		},
		{
			name: "duplicate is rejected before execution mode",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.FormatOption, "JSON"),
				tree.MakeOptionElem(tree.FormatOption, "TEXT"),
			},
			wantErr: true,
		},
		{
			name: "analyze JSON is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.FormatOption, "JSON"),
			},
			mode:    "ANALYZE",
			wantErr: true,
		},
		{
			name: "phyplan JSON is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.FormatOption, "JSON"),
			},
			mode:    "PHYPLAN",
			wantErr: true,
		},
		{
			name: "JSON check is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.FormatOption, "JSON"),
				tree.MakeOptionElem(tree.CheckOption, "[]"),
			},
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateExplainOptions(context.Background(), test.options, test.mode)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestBuildPlanRejectsUnsupportedExplainJSONModes drives parsed EXPLAIN
// statements through BuildPlan. FORMAT=JSON is a plan-only output: execution
// modes (ANALYZE, PHYPLAN) and CHECK must be rejected as NotSupported before a
// plan is built, duplicate options are InvalidInput, and the non-JSON or
// disabled-mode neighbours must still produce an ordinary query plan.
func TestBuildPlanRejectsUnsupportedExplainJSONModes(t *testing.T) {
	const query = " SELECT n_nationkey FROM nation"
	tests := []struct {
		name     string
		sql      string
		stmtType any
		errCode  uint16
		errText  string
	}{
		{
			name:     "analyze JSON statement",
			sql:      "EXPLAIN ANALYZE FORMAT=JSON" + query,
			stmtType: (*tree.ExplainAnalyze)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN ANALYZE FORMAT=JSON is not supported",
		},
		{
			name:     "parenthesized analyze true JSON",
			sql:      "EXPLAIN (ANALYZE TRUE, FORMAT JSON)" + query,
			stmtType: (*tree.ExplainAnalyze)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN ANALYZE FORMAT=JSON is not supported",
		},
		{
			name:     "phyplan JSON statement",
			sql:      "EXPLAIN PHYPLAN FORMAT=JSON" + query,
			stmtType: (*tree.ExplainPhyPlan)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN PHYPLAN FORMAT=JSON is not supported",
		},
		{
			name:     "parenthesized phyplan true JSON",
			sql:      "EXPLAIN (PHYPLAN TRUE, FORMAT JSON)" + query,
			stmtType: (*tree.ExplainPhyPlan)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN PHYPLAN FORMAT=JSON is not supported",
		},
		{
			name:     "JSON with check",
			sql:      "EXPLAIN (CHECK '[]', FORMAT JSON)" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN FORMAT=JSON does not support CHECK",
		},
		{
			name:     "duplicate format option",
			sql:      "EXPLAIN (FORMAT JSON, FORMAT TEXT)" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "duplicate explain option",
		},
		{
			name:     "duplicate analyze option in analyze mode",
			sql:      "EXPLAIN (ANALYZE TRUE, ANALYZE FALSE)" + query,
			stmtType: (*tree.ExplainAnalyze)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "duplicate explain option",
		},
		{
			name:     "duplicate phyplan option in phyplan mode",
			sql:      "EXPLAIN (PHYPLAN TRUE, PHYPLAN FALSE)" + query,
			stmtType: (*tree.ExplainPhyPlan)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "duplicate explain option",
		},
		// Controls: the same option families that must keep building.
		{name: "plain JSON", sql: "EXPLAIN FORMAT=JSON" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "analyze false JSON", sql: "EXPLAIN (ANALYZE FALSE, FORMAT JSON)" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "phyplan false JSON", sql: "EXPLAIN (PHYPLAN FALSE, FORMAT JSON)" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "check with text format", sql: "EXPLAIN (CHECK '[]', FORMAT TEXT)" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "analyze text", sql: "EXPLAIN ANALYZE" + query, stmtType: (*tree.ExplainAnalyze)(nil)},
		{name: "phyplan text", sql: "EXPLAIN PHYPLAN" + query, stmtType: (*tree.ExplainPhyPlan)(nil)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ctx := mock.CurrentContext()
			stmt, err := mysql.ParseOne(ctx.GetContext(), test.sql, 1)
			require.NoError(t, err)
			require.IsType(t, test.stmtType, stmt)

			built, err := BuildPlan(ctx, stmt, false)
			if test.errCode == 0 {
				require.NoError(t, err)
				require.NotNil(t, built.GetQuery())
				require.Equal(t, "nation", built.GetQuery().Nodes[0].TableDef.GetName())
				return
			}
			require.Nil(t, built)
			require.Truef(t, moerr.IsMoErrCode(err, test.errCode), "unexpected error class: %v", err)
			require.ErrorContains(t, err, test.errText)
		})
	}
}

// TestBuildPlanExplainStmtGuardsExecutionModeOptions is a defensive contract:
// the parser routes enabled ANALYZE/PHYPLAN options to dedicated statement
// types, but BuildPlan must reject an ExplainStmt that still carries an
// enabled execution option with FORMAT=JSON (for example one constructed by a
// rewrite) instead of silently producing JSON without executing the query.
func TestBuildPlanExplainStmtGuardsExecutionModeOptions(t *testing.T) {
	tests := []struct {
		name    string
		option  tree.OptionElem
		errText string
	}{
		{name: "analyze null", option: tree.MakeOptionElem(tree.AnalyzeOption, "NULL"), errText: "EXPLAIN ANALYZE FORMAT=JSON"},
		{name: "phyplan true", option: tree.MakeOptionElem(tree.PhyPlanOption, "TRUE"), errText: "EXPLAIN PHYPLAN FORMAT=JSON"},
		{name: "phyplan null", option: tree.MakeOptionElem(tree.PhyPlanOption, "NULL"), errText: "EXPLAIN PHYPLAN FORMAT=JSON"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ctx := mock.CurrentContext()
			inner, err := mysql.ParseOne(ctx.GetContext(), "SELECT n_nationkey FROM nation", 1)
			require.NoError(t, err)

			stmt := tree.NewExplainStmt(inner, "json")
			stmt.Options = []tree.OptionElem{test.option, tree.MakeOptionElem(tree.FormatOption, "JSON")}
			built, err := BuildPlan(ctx, stmt, false)
			require.Nil(t, built)
			require.Truef(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "unexpected error class: %v", err)
			require.ErrorContains(t, err, test.errText)

			// Nearest control: the same option without JSON output builds.
			stmt.Options = []tree.OptionElem{test.option, tree.MakeOptionElem(tree.FormatOption, "TEXT")}
			built, err = BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			require.NotNil(t, built.GetQuery())
		})
	}
}
