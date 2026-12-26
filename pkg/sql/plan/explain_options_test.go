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
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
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
		{
			name: "malformed verbose with analyze tree is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
				tree.MakeOptionElem(tree.FormatOption, "TREE"),
				tree.MakeOptionElem(tree.VerboseOption, "invalid"),
			},
			mode:    "ANALYZE",
			wantErr: true,
		},
		{
			name: "malformed analyze boolean is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.AnalyzeOption, "invalid"),
			},
			wantErr: true,
		},
		{
			name: "malformed phyplan boolean is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.PhyPlanOption, "invalid"),
			},
			wantErr: true,
		},
		{
			name: "malformed check json is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.CheckOption, "invalid"),
			},
			wantErr: true,
		},
		{
			name: "bare check without payload is rejected",
			options: []tree.OptionElem{
				tree.MakeOptionElem(tree.CheckOption, "NULL"),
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
		// FORMAT=TREE and FORMAT=TRADITIONAL controls & rejections.
		{name: "plain TREE", sql: "EXPLAIN FORMAT=TREE" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "parenthesized TREE", sql: "EXPLAIN (FORMAT TREE)" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "analyze TREE", sql: "EXPLAIN ANALYZE FORMAT=TREE" + query, stmtType: (*tree.ExplainAnalyze)(nil)},
		{name: "parenthesized analyze TREE", sql: "EXPLAIN (ANALYZE, FORMAT TREE)" + query, stmtType: (*tree.ExplainAnalyze)(nil)},
		{name: "plain TRADITIONAL", sql: "EXPLAIN FORMAT=TRADITIONAL" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "parenthesized TRADITIONAL", sql: "EXPLAIN (FORMAT TRADITIONAL)" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{name: "analyze false TRADITIONAL", sql: "EXPLAIN (ANALYZE FALSE, FORMAT TRADITIONAL)" + query, stmtType: (*tree.ExplainStmt)(nil)},
		{
			name:     "analyze TRADITIONAL rejected",
			sql:      "EXPLAIN ANALYZE FORMAT=TRADITIONAL" + query,
			stmtType: (*tree.ExplainAnalyze)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN ANALYZE FORMAT=TRADITIONAL is not supported",
		},
		{
			name:     "parenthesized analyze TRADITIONAL rejected",
			sql:      "EXPLAIN (ANALYZE, FORMAT TRADITIONAL)" + query,
			stmtType: (*tree.ExplainAnalyze)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN ANALYZE FORMAT=TRADITIONAL is not supported",
		},
		{
			name:     "phyplan TRADITIONAL rejected",
			sql:      "EXPLAIN PHYPLAN FORMAT=TRADITIONAL" + query,
			stmtType: (*tree.ExplainPhyPlan)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN PHYPLAN FORMAT=TRADITIONAL is not supported",
		},
		{
			name:     "TRADITIONAL with check rejected",
			sql:      "EXPLAIN (CHECK '[]', FORMAT TRADITIONAL)" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN FORMAT=TRADITIONAL does not support CHECK",
		},
		{
			name:     "phyplan TREE rejected",
			sql:      "EXPLAIN PHYPLAN FORMAT=TREE" + query,
			stmtType: (*tree.ExplainPhyPlan)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN PHYPLAN FORMAT=TREE is not supported",
		},
		{
			name:     "TREE with check rejected",
			sql:      "EXPLAIN (CHECK '[]', FORMAT TREE)" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "EXPLAIN FORMAT=TREE does not support CHECK",
		},
		{
			name:     "DOT format rejected",
			sql:      "EXPLAIN FORMAT='dot'" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrNotSupported,
			errText:  "Unsupport explain format",
		},
		{
			name:     "unknown quoted format rejected",
			sql:      "EXPLAIN FORMAT='xml'" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "invalid explain option",
		},
		{
			name:     "missing format value rejected",
			sql:      "EXPLAIN (FORMAT)" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "invalid explain option",
		},
		{
			name:     "analyze tree with invalid verbose rejected before plan build",
			sql:      "EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE 'invalid')" + query,
			stmtType: (*tree.ExplainAnalyze)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "invalid explain option",
		},
		{
			name:     "analyze tree with valid verbose builds cleanly",
			sql:      "EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE TRUE)" + query,
			stmtType: (*tree.ExplainAnalyze)(nil),
		},
		{
			name:     "invalid analyze boolean rejected before plan build",
			sql:      "EXPLAIN (ANALYZE 'invalid', FORMAT TREE)" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "invalid explain option",
		},
		{
			name:     "invalid phyplan boolean rejected before plan build",
			sql:      "EXPLAIN (PHYPLAN 'invalid')" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "invalid explain option",
		},
		{
			name:     "invalid check payload rejected before plan build",
			sql:      "EXPLAIN (CHECK 'invalid')" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "invalid explain option",
		},
		{
			name:     "bare check option rejected before plan build",
			sql:      "EXPLAIN (CHECK)" + query,
			stmtType: (*tree.ExplainStmt)(nil),
			errCode:  moerr.ErrInvalidInput,
			errText:  "invalid explain option",
		},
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

func TestCoveringIndexAttachesExplainKeyMetadata(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	for _, sql := range []string{
		"select x.a from index_hint_t x force index(idx_a) where x.a = 5",
		"select x.a from index_hint_t x force index(idx_a) order by x.a",
	} {
		t.Run(sql, func(t *testing.T) {
			built, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			idxNode := findFirstIndexScanNode(built)
			require.NotNil(t, idxNode)
			require.NotNil(t, idxNode.TableDef)

			found := ""
			for _, prop := range idxNode.TableDef.Props {
				if prop != nil && prop.Key == "__mo_explain_index_key_cols" {
					found = prop.Value
					break
				}
			}
			require.NotEmpty(t, found, "covering index scan must preserve logical key column metadata")
			require.Contains(t, found, `"n":"a"`)
		})
	}
}

func TestAttachExplainIndexKeyColsDoesNotMutateSharedPropsBackingArray(t *testing.T) {
	// Shared cached index TableDef with spare capacity in Props (len=1, cap=3).
	origProps := make([]*plan.PropertyDef, 1, 3)
	origProps[0] = &plan.PropertyDef{Key: "kind", Value: "r"}
	sharedIdx := &plan.TableDef{
		Name:  "__mo_index_unique_email",
		Cols:  []*plan.ColDef{{Name: "__mo_index_idx_col", Typ: plan.Type{Id: int32(types.T_varchar), Width: 65535}}},
		Props: origProps,
	}
	idxDef := &plan.IndexDef{IndexName: "uk_email", Parts: []string{"email"}}

	makeBase := func(width int32) *plan.TableDef {
		return &plan.TableDef{
			Name:          "users",
			Name2ColIndex: map[string]int32{"email": 0},
			Cols: []*plan.ColDef{{
				Name:    "email",
				NotNull: true,
				Typ:     plan.Type{Id: int32(types.T_varchar), Width: width, NotNullable: true},
			}},
		}
	}

	first := attachExplainIndexKeyCols(sharedIdx, makeBase(32), idxDef)
	second := attachExplainIndexKeyCols(sharedIdx, makeBase(64), idxDef)

	// Backing array slot 1 of sharedIdx.Props must remain untouched.
	require.Len(t, sharedIdx.Props, 1)
	require.Nil(t, origProps[:2][1], "shared catalog Props backing array must not be overwritten")

	// First clone must keep width=32 and unrelated prop; second clone keeps width=64.
	require.Len(t, first.Props, 2)
	require.Equal(t, "kind", first.Props[0].Key)
	require.Contains(t, first.Props[1].Value, `"w":32`)

	require.Len(t, second.Props, 2)
	require.Equal(t, "kind", second.Props[0].Key)
	require.Contains(t, second.Props[1].Value, `"w":64`)

	// Re-attaching onto a clone that already carries the explain property must
	// replace it uniquely rather than duplicating it.
	replaced := attachExplainIndexKeyCols(first, makeBase(128), idxDef)
	require.Len(t, replaced.Props, 2)
	require.Equal(t, "kind", replaced.Props[0].Key)
	require.Contains(t, replaced.Props[1].Value, `"w":128`)

	// Concurrent attachments on the same spare-capacity TableDef must be race-free.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		w := int32(16 + g*8)
		wg.Add(1)
		go func(width int32) {
			defer wg.Done()
			c := attachExplainIndexKeyCols(sharedIdx, makeBase(width), idxDef)
			require.Len(t, c.Props, 2)
			require.Equal(t, "kind", c.Props[0].Key)
		}(w)
	}
	wg.Wait()
	require.Nil(t, origProps[:2][1])
}

func TestBuildPlanRejectsMalformedQuotedExplainOptions(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext()

	for _, sql := range []string{
		`EXPLAIN (ANALYZE, FORMAT 'TREE"') SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE, FORMAT '"TREE') SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE, FORMAT '"TREE"') SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE, FORMAT '''TREE''') SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE, FORMAT '""TREE""') SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE, FORMAT ' TREE ') SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE ' TRUE ', FORMAT TREE) SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE '"TRUE"', FORMAT TREE) SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE 'TRUE"', FORMAT TREE) SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE 'FALSE"', FORMAT TREE) SELECT n_nationkey FROM nation`,
		`EXPLAIN (VERBOSE ' TRUE ') SELECT n_nationkey FROM nation`,
		`EXPLAIN (VERBOSE 'TRUE"') SELECT n_nationkey FROM nation`,
		`EXPLAIN (PHYPLAN 'TRUE"') SELECT n_nationkey FROM nation`,
	} {
		t.Run("reject_"+sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			built, err := BuildPlan(ctx, stmt, false)
			require.Nil(t, built)
			require.Truef(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "sql=%q got=%v", sql, err)

			// Stored-procedure replay formats with WithQuoteString(true) and reparses;
			// BuildPlan must still reject the reparsed AST with ErrInvalidInput.
			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteString(true))
			reparsed, err := mysql.ParseOne(ctx.GetContext(), formatted, 1)
			require.NoError(t, err, formatted)
			built, err = BuildPlan(ctx, reparsed, false)
			require.Nil(t, built)
			require.Truef(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "formatted=%q got=%v", formatted, err)
		})
	}

	for _, sql := range []string{
		`EXPLAIN (ANALYZE, FORMAT 'TREE') SELECT n_nationkey FROM nation`,
		`EXPLAIN (ANALYZE true, FORMAT "TREE") SELECT n_nationkey FROM nation`,
		`EXPLAIN FORMAT=TRADITIONAL SELECT n_nationkey FROM nation`,
	} {
		t.Run("valid_"+sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			built, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			require.NotNil(t, built.GetQuery())
		})
	}
}
