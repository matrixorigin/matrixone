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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func parseSingleSelectForParenTest(t *testing.T, sqlText string) *tree.Select {
	t.Helper()
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sqlText, 1)
	require.NoError(t, err, sqlText)
	sel, ok := stmt.(*tree.Select)
	require.True(t, ok, sqlText)
	return sel
}

func newParenTestOptimizer(t *testing.T) (*MockOptimizer, *MockCompilerContext) {
	t.Helper()
	compiler := NewMockCompilerContext(true, newPlanTestProcess(t))
	t.Cleanup(compiler.GetProcess().Free)
	compiler.tables["ps_t"] = &TableDef{
		Name:   "ps_t",
		DbName: "db",
		Cols: []*ColDef{
			{Name: "a", Typ: planpb.Type{Id: 23, Width: 32}},
			{Name: "b", Typ: planpb.Type{Id: 23, Width: 32}},
		},
	}
	compiler.objects["ps_t"] = &ObjectRef{SchemaName: "db", ObjName: "ps_t", Obj: int64(801)}
	compiler.tables["ps_dst"] = &TableDef{
		Name:   "ps_dst",
		DbName: "db",
		Pkey:   &planpb.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName, Names: []string{catalog.FakePrimaryKeyColName}},
		Cols: []*ColDef{
			{Name: "a", Typ: planpb.Type{Id: 23, Width: 32}},
		},
	}
	compiler.objects["ps_dst"] = &ObjectRef{SchemaName: "db", ObjName: "ps_dst", Obj: int64(802)}
	return &MockOptimizer{ctxt: *compiler}, compiler
}

func TestWrapParenthesizedPaginationUnit(t *testing.T) {
	t.Run("nil_and_single_stage_decline", func(t *testing.T) {
		_, _, _, ok := wrapParenthesizedPagination(nil, false, nil, nil, nil)
		require.False(t, ok)

		for _, sqlText := range []string{
			"SELECT a FROM ps_t ORDER BY a LIMIT 1",
			"(SELECT a FROM ps_t) ORDER BY b DESC",
			"(SELECT a FROM ps_t LIMIT 1) ORDER BY b DESC",
			"(((SELECT a FROM ps_t))) ORDER BY b DESC",
		} {
			sel := parseSingleSelectForParenTest(t, sqlText)
			_, _, _, ok = wrapParenthesizedPagination(sel, false, nil, sel, nil)
			require.False(t, ok, "single-stage query must stay on native peel: %s", sqlText)
		}
	})

	t.Run("guard_declines_with_rank_window_lock_into_export_and_remap", func(t *testing.T) {
		// WITH on outer or inner wrapper declines
		withOuter := parseSingleSelectForParenTest(t, "WITH q AS (SELECT 1 AS a) ((SELECT a FROM q ORDER BY a LIMIT 2) ORDER BY a DESC)")
		_, _, _, ok := wrapParenthesizedPagination(withOuter, false, nil, withOuter, nil)
		require.False(t, ok)

		withInner := parseSingleSelectForParenTest(t, "(WITH q AS (SELECT 1 AS a) (SELECT a FROM q ORDER BY a LIMIT 2)) ORDER BY a DESC")
		_, _, _, ok = wrapParenthesizedPagination(withInner, false, nil, withInner, nil)
		require.False(t, ok)

		// BY RANK declines
		rankSel := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC LIMIT 1 BY RANK WITH OPTION 'mode=force'")
		_, _, _, ok = wrapParenthesizedPagination(rankSel, false, nil, rankSel, nil)
		require.False(t, ok)

		// TimeWindow declines (both outer and inner)
		twOuter := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
		twOuter.TimeWindow = &tree.TimeWindow{}
		_, _, _, ok = wrapParenthesizedPagination(twOuter, false, nil, twOuter, nil)
		require.False(t, ok)

		twInner := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
		twInner.Select.(*tree.ParenSelect).Select.TimeWindow = &tree.TimeWindow{}
		_, _, _, ok = wrapParenthesizedPagination(twInner, false, nil, twInner, nil)
		require.False(t, ok)

		// SelectLockInfo, DeprecatedInto, IsPerform decline
		for _, mutate := range []func(*tree.Select){
			func(s *tree.Select) { s.SelectLockInfo = &tree.SelectLockInfo{} },
			func(s *tree.Select) { s.DeprecatedInto = true },
			func(s *tree.Select) { s.IsPerform = true },
			func(s *tree.Select) { s.Select.(*tree.ParenSelect).Select.RewriteOption = &tree.RewriteOption{} },
		} {
			s := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
			mutate(s)
			_, _, _, ok = wrapParenthesizedPagination(s, false, nil, s, nil)
			require.False(t, ok)
		}

		// Nil ParenSelect child declines safely
		nilChild := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
		nilChild.Select.(*tree.ParenSelect).Select = nil
		_, _, _, ok = wrapParenthesizedPagination(nilChild, false, nil, nilChild, nil)
		require.False(t, ok)

		// Ep ownership rules
		epSel := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
		epSel.Ep = &tree.ExportParam{FilePath: "a.csv"}
		otherOwner := &tree.Select{Ep: &tree.ExportParam{FilePath: "b.csv"}}
		_, _, _, ok = wrapParenthesizedPagination(epSel, false, otherOwner, epSel, nil)
		require.False(t, ok, "mismatched exportOwner at root must decline")
		_, _, _, ok = wrapParenthesizedPagination(epSel, false, epSel, epSel, nil)
		require.True(t, ok, "matching exportOwner at root must succeed")

		nonRootEp := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
		nonRootEp.Select.(*tree.ParenSelect).Select.Ep = &tree.ExportParam{FilePath: "inner.csv"}
		_, _, _, ok = wrapParenthesizedPagination(nonRootEp, false, nonRootEp, nonRootEp, nil)
		require.False(t, ok, "non-root Ep without matching exportOwner must decline")

		// Non-root IntoVars declines, root IntoVars succeeds
		nonRootInto := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
		nonRootInto.Select.(*tree.ParenSelect).Select.IntoVars = []*tree.VarExpr{{Name: "x"}}
		_, _, _, ok = wrapParenthesizedPagination(nonRootInto, false, nil, nonRootInto, nil)
		require.False(t, ok)

		rootInto := parseSingleSelectForParenTest(t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC")
		rootInto.IntoVars = []*tree.VarExpr{{Name: "x"}}
		_, _, _, ok = wrapParenthesizedPagination(rootInto, false, nil, rootInto, nil)
		require.True(t, ok)
	})

	t.Run("transparent_attachment_empty_shells_and_ast_immutability", func(t *testing.T) {
		sqlText := "(((SELECT a FROM ps_t) ORDER BY b LIMIT ?)) ORDER BY a DESC LIMIT ?"
		sel := parseSingleSelectForParenTest(t, sqlText)
		innerShell := sel.Select.(*tree.ParenSelect).Select
		innerParen := innerShell.Select.(*tree.ParenSelect).Select
		origInnerOrder := innerParen.OrderBy[0]
		origInnerLimit := innerParen.Limit
		origOuterOrder := sel.OrderBy[0]
		origOuterLimit := sel.Limit
		origTermClause := innerParen.Select.(*tree.ParenSelect).Select.Select.(*tree.SelectClause)

		wrapped, pages, memo, ok := wrapParenthesizedPagination(sel, true, nil, sel, nil)
		require.True(t, ok)
		require.Len(t, pages, 1)
		require.Equal(t, wrapped, pages[0])
		// Outer page uses __mo_paren_page_0
		sc := wrapped.Select.(*tree.SelectClause)
		aliased := sc.From.Tables[0].(*tree.AliasedTableExpr)
		require.Equal(t, "__mo_paren_page_0", string(aliased.As.Alias))

		// Innermost stage (ORDER BY b LIMIT ?) was transparently attached to cloned terminal
		clonedTerm := aliased.Expr.(*tree.ParenTableExpr).Expr.(*tree.Select)
		require.Len(t, clonedTerm.OrderBy, 1)
		require.NotNil(t, clonedTerm.Limit)
		require.NotSame(t, origInnerOrder, clonedTerm.OrderBy[0])
		require.NotSame(t, origInnerLimit, clonedTerm.Limit)
		require.NotSame(t, origOuterOrder, wrapped.OrderBy[0])
		require.NotSame(t, origOuterLimit, wrapped.Limit)

		// Parameter offsets remain intact (1 then 2)
		innerParam := clonedTerm.Limit.Count.(*tree.ParamExpr)
		outerParam := wrapped.Limit.Count.(*tree.ParamExpr)
		require.Equal(t, 1, innerParam.Offset)
		require.Equal(t, 2, outerParam.Offset)

		// Clause correspondence records cloned terminal's SelectClause -> original terminal's SelectClause
		clonedTermClause := clonedTerm.Select.(*tree.SelectClause)
		require.NotSame(t, origTermClause, clonedTermClause)
		require.Equal(t, origTermClause, memo[clonedTermClause])

		// Original AST remains untouched
		require.Nil(t, innerParen.Select.(*tree.ParenSelect).Select.OrderBy)
		require.Nil(t, innerParen.Select.(*tree.ParenSelect).Select.Limit)
		require.Equal(t, strings.ToLower(sqlText), strings.ReplaceAll(tree.String(sel, dialect.MYSQL), "`", ""))
	})

	t.Run("multi_stage_no_ownLimitCompose_and_S4_S5", func(t *testing.T) {
		sel := parseSingleSelectForParenTest(t, "((SELECT a FROM ps_t ORDER BY a LIMIT 3) LIMIT 2) ORDER BY a DESC")
		wrapped, pages, _, ok := wrapParenthesizedPagination(sel, false, nil, sel, nil)
		require.True(t, ok)
		require.Len(t, pages, 2)
		// page 0 is LIMIT 2 without outer ORDER BY merged in
		require.NotNil(t, pages[0].Limit)
		require.Empty(t, pages[0].OrderBy)
		// page 1 is outer ORDER BY a DESC
		require.Equal(t, wrapped, pages[1])
		require.Len(t, pages[1].OrderBy, 1)
		require.Nil(t, pages[1].Limit)

		for _, s45 := range []string{
			"(SELECT a FROM ps_t ORDER BY a) ORDER BY a DESC",
			"(SELECT a FROM ps_t LIMIT 2) LIMIT 1",
			"(SELECT a FROM ps_t LIMIT 1) LIMIT 2",
		} {
			s := parseSingleSelectForParenTest(t, s45)
			w, p, _, rewritten := wrapParenthesizedPagination(s, false, nil, s, nil)
			require.True(t, rewritten, s45)
			require.NotNil(t, w)
			require.Len(t, p, 1)
		}
	})
}

func TestParenthesizedPaginationPlannerPaths(t *testing.T) {
	optimizer, compiler := newParenTestOptimizer(t)

	for _, sqlText := range []string{
		"(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC",
		"((SELECT a FROM ps_t) ORDER BY b LIMIT 2) ORDER BY a DESC",
		"((SELECT a FROM ps_t ORDER BY a LIMIT 3) LIMIT 2) ORDER BY a DESC",
		"(SELECT a FROM ps_t ORDER BY a) ORDER BY a DESC",
		"(SELECT a FROM ps_t LIMIT 2) LIMIT 1",
		"(SELECT a FROM ps_t LIMIT 1) LIMIT 2",
		"(SELECT a FROM ps_t) ORDER BY b DESC",
		"(SELECT a FROM ps_t LIMIT 1) ORDER BY ps_t.b DESC",
		"(SELECT a, a FROM ps_t ORDER BY 1 LIMIT 2) ORDER BY 2 DESC",
		"SELECT * FROM ((SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC) sub",
		"(SELECT a FROM ps_t UNION ALL SELECT b FROM ps_t LIMIT 2) ORDER BY a DESC",
		"((SELECT a FROM ps_t UNION SELECT b FROM ps_t) ORDER BY a LIMIT 2) ORDER BY a DESC",
		"((VALUES ROW(3), ROW(1), ROW(2)) ORDER BY column_0 LIMIT 2) ORDER BY column_0 DESC",
		"INSERT INTO ps_dst (SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC",
		"INSERT INTO ps_dst (SELECT 1 UNION ALL SELECT 2 LIMIT 2) LIMIT 0",
		"CREATE TABLE ps_ctas AS (SELECT a, b FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC",
	} {
		lp, err := runOneStmt(optimizer, t, sqlText)
		require.NoError(t, err, "planner must succeed for: %s", sqlText)
		require.NotNil(t, lp, sqlText)
	}

	t.Run("create_view_and_star_freeze_without_synthetic_leak", func(t *testing.T) {
		for _, viewSQL := range []string{
			"CREATE VIEW ps_v AS (SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC",
			"CREATE VIEW ps_v_star AS (SELECT * FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC",
			"CREATE VIEW ps_v_sub_star AS (SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY (SELECT count(a) FROM (SELECT * FROM ps_t) sub)",
		} {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, viewSQL, 1)
			require.NoError(t, err, viewSQL)
			viewCtx := &rootSQLCompilerContext{
				MockCompilerContext: compiler,
				rootSQL:             viewSQL,
			}
			lp, err := BuildPlan(viewCtx, stmt, false, nil)
			require.NoError(t, err, viewSQL)
			ddl := lp.GetDdl().GetCreateView()
			require.NotNil(t, ddl)
			var vd ViewData
			require.NoError(t, json.Unmarshal([]byte(ddl.GetTableDef().GetViewSql().GetView()), &vd))
			require.NotEmpty(t, vd.Stmt, viewSQL)
			require.NotEmpty(t, vd.Definition, viewSQL)
			require.NotContains(t, vd.Stmt, "__mo_paren_page_", viewSQL)
			require.NotContains(t, vd.Definition, "__mo_paren_page_", viewSQL)
			if strings.Contains(viewSQL, "ps_v_star") || strings.Contains(viewSQL, "ps_v_sub_star") {
				require.NotContains(t, vd.Stmt, "*", viewSQL)
				require.NotContains(t, vd.Definition, "*", viewSQL)
				require.Contains(t, strings.ToLower(vd.Stmt), "a", viewSQL)
				require.Contains(t, strings.ToLower(vd.Stmt), "b", viewSQL)
				require.Contains(t, strings.ToLower(vd.Definition), "a", viewSQL)
				require.Contains(t, strings.ToLower(vd.Definition), "b", viewSQL)
			}
		}
	})

	t.Run("into_outfile_and_into_vars_real_parse_and_execution_owner", func(t *testing.T) {
		for _, nested := range []string{
			"(SELECT a FROM ps_t ORDER BY a LIMIT 2 INTO OUTFILE '/tmp/paren_nested.csv') ORDER BY a DESC",
			"(SELECT a INTO OUTFILE '/tmp/paren_nested2.csv' FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC",
			"(SELECT a INTO @v1 FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC",
		} {
			stmt := parseSingleSelectForParenTest(t, nested)
			_, err := BuildPlan(optimizer.CurrentContext(), stmt, false, nil)
			require.Error(t, err, "BuildPlan must reject nested INTO: %s", nested)

			stmt2 := parseSingleSelectForParenTest(t, nested)
			_, err2 := BuildPlanWithExecutionOwner(optimizer.CurrentContext(), stmt2, false, nil, stmt2)
			require.Error(t, err2, "BuildPlanWithExecutionOwner must reject nested INTO: %s", nested)
		}

		for _, topLevel := range []string{
			"(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC INTO OUTFILE '/tmp/paren_top.csv'",
			"(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC INTO @v_top",
		} {
			stmt := parseSingleSelectForParenTest(t, topLevel)
			origEp := stmt.Ep
			origIntoVars := stmt.IntoVars
			require.True(t, origEp != nil || len(origIntoVars) > 0, topLevel)
			lp, err := BuildPlan(optimizer.CurrentContext(), stmt, false, nil)
			require.NoError(t, err, "BuildPlan must allow top-level INTO: %s", topLevel)
			require.NotNil(t, lp)
			require.Equal(t, origEp, stmt.Ep)
			require.Equal(t, origIntoVars, stmt.IntoVars)

			stmt2 := parseSingleSelectForParenTest(t, topLevel)
			origEp2 := stmt2.Ep
			origIntoVars2 := stmt2.IntoVars
			require.True(t, origEp2 != nil || len(origIntoVars2) > 0, topLevel)
			lp2, err2 := BuildPlanWithExecutionOwner(optimizer.CurrentContext(), stmt2, false, nil, stmt2)
			require.NoError(t, err2, "BuildPlanWithExecutionOwner must allow top-level INTO: %s", topLevel)
			require.NotNil(t, lp2)
			require.Equal(t, origEp2, stmt2.Ep)
			require.Equal(t, origIntoVars2, stmt2.IntoVars)
		}
	})

	t.Run("negative_rejections", func(t *testing.T) {
		// Same-level unparenthesized duplicates rejected at parser
		for _, bad := range []string{
			"SELECT a FROM ps_t ORDER BY a ORDER BY b",
			"SELECT a FROM ps_t LIMIT 1 LIMIT 2",
		} {
			_, err := parsers.ParseOne(context.Background(), dialect.MYSQL, bad, 1)
			require.Error(t, err, bad)
		}

		// Duplicate BY RANK across parens still rejected in bindSelect
		_, err := runOneStmt(optimizer, t, "(SELECT a FROM ps_t LIMIT 1 BY RANK WITH OPTION 'mode=force') LIMIT 1 BY RANK WITH OPTION 'mode=force'")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrSyntaxError) || strings.Contains(err.Error(), "BY RANK"), err)

		// Outer ORDER BY referencing an unprojected column must fail
		_, err = runOneStmt(optimizer, t, "(SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY b DESC")
		require.Error(t, err)

		// Nested INTO @v declined and rejected
		_, err = runOneStmt(optimizer, t, "(SELECT a INTO @x FROM ps_t ORDER BY a LIMIT 1) ORDER BY a DESC")
		require.Error(t, err)
	})

	t.Run("legacyCTEScope_keeps_released_behavior", func(t *testing.T) {
		viewBody := "CREATE VIEW v_legacy_paren AS ((SELECT a FROM ps_t ORDER BY a LIMIT 2) ORDER BY a DESC)"
		data, err := json.Marshal(ViewData{Stmt: viewBody, DefaultDatabase: "db", SecurityType: "DEFINER", CTEScopeProtocol: nil})
		require.NoError(t, err)
		compiler.tables["v_legacy_paren"] = &TableDef{
			Name: "v_legacy_paren", DbName: "db", TableType: catalog.SystemViewRel,
			ViewSql: &planpb.ViewDef{View: string(data)},
			Cols:    []*ColDef{{Name: "a", Typ: planpb.Type{Id: 23, Width: 32}}},
		}
		compiler.objects["v_legacy_paren"] = &ObjectRef{SchemaName: "db", ObjName: "v_legacy_paren", Obj: int64(803)}
		opt := &MockOptimizer{ctxt: *compiler}
		_, err = runOneStmt(opt, t, "SELECT a FROM v_legacy_paren")
		require.Error(t, err)
		require.Contains(t, err.Error(), "multiple ORDER BY clauses not allowed")
	})

	t.Run("ordinaryPaginationWrap_ownLimitCompose_does_not_merge_into_synthetic_page", func(t *testing.T) {
		sel := parseSingleSelectForParenTest(t, "WITH q AS (SELECT a FROM ps_t) ((SELECT a FROM q ORDER BY a LIMIT 3) LIMIT 2) ORDER BY a DESC")
		wrapped, pages, _, rewritten := ordinaryPaginationWrap(&QueryBuilder{}, sel, false, nil, sel, nil)
		require.True(t, rewritten)
		require.NotNil(t, wrapped)
		// Expected 3 pages: pages[0] (LIMIT 2, no ORDER BY), pages[1] (ORDER BY a DESC), pages[2] (outer WITH carrier).
		require.Len(t, pages, 3)
		require.NotNil(t, pages[0].Limit)
		require.Empty(t, pages[0].OrderBy, "synthetic LIMIT 2 page must not absorb outer ORDER BY")
		require.Len(t, pages[1].OrderBy, 1)
		require.Nil(t, pages[1].Limit)
	})
}
