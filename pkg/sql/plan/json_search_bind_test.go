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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func buildJSONSearchPlanExpr(t *testing.T, sqlText, mode string) (*plan.Expr, error) {
	t.Helper()
	mock := NewMockOptimizer(false)
	mock.ctxt.SetSqlModeOverride(mode)
	stmts, err := mysql.ParseWithSQLMode(t.Context(), sqlText, 1, mode)
	require.NoError(t, err, sqlText)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()

	built, err := BuildPlan(mock.CurrentContext(), stmts[0], false)
	if err != nil {
		return nil, err
	}
	var qry *plan.Query
	if dcl := built.GetDcl(); dcl != nil && dcl.GetPrepare() != nil {
		qry = dcl.GetPrepare().GetPlan().GetQuery()
	} else {
		qry = built.GetQuery()
	}
	require.NotNil(t, qry)
	root := qry.Nodes[qry.Steps[len(qry.Steps)-1]]
	require.NotEmpty(t, root.ProjectList)
	return root.ProjectList[0], nil
}

func TestJSONSearchBinderEscapeMatrix(t *testing.T) {
	// Use a table column for doc so ConstantFold does not fold JSON_SEARCH to NULL.
	for _, tc := range []struct {
		name    string
		mode    string
		sql     string
		wantEsc string
		wantErr uint16
	}{
		{
			name:    "normal-omitted-uses-backslash",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b') FROM nation",
			wantEsc: `\`,
		},
		{
			name:    "normal-explicit-null-uses-backslash",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b', NULL) FROM nation",
			wantEsc: `\`,
		},
		{
			name:    "normal-explicit-empty-disables-escape",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b', '') FROM nation",
			wantEsc: "",
		},
		{
			name:    "normal-custom-ascii",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a!%b', '!') FROM nation",
			wantEsc: "!",
		},
		{
			name:    "normal-custom-unicode-rune",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'aé%b', 'é') FROM nation",
			wantEsc: "é",
		},
		{
			name:    "normal-const-foldable-concat",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CONCAT('!', '')) FROM nation",
			wantEsc: "!",
		},
		{
			name:    "normal-const-foldable-null",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b', CONCAT('!', NULL)) FROM nation",
			wantEsc: `\`,
		},
		{
			name:    "normal-const-case-escape",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END) FROM nation",
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-in-list-escape",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN 1 IN (1, 2) THEN '!' ELSE '#' END) FROM nation",
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-null-escape",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b', CASE WHEN 1=1 THEN NULL ELSE '!' END) FROM nation",
			wantEsc: `\`,
		},
		{
			name:    "normal-const-ifnull-escape",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IFNULL(NULL, '!')) FROM nation",
			wantEsc: "!",
		},
		{
			name:    "normal-const-coalesce-escape",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a!%b', COALESCE(NULL, '!')) FROM nation",
			wantEsc: "!",
		},
		{
			name:    "normal-const-coalesce-all-null-escape",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b', COALESCE(NULL, NULL)) FROM nation",
			wantEsc: `\`,
		},
		{
			name:    "normal-const-case-untaken-branch-error-skipped",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')) END) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-if-untaken-branch-error-skipped",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IF(1=1, '!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')))) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-if-numeric-cond-untaken-error-skipped",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IF(1, '!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')))) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-if-null-cond-selects-false-branch",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IF(NULL, JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')), '!')) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-coalesce-untaken-branch-error-skipped",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', COALESCE('!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')))) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-ifnull-untaken-branch-error-skipped",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IFNULL('!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')))) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-and-or-shortcircuit",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN (1=0 AND JSON_EXTRACT('{"x":"!"}', '$[') IS NOT NULL) THEN '#' WHEN (1=1 OR JSON_EXTRACT('{"x":"!"}', '$[') IS NOT NULL) THEN '!' ELSE '#' END) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-json-unquote-json-extract-escape",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$.x'))) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-json-extract-is-not-null-cond",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN JSON_EXTRACT('{"x":"!"}', '$.x') IS NOT NULL THEN '!' ELSE '#' END) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-coalesce-json-extract-null-and-non-null",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', JSON_UNQUOTE(COALESCE(JSON_EXTRACT('{"x":"!"}', '$.missing'), JSON_EXTRACT('{"x":"!"}', '$.x')))) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-untaken-str-to-date-warning-skipped",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE CAST(STR_TO_DATE('bad', '%Y') AS CHAR) END) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-taken-str-to-date-warning-null-defaults-backslash",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a\\%b', CASE WHEN 1=0 THEN '!' ELSE CAST(STR_TO_DATE('bad', '%Y') AS CHAR) END) FROM nation`,
			wantEsc: `\`,
		},
		{
			name:    "normal-const-case-and-true-null-eval",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN (1=1 AND 1=1) THEN '!' ELSE '#' END) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-and-null-left-eval",
			mode:    "",
			sql:     `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN ((1=NULL) AND 1=1) THEN '#' ELSE '!' END) FROM nation`,
			wantEsc: "!",
		},
		{
			name:    "normal-const-case-multi-rune-rejected",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a%b', CASE WHEN 1=1 THEN 'ab' ELSE '!' END) FROM nation",
			wantErr: 1210,
		},
		{
			name:    "nbe-const-case-empty-rejected",
			mode:    "NO_BACKSLASH_ESCAPES",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a%b', CASE WHEN 1=1 THEN '' ELSE '!' END) FROM nation",
			wantErr: 1210,
		},
		{
			name:    "normal-const-integer-single-char",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a1%b', 1) FROM nation",
			wantEsc: "1",
		},
		{
			name:    "normal-multi-rune-rejected",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a%b', 'ab') FROM nation",
			wantErr: 1210,
		},
		{
			name:    "normal-const-integer-two-chars-rejected",
			mode:    "",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a%b', 12) FROM nation",
			wantErr: 1210,
		},
		{
			name:    "nbe-omitted-disables-escape",
			mode:    "NO_BACKSLASH_ESCAPES",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b') FROM nation",
			wantEsc: "",
		},
		{
			name:    "nbe-explicit-null-uses-backslash",
			mode:    "NO_BACKSLASH_ESCAPES",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a\\%b', NULL) FROM nation",
			wantEsc: `\`,
		},
		{
			name:    "nbe-explicit-empty-rejected",
			mode:    "NO_BACKSLASH_ESCAPES",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a%b', '') FROM nation",
			wantErr: 1210,
		},
		{
			name:    "nbe-const-foldable-empty-rejected",
			mode:    "NO_BACKSLASH_ESCAPES",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a%b', CONCAT('', '')) FROM nation",
			wantErr: 1210,
		},
		{
			name:    "nbe-custom-rune-accepted",
			mode:    "NO_BACKSLASH_ESCAPES",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a!%b', '!') FROM nation",
			wantEsc: "!",
		},
		{
			name:    "nbe-multi-rune-rejected",
			mode:    "NO_BACKSLASH_ESCAPES",
			sql:     "SELECT JSON_SEARCH(n_name, 'one', 'a%b', 'ab') FROM nation",
			wantErr: 1210,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := buildJSONSearchPlanExpr(t, tc.sql, tc.mode)
			if tc.wantErr != 0 {
				var moErr *moerr.Error
				require.ErrorAs(t, err, &moErr)
				require.Equal(t, tc.wantErr, moErr.MySQLCode(), err)
				require.Equal(t, "HY000", moErr.SqlState())
				return
			}
			require.NoError(t, err)
			require.False(t, expr.Typ.NotNullable, "JSON_SEARCH result must be nullable")
			fn := expr.GetF()
			require.NotNil(t, fn)
			require.Len(t, fn.Args, 4)
			lit := fn.Args[3].GetLit()
			require.NotNil(t, lit)
			require.False(t, lit.Isnull)
			require.Equal(t, tc.wantEsc, lit.GetSval())
		})
	}
}

func TestJSONSearchBinderConstantEscapeRestrictionsAndDynamicPaths(t *testing.T) {
	// Columns, subqueries, ParamRef (?), user variables, and volatile functions
	// are rejected as explicit escape even inside CASE/CTE/derived-table branches.
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"column-escape", "SELECT JSON_SEARCH(n_name, 'one', 'a', n_comment) FROM nation"},
		{"subquery-escape", "SELECT JSON_SEARCH(n_name, 'one', 'a', (SELECT '!')) FROM nation"},
		{"param-escape", "PREPARE p FROM SELECT JSON_SEARCH(?, 'one', ?, ?)"},
		{"param-inside-expr-escape", "PREPARE p FROM SELECT JSON_SEARCH(?, 'one', ?, CONCAT(?, ''))"},
		{"param-inside-case-escape", "PREPARE p FROM SELECT JSON_SEARCH(?, 'one', ?, CASE WHEN 1=1 THEN ? ELSE '!' END)"},
		{"param-in-untaken-case-branch", "PREPARE p FROM SELECT JSON_SEARCH(?, 'one', ?, CASE WHEN 1=0 THEN ? ELSE '!' END)"},
		{"param-in-untaken-case-else", "PREPARE p FROM SELECT JSON_SEARCH(?, 'one', ?, CASE WHEN 1=1 THEN '!' ELSE ? END)"},
		{"param-in-untaken-if-branch", "PREPARE p FROM SELECT JSON_SEARCH(?, 'one', ?, IF(1=1, '!', ?))"},
		{"param-in-untaken-coalesce-branch", "PREPARE p FROM SELECT JSON_SEARCH(?, 'one', ?, COALESCE('!', ?))"},
		{"col-in-untaken-case-branch", "SELECT JSON_SEARCH(n_name, 'one', 'a', CASE WHEN 1=1 THEN '!' ELSE n_comment END) FROM nation"},
		{"col-in-case-in-list", "SELECT JSON_SEARCH(n_name, 'one', 'a', CASE WHEN 1 IN (1, n_nationkey) THEN '!' ELSE '#' END) FROM nation"},
		{"user-var-in-case-branch", "SELECT JSON_SEARCH(n_name, 'one', 'a', CASE WHEN 1=1 THEN '!' ELSE @esc END) FROM nation"},
		{"subquery-in-case-branch", "SELECT JSON_SEARCH(n_name, 'one', 'a', CASE WHEN 1=1 THEN '!' ELSE (SELECT '!') END) FROM nation"},
		{"volatile-func-in-case-branch", "SELECT JSON_SEARCH(n_name, 'one', 'a', CASE WHEN 1=1 THEN '!' ELSE UUID() END) FROM nation"},
		{"cte-column-escape", "WITH c AS (SELECT n_name AS doc, '!' AS esc FROM nation) SELECT JSON_SEARCH(doc, 'one', 'a', esc) FROM c"},
		{"derived-table-column-escape", "SELECT JSON_SEARCH(d.doc, 'one', 'a', d.esc) FROM (SELECT n_name AS doc, '!' AS esc FROM nation) d"},
		{"user-var-escape", "SELECT JSON_SEARCH(n_name, 'one', 'a', @esc) FROM nation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildJSONSearchPlanExpr(t, tc.sql, "")
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr, tc.sql)
			require.Equal(t, uint16(1210), moErr.MySQLCode(), err)
			require.Equal(t, "HY000", moErr.SqlState())
		})
	}

	// Taken conditional branch runtime errors propagate with their exact MySQL error code.
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"case-taken-else-invalid-path", `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN 1=0 THEN '!' ELSE JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')) END) FROM nation`},
		{"case-cond-invalid-path", `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN JSON_EXTRACT('{"x":"!"}', '$[') IS NOT NULL THEN '#' ELSE '!' END) FROM nation`},
		{"case-and-lhs-invalid-path", `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', CASE WHEN (JSON_EXTRACT('{"x":"!"}', '$[') IS NOT NULL AND 1=0) THEN '#' ELSE '!' END) FROM nation`},
		{"if-cond-invalid-path", `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IF(JSON_EXTRACT('{"x":"!"}', '$[') IS NOT NULL, '#', '!')) FROM nation`},
		{"if-taken-false-invalid-path", `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IF(1=0, '!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')))) FROM nation`},
		{"if-numeric-zero-invalid-path", `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', IF(0, '!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')))) FROM nation`},
		{"coalesce-taken-second-invalid-path", `SELECT JSON_SEARCH(n_name, 'one', 'a!%b', COALESCE(NULL, JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}', '$[')))) FROM nation`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildJSONSearchPlanExpr(t, tc.sql, "")
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr, tc.sql)
			require.Equal(t, uint16(3143), moErr.MySQLCode(), err)
			require.Equal(t, "42000", moErr.SqlState())
		})
	}

	// CTE and derived-table positive controls with pure-constant CASE escape.
	cteExpr, err := buildJSONSearchPlanExpr(t, "WITH c AS (SELECT n_name AS doc FROM nation) SELECT JSON_SEARCH(doc, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END) FROM c", "")
	require.NoError(t, err)
	require.Equal(t, "!", cteExpr.GetF().Args[3].GetLit().GetSval())

	derivedExpr, err := buildJSONSearchPlanExpr(t, "SELECT JSON_SEARCH(d.doc, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END) FROM (SELECT n_name AS doc FROM nation) d", "")
	require.NoError(t, err)
	require.Equal(t, "!", derivedExpr.GetF().Args[3].GetLit().GetSval())

	// Dynamic column paths and prepared path parameters are allowed when escape is constant.
	expr, err := buildJSONSearchPlanExpr(t, "SELECT JSON_SEARCH(n_name, 'all', 'a', NULL, '$', n_comment) FROM nation", "")
	require.NoError(t, err)
	require.Len(t, expr.GetF().Args, 6)

	prepExpr, err := buildJSONSearchPlanExpr(t, "PREPARE p FROM SELECT JSON_SEARCH(?, 'all', ?, '!', ?, ?)", "NO_BACKSLASH_ESCAPES")
	require.NoError(t, err)
	require.Len(t, prepExpr.GetF().Args, 6)
	require.Equal(t, "!", prepExpr.GetF().Args[3].GetLit().GetSval())
}

func TestJSONSearchBinderDirectWithoutQueryBuilder(t *testing.T) {
	ctx := t.Context()
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)

	docExpr := makePlan2StringConstExprWithType(`["a%b"]`)
	modeExpr := makePlan2StringConstExprWithType("one")
	patExpr := makePlan2StringConstExprWithType(`a\%b`)

	// BindFuncExprImplByPlanExpr (builder == nil, proc == nil) with omitted escape defaults to '\'.
	bound, err := BindFuncExprImplByPlanExpr(ctx, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr),
	})
	require.NoError(t, err)
	require.Equal(t, `\`, bound.GetF().Args[3].GetLit().GetSval())

	// Direct typed NULL literal escape resolves to '\' without folding.
	nullEsc := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
	}
	bound, err = BindFuncExprImplByPlanExpr(ctx, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr), nullEsc,
	})
	require.NoError(t, err)
	require.Equal(t, `\`, bound.GetF().Args[3].GetLit().GetSval())

	// bindFuncExprAndConstFold (builder == nil, proc != nil) reads sql_mode from proc and resolver.
	proc.Base.SessionInfo.SqlMode = "NO_BACKSLASH_ESCAPES"
	bound, err = bindFuncExprAndConstFold(ctx, proc, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr),
	})
	require.NoError(t, err)
	require.Equal(t, "", bound.GetF().Args[3].GetLit().GetSval())

	proc.Base.SessionInfo.SqlMode = process.EmptySqlModeSentinel
	bound, err = bindFuncExprAndConstFold(ctx, proc, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr),
	})
	require.NoError(t, err)
	require.Equal(t, `\`, bound.GetF().Args[3].GetLit().GetSval())

	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (any, error) {
		if varName == "sql_mode" {
			return "NO_BACKSLASH_ESCAPES", nil
		}
		return nil, nil
	})
	bound, err = bindFuncExprAndConstFold(ctx, proc, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr),
	})
	require.NoError(t, err)
	require.Equal(t, "", bound.GetF().Args[3].GetLit().GetSval())
	proc.SetResolveVariableFunc(nil)
	proc.Base.SessionInfo.SqlMode = ""

	// Non-literal foldable escape with proc == nil fails with 1210 unless in authorization view binding.
	concatEsc, err := BindFuncExprImplByPlanExpr(ctx, "concat", []*plan.Expr{
		makePlan2StringConstExprWithType("!"), makePlan2StringConstExprWithType(""),
	})
	require.NoError(t, err)
	_, err = BindFuncExprImplByPlanExpr(ctx, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr), DeepCopyExpr(concatEsc),
	})
	var moErr *moerr.Error
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, uint16(1210), moErr.MySQLCode())

	authCtx := defines.WithAuthorizationViewBinding(ctx)
	authBound, err := BindFuncExprImplByPlanExpr(authCtx, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr), DeepCopyExpr(concatEsc),
	})
	require.NoError(t, err)
	require.NotNil(t, authBound)

	// Direct bindFuncExprImplByPlanExpr with a QueryBuilder resolves proc and sql_mode from builder.
	mock := NewMockOptimizer(false)
	mock.ctxt.SetSqlModeOverride("NO_BACKSLASH_ESCAPES")
	qb := NewQueryBuilder(plan.Query_SELECT, mock.CurrentContext(), false, true)
	qbBound, err := bindFuncExprImplByPlanExpr(ctx, "json_search", []*plan.Expr{
		DeepCopyExpr(docExpr), DeepCopyExpr(modeExpr), DeepCopyExpr(patExpr),
	}, qb)
	require.NoError(t, err)
	require.Equal(t, "", qbBound.GetF().Args[3].GetLit().GetSval())
}
