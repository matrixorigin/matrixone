// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func jsonSearchBindArgs() []*planpb.Expr {
	return []*planpb.Expr{
		makePlan2StringConstExprWithType(`{"a":"x"}`),
		makePlan2StringConstExprWithType("one"),
		makePlan2StringConstExprWithType("x"),
	}
}

func makeJSONSearchStringNullExpr() *planpb.Expr {
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
		Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
			Isnull: true,
			Value:  &planpb.Literal_Sval{Sval: ""},
		}},
	}
}

func TestBindJSONSearchContract(t *testing.T) {
	ctx := context.Background()
	bound, err := BindFuncExprImplByPlanExpr(ctx, "json_search", jsonSearchBindArgs())
	require.NoError(t, err)
	require.Equal(t, int32(types.T_json), bound.Typ.Id)
	id, overload := function.DecodeOverloadID(bound.GetF().GetFunc().GetObj())
	require.Equal(t, int32(function.JSON_SEARCH), id)
	require.Zero(t, overload)

	withCustomEscape := append(jsonSearchBindArgs(), makePlan2StringConstExprWithType("!"))
	_, err = BindFuncExprImplByPlanExpr(ctx, "json_search", withCustomEscape)
	require.NoError(t, err)

	withNullEscape := append(jsonSearchBindArgs(), makeJSONSearchStringNullExpr())
	_, err = BindFuncExprImplByPlanExpr(ctx, "json_search", withNullEscape)
	require.NoError(t, err)

	bound, err = BindFuncExprImplByPlanExpr(ctx, "json_search", []*planpb.Expr{
		makeJSONSearchStringNullExpr(),
		makePlan2Int64ConstExprWithType(1),
		makePlan2StringConstExprWithType("x"),
	})
	require.NoError(t, err)
	// The executor validates the mode only after examining the document.
	require.Equal(t, int32(types.T_int64), bound.GetF().Args[1].Typ.Id)
}

func TestBindJSONSearchEscapeMustBeConstant(t *testing.T) {
	ctx := context.Background()

	columnEscape := append(jsonSearchBindArgs(), &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			ColPos: 0,
		}},
	})
	_, err := BindFuncExprImplByPlanExpr(ctx, "json_search", columnEscape)
	require.ErrorContains(t, err, "Incorrect arguments to json_search")

	paramEscape := append(jsonSearchBindArgs(), &planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_any)},
		Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
	})
	_, err = BindFuncExprImplByPlanExpr(ctx, "json_search", paramEscape)
	require.ErrorContains(t, err, "Incorrect arguments to json_search")

	multiRuneEscape := append(jsonSearchBindArgs(), makePlan2StringConstExprWithType("界!"))
	_, err = BindFuncExprImplByPlanExpr(ctx, "json_search", multiRuneEscape)
	require.ErrorContains(t, err, "Incorrect arguments to json_search")
}

func TestJSONSearchDoesNotFoldModeBeforeDocument(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	for _, sql := range []string{
		"SELECT JSON_SEARCH(NULL, JSON_DEPTH('not-json'), 'x')",
		"SELECT JSON_SEARCH(NULL, JSON_SEARCH('[]', 'bad', 'x'), 'x')",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			bound, err := NewDefaultBinder(t.Context(), nil, nil, planpb.Type{}, nil).BindExpr(ast, 0, false)
			require.NoError(t, err)

			result, free, err := colexec.GetReadonlyResultFromExpression(proc, bound, []*batch.Batch{batch.EmptyForConstFoldBatch})
			if free != nil {
				defer free()
			}
			require.NoError(t, err)
			require.True(t, result.IsNull(0))
		})
	}
}

func TestBindJSONSearchEmptyEscapeHonorsSQLMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	args := append(jsonSearchBindArgs(), makePlan2StringConstExprWithType(""))

	proc.GetSessionInfo().SqlMode = ""
	_, err := bindFuncExprAndConstFoldInternal(
		proc.Ctx, proc, "json_search", args, true, false, nil)
	require.NoError(t, err)

	proc.GetSessionInfo().SqlMode = "NO_BACKSLASH_ESCAPES"
	_, err = bindFuncExprAndConstFoldInternal(
		proc.Ctx, proc, "json_search", args, true, false, nil)
	require.ErrorContains(t, err, "Incorrect arguments to json_search")

	proc.GetSessionInfo().SqlMode = "NO_BACKSLASH_ESCAPES"
	nullEscape := append(jsonSearchBindArgs(), makeJSONSearchStringNullExpr())
	_, err = bindFuncExprAndConstFoldInternal(
		proc.Ctx, proc, "json_search", nullEscape, true, false, nil)
	require.NoError(t, err)
}

func TestBindJSONSearchConstantCaseEscape(t *testing.T) {
	compiler := newTestCompiler(t, false)
	const sql = `SELECT JSON_SEARCH('["a_b"]', 'one', 'a!_b', CASE WHEN 1 = 1 THEN '!' ELSE JSON_UNQUOTE(JSON_EXTRACT('invalid JSON', '$.a')) END)`
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()

	bound, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	require.NotNil(t, bound.GetQuery())
}

func TestBindJSONSearchBinaryEscape(t *testing.T) {
	compiler := newTestCompiler(t, false)
	for _, tc := range []struct {
		escape string
		valid  bool
	}{
		{"X'FF'", true},
		{"CAST(X'FF' AS BINARY(1))", true},
		{"CAST(X'FFFF' AS BINARY(2))", false},
		{"_utf8mb4'é'", true},
		{"_utf8mb4'é!'", false},
	} {
		t.Run(tc.escape, func(t *testing.T) {
			sql := `SELECT JSON_SEARCH('["x"]', 'one', _binary'x', ` + tc.escape + `)`
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			_, err = BuildPlan(compiler, stmt, false, nil)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "Incorrect arguments to json_search")
			}
		})
	}
}

func TestBindJSONSearchEscapeDoesNotEvaluateForIndexMaintenance(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().SqlMode = "NO_BACKSLASH_ESCAPES"
	compiler := NewMockCompilerContext(false, proc)
	const sql = `SELECT JSON_SEARCH('["a_b"]', 'one', 'a_b', CONCAT('', ''))`
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()

	compiler.SetContext(defines.WithIndexMaintenanceViewBinding(t.Context()))
	require.NoError(t, BindIndexMaintenanceView(compiler, stmt.(*tree.Select)))
	compiler.SetContext(t.Context())
	_, err = BuildPlan(compiler, stmt, false, nil)
	require.ErrorContains(t, err, "Incorrect arguments to json_search")
}

func TestBindJSONSearchEscapeWithConversionWarning(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().SqlMode = ""
	compiler := NewMockCompilerContext(false, proc)
	build := func(escape string) (*Plan, error) {
		t.Helper()
		sql := `CREATE VIEW j AS SELECT JSON_SEARCH('["x"]', 'one', 'x', ` + escape + `) AS loc`
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(&rootSQLCompilerContext{MockCompilerContext: compiler, rootSQL: sql}, stmt, false, nil)
	}

	for _, value := range []string{"1", "1x"} {
		_, err := build("CONCAT('!!', CAST('" + value + "' AS DOUBLE))")
		require.ErrorContains(t, err, "Incorrect arguments to json_search")
	}
	valid, err := build("LEFT(CONCAT('!', CAST('1x' AS DOUBLE)), 1)")
	require.NoError(t, err)
	require.NotNil(t, valid.GetDdl().GetCreateView())
}

func TestJSONSearchNameIsASCII(t *testing.T) {
	require.True(t, isJSONSearchName("JsOn_SeArCh"))
	require.False(t, isJSONSearchName("json_ſearch"))
}
