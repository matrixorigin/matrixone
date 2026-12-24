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
	"context"
	"encoding/json"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestExplicitCastUsesDedicatedOverload(t *testing.T) {
	ctx := context.Background()
	source := makePlan2StringConstExprWithType("1")
	targetType := types.T_int64.ToType()
	target := makePlan2TypeValue(&targetType)

	ordinary, err := appendCastBeforeExpr(ctx, DeepCopyExpr(source), target)
	require.NoError(t, err)
	explicit, err := appendExplicitCastBeforeExpr(ctx, DeepCopyExpr(source), target)
	require.NoError(t, err)

	ordinaryFunction := ordinary.GetF().GetFunc()
	explicitFunction := explicit.GetF().GetFunc()
	require.Equal(t, "cast", ordinaryFunction.GetObjName())
	require.Equal(t, "cast", explicitFunction.GetObjName())
	_, ordinaryOverload := function.DecodeOverloadID(ordinaryFunction.GetObj())
	_, explicitOverload := function.DecodeOverloadID(explicitFunction.GetObj())
	require.Equal(t, int32(0), ordinaryOverload)
	require.Equal(t, int32(1), explicitOverload)
	require.False(t, ordinary.GetF().SyntaxExplicitCast)
	require.True(t, DeepCopyExpr(explicit).GetF().SyntaxExplicitCast)
}

func TestUseExplicitCastOverload(t *testing.T) {
	tests := []struct {
		name string
		typ  tree.InternalType
		want bool
	}{
		{name: "signed", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "signed"}, want: true},
		{name: "signed integer", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "integer"}, want: true},
		{name: "unsigned", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), Unsigned: true}, want: true},
		{name: "decimal", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_NEWDECIMAL), FamilyString: "decimal"}, want: true},
		{name: "json", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_JSON), FamilyString: "json"}, want: true},
		{name: "tinyint", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_TINY), FamilyString: "tinyint"}},
		{name: "smallint", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_SHORT), FamilyString: "smallint"}},
		{name: "int", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONG), FamilyString: "int"}},
		{name: "bigint", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "bigint"}},
		{name: "bigint unsigned", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "bigint", Unsigned: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			typ := &tree.T{InternalType: test.typ}
			require.Equal(t, test.want, useExplicitCastOverload(t.Context(), typ))
			legacyCtx := context.WithValue(t.Context(), legacyJSONCastBindingKey{}, true)
			require.Equal(t, test.want && test.typ.Oid != uint32(defines.MYSQL_TYPE_JSON), useExplicitCastOverload(legacyCtx, typ))
		})
	}
}

func TestPreparedIntegerCastPreservesDiagnostics(t *testing.T) {
	ctx := context.Background()
	param := &Expr{Typ: Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_P{P: &plan.ParamRef{}}}
	expr, err := appendExplicitCastBeforeExpr(ctx, param, Type{Id: int32(types.T_uint64)})
	require.NoError(t, err)
	for _, value := range []string{"5x", "5"} {
		rule := NewResetParamRefRule(ctx, []*Expr{makePlan2StringConstExprWithType(value)})
		rebound, err := rule.ApplyExpr(DeepCopyExpr(expr))
		require.NoError(t, err)
		require.Equal(t, expr.GetF().Func.Obj, rebound.GetF().Func.Obj)
		require.Equal(t, value == "5x", function.MayWarnOnIntegerCast(rebound.GetF()))
		require.Equal(t, value == "5", function.IsRuntimeConstant(rebound))
		require.Equal(t, value == "5", ExprIsZonemappable(ctx, rebound))
		require.Equal(t, value == "5x", evaluationCountMatters(rebound))
		list := &Expr{Typ: rebound.Typ, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*Expr{rebound}}}}
		require.Equal(t, value == "5", canFoldExprTree(list), "scan-bound IN lists must preserve diagnostic casts")
	}
}

func TestLegacyIntegerCastSchemaRebindAndViewProvenance(t *testing.T) {
	// 1. Released generated column (SyntaxExplicitCast=false) rebinds in legacy
	//    mode while staying sensitive to overload, argument, and column changes.
	ctx := context.Background()
	cols := []*ColDef{
		{Name: "id", Typ: Type{Id: int32(types.T_int32)}},
		{Name: "s", Typ: Type{Id: int32(types.T_varchar), Width: 8}},
		{Name: "s2", Typ: Type{Id: int32(types.T_varchar), Width: 8}},
		{Name: "g", Typ: Type{Id: int32(types.T_int64)}},
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select cast(s as signed)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	astExpr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr

	legacyCtx := context.WithValue(ctx, legacyIntegerCastBindingKey{}, true)
	releasedExpr, err := bindGeneratedColumnExpression(legacyCtx, astExpr, cols[3].Typ, "g", cols)
	require.NoError(t, err)
	require.False(t, exprHasFreshIntegerCast(releasedExpr))
	require.True(t, schemaExprRebindContext(ctx, releasedExpr).Value(legacyIntegerCastBindingKey{}) == true)
	cols[3].GeneratedCol = &plan.GeneratedCol{Expr: releasedExpr, OriginString: "cast(`s` as signed)", IsStored: true}
	require.True(t, generatedDeclarationMatchesBinding(ctx, astExpr, cols, 3))

	// Changing the SQL argument to s2 must fail proof.
	stmtOther, err := parsers.ParseOne(ctx, dialect.MYSQL, "select cast(s2 as signed)", 1)
	require.NoError(t, err)
	defer stmtOther.Free()
	require.False(t, generatedDeclarationMatchesBinding(ctx, stmtOther.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr, cols, 3))

	// A fresh expression (SyntaxExplicitCast=true) does not set legacy mode.
	freshExpr, err := bindGeneratedColumnExpression(ctx, astExpr, cols[3].Typ, "g", cols)
	require.NoError(t, err)
	require.True(t, exprHasFreshIntegerCast(freshExpr))
	require.Nil(t, schemaExprRebindContext(ctx, freshExpr).Value(legacyIntegerCastBindingKey{}))
	cols[3].GeneratedCol = &plan.GeneratedCol{Expr: freshExpr, OriginString: "cast(`s` as signed)", IsStored: true}
	require.True(t, generatedDeclarationMatchesBinding(ctx, astExpr, cols, 3))

	// A released folded-literal generated column CAST('5x' AS SIGNED) + id proves cleanly.
	stmtFolded, err := parsers.ParseOne(ctx, dialect.MYSQL, "select cast('5x' as signed) + id", 1)
	require.NoError(t, err)
	defer stmtFolded.Free()
	foldedAST := stmtFolded.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	releasedFolded, err := bindGeneratedColumnExpression(legacyCtx, foldedAST, cols[3].Typ, "g", cols)
	require.NoError(t, err)
	require.False(t, exprHasFreshIntegerCast(releasedFolded))
	cols[3].GeneratedCol = &plan.GeneratedCol{Expr: releasedFolded, OriginString: "cast('5x' as signed) + `id`", IsStored: true}
	require.True(t, generatedDeclarationMatchesBinding(ctx, foldedAST, cols, 3))

	// Tampered literal argument must fail proof even under legacy fallback.
	stmtTamperedLit, err := parsers.ParseOne(ctx, dialect.MYSQL, "select cast('6x' as signed) + id", 1)
	require.NoError(t, err)
	defer stmtTamperedLit.Free()
	require.False(t, generatedDeclarationMatchesBinding(ctx, stmtTamperedLit.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr, cols, 3))

	// 2. Stored view expansion: released views omit integer_cast_diagnostics and
	//    stay legacy, while newly authored views opt in and preserve nesting.
	mock := NewMockOptimizer(true)
	cc := mock.CurrentContext().(*MockCompilerContext)
	const viewBody = "select cast(n_name as signed) as n, n_name as s from nation"
	freshDDL := "create view v_fresh as " + viewBody
	createViewStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, freshDDL, 1)
	require.NoError(t, err)
	defer createViewStmt.Free()
	viewBuildCtx := &restoreViewOrderMockCompilerContext{MockCompilerContext: cc, rootSQL: freshDDL}
	freshPlan, err := BuildPlan(viewBuildCtx, createViewStmt, false)
	require.NoError(t, err)
	freshDef := freshPlan.GetDdl().GetCreateView().GetTableDef()
	var freshData ViewData
	require.NoError(t, json.Unmarshal([]byte(freshDef.ViewSql.View), &freshData))
	require.True(t, freshData.IntegerCastDiagnostics)
	require.Equal(t, freshDDL, freshData.Stmt)
	freshDef.DbName, freshDef.TableType = cc.DefaultDatabase(), catalog.SystemViewRel
	cc.objects["v_fresh"] = &ObjectRef{SchemaName: freshDef.DbName, ObjName: "v_fresh"}
	cc.tables["v_fresh"] = freshDef

	legacyRaw, err := json.Marshal(ViewData{
		Stmt:            "create view v_legacy as " + viewBody,
		DefaultDatabase: cc.DefaultDatabase(),
		SecurityType:    "DEFINER",
	})
	require.NoError(t, err)
	require.NotContains(t, string(legacyRaw), "integer_cast_diagnostics")
	legacyDef := &TableDef{
		Name:      "v_legacy",
		DbName:    cc.DefaultDatabase(),
		TableType: catalog.SystemViewRel,
		Cols:      freshDef.Cols,
		ViewSql:   &plan.ViewDef{View: string(legacyRaw)},
	}
	cc.objects["v_legacy"] = &ObjectRef{SchemaName: legacyDef.DbName, ObjName: "v_legacy"}
	cc.tables["v_legacy"] = legacyDef

	for sqlText, want := range map[string]uint32{
		"select n from v_legacy":                               0,
		"select n from v_fresh":                                1,
		"select n, cast(s as unsigned) from v_legacy":          1,
		"insert into nation select n, s, 1, 'c' from v_legacy": 0,
	} {
		q, err := runOneStmt(mock, t, sqlText)
		require.NoError(t, err, sqlText)
		require.Equal(t, want, q.GetQuery().WarningExpressionCount, sqlText)
	}

	// 3. View restore/clone binding mode preserves legacy CAST provenance in
	//    serialized ViewData and dependency collection without opting in.
	restoreDDL := "create view v_restored as select n, cast(s as signed) as n2 from v_legacy"
	restoreStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, restoreDDL, 1)
	require.NoError(t, err)
	defer restoreStmt.Free()
	for _, legacy := range []bool{true, false} {
		rctx := &restoreViewIntegerCastMockCompilerContext{
			MockCompilerContext: cc,
			rootSQL:             restoreDDL,
			legacyIntegerCast:   legacy,
		}
		rebuiltPlan, err := BuildPlan(rctx, restoreStmt, false)
		require.NoError(t, err)
		rebuiltDef := rebuiltPlan.GetDdl().GetCreateView().GetTableDef()
		var rebuiltData ViewData
		require.NoError(t, json.Unmarshal([]byte(rebuiltDef.ViewSql.View), &rebuiltData))
		require.Equal(t, !legacy, rebuiltData.IntegerCastDiagnostics)
		if legacy {
			require.NotContains(t, rebuiltDef.ViewSql.View, "integer_cast_diagnostics")
		}
		deps, err := CollectRestoreViewDependencies(rctx, restoreStmt.(*tree.CreateView), nil, nil)
		require.NoError(t, err)
		wantDep, err := FormatViewDependencyKey(cc.DefaultDatabase(), "v_legacy", nil)
		require.NoError(t, err)
		require.Contains(t, deps, wantDep)
	}
}

type restoreViewIntegerCastMockCompilerContext struct {
	*MockCompilerContext
	rootSQL           string
	legacyIntegerCast bool
}

func (c *restoreViewIntegerCastMockCompilerContext) GetRootSql() string {
	return c.rootSQL
}

func (c *restoreViewIntegerCastMockCompilerContext) GetRestoreViewLegacyIntegerCast() bool {
	return c.legacyIntegerCast
}
