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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func registerDigestTestTable(t *testing.T, mock *MockOptimizer, createSQL string) {
	t.Helper()
	p, err := buildSingleStmt(mock, t, createSQL)
	require.NoError(t, err)
	td := p.GetDdl().GetCreateTable().GetTableDef()
	require.NotNil(t, td)
	if td.DbName == "" {
		td.DbName = "tpch"
	}
	hasRowID := false
	for _, c := range td.Cols {
		if c.Name == catalog.Row_ID {
			hasRowID = true
			break
		}
	}
	if !hasRowID {
		td.Cols = append(td.Cols, &planpb.ColDef{
			Name:   catalog.Row_ID,
			Hidden: true,
			Typ:    planpb.Type{Id: int32(types.T_Rowid)},
		})
	}
	td.Name2ColIndex = make(map[string]int32, len(td.Cols))
	for i, c := range td.Cols {
		td.Name2ColIndex[c.Name] = int32(i)
	}
	mock.ctxt.tables[td.Name] = td
	mock.ctxt.objects[td.Name] = &planpb.ObjectRef{
		SchemaName: td.DbName,
		ObjName:    td.Name,
	}
	t.Cleanup(func() {
		delete(mock.ctxt.tables, td.Name)
		delete(mock.ctxt.objects, td.Name)
	})
}

func TestStatementDigestTextProvenance(t *testing.T) {
	testDigestProvenance(t, "statement_digest_text", function.STATEMENT_DIGEST_TEXT, "statement_digest")
}

func TestStatementDigestProvenance(t *testing.T) {
	testDigestProvenance(t, "statement_digest", function.STATEMENT_DIGEST, "statement_digest_text")
}

func testDigestProvenance(t *testing.T, name string, id int32, otherName string) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	extractDigestFunc := func(p *planpb.Plan) *planpb.Function {
		t.Helper()
		nodes := p.GetQuery().GetNodes()
		require.NotEmpty(t, nodes)
		projList := nodes[len(nodes)-1].GetProjectList()
		require.NotEmpty(t, projList)
		fn := projList[0].GetF()
		require.NotNil(t, fn)
		return fn
	}

	litDigestPlan, err := buildSingleStmt(mock, t, "SELECT "+name+"('SELECT FROM')")
	require.NoError(t, err)
	litFn := extractDigestFunc(litDigestPlan)
	fid, litOv := function.DecodeOverloadID(litFn.GetFunc().GetObj())
	require.Equal(t, id, fid)
	require.False(t, function.IsStatementDigestUndisclosedOverload(litOv))

	varDigestPlan, err := buildSingleStmt(mock, t, "SELECT "+name+"(@digest_sql)")
	require.NoError(t, err)
	varFn := extractDigestFunc(varDigestPlan)
	_, varOv := function.DecodeOverloadID(varFn.GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(varOv))

	exprDigestPlan, err := buildSingleStmt(mock, t, "SELECT "+name+"(CONCAT('SELECT ', 'FROM'))")
	require.NoError(t, err)
	exprFn := extractDigestFunc(exprDigestPlan)
	_, exprOv := function.DecodeOverloadID(exprFn.GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(exprOv))

	registerDigestTestTable(t, mock, "CREATE TABLE digest_src_t (s VARCHAR(100))")
	colDigestPlan, err := buildSingleStmt(mock, t, "SELECT "+name+"(s) FROM digest_src_t")
	require.NoError(t, err)
	colFn := extractDigestFunc(colDigestPlan)
	_, colOv := function.DecodeOverloadID(colFn.GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(colOv))

	// Parenthesized literal retains literal provenance; CAST and PREPARE markers stay undisclosed.
	parenLitPlan, err := buildSingleStmt(mock, t, "SELECT "+name+"(('SELECT FROM'))")
	require.NoError(t, err)
	parenLitFn := extractDigestFunc(parenLitPlan)
	_, parenLitOv := function.DecodeOverloadID(parenLitFn.GetFunc().GetObj())
	require.False(t, function.IsStatementDigestUndisclosedOverload(parenLitOv))

	castDigestPlan, err := buildSingleStmt(mock, t, "SELECT "+name+"(CAST('SELECT FROM' AS CHAR))")
	require.NoError(t, err)
	castFn := extractDigestFunc(castDigestPlan)
	_, castOv := function.DecodeOverloadID(castFn.GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(castOv))

	prepDigestPlan, err := buildSingleStmt(mock, t, "PREPARE p_digest FROM 'SELECT "+name+"(?)'")
	require.NoError(t, err)
	prepExecPlan := resolveQueryPlan(prepDigestPlan).GetQuery()
	require.NotNil(t, prepExecPlan)
	prepProj := prepExecPlan.GetNodes()[len(prepExecPlan.GetNodes())-1].GetProjectList()
	require.NotEmpty(t, prepProj)
	_, prepOv := function.DecodeOverloadID(prepProj[0].GetF().GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(prepOv))

	// Synthetic BindFuncExprImplByPlanExpr without AST literal provenance must select undisclosed.
	litArg := makePlan2StringConstExprWithType("SELECT FROM")
	synthBound, err := BindFuncExprImplByPlanExpr(mock.ctxt.GetContext(), name, []*planpb.Expr{litArg})
	require.NoError(t, err)
	_, synthOv := function.DecodeOverloadID(synthBound.GetF().GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(synthOv))

	// rebindFuncExprImplByPlanExpr preserves undisclosed, keeps public only for literal args,
	// and conservatively selects undisclosed when originalBoundExpr is nil without AST marker.
	rebindFromUndisclosed, err := rebindFuncExprImplByPlanExpr(
		mock.ctxt.GetContext(), synthBound.GetF(), name, []*planpb.Expr{DeepCopyExpr(litArg)}, nil, synthBound, false)
	require.NoError(t, err)
	_, rebindUndisclosedOv := function.DecodeOverloadID(rebindFromUndisclosed.GetF().GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(rebindUndisclosedOv))

	publicBoundExpr := &planpb.Expr{
		Typ:  litDigestPlan.GetQuery().GetNodes()[len(litDigestPlan.GetQuery().GetNodes())-1].GetProjectList()[0].Typ,
		Expr: &planpb.Expr_F{F: litFn},
	}
	rebindFromPublicLit, err := rebindFuncExprImplByPlanExpr(
		mock.ctxt.GetContext(), litFn, name, []*planpb.Expr{DeepCopyExpr(litArg)}, nil, publicBoundExpr, false)
	require.NoError(t, err)
	_, rebindPublicLitOv := function.DecodeOverloadID(rebindFromPublicLit.GetF().GetFunc().GetObj())
	require.False(t, function.IsStatementDigestUndisclosedOverload(rebindPublicLitOv))

	colArg := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar)},
		Expr: &planpb.Expr_Col{
			Col: &planpb.ColRef{RelPos: 0, ColPos: 0},
		},
	}
	rebindFromPublicCol, err := rebindFuncExprImplByPlanExpr(
		mock.ctxt.GetContext(), litFn, name, []*planpb.Expr{colArg}, nil, publicBoundExpr, false)
	require.NoError(t, err)
	_, rebindPublicColOv := function.DecodeOverloadID(rebindFromPublicCol.GetF().GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(rebindPublicColOv))

	rebindNilOrig, err := rebindFuncExprImplByPlanExpr(
		mock.ctxt.GetContext(), litFn, name, []*planpb.Expr{DeepCopyExpr(litArg)}, nil, nil, false)
	require.NoError(t, err)
	_, rebindNilOrigOv := function.DecodeOverloadID(rebindNilOrig.GetF().GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(rebindNilOrigOv))

	rebindNilOrigWithMarker, err := rebindFuncExprImplByPlanExpr(
		function.WithStatementDigestLiteralArg(mock.ctxt.GetContext(), true),
		litFn, name, []*planpb.Expr{DeepCopyExpr(litArg)}, nil, nil, false)
	require.NoError(t, err)
	_, rebindMarkerOv := function.DecodeOverloadID(rebindNilOrigWithMarker.GetF().GetFunc().GetObj())
	require.False(t, function.IsStatementDigestUndisclosedOverload(rebindMarkerOv))

	// Rebinding with a non-digest originalBoundExpr must fail closed to undisclosed even for literal args.
	nonDigestBound, err := BindFuncExprImplByPlanExpr(mock.ctxt.GetContext(), "concat", []*planpb.Expr{DeepCopyExpr(litArg)})
	require.NoError(t, err)
	rebindFromNonDigest, err := rebindFuncExprImplByPlanExpr(
		mock.ctxt.GetContext(), nonDigestBound.GetF(), name, []*planpb.Expr{DeepCopyExpr(litArg)}, nil, nonDigestBound, false)
	require.NoError(t, err)
	_, rebindNonDigestOv := function.DecodeOverloadID(rebindFromNonDigest.GetF().GetFunc().GetObj())
	require.True(t, function.IsStatementDigestUndisclosedOverload(rebindNonDigestOv))

	// The other digest function has identical overload ordinals. Its public
	// binding cannot confer literal provenance on a newly synthesized call.
	other, err := rebindFuncExprImplByPlanExpr(
		mock.ctxt.GetContext(), litFn, otherName, []*planpb.Expr{DeepCopyExpr(litArg)}, nil, publicBoundExpr, false)
	require.NoError(t, err)
	otherID, otherOv := function.DecodeOverloadID(other.GetF().GetFunc().GetObj())
	require.NotEqual(t, id, otherID)
	require.True(t, function.IsStatementDigestUndisclosedOverload(otherOv))
}
