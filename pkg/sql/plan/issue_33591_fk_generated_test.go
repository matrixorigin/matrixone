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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func makeColPosExpr(colPos int32, name string) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int32), Width: 32},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{ColPos: colPos, Name: name},
		},
	}
}

func TestIssue33591CheckFkGeneratedColumns(t *testing.T) {
	ctx := context.Background()

	// Table: id(0), pid(1), v(2)=VIRTUAL(pid), s(3)=STORED(v), d(4)=STORED(id)
	cols := []*plan.ColDef{
		{ColId: 1, Name: "id"},
		{ColId: 2, Name: "pid"},
		{ColId: 3, Name: "v", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "pid"), IsStored: false}},
		{ColId: 4, Name: "s", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(2, "v"), IsStored: true}},
		{ColId: 5, Name: "d", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(0, "id"), IsStored: true}},
	}

	// Direct FK on STORED generated column s: Error 3104 on SET NULL / UPDATE CASCADE / UPDATE SET NULL, allowed on DELETE CASCADE / RESTRICT.
	for _, tc := range []struct {
		name      string
		fk        *plan.ForeignKeyDef
		wantErr   bool
		wantCode  uint16
		wantMatch string
	}{
		{
			name:      "stored_col_on_delete_set_null",
			fk:        &plan.ForeignKeyDef{Name: "fk1", OnDelete: plan.ForeignKeyDef_SET_NULL},
			wantErr:   true,
			wantCode:  moerr.ER_WRONG_FK_OPTION_FOR_GENERATED_COLUMN,
			wantMatch: "SET NULL",
		},
		{
			name:      "stored_col_on_update_cascade",
			fk:        &plan.ForeignKeyDef{Name: "fk2", OnUpdate: plan.ForeignKeyDef_CASCADE},
			wantErr:   true,
			wantCode:  moerr.ER_WRONG_FK_OPTION_FOR_GENERATED_COLUMN,
			wantMatch: "ON UPDATE CASCADE",
		},
		{
			name:      "stored_col_on_update_set_null",
			fk:        &plan.ForeignKeyDef{Name: "fk3", OnUpdate: plan.ForeignKeyDef_SET_NULL},
			wantErr:   true,
			wantCode:  moerr.ER_WRONG_FK_OPTION_FOR_GENERATED_COLUMN,
			wantMatch: "SET NULL",
		},
		{
			name:    "stored_col_on_delete_cascade_allowed",
			fk:      &plan.ForeignKeyDef{Name: "fk4", OnDelete: plan.ForeignKeyDef_CASCADE},
			wantErr: false,
		},
		{
			name:    "stored_col_on_delete_restrict_allowed",
			fk:      &plan.ForeignKeyDef{Name: "fk5", OnDelete: plan.ForeignKeyDef_RESTRICT},
			wantErr: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkFkGeneratedColumns(ctx, cols, tc.fk, []string{"s"}, false)
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			moErr, ok := err.(*moerr.Error)
			require.True(t, ok)
			require.Equal(t, tc.wantCode, moErr.MySQLCode())
			require.Contains(t, err.Error(), tc.wantMatch)
		})
	}

	// Ordinary base column pid feeding STORED s transitively via VIRTUAL v:
	// CREATE/COPY -> 1215, INPLACE ADD FK -> 3192, RESTRICT -> allowed.
	for _, fk := range []*plan.ForeignKeyDef{
		{Name: "fk_del_sn", OnDelete: plan.ForeignKeyDef_SET_NULL},
		{Name: "fk_del_cas", OnDelete: plan.ForeignKeyDef_CASCADE},
		{Name: "fk_upd_cas", OnUpdate: plan.ForeignKeyDef_CASCADE},
		{Name: "fk_upd_sn", OnUpdate: plan.ForeignKeyDef_SET_NULL},
	} {
		errCreate := checkFkGeneratedColumns(ctx, cols, fk, []string{"pid"}, false)
		require.Error(t, errCreate)
		require.Equal(t, moerr.ER_CANNOT_ADD_FOREIGN, errCreate.(*moerr.Error).MySQLCode())

		errInplace := checkFkGeneratedColumns(ctx, cols, fk, []string{"pid"}, true)
		require.Error(t, errInplace)
		require.Equal(t, moerr.ER_CANNOT_ADD_FOREIGN_BASE_COL_STORED, errInplace.(*moerr.Error).MySQLCode())
	}
	require.NoError(t, checkFkGeneratedColumns(ctx, cols, &plan.ForeignKeyDef{
		Name: "fk_rest", OnDelete: plan.ForeignKeyDef_RESTRICT, OnUpdate: plan.ForeignKeyDef_NO_ACTION,
	}, []string{"pid"}, false))

	// Base column feeding ONLY a VIRTUAL generated column (original Issue #33591) is allowed!
	virtualOnlyCols := []*plan.ColDef{
		{ColId: 1, Name: "id"},
		{ColId: 2, Name: "pid"},
		{ColId: 3, Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "pid"), IsStored: false}},
	}
	require.NoError(t, checkFkGeneratedColumns(ctx, virtualOnlyCols, &plan.ForeignKeyDef{
		Name: "fk_virt", OnDelete: plan.ForeignKeyDef_SET_NULL, OnUpdate: plan.ForeignKeyDef_CASCADE,
	}, []string{"pid"}, false))

	// Dual-role STORED s1 feeding another STORED s2: ON DELETE CASCADE on s1 must be rejected (1215 / 3192),
	// while ON DELETE CASCADE on leaf STORED s2 remains allowed.
	dualStoredCols := []*plan.ColDef{
		{ColId: 1, Name: "id"},
		{ColId: 2, Name: "x"},
		{ColId: 3, Name: "s1", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "x"), IsStored: true}},
		{ColId: 4, Name: "s2", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(2, "s1"), IsStored: true}},
	}
	errDualCreate := checkFkGeneratedColumns(ctx, dualStoredCols, &plan.ForeignKeyDef{
		Name: "fk_s1_cas", OnDelete: plan.ForeignKeyDef_CASCADE,
	}, []string{"s1"}, false)
	require.Error(t, errDualCreate)
	require.Equal(t, moerr.ER_CANNOT_ADD_FOREIGN, errDualCreate.(*moerr.Error).MySQLCode())
	errDualInplace := checkFkGeneratedColumns(ctx, dualStoredCols, &plan.ForeignKeyDef{
		Name: "fk_s1_cas", OnDelete: plan.ForeignKeyDef_CASCADE,
	}, []string{"s1"}, true)
	require.Error(t, errDualInplace)
	require.Equal(t, moerr.ER_CANNOT_ADD_FOREIGN_BASE_COL_STORED, errDualInplace.(*moerr.Error).MySQLCode())
	require.NoError(t, checkFkGeneratedColumns(ctx, dualStoredCols, &plan.ForeignKeyDef{
		Name: "fk_s2_cas", OnDelete: plan.ForeignKeyDef_CASCADE,
	}, []string{"s2"}, false))
}

func TestIssue33591CheckAlterSurvivingFkGeneratedColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	cctx := mock.CurrentContext()

	fk := &plan.ForeignKeyDef{
		Name:     "fk_pid",
		Cols:     []uint64{2},
		OnDelete: plan.ForeignKeyDef_SET_NULL,
	}

	// 1. Existing FK(pid) ON DELETE SET NULL without STORED col; ALTER adds STORED col depending on pid -> rejected (1215).
	oldNoStored := &plan.TableDef{
		Name:  "t",
		Cols:  []*plan.ColDef{{ColId: 1, Name: "id"}, {ColId: 2, Name: "pid"}},
		Fkeys: []*plan.ForeignKeyDef{fk},
	}
	newWithStored := &plan.TableDef{
		Name: "t",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id"},
			{ColId: 2, Name: "pid"},
			{ColId: 3, Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "pid"), IsStored: true}},
		},
		Fkeys: []*plan.ForeignKeyDef{fk},
	}
	err := checkAlterSurvivingFkGeneratedColumns(cctx, "t", nil, oldNoStored, newWithStored)
	require.Error(t, err)
	require.Equal(t, moerr.ER_CANNOT_ADD_FOREIGN, err.(*moerr.Error).MySQLCode())

	// Dropping fk_pid in the same ALTER allows adding STORED g.
	require.NoError(t, checkAlterSurvivingFkGeneratedColumns(cctx, "t", map[string]bool{"fk_pid": true}, oldNoStored, newWithStored))

	// 2. Legacy catalog table ALREADY had FK(pid) ON DELETE SET NULL + STORED g:
	// Adding an unrelated column succeeds (legacy exemption by ColId).
	legacyPlusUnrelated := &plan.TableDef{
		Name:  "t",
		Cols:  append(append([]*plan.ColDef{}, newWithStored.Cols...), &plan.ColDef{ColId: 4, Name: "extra"}),
		Fkeys: []*plan.ForeignKeyDef{fk},
	}
	require.NoError(t, checkAlterSurvivingFkGeneratedColumns(cctx, "t", nil, newWithStored, legacyPlusUnrelated))

	// 3. Column identity is compared by ColId, not name: a newly created ColId=99 reusing name "pid" does not inherit legacy exemption.
	recreatedCol := &plan.TableDef{
		Name: "t",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id"},
			{ColId: 99, Name: "pid"},
			{ColId: 3, Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "pid"), IsStored: true}},
		},
		Fkeys: []*plan.ForeignKeyDef{{Name: "fk_pid", Cols: []uint64{99}, OnDelete: plan.ForeignKeyDef_SET_NULL}},
	}
	err = checkAlterSurvivingFkGeneratedColumns(cctx, "t", nil, newWithStored, recreatedCol)
	require.Error(t, err)
	require.Equal(t, moerr.ER_CANNOT_ADD_FOREIGN, err.(*moerr.Error).MySQLCode())
}

func TestIssue33591SwapJoinChildrenPreservesPrebuiltRightJoin(t *testing.T) {
	builder := &QueryBuilder{
		qry: &plan.Query{
			Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_TABLE_SCAN},
				{NodeId: 1, NodeType: plan.Node_SINK_SCAN},
				{
					NodeId:      2,
					NodeType:    plan.Node_JOIN,
					JoinType:    plan.Node_RIGHT,
					IsRightJoin: true,
					Children:    []int32{0, 1},
				},
			},
		},
	}
	builder.swapJoinChildren(2)
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[2].Children)
	require.Equal(t, plan.Node_RIGHT, builder.qry.Nodes[2].JoinType)
}

func TestIssue33591LegacyStoredGeneratedCascadeBuildsRuntimeGuard(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	// Re-use mock's catalog by creating p -> mid(pid, g STORED) -> leaf(mid_g ON UPDATE CASCADE) directly in mock tables
	// to verify legacy catalog tables emit the runtime migration guard with the constraint name on DELETE and REPLACE.
	intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}
	pDef := &plan.TableDef{
		TblId: 91001, Name: "leg_p",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "__mo_rowid": 1},
		RefChildTbls:  []uint64{91002},
	}
	midDef := &plan.TableDef{
		TblId: 91002, Name: "leg_mid",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "pid", Typ: intTyp},
			{ColId: 3, Name: "g", Typ: intTyp, GeneratedCol: &plan.GeneratedCol{
				Expr: makeColPosExpr(1, "pid"), IsStored: true,
			}},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "pid": 1, "g": 2, "__mo_rowid": 3},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_leg_mid_p", ForeignTbl: 91001, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
		},
		RefChildTbls: []uint64{91003},
	}
	leafDef := &plan.TableDef{
		TblId: 91003, Name: "leg_leaf",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "mid_g", Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "mid_g": 1, "__mo_rowid": 2},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_leg_leaf_mid", ForeignTbl: 91002, Cols: []uint64{2}, ForeignCols: []uint64{3}, OnUpdate: plan.ForeignKeyDef_CASCADE},
		},
	}
	for _, td := range []*plan.TableDef{pDef, midDef, leafDef} {
		mock.ctxt.objects[td.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: td.Name, Obj: int64(td.TblId)}
		mock.ctxt.tables[td.Name] = td
		mock.ctxt.id2name[td.TblId] = td.Name
	}

	for _, sql := range []string{
		"DELETE FROM leg_p WHERE id = 1",
		"REPLACE INTO leg_p VALUES (1)",
	} {
		t.Run(sql, func(t *testing.T) {
			stmts, err := parsers.Parse(mock.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			p, err := BuildPlan(mock.CurrentContext(), stmts[0], false, nil)
			require.NoError(t, err)
			qry := p.GetQuery()
			require.NotNil(t, qry)
			foundGuard := false
			for _, n := range qry.Nodes {
				for _, e := range append(append([]*plan.Expr{}, n.FilterList...), n.ProjectList...) {
					if fn := e.GetF(); fn != nil && fn.Func.ObjName == "assert" && len(fn.Args) >= 3 {
						if msg := fn.Args[1].GetLit().GetSval(); msg != "" &&
							fn.Args[2].GetLit().GetSval() == "unsupported_dml" {
							require.Contains(t, msg, "fk_leg_leaf_mid")
							foundGuard = true
						}
					}
				}
			}
			require.True(t, foundGuard, "expected legacy runtime guard referencing fk_leg_leaf_mid in %s", sql)
		})
	}
}

func TestIssue33591RepeatedGeneratedChainAvoidsExponentialBlowup(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}
	makeAdd := func(pos int32, name string) *plan.Expr {
		e, err := BindFuncExprImplByPlanExpr(mock.CurrentContext().GetContext(), "+", []*plan.Expr{
			makeColPosExpr(pos, name), makeColPosExpr(pos, name),
		})
		require.NoError(t, err)
		return e
	}
	pDef := &plan.TableDef{
		TblId: 92001, Name: "lin_p",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "__mo_rowid": 1},
		RefChildTbls:  []uint64{92002},
	}
	cols := []*plan.ColDef{
		{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
		{ColId: 2, Name: "pid", Typ: intTyp},
	}
	n2i := map[string]int32{"id": 0, "pid": 1}
	prevPos, prevName := int32(1), "pid"
	for k := 1; k <= 18; k++ {
		name := "g" + string(rune('a'+k-1))
		cols = append(cols, &plan.ColDef{
			ColId: uint64(k + 2), Name: name, Typ: intTyp,
			GeneratedCol: &plan.GeneratedCol{Expr: makeAdd(prevPos, prevName), IsStored: false},
		})
		prevPos = int32(len(cols) - 1)
		prevName = name
		n2i[name] = prevPos
	}
	cols = append(cols, MakeRowIdColDef())
	n2i["__mo_rowid"] = int32(len(cols) - 1)
	cDef := &plan.TableDef{
		TblId: 92002, Name: "lin_c",
		Cols:          cols,
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: n2i,
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_lin", ForeignTbl: 92001, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
		},
	}
	for _, td := range []*plan.TableDef{pDef, cDef} {
		mock.ctxt.objects[td.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: td.Name, Obj: int64(td.TblId)}
		mock.ctxt.tables[td.Name] = td
		mock.ctxt.id2name[td.TblId] = td.Name
	}
	var countExprNodes func(*plan.Expr) int
	countExprNodes = func(e *plan.Expr) int {
		if e == nil {
			return 0
		}
		n := 1
		if fn := e.GetF(); fn != nil {
			for _, a := range fn.Args {
				n += countExprNodes(a)
			}
		}
		return n
	}
	for _, sql := range []string{"DELETE FROM lin_p WHERE id = 1", "REPLACE INTO lin_p VALUES (1)"} {
		stmts, err := parsers.Parse(mock.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		p, err := BuildPlan(mock.CurrentContext(), stmts[0], false, nil)
		require.NoError(t, err)
		totalExprs := 0
		for _, node := range p.GetQuery().Nodes {
			for _, e := range node.ProjectList {
				totalExprs += countExprNodes(e)
			}
		}
		require.Less(t, totalExprs, 5000, "plan expression count blew up exponentially for %s: %d", sql, totalExprs)
	}
}

func TestIssue33591LegacyDirectGeneratedSetNullNoOOB(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}
	pDef := &plan.TableDef{
		TblId: 93001, Name: "ld_p",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "__mo_rowid": 1},
		RefChildTbls:  []uint64{93002},
	}
	cDef := &plan.TableDef{
		TblId: 93002, Name: "ld_c",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "x", Typ: intTyp},
			{ColId: 3, Name: "g", Typ: intTyp, GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "x"), IsStored: true}},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "x": 1, "g": 2, "__mo_rowid": 3},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_ld", ForeignTbl: 93001, Cols: []uint64{3}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
		},
	}
	for _, td := range []*plan.TableDef{pDef, cDef} {
		mock.ctxt.objects[td.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: td.Name, Obj: int64(td.TblId)}
		mock.ctxt.tables[td.Name] = td
		mock.ctxt.id2name[td.TblId] = td.Name
	}
	for _, sql := range []string{"DELETE FROM ld_p WHERE id = 1", "REPLACE INTO ld_p VALUES (1)"} {
		stmts, err := parsers.Parse(mock.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		p, err := BuildPlan(mock.CurrentContext(), stmts[0], false, nil)
		require.NoError(t, err)
		q := p.GetQuery()
		require.NotNil(t, q)
		foundDirectGuard := false
		var walk func(*plan.Expr) bool
		walk = func(e *plan.Expr) bool {
			if e == nil {
				return false
			}
			if lit := e.GetLit(); lit != nil && strings.Contains(lit.GetSval(), "cannot apply foreign key SET NULL to legacy generated column") {
				return true
			}
			if fn := e.GetF(); fn != nil {
				for _, arg := range fn.Args {
					if walk(arg) {
						return true
					}
				}
			}
			return false
		}
		for _, n := range q.Nodes {
			for _, e := range n.FilterList {
				if walk(e) {
					foundDirectGuard = true
				}
			}
			for _, e := range n.ProjectList {
				if walk(e) {
					foundDirectGuard = true
				}
			}
		}
		require.True(t, foundDirectGuard, "expected legacy direct-generated runtime guard in %s", sql)
	}
}

func TestIssue33591LegacyCompositeGeneratedFkGuardedAtomically(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}

	pDef := &plan.TableDef{
		TblId: 94001, Name: "lg_p",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "__mo_rowid": 1},
		RefChildTbls:  []uint64{94002, 94005},
	}
	midDef := &plan.TableDef{
		TblId: 94002, Name: "lg_mid",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "a", Typ: intTyp},
			{ColId: 3, Name: "g", Typ: intTyp, GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "a"), IsStored: true}},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "a": 1, "g": 2, "__mo_rowid": 3},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_mid_p", ForeignTbl: 94001, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
		},
		RefChildTbls: []uint64{94003},
	}
	leafDef := &plan.TableDef{
		TblId: 94003, Name: "lg_leaf",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "u", Typ: intTyp},
			{ColId: 3, Name: "v", Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "u": 1, "v": 2, "__mo_rowid": 3},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_leaf_mid", ForeignTbl: 94002, Cols: []uint64{2, 3}, ForeignCols: []uint64{2, 3}, OnUpdate: plan.ForeignKeyDef_CASCADE},
		},
		RefChildTbls: []uint64{94004},
	}
	tailDef := &plan.TableDef{
		TblId: 94004, Name: "lg_tail",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "r", Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "r": 1, "__mo_rowid": 2},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_tail_leaf", ForeignTbl: 94003, Cols: []uint64{2}, ForeignCols: []uint64{2}, OnUpdate: plan.ForeignKeyDef_CASCADE},
		},
	}
	selfMidDef := &plan.TableDef{
		TblId: 94005, Name: "lg_self",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "a", Typ: intTyp},
			{ColId: 3, Name: "g", Typ: intTyp, GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "a"), IsStored: true}},
			{ColId: 4, Name: "u", Typ: intTyp},
			{ColId: 5, Name: "v", Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "a": 1, "g": 2, "u": 3, "v": 4, "__mo_rowid": 5},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_self_p", ForeignTbl: 94001, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
			{Name: "fk_self_ref", ForeignTbl: 0, Cols: []uint64{4, 5}, ForeignCols: []uint64{2, 3}, OnUpdate: plan.ForeignKeyDef_CASCADE},
		},
		RefChildTbls: []uint64{0},
	}
	for _, td := range []*plan.TableDef{pDef, midDef, leafDef, tailDef, selfMidDef} {
		mock.ctxt.objects[td.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: td.Name, Obj: int64(td.TblId)}
		mock.ctxt.tables[td.Name] = td
		mock.ctxt.id2name[td.TblId] = td.Name
	}

	findAssertNode := func(q *plan.Query, substr string) *plan.Node {
		var walk func(*plan.Expr) bool
		walk = func(e *plan.Expr) bool {
			if e == nil {
				return false
			}
			if lit := e.GetLit(); lit != nil && strings.Contains(lit.GetSval(), substr) {
				return true
			}
			if fn := e.GetF(); fn != nil {
				for _, arg := range fn.Args {
					if walk(arg) {
						return true
					}
				}
			}
			return false
		}
		for _, n := range q.Nodes {
			for _, e := range n.FilterList {
				if walk(e) {
					return n
				}
			}
			for _, e := range n.ProjectList {
				if walk(e) {
					return n
				}
			}
		}
		return nil
	}
	subtreeHasNodeType := func(q *plan.Query, rootID int32, want plan.Node_NodeType) bool {
		seen := make(map[int32]bool)
		var dfs func(int32) bool
		dfs = func(id int32) bool {
			if id < 0 || int(id) >= len(q.Nodes) || seen[id] {
				return false
			}
			seen[id] = true
			n := q.Nodes[id]
			if n.NodeType == want {
				return true
			}
			for _, ch := range n.Children {
				if dfs(ch) {
					return true
				}
			}
			return false
		}
		return dfs(rootID)
	}
	subtreeHasSinkScanOfStepAtColPos := func(q *plan.Query, rootID int32, wantStep, wantColPos int32) bool {
		seen := make(map[int32]bool)
		var dfs func(int32) bool
		dfs = func(id int32) bool {
			if id < 0 || int(id) >= len(q.Nodes) || seen[id] {
				return false
			}
			seen[id] = true
			n := q.Nodes[id]
			if n.NodeType == plan.Node_SINK_SCAN && len(n.SourceStep) == 1 && n.SourceStep[0] == wantStep {
				if len(n.ProjectList) == 1 {
					if col := n.ProjectList[0].GetCol(); col != nil && col.ColPos == wantColPos {
						return true
					}
				}
			}
			for _, ch := range n.Children {
				if dfs(ch) {
					return true
				}
			}
			return false
		}
		return dfs(rootID)
	}

	for _, sql := range []string{"DELETE FROM lg_p WHERE id = 1", "REPLACE INTO lg_p VALUES (1)"} {
		stmts, err := parsers.Parse(mock.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		p, err := BuildPlan(mock.CurrentContext(), stmts[0], false, nil)
		require.NoError(t, err)
		q := p.GetQuery()
		require.NotNil(t, q)
		leafGuard := findAssertNode(q, "fk_leaf_mid")
		require.NotNil(t, leafGuard, "expected migration guard for fk_leaf_mid in %s", sql)
		selfGuard := findAssertNode(q, "fk_self_ref")
		require.NotNil(t, selfGuard, "expected migration guard for fk_self_ref in %s", sql)
		require.Len(t, selfGuard.Children, 1)
		selfJoin := q.Nodes[selfGuard.Children[0]]
		require.Equal(t, plan.Node_JOIN, selfJoin.NodeType)
		require.Equal(t, plan.Node_SEMI, selfJoin.JoinType)
		require.Len(t, selfJoin.Children, 2)
		require.True(t, subtreeHasNodeType(q, selfJoin.Children[1], plan.Node_UNION_ALL),
			"expected self-ref guard right side to UNION_ALL updated post-image in %s", sql)
		// Ensure leaf is NOT partially updated in Phase 2 (no INSERT/DELETE targeting lg_leaf).
		for _, n := range q.Nodes {
			if n.NodeType == plan.Node_INSERT && n.ObjRef != nil {
				require.NotEqual(t, "lg_leaf", n.ObjRef.ObjName, "unexpected partial Phase 2 insert on lg_leaf in %s", sql)
			}
			if n.NodeType == plan.Node_DELETE && n.DeleteCtx != nil && n.DeleteCtx.Ref != nil {
				require.NotEqual(t, "lg_leaf", n.DeleteCtx.Ref.ObjName, "unexpected partial Phase 2 delete on lg_leaf in %s", sql)
			}
		}
	}

	// Legacy mutual-FK REPLACE case: REPLACE target P(id, u) is itself the
	// child table of M.g (ON UPDATE CASCADE) while M.a references P.id (ON DELETE SET NULL).
	// Trace backward from the exact fk_mp_mm guard assert node to verify that its
	// SEMI JOIN right side UNION_ALLs the REPLACE target's sharedStep projecting column u.
	mpDef := &plan.TableDef{
		TblId: 94011, Name: "lg_mp",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "u", Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "u": 1, "__mo_rowid": 2},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_mp_mm", ForeignTbl: 94012, Cols: []uint64{2}, ForeignCols: []uint64{3}, OnUpdate: plan.ForeignKeyDef_CASCADE},
		},
		RefChildTbls: []uint64{94012},
	}
	mmDef := &plan.TableDef{
		TblId: 94012, Name: "lg_mm",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "a", Typ: intTyp},
			{ColId: 3, Name: "g", Typ: intTyp, GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(1, "a"), IsStored: true}},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "a": 1, "g": 2, "__mo_rowid": 3},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_mm_mp", ForeignTbl: 94011, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
		},
		RefChildTbls: []uint64{94011},
	}
	for _, td := range []*plan.TableDef{mpDef, mmDef} {
		mock.ctxt.objects[td.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: td.Name, Obj: int64(td.TblId)}
		mock.ctxt.tables[td.Name] = td
		mock.ctxt.id2name[td.TblId] = td.Name
	}
	stmts, err := parsers.Parse(mock.CurrentContext().GetContext(), dialect.MYSQL, "REPLACE INTO lg_mp(id, u) VALUES (1, 1)", 1)
	require.NoError(t, err)
	p, err := BuildPlan(mock.CurrentContext(), stmts[0], false, nil)
	require.NoError(t, err)
	q := p.GetQuery()
	require.NotNil(t, q)
	mpGuard := findAssertNode(q, "fk_mp_mm")
	require.NotNil(t, mpGuard, "expected migration guard for fk_mp_mm on REPLACE target child")
	require.Len(t, mpGuard.Children, 1)
	mpJoin := q.Nodes[mpGuard.Children[0]]
	require.Equal(t, plan.Node_JOIN, mpJoin.NodeType)
	require.Equal(t, plan.Node_SEMI, mpJoin.JoinType)
	require.Len(t, mpJoin.Children, 2)
	require.True(t, subtreeHasNodeType(q, mpJoin.Children[1], plan.Node_UNION_ALL),
		"expected fk_mp_mm SEMI JOIN right child to contain UNION_ALL")
	// Locate the REPLACE target's sharedStep and the exact physical column slot of u fed into MULTI_UPDATE.
	replaceSharedStep := int32(-1)
	uColPosInSharedStep := int32(-1)
	for _, n := range q.Nodes {
		if n.NodeType == plan.Node_MULTI_UPDATE && len(n.Children) == 1 {
			ch := q.Nodes[n.Children[0]]
			if ch.NodeType == plan.Node_SINK_SCAN && len(ch.SourceStep) == 1 &&
				len(n.UpdateCtxList) > 0 && len(n.UpdateCtxList[0].InsertCols) >= 2 {
				replaceSharedStep = ch.SourceStep[0]
				// InsertCols[1] is the column position of lg_mp.u in the child batch;
				// translate through SINK_SCAN's ProjectList if remapped.
				batchPos := int(n.UpdateCtxList[0].InsertCols[1].ColPos)
				if batchPos < len(ch.ProjectList) && ch.ProjectList[batchPos].GetCol() != nil {
					uColPosInSharedStep = ch.ProjectList[batchPos].GetCol().ColPos
				} else {
					uColPosInSharedStep = int32(batchPos)
				}
				break
			}
		}
	}
	require.GreaterOrEqual(t, replaceSharedStep, int32(0), "expected REPLACE MULTI_UPDATE SINK_SCAN step")
	require.GreaterOrEqual(t, uColPosInSharedStep, int32(0), "expected REPLACE MULTI_UPDATE column u slot")
	require.True(t, subtreeHasSinkScanOfStepAtColPos(q, mpJoin.Children[1], replaceSharedStep, uColPosInSharedStep),
		"expected fk_mp_mm guard right child to scan REPLACE newStep %d at column u slot %d", replaceSharedStep, uColPosInSharedStep)
}

func TestIssue33591MetadataErrorsNotSwallowed(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}

	// M1: self-ref ResolveById failure must propagate error instead of falling back to rowid-less TableDef.
	builder := NewQueryBuilder(plan.Query_DELETE, mock.CurrentContext(), false, true)
	builder.queryCreated = true
	bindCtx := NewBindContext(builder, nil)
	missingSelfTbl := &plan.TableDef{
		TblId: 94999, Name: "missing_self",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "g", Typ: intTyp},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_missing_self", ForeignTbl: 0, Cols: []uint64{2}, ForeignCols: []uint64{1}},
		},
	}
	err := appendRecomputedGeneratedParentFkCheck(
		builder, bindCtx, &plan.ObjectRef{SchemaName: "tpch", ObjName: "missing_self", Obj: 94999},
		missingSelfTbl, 0, []uint64{2})
	require.Error(t, err)
	require.Contains(t, err.Error(), "not found")

	// M2: missing hidden unique index table must return an error rather than dereferencing nil.
	parentTbl := &plan.TableDef{
		TblId: 94998, Name: "missing_uk_parent",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "k", Typ: intTyp},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*plan.IndexDef{
			{IndexName: "uk_k", Unique: true, Parts: []string{"k"}, IndexTableName: "__mo_index_missing_94998"},
		},
	}
	childTbl := &plan.TableDef{
		TblId: 94997, Name: "missing_uk_child",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "g", Typ: intTyp},
		},
	}
	fk := &plan.ForeignKeyDef{Name: "fk_uk", ForeignTbl: 94998, Cols: []uint64{2}, ForeignCols: []uint64{2}}
	colByID := map[uint64]*plan.ColDef{1: childTbl.Cols[0], 2: childTbl.Cols[1]}
	posByID := map[uint64]int32{1: 0, 2: 1}
	_, _, _, _, _, _, err = buildGeneratedFkSharedLockTarget(
		builder, bindCtx, &plan.ObjectRef{SchemaName: "tpch", ObjName: "missing_uk_parent", Obj: 94998},
		parentTbl, fk, colByID, posByID, 0, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "metadata not found")
}

func TestIssue33591ReplaceDiamondPreRemapPlanInvariants(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}

	rdP := &plan.TableDef{
		TblId: 94101, Name: "rd_p",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "__mo_rowid": 1},
		RefChildTbls:  []uint64{94102, 94103},
	}
	rdA := &plan.TableDef{
		TblId: 94102, Name: "rd_a",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "pid", Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "pid": 1, "__mo_rowid": 2},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_rd_a_p", ForeignTbl: 94101, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_CASCADE},
		},
		RefChildTbls: []uint64{94104},
	}
	rdB := &plan.TableDef{
		TblId: 94103, Name: "rd_b",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "pid", Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "pid": 1, "__mo_rowid": 2},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_rd_b_p", ForeignTbl: 94101, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_CASCADE},
		},
		RefChildTbls: []uint64{94104},
	}
	ugIdxName := "__mo_index_unique_rd_c_ug"
	rdCUg := &plan.TableDef{
		TblId: 94105, Name: ugIdxName,
		Cols: []*plan.ColDef{
			{ColId: 1, Name: catalog.IndexTableIndexColName, Typ: intTyp, Primary: true},
			{ColId: 2, Name: catalog.IndexTablePrimaryColName, Typ: intTyp},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName, Names: []string{catalog.IndexTableIndexColName}},
		Name2ColIndex: map[string]int32{catalog.IndexTableIndexColName: 0, catalog.IndexTablePrimaryColName: 1, "__mo_rowid": 2},
	}
	rdC := &plan.TableDef{
		TblId: 94104, Name: "rd_c",
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Typ: intTyp, Primary: true},
			{ColId: 2, Name: "aid", Typ: intTyp},
			{ColId: 3, Name: "bid", Typ: intTyp},
			{ColId: 4, Name: "g", Typ: intTyp, GeneratedCol: &plan.GeneratedCol{Expr: makeColPosExpr(2, "bid"), IsStored: false}},
			MakeRowIdColDef(),
		},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "aid": 1, "bid": 2, "g": 3, "__mo_rowid": 4},
		Indexes: []*plan.IndexDef{
			{IndexName: "ug", Unique: true, TableExist: true, Parts: []string{"g"}, IndexTableName: ugIdxName},
		},
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_rd_c_a", ForeignTbl: 94102, Cols: []uint64{2}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
			{Name: "fk_rd_c_b", ForeignTbl: 94103, Cols: []uint64{3}, ForeignCols: []uint64{1}, OnDelete: plan.ForeignKeyDef_SET_NULL},
		},
	}
	for _, td := range []*plan.TableDef{rdP, rdA, rdB, rdC, rdCUg} {
		mock.ctxt.objects[td.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: td.Name, Obj: int64(td.TblId)}
		mock.ctxt.tables[td.Name] = td
		mock.ctxt.id2name[td.TblId] = td.Name
	}

	stmts, err := parsers.Parse(mock.CurrentContext().GetContext(), dialect.MYSQL, "REPLACE INTO rd_p(id) VALUES (1)", 1)
	require.NoError(t, err)
	p, err := BuildPlan(mock.CurrentContext(), stmts[0], false, nil)
	require.NoError(t, err)
	q := p.GetQuery()
	require.NotNil(t, q)

	// 1. Every SEMI JOIN must emit only left-side columns (RelPos == 0), never
	// leaking right-side parent columns (which corrupts HashJoin skipProbe).
	semiCount := 0
	for _, n := range q.Nodes {
		if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_SEMI {
			semiCount++
			for _, proj := range n.ProjectList {
				if col := proj.GetCol(); col != nil {
					require.Equal(t, int32(0), col.RelPos, "SEMI JOIN node %d leaked right-side column %+v", n.NodeId, col)
				}
			}
		}
	}
	require.GreaterOrEqual(t, semiCount, 4, "expected SEMI joins for rd_a, rd_b, and both rd_c branches")

	// 2. The unique-index PRE_INSERT_UK -> LOCK_OP -> SINK pipeline must preserve
	// all 3 distinct columns [0, 1, 2] instead of collapsing to [0, 0, 0].
	foundUKLockSink := false
	for _, n := range q.Nodes {
		if n.NodeType != plan.Node_SINK || len(n.Children) != 1 {
			continue
		}
		lockNode := q.Nodes[n.Children[0]]
		if lockNode.NodeType != plan.Node_LOCK_OP || len(lockNode.Children) != 1 {
			continue
		}
		preUK := q.Nodes[lockNode.Children[0]]
		if preUK.NodeType != plan.Node_PRE_INSERT_UK {
			continue
		}
		foundUKLockSink = true
		require.Len(t, lockNode.ProjectList, 3, "LOCK_OP above PRE_INSERT_UK must preserve all 3 columns")
		require.Len(t, n.ProjectList, 3, "SINK above PRE_INSERT_UK LOCK_OP must emit all 3 columns")
		for i := int32(0); i < 3; i++ {
			col := n.ProjectList[i].GetCol()
			require.NotNil(t, col)
			require.Equal(t, i, col.ColPos, "SINK output %d must map to column %d", i, i)
		}
	}
	require.True(t, foundUKLockSink, "expected PRE_INSERT_UK -> LOCK_OP -> SINK pipeline for rd_c unique index ug")
}
