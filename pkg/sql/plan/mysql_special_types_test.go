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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestSetAssignmentUsesTargetDomain(t *testing.T) {
	target := plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b,c"}
	for _, tc := range []struct {
		name    string
		source  func() *plan.Expr
		want    uint64
		wantErr bool
	}{
		{"text", func() *plan.Expr { return makePlan2StringConstExprWithType("b,c") }, 6, false},
		{"numeric", func() *plan.Expr { return makePlan2Uint64ConstExprWithType(5) }, 5, false},
		{"out of range", func() *plan.Expr { return makePlan2Uint64ConstExprWithType(8) }, 0, true},
		{"reordered domain", func() *plan.Expr {
			e := makePlan2Uint64ConstExprWithType(1)
			e.Typ.Enumvalues = "c,b,a"
			return e
		}, 4, false},
		{"missing member", func() *plan.Expr {
			e := makePlan2Uint64ConstExprWithType(1)
			e.Typ.Enumvalues = "missing,b,a"
			return e
		}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			assigned, err := forceAssignmentCastExprWithProcess(t.Context(), tc.source(), target, false, proc)
			require.NoError(t, err)
			executor, err := colexec.NewExpressionExecutor(proc, assigned)
			require.NoError(t, err)
			defer executor.Free()
			out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[uint64](out, 0))
		})
	}
	t.Run("empty member identity", func(t *testing.T) {
		source := makePlan2Uint64ConstExprWithType(1)
		source.Typ.Enumvalues = ",x"
		same, err := forceAssignmentCastExprWithProcess(t.Context(), DeepCopyExpr(source), source.Typ, false, nil)
		require.NoError(t, err)
		require.NotNil(t, same.GetLit(), "same-domain assignment should reuse the bitmap")
		target := plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,"}
		assigned, err := forceAssignmentCastExprWithProcess(t.Context(), source, target, false, nil)
		require.NoError(t, err)
		proc := testutil.NewProcess(t)
		defer proc.Free()
		executor, err := colexec.NewExpressionExecutor(proc, assigned)
		require.NoError(t, err)
		defer executor.Free()
		out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(2), vector.GetFixedAtWithTypeCheck[uint64](out, 0))
	})
	t.Run("displayed column in the same domain", func(t *testing.T) {
		typ := plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
		column := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}}
		display, err := makeEnumOrSetDisplayValue(t.Context(), column)
		require.NoError(t, err)
		assigned, err := forceAssignmentCastExprWithProcess(t.Context(), display, typ, false, nil)
		require.NoError(t, err)
		require.Equal(t, column, assigned)
	})
	t.Run("displayed empty member preserves its bitmap", func(t *testing.T) {
		typ := plan.Type{Id: int32(types.T_uint64), Enumvalues: ",x"}
		column := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}}
		display, err := makeEnumOrSetDisplayValue(t.Context(), column)
		require.NoError(t, err)
		assigned, err := forceAssignmentCastExprWithProcess(t.Context(), display, typ, false, nil)
		require.NoError(t, err)
		require.Equal(t, column, assigned)
	})
}

func TestOndupYearConsumesSpecialTypeStorage(t *testing.T) {
	compiler := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_INSERT, compiler, false, true)
	for _, source := range []plan.Type{
		{Id: int32(types.T_uint64), Enumvalues: "x,3"},
		{Id: int32(types.T_enum), Enumvalues: "x,3"},
	} {
		table := &plan.TableDef{
			Cols:          []*plan.ColDef{{Name: "s", Typ: source}},
			Name2ColIndex: map[string]int32{"s": 0},
		}
		binder := NewOndupUpdateBinder(t.Context(), builder, NewBindContext(builder, nil), 1, 2, table)
		raw, err := binder.BindAssignmentExpr(tree.NewUnresolvedColName("s"), plan.Type{Id: int32(types.T_year)})
		require.NoError(t, err)
		require.NotNil(t, raw.GetCol())
		require.Equal(t, source, raw.Typ)
		display, err := binder.BindAssignmentExpr(tree.NewUnresolvedColName("s"), plan.Type{Id: int32(types.T_varchar)})
		require.NoError(t, err)
		require.True(t, isEnumOrSetDisplayValueExpr(display))
	}
}

func TestEnumConversionAssignmentUsesSourceDomain(t *testing.T) {
	for _, tc := range []struct {
		name, source, target, input string
		numeric, null, wantErr      bool
		want                        types.Enum
		collation                   uint32
	}{
		{"same domain and numeric member", "3,a,b", "3,a,b", "b", false, false, false, 3, 0},
		{"reordered domain", "3,a,b", "b,a,3", "b", false, false, false, 1, 0},
		{"numeric member as label", "3,a,b", "b,3,a", "3", false, false, false, 2, 0},
		{"missing member", "3,a,b", "3,a", "b", false, false, true, 0, 0},
		{"ordinal conversion", "3,a,b", "b,a,3", "", true, false, false, 1, 0},
		{"binary collation", "A,a", "a,A", "a", false, false, false, 1, types.EnumCollationUTF8Bin},
		{"null", "3,a,b", "b,a,3", "", false, true, false, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			name := moEnumCastValueToIndexFun
			value := makePlan2StringConstExprWithType(tc.input)
			if tc.numeric {
				name = moEnumCastIndexValueToIndexFun
				value = makePlan2Uint16ConstExprWithType(3)
			} else if tc.null {
				value = makePlan2NullConstExprWithType()
				value.Typ.Id = int32(types.T_varchar)
			}
			args := []*plan.Expr{makePlan2StringConstExprWithType(tc.source), value}
			if tc.collation != 0 {
				args = append(args, makePlan2Int64ConstExprWithType(0), makePlan2Int64ConstExprWithType(int64(tc.collation)))
			}
			source, err := BindFuncExprImplByPlanExpr(ctx, name, args)
			require.NoError(t, err)
			require.Empty(t, source.Typ.Enumvalues)
			target := plan.Type{Id: int32(types.T_enum), Enumvalues: tc.target, EnumCollation: tc.collation}
			assigned, err := funcCastForEnumType(ctx, source, target)
			require.NoError(t, err)
			require.Empty(t, source.Typ.Enumvalues, "assignment must not mutate its input expression")
			if tc.name == "same domain and numeric member" {
				require.Same(t, source.GetF(), assigned.GetF(), "same-domain assignment must not add a row conversion")
			}
			proc := testutil.NewProcess(t)
			defer proc.Free()
			executor, err := colexec.NewExpressionExecutor(proc, assigned)
			require.NoError(t, err)
			defer executor.Free()
			out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tc.null {
				require.True(t, out.IsNull(0))
				return
			}
			require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[types.Enum](out, 0))
		})
	}
}

func TestEnumConversionAssignmentKeepsErrorOrdinal(t *testing.T) {
	ctx := t.Context()
	source, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastValueToIndexFun, []*plan.Expr{
		makePlan2StringConstExprWithType("3,a,b"), makePlan2StringConstExprWithType("invalid"),
	})
	require.NoError(t, err)
	target := plan.Type{Id: int32(types.T_enum), Enumvalues: "b,a,3"}
	assigned, err := funcCastForEnumType(ctx, source, target)
	require.NoError(t, err)
	proc := testutil.NewProcess(t)
	defer proc.Free()
	budget := process.NewWarningDiagnosticBudget(4096)
	warnings := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(warnings)
	executor, err := colexec.NewExpressionExecutor(proc, assigned)
	require.NoError(t, err)
	defer executor.Free()
	out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, types.Enum(0), vector.GetFixedAtWithTypeCheck[types.Enum](out, 0))
	total, records, owner, charge, _ := warnings.Take()
	require.EqualValues(t, 1, total)
	require.Len(t, records, 1)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

func TestEnumConversionResultRequiresStableDomain(t *testing.T) {
	const collation = int64(types.EnumCollationUTF8Bin)
	expr, err := BindFuncExprImplByPlanExpr(t.Context(), moEnumCastValueToIndexFun, []*plan.Expr{
		makePlan2StringConstExprWithType("a,b"), makePlan2StringConstExprWithType("b"),
		makePlan2Int64ConstExprWithType(0), makePlan2Int64ConstExprWithType(collation),
	})
	require.NoError(t, err)
	_, ok := enumConversionResultType(expr)
	require.True(t, ok)
	withParamKind, err := BindFuncExprImplByPlanExpr(t.Context(), moEnumCastValueToIndexFun, append(
		append([]*plan.Expr(nil), expr.GetF().Args...), makePlan2StringConstExprWithType("parameter kind"),
	))
	require.NoError(t, err)
	_, ok = enumConversionResultType(withParamKind)
	require.True(t, ok)
	for _, index := range []int{0, 2, 3} {
		unstable := DeepCopyExpr(expr)
		unstable.GetF().Args[index].GetLit().Src = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
		_, ok := enumConversionResultType(unstable)
		require.False(t, ok, "argument %d can change at execution", index)
	}
}

func TestProjectedEnumConversionDomain(t *testing.T) {
	ctx := t.Context()
	conversion := func(domain string, encoding ...int64) *plan.Expr {
		args := []*plan.Expr{makePlan2StringConstExprWithType(domain), makePlan2StringConstExprWithType("b")}
		if len(encoding) != 0 {
			args = append(args, makePlan2Int64ConstExprWithType(encoding[0]))
		}
		expr, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastValueToIndexFun, args)
		require.NoError(t, err)
		return expr
	}
	first := conversion("3,a,b")
	same := conversion("3#1:31:a1:b", int64(types.EnumEncodingFramed))
	different := conversion("b,a,3")
	text, err := appendCastBeforeExpr(ctx, DeepCopyExpr(first), plan.Type{Id: int32(types.T_varchar), Width: 65535})
	require.NoError(t, err)
	dynamic := DeepCopyExpr(first)
	dynamic.GetF().Args[0].GetLit().Src = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	column := func(tag int32) *plan.Expr {
		return &plan.Expr{Typ: first.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag}}}
	}
	project := func(expr *plan.Expr) *plan.Node {
		return &plan.Node{NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{expr}}
	}
	set := func(children ...int32) *plan.Node {
		return &plan.Node{NodeType: plan.Node_UNION_ALL, ProjectList: []*plan.Expr{column(0)}, Children: children}
	}
	builder := &QueryBuilder{
		qry: &plan.Query{Nodes: []*plan.Node{
			project(first), project(same), project(different), project(makePlan2NullConstExprWithType()),
			set(0, 1, 3), set(0, 2), set(3), project(text), project(dynamic), project(column(10)),
		}},
		tag2NodeID: map[int32]int32{10: 0, 14: 4, 15: 5, 16: 6, 17: 7, 18: 8, 19: 9},
	}
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want bool
	}{
		{"direct conversion", first, true},
		{"nested projection", column(19), true},
		{"same domain and null", column(14), true},
		{"different domains", column(15), false},
		{"null only", column(16), false},
		{"explicit text cast", column(17), false},
		{"dynamic domain", column(18), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ, ok := builder.projectedEnumConversionType(tc.expr)
			require.Equal(t, tc.want, ok)
			if ok {
				require.Equal(t, "3,a,b", typ.Enumvalues)
				require.Equal(t, uint32(types.EnumEncodingLegacy), typ.EnumEncoding)
			}
		})
	}
	mock := NewMockOptimizer(false)
	builder.compCtx = &mock.ctxt
	projection := column(19)
	target := plan.Type{Id: int32(types.T_enum), Enumvalues: "3,a,b"}
	assigned, err := builder.forceProjectedAssignmentCastExpr(projection, projection, target, false)
	require.NoError(t, err)
	require.Same(t, projection.GetCol(), assigned.GetCol(), "matching domains must reuse the projected value")
	require.Empty(t, projection.Typ.Enumvalues, "the source projection must not be modified")
	require.Equal(t, target, assigned.Typ)
}

func TestImplicitNullDefaultRetainsEnumDomain(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_enum), Enumvalues: "2#3:a,b1:c", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin, NotNullable: true}
	col := &plan.ColDef{Name: "e", Typ: typ, Default: &plan.Default{NullAbility: true}}
	got, err := getDefaultExpr(context.Background(), col)
	require.NoError(t, err)
	require.True(t, got.GetLit().Isnull)
	typ.NotNullable = false
	require.Equal(t, typ, got.Typ)
}

func TestRequiredEnumImplicitDefaultUsesFirstOrdinal(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_enum), Enumvalues: "2#0:1:b", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin, NotNullable: true}
	col := &plan.ColDef{Name: "e", Typ: typ, Default: &plan.Default{NullAbility: false}}
	got, err := getDefaultExpr(context.Background(), col)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.GetLit().GetEnumVal())
	require.Equal(t, typ, got.Typ)
}

func TestFuncCastForEnumTypeKeepsMatchingErrorMember(t *testing.T) {
	target := plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"}
	expr := &plan.Expr{
		Typ: target,
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_EnumVal{EnumVal: 0},
		}},
	}

	got, err := funcCastForEnumType(context.Background(), expr, target)
	require.NoError(t, err)
	require.Same(t, expr, got)
	require.Equal(t, uint32(0), got.GetLit().GetEnumVal())
}

func TestNormalizeDeleteOldSetValueReusesStoredBitmap(t *testing.T) {
	for _, typ := range []plan.Type{
		{Id: int32(types.T_uint64), Enumvalues: ",a"},
		{Id: int32(types.T_uint64), Enumvalues: "", EnumCollation: types.EnumCollationUTF8Bin},
		{Id: int32(types.T_uint64), Enumvalues: ",a", EnumCollation: types.EnumCollationGeneralCI},
	} {
		stored := &plan.Expr{
			Typ: typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: 2,
				ColPos: 3,
			}},
		}
		display, err := makeEnumOrSetDisplayValue(context.Background(), stored)
		require.NoError(t, err)

		got, err := normalizeDeleteOldValueExpr(context.Background(), display, typ)
		require.NoError(t, err)
		require.Equal(t, stored, got)
	}
}

func TestInsertIgnoreMySQLSpecialTypeLiteralHelpers(t *testing.T) {
	enumType := plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"}
	setType := plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"}
	yearType := plan.Type{Id: int32(types.T_year)}

	for _, tc := range []struct {
		name     string
		target   plan.Type
		value    *tree.NumVal
		wantEnum uint32
		wantSet  uint64
		handled  bool
	}{
		{"enum valid label", enumType, tree.NewNumVal("b", "b", false, tree.P_char), 2, 0, true},
		{"enum invalid label", enumType, tree.NewNumVal("bad", "bad", false, tree.P_char), 0, 0, false},
		{"enum numeric ordinal", enumType, tree.NewNumVal(int64(1), "1", false, tree.P_int64), 1, 0, true},
		{"enum invalid numeric ordinal", enumType, tree.NewNumVal(uint64(9), "9", false, tree.P_uint64), 0, 0, false},
		{"set label drops invalid member", setType, tree.NewNumVal("x,bad", "x,bad", false, tree.P_char), 0, 1, true},
		{"set numeric masks unknown bits", setType, tree.NewNumVal(uint64(99), "99", false, tree.P_uint64), 0, 3, true},
		{"set negative numeric becomes empty", setType, tree.NewNumVal(int64(-1), "-1", false, tree.P_int64), 0, 0, true},
		{"invalid year defers to the assignment converter", yearType, tree.NewNumVal("2156", "2156", false, tree.P_char), 0, 0, false},
		{"valid year uses normal conversion", yearType, tree.NewNumVal("2024", "2024", false, tree.P_char), 0, 0, false},
		{"null uses normal conversion", enumType, tree.NewNumVal("", "", false, tree.P_null), 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, handled, err := makeInsertIgnoreMySQLSpecialTypeConstExpr(tc.value, tc.target)
			require.NoError(t, err)
			require.Equal(t, tc.handled, handled)
			if !handled {
				require.Nil(t, expr)
				return
			}
			require.NotNil(t, expr)
			if tc.target.Id == int32(types.T_enum) {
				require.Equal(t, tc.wantEnum, expr.GetLit().GetEnumVal())
			}
			if tc.target.Id == int32(types.T_uint64) {
				require.Equal(t, tc.wantSet, expr.GetLit().GetU64Val())
			}
		})
	}

	invalid := plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b", EnumCollation: 255}
	_, handled, err := makeInsertIgnoreMySQLSpecialTypeConstExpr(tree.NewNumVal("a", "a", false, tree.P_char), invalid)
	require.True(t, handled)
	require.Error(t, err)
}

func TestMySQLSpecialOrderTypeReversibility(t *testing.T) {
	enum := &plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,c"}
	duplicateEnum := &plan.Type{Id: int32(types.T_enum), Enumvalues: "a,A"}
	set := &plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y"}
	ambiguousSet := &plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,"}

	require.True(t, mysqlSpecialOrderTypeReversible(enum))
	require.False(t, mysqlSpecialOrderTypeReversible(duplicateEnum))
	require.True(t, mysqlSpecialOrderTypeReversible(set))
	require.False(t, mysqlSpecialOrderTypeReversible(ambiguousSet))
	require.False(t, mysqlSpecialOrderTypeReversible(&plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,A", EnumCollation: types.EnumCollationGeneralCI}))
	require.False(t, mysqlSpecialOrderTypeReversible(&plan.Type{Id: int32(types.T_varchar)}))
	require.False(t, mysqlSpecialOrderTypeReversible(&plan.Type{Id: int32(types.T_enum), Enumvalues: "K,K"}))
	require.True(t, mysqlSpecialOrderTypeReversible(&plan.Type{Id: int32(types.T_enum), Enumvalues: "ɤ,Ɤ"}))
	require.True(t, mysqlSpecialOrderTypesCompatible(enum, DeepCopyType(enum)))
	require.False(t, mysqlSpecialOrderTypesCompatible(enum, set))
	require.Error(t, newNonReversibleMySQLSpecialOrderError(context.Background()))
}

// TestGeomFromTextSRIDInResultType verifies that a constant SRID argument to
// ST_GeomFromText lands in the result type's Width (since geometry cells store
// bare WKB and SRID lives in the type).
func TestGeomFromTextSRIDInResultType(t *testing.T) {
	ctx := context.Background()
	wktArg := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "POINT(1 2)"}}},
	}
	sridArg := makePlan2Int64ConstExprWithType(4326)

	expr, err := BindFuncExprImplByPlanExpr(ctx, "st_geomfromtext", []*plan.Expr{wktArg, sridArg})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_geometry), expr.Typ.Id)
	srid, defined := decodeGeometrySRIDWidth(expr.Typ.Width)
	require.True(t, defined)
	require.Equal(t, uint32(4326), srid)

	// Without an SRID argument, the result type carries no SRID.
	expr2, err := BindFuncExprImplByPlanExpr(ctx, "st_geomfromtext", []*plan.Expr{wktArg})
	require.NoError(t, err)
	_, defined2 := decodeGeometrySRIDWidth(expr2.Typ.Width)
	require.False(t, defined2)
}

// TestFuncCastForGeometrySRID verifies that SRID compatibility is enforced at
// bind time from the value/column types.
func TestFuncCastForGeometrySRID(t *testing.T) {
	ctx := context.Background()
	mkGeom := func(srid uint32, defined bool) *plan.Expr {
		return &plan.Expr{Typ: *geometryPlanType(types.T_geometry, "POINT", srid, defined)}
	}

	// Matching SRID is accepted.
	col4326 := *geometryPlanType(types.T_geometry, "POINT", 4326, true)
	_, err := funcCastForGeometryType(ctx, mkGeom(4326, true), col4326)
	require.NoError(t, err)

	// Mismatched SRID is rejected.
	_, err = funcCastForGeometryType(ctx, mkGeom(0, true), col4326)
	require.Error(t, err)
	require.Contains(t, err.Error(), "SRID of the geometry does not match")

	// A value with no SRID into a SRID-constrained column is rejected.
	_, err = funcCastForGeometryType(ctx, mkGeom(0, false), col4326)
	require.Error(t, err)

	// An unconstrained (no-SRID) column accepts any SRID.
	colAny := *geometryPlanType(types.T_geometry, "POINT", 0, false)
	_, err = funcCastForGeometryType(ctx, mkGeom(4326, true), colAny)
	require.NoError(t, err)
}

func geometryPlanType(id types.T, subtype string, srid uint32, sridDefined bool) *plan.Type {
	return &plan.Type{
		Id:    int32(id),
		Scale: int32(geometrySubtypeEnum(subtype)),
		Width: encodeGeometrySRIDWidth(srid, sridDefined),
	}
}

func TestGeometryPlanTypeHelpers(t *testing.T) {
	// Subtype is read from Scale, SRID from Width.
	typ := geometryPlanType(types.T_geometry, "POINT", 0, false)
	require.True(t, isGeometryPlanType(typ))
	require.Equal(t, "POINT", geometrySubtypeName(typ))
	_, ok := geometrySRIDValue(typ)
	require.False(t, ok) // SRID not defined

	// GENERIC geometry has no subtype name.
	require.Equal(t, "", geometrySubtypeName(&plan.Type{Id: int32(types.T_geometry)}))
	// Non-geometry types yield nothing.
	require.Equal(t, "", geometrySubtypeName(&plan.Type{Id: int32(types.T_varchar)}))
	// T_geometry32 is also a geometry plan type.
	require.True(t, isGeometryPlanType(geometryPlanType(types.T_geometry32, "POINT", 0, false)))

	typ = geometryPlanType(types.T_geometry, "POINT", 4326, true)
	require.Equal(t, "POINT", geometrySubtypeName(typ))
	srid, ok := geometrySRIDValue(typ)
	require.True(t, ok)
	require.Equal(t, uint32(4326), srid)

	require.Equal(t, "POINT;SRID=4326", geometryMetadataString("POINT", 4326, true))
	require.Equal(t, "SRID=0", geometryMetadataString("", 0, true))
}

func TestGeometrySubtypeEnumRoundTrip(t *testing.T) {
	for _, name := range []string{"POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION"} {
		require.Equal(t, name, geometrySubtypeNameFromEnum(geometrySubtypeEnum(name)), name)
	}
	// GENERIC / GEOMETRY map to the empty (no-constraint) name.
	require.Equal(t, "", geometrySubtypeNameFromEnum(geometrySubtypeEnum("GEOMETRY")))
	require.Equal(t, "", geometrySubtypeNameFromEnum(geometrySubtypeEnum("")))
}

func TestGeometrySRIDWidthEncoding(t *testing.T) {
	// Undefined SRID encodes to 0 and decodes back to (0, false).
	srid, ok := decodeGeometrySRIDWidth(encodeGeometrySRIDWidth(0, false))
	require.False(t, ok)
	require.Equal(t, uint32(0), srid)

	// Defined SRID 0 is distinct from undefined.
	w0 := encodeGeometrySRIDWidth(0, true)
	require.Equal(t, int32(1), w0)
	srid, ok = decodeGeometrySRIDWidth(w0)
	require.True(t, ok)
	require.Equal(t, uint32(0), srid)

	// Defined SRID 4326 round-trips.
	srid, ok = decodeGeometrySRIDWidth(encodeGeometrySRIDWidth(4326, true))
	require.True(t, ok)
	require.Equal(t, uint32(4326), srid)
}

func TestGeometrySubtypeCompatible(t *testing.T) {
	require.True(t, geometrySubtypeCompatible("", "POINT"))
	require.True(t, geometrySubtypeCompatible("GEOMETRY", "POINT"))
	require.True(t, geometrySubtypeCompatible("POINT", "GEOMETRY"))
	require.True(t, geometrySubtypeCompatible("POINT", "POINT"))
	require.False(t, geometrySubtypeCompatible("POINT", ""))
	require.False(t, geometrySubtypeCompatible("POINT", "LINESTRING"))
}

func TestFuncCastForGeometryTypeNull(t *testing.T) {
	target := *geometryPlanType(types.T_geometry, "GEOMETRY", 0, false)
	for _, expr := range []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_any)},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{Isnull: true},
			},
		},
		{
			Typ: plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{Isnull: true},
			},
		},
	} {
		casted, err := funcCastForGeometryType(context.Background(), expr, target)
		require.NoError(t, err)
		require.Equal(t, target.Id, casted.Typ.Id)
		require.Equal(t, target.Enumvalues, casted.Typ.Enumvalues)
		lit, ok := casted.Expr.(*plan.Expr_Lit)
		require.True(t, ok)
		require.True(t, lit.Lit.Isnull)
	}
}

func TestNewEnumAssignmentUsesCurrentSemanticsForReleasedDomain(t *testing.T) {
	target := plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	expr, err := funcCastForEnumType(context.Background(), makePlan2StringConstExprWithType("65537"), target)
	require.NoError(t, err)
	require.NotNil(t, expr.GetF())
	require.Len(t, expr.GetF().Args, 4)
}
