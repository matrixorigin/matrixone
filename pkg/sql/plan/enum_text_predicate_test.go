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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestEnumMixedInComparisonDomains(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	payload, encoding, err := types.EncodeEnumMembers([]string{"Red", "green", "é", ""})
	require.NoError(t, err)
	raw := &Expr{Typ: planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationGeneralCI}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0}}}
	display, err := makeEnumOrSetDisplayValue(proc.Ctx, raw)
	require.NoError(t, err)
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_enum.ToType(), proc.Mp())
	for _, ordinal := range []types.Enum{1, 2, 3, 4, 0} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], ordinal, ordinal == 0, proc.Mp()))
	}
	input.SetRowCount(5)
	for _, tc := range []struct {
		name   string
		op     string
		values []*Expr
		want   []bool
		null   []bool
	}{
		{"numeric ordinal", "in", []*Expr{makePlan2StringConstExprWithType("missing"), makePlan2Int64ConstExprWithType(1)}, []bool{true, false, false, false, false}, []bool{false, false, false, false, true}},
		{"string and ordinal", "in", []*Expr{makePlan2StringConstExprWithType("GREEN"), makePlan2Int64ConstExprWithType(1)}, []bool{true, true, false, false, false}, []bool{false, false, false, false, true}},
		{"multiple collated strings", "in", []*Expr{makePlan2StringConstExprWithType("RED"), makePlan2StringConstExprWithType("GREEN"), makePlan2Int64ConstExprWithType(3)}, []bool{true, true, true, false, false}, []bool{false, false, false, false, true}},
		{"not in", "not_in", []*Expr{makePlan2StringConstExprWithType("missing"), makePlan2Int64ConstExprWithType(1)}, []bool{false, true, true, true, false}, []bool{false, false, false, false, true}},
		{"null member", "in", []*Expr{makePlan2NullConstExprWithType(), makePlan2Int64ConstExprWithType(1)}, []bool{true, false, false, false, false}, []bool{false, true, true, true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: tc.values}}}
			expr, err := BindFuncExprImplByPlanExpr(proc.Ctx, tc.op, []*Expr{DeepCopyExpr(display), list})
			require.NoError(t, err)
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{input})
			require.NoError(t, err)
			defer free()
			for i := range tc.want {
				require.Equal(t, tc.null[i], result.IsNull(uint64(i)), "row %d", i)
				if !tc.null[i] {
					require.Equal(t, tc.want[i], vector.GetFixedAtWithTypeCheck[bool](result, i), "row %d", i)
				}
			}
		})
	}

	for _, tc := range []struct {
		name, op, value string
		want            []bool
	}{
		{"less than", "<", "Z", []bool{true, true, true, true}},
		{"greater than", ">", "B", []bool{true, true, true, false}},
		{"pad space", "<=", "red ", []bool{true, true, true, true}},
		{"control after padding", ">", "red \t", []bool{true, false, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := BindFuncExprImplByPlanExpr(proc.Ctx, tc.op, []*Expr{DeepCopyExpr(display), makePlan2StringConstExprWithType(tc.value)})
			require.NoError(t, err)
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{input})
			require.NoError(t, err)
			defer free()
			for i, want := range tc.want {
				require.False(t, result.IsNull(uint64(i)))
				require.Equal(t, want, vector.GetFixedAtWithTypeCheck[bool](result, i), "row %d", i)
			}
			require.True(t, result.IsNull(4))
		})
	}
}

func TestProjectedEnumWithoutCollationPreservesMatchingOrdinalDomain(t *testing.T) {
	payload, encoding, err := types.EncodeEnumMembers([]string{"a", "A"})
	require.NoError(t, err)
	source := &Expr{Typ: planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}
	target := source.Typ
	target.EnumCollation = types.EnumCollationGeneralCI
	assigned, err := funcCastForEnumType(t.Context(), source, target)
	require.NoError(t, err)
	fn := assigned.GetF()
	require.NotNil(t, fn)
	id, overload := function.DecodeOverloadID(fn.Func.Obj)
	require.Equal(t, int32(function.CAST_VALUE_TO_INDEX), id)
	require.Equal(t, int32(4), overload)
	require.Equal(t, target, assigned.Typ)
}

func TestFramedEnumDisplayRetainsCorrelation(t *testing.T) {
	payload, encoding, err := types.EncodeEnumMembers([]string{"a,b", ""})
	require.NoError(t, err)
	corr := &planpb.CorrColRef{RelPos: 3, ColPos: 1, Depth: 1}
	raw := &Expr{
		Typ:  planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationGeneralCI},
		Expr: &planpb.Expr_Corr{Corr: corr},
	}
	display, err := makeEnumOrSetDisplayValue(t.Context(), raw)
	require.NoError(t, err)
	require.Equal(t, corr, displayWrappedCorrColRef(display))
	display.GetF().Args[0] = makePlan2StringConstExprWithType("other domain")
	require.Nil(t, displayWrappedCorrColRef(display))
}

func TestEnumLiteralEqualityPreservesDomainSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	payload, encoding, err := types.EncodeEnumMembers([]string{"Red", "green", ""})
	require.NoError(t, err)
	raw := &Expr{Typ: planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationGeneralCI},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0}}}
	display, err := makeEnumOrSetDisplayValue(proc.Ctx, raw)
	require.NoError(t, err)
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_enum.ToType(), proc.Mp())
	for i, ordinal := range []types.Enum{0, 1, 2, 3, 0} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], ordinal, i == 4, proc.Mp()))
	}
	input.SetRowCount(5)
	for _, tc := range []struct {
		op, value string
		want      []bool
		nullLast  bool
		ordinal   bool
	}{
		{"=", "RED", []bool{false, true, false, false, false}, true, true},
		{"<>", "RED", []bool{true, false, true, true, false}, true, true},
		{"<=>", "RED", []bool{false, true, false, false, false}, false, true},
		{"=", " ", []bool{true, false, false, true, false}, true, false},
		{"=", "missing", []bool{false, false, false, false, false}, true, false},
	} {
		t.Run(tc.op+"/"+tc.value, func(t *testing.T) {
			expr, err := BindFuncExprImplByPlanExpr(proc.Ctx, tc.op, []*Expr{DeepCopyExpr(display), makePlan2StringConstExprWithType(tc.value)})
			require.NoError(t, err)
			require.Equal(t, tc.ordinal, expr.GetF().Args[0].Typ.Id == int32(types.T_enum))
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{input})
			require.NoError(t, err)
			defer free()
			for i, want := range tc.want {
				if i == 4 && tc.nullLast {
					require.True(t, result.IsNull(uint64(i)))
				} else {
					require.False(t, result.IsNull(uint64(i)))
					require.Equal(t, want, vector.GetFixedAtWithTypeCheck[bool](result, i), "row %d", i)
				}
			}
		})
	}
}

func TestEnumTextRuneOperands(t *testing.T) {
	payload, encoding, err := types.EncodeEnumMembers([]string{"a", "b"})
	require.NoError(t, err)
	raw := &Expr{
		Typ:  planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationGeneralCI},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}},
	}
	display, err := makeEnumOrSetDisplayValue(t.Context(), raw)
	require.NoError(t, err)
	runeColumn := runeColExpr(types.T_rune1, types.RuneKindVarchar)
	runeColumn.Typ.Charset = uint32(types.CharsetUTF8)
	literal := makePlan2StringConstExprWithType("b")
	list := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*Expr{runeColumn, literal}}}}
	args := []*Expr{display, list}
	require.True(t, needsEnumTextPredicate("in", args, nil))
	converted, err := applyEnumTextPredicate(t.Context(), "in", args)
	require.NoError(t, err)
	require.NotSame(t, list, converted[1])
	require.Same(t, runeColumn, list.GetList().List[0], "the original list remains usable by other expressions")
	require.Same(t, literal, list.GetList().List[1])

	// Binary comparison keeps the native RuneX operator; unicode_ci requires
	// conversion so its existing string comparison receives the actual text.
	unicodeDisplay := DeepCopyExpr(display)
	unicodeDisplay.Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
	unicodeDisplay.Typ.CollationCoercibilitySet = true
	unicodeDisplay.Typ.CollationCoercibility = 0
	for _, tc := range []struct {
		kind     int32
		target   types.T
		overload int32
	}{
		{types.RuneKindChar, types.T_char, 2},
		{types.RuneKindVarchar, types.T_varchar, 0},
	} {
		binaryColumn := runeColExpr(types.T_rune1, tc.kind)
		binaryColumn.Typ.Charset = uint32(types.CharsetUTF8MB4Bin)
		converted, err = applyEnumTextPredicate(t.Context(), "=", []*Expr{display, binaryColumn})
		require.NoError(t, err)
		require.Same(t, binaryColumn, converted[1])

		column := runeColExpr(types.T_rune1, tc.kind)
		column.Typ.Charset = uint32(types.CharsetUTF8)
		converted, err = applyEnumTextPredicate(t.Context(), "=", []*Expr{unicodeDisplay, column})
		require.NoError(t, err)
		require.Equal(t, int32(tc.target), converted[1].Typ.Id)
		require.True(t, isCastOverload(converted[1], tc.overload))
		require.Equal(t, column.Typ.Charset, converted[1].Typ.Charset)
		require.Same(t, column, converted[1].GetF().Args[0])
	}
}
