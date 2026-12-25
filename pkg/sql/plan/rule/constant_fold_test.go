// Copyright 2021 - 2026 Matrix Origin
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

package rule

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestGetConstantValue2AppendsEnumLiteralWithEnumWidth(t *testing.T) {
	proc := testutil.NewProcess(t)
	vec := vector.NewVec(types.T_enum.ToType())
	defer vec.Free(proc.Mp())

	for _, value := range []uint32{0, 1, 3} {
		expr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_EnumVal{EnumVal: value},
			}},
		}
		constant, err := GetConstantValue2(proc, expr, vec)
		require.NoError(t, err)
		require.True(t, constant)
	}
	require.Equal(t, []types.Enum{0, 1, 3}, vector.MustFixedColNoTypeCheck[types.Enum](vec))
}

func makeConstantCastExpr(t *testing.T, name string, sourceType, targetType types.Type, value string) *plan.Expr {
	t.Helper()
	f, err := function.GetFunctionByName(context.Background(), name, []types.Type{sourceType, targetType})
	require.NoError(t, err)

	targetPlanType := plan.Type{
		Id:    int32(targetType.Oid),
		Width: targetType.Width,
		Scale: targetType.Scale,
	}
	return &plan.Expr{
		Typ: targetPlanType,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: f.GetEncodedOverloadID(), ObjName: name},
			Args: []*plan.Expr{
				{
					Typ:  plan.Type{Id: int32(sourceType.Oid), Width: sourceType.Width, Scale: sourceType.Scale},
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}},
				},
				{
					Typ:  targetPlanType,
					Expr: &plan.Expr_T{T: &plan.TargetType{}},
				},
			},
		}},
	}
}

func TestPreparedConstantFoldKeepsSqlModeDependentTemporalCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	stringType := types.New(types.T_varchar, 32, 0)

	for _, targetType := range []types.Type{
		types.T_date.ToType(),
		types.New(types.T_datetime, 0, 6),
		types.New(types.T_timestamp, 0, 6),
	} {
		t.Run(targetType.Oid.String(), func(t *testing.T) {
			expr := makeConstantCastExpr(t, "cast", stringType, targetType, "2024-01-02 03:04:05")
			folded := NewConstantFold(true).constantFold(expr, proc)
			require.NotNil(t, folded.GetF())
		})
	}
}

func TestConstantFoldPreservesExplicitIntegerWarnings(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	source := types.T_varchar.ToType()
	for _, target := range []types.Type{types.T_int64.ToType(), types.T_uint64.ToType()} {
		overload, err := function.GetFunctionByNameWithOverload(proc.Ctx, "cast", []types.Type{source, target}, 1)
		require.NoError(t, err)
		for _, prepared := range []bool{false, true} {
			for _, value := range []string{"5x", "  5 ", "0x2a"} {
				expr := makeConstantCastExpr(t, "cast", source, target, value)
				expr.GetF().Func.Obj = overload.GetEncodedOverloadID()
				expr.GetF().SyntaxExplicitCast = true
				folded := NewConstantFold(prepared).constantFold(expr, proc)
				if value == "5x" {
					require.NotNil(t, folded.GetF())
					require.False(t, IsConstant(expr, true))
					nested := makeConstantCastExpr(t, "cast", target, types.T_float64.ToType(), "")
					nested.GetF().Args[0] = expr
					require.False(t, IsConstant(nested, false))
					require.NotNil(t, NewConstantFold(prepared).constantFold(nested, proc).GetF())
				} else {
					require.NotNil(t, folded.GetLit())
				}
			}
		}
	}
}

func TestConstantFoldStillFoldsUnaffectedCasts(t *testing.T) {
	proc := testutil.NewProcess(t)
	stringType := types.New(types.T_varchar, 32, 0)

	nonPreparedTemporal := makeConstantCastExpr(t, "cast", stringType, types.T_date.ToType(), "2024-01-02")
	require.NotNil(t, NewConstantFold(false).constantFold(nonPreparedTemporal, proc).GetLit())

	preparedNumeric := makeConstantCastExpr(t, "cast", stringType, types.T_int64.ToType(), "42")
	require.NotNil(t, NewConstantFold(true).constantFold(preparedNumeric, proc).GetLit())

	preparedStrictTemporal := makeConstantCastExpr(t, "cast_strict", stringType, types.T_date.ToType(), "2024-01-02")
	require.NotNil(t, NewConstantFold(true).constantFold(preparedStrictTemporal, proc).GetLit())
}

func TestConstantFoldKeepsRandomBytesPerEvaluation(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range []struct {
		name string
		typ  types.T
		lit  *plan.Literal
	}{
		{"signed", types.T_int64, &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}},
		{"unsigned", types.T_uint64, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fn, err := function.GetFunctionByName(context.Background(), "random_bytes", []types.Type{tc.typ.ToType()})
			require.NoError(t, err)
			expr := &plan.Expr{Typ: plan.Type{Id: int32(types.T_blob)}, Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "random_bytes"},
				Args: []*plan.Expr{{Typ: plan.Type{Id: int32(tc.typ)}, Expr: &plan.Expr_Lit{Lit: tc.lit}}},
			}}}
			require.False(t, IsConstant(expr, false))
			require.False(t, IsConstant(expr, true))
			for _, prepared := range []bool{false, true} {
				require.NotNil(t, NewConstantFold(prepared).constantFold(expr, proc).GetF())
			}
		})
	}
}

func TestConstantFoldKeepsSessionDependentAES(t *testing.T) {
	proc := testutil.NewProcess(t)
	literal := func(value string) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}},
		}}
	}
	call := func(name string, argTypes []types.Type, result types.T, args ...*plan.Expr) *plan.Expr {
		overload, err := function.GetFunctionByName(t.Context(), name, argTypes)
		require.NoError(t, err)
		return &plan.Expr{Typ: plan.Type{Id: int32(result)}, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: overload.GetEncodedOverloadID(), ObjName: name}, Args: args,
		}}}
	}
	varchar, blob := types.T_varchar.ToType(), types.T_blob.ToType()
	for _, name := range []string{"aes_encrypt", "aes_decrypt"} {
		t.Run(name, func(t *testing.T) {
			aes := call(name, []types.Type{varchar, varchar}, types.T_blob, literal("x"), literal("k"))
			overload, ok := function.GetFunctionByIdWithoutError(aes.GetF().Func.Obj)
			require.True(t, ok)
			require.True(t, overload.CannotFold())
			require.False(t, overload.InvalidInSchema())
			require.False(t, function.GetFunctionIsVolatileOrRealTimeRelatedByName(name))
			expr := call("hex", []types.Type{blob}, types.T_varchar, aes)
			require.False(t, IsConstant(expr, true))
			for _, prepared := range []bool{false, true} {
				folded := NewConstantFold(prepared).constantFold(expr, proc)
				require.NotNil(t, folded.GetF())
				require.NotNil(t, folded.GetF().Args[0].GetF())
			}
		})
	}
}

func TestConstantFoldPreservesCharResultCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	f, err := function.GetFunctionByName(proc.Ctx, "char", []types.Type{types.T_int64.ToType()})
	require.NoError(t, err)
	expr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar), EnumEncoding: uint32(types.CharsetBinary), CollationCoercibility: 2, CollationCoercibilitySet: true},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: f.GetEncodedOverloadID(), ObjName: "char"},
			Args: []*plan.Expr{{
				Typ:  plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 65}}},
			}},
		}},
	}
	folded := NewConstantFold(false).constantFold(expr, proc)
	require.NotNil(t, folded.GetLit())
	require.Equal(t, "A", folded.GetLit().GetSval())
	require.Equal(t, int32(types.T_varchar), folded.Typ.Id)
	require.Equal(t, uint32(types.CharsetBinary), folded.Typ.EnumEncoding)
	require.Equal(t, uint32(2), folded.Typ.CollationCoercibility)
	require.True(t, folded.Typ.CollationCoercibilitySet)
}

func TestConstantFoldPreservesStrToDateWarningsAndFoldsValid(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	sLit := func(v string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: v}}},
		}
	}
	nullStr := func() *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
	}
	makeStrToDate := func(val *plan.Expr, fmtStr string, overloadIdx int32, retT types.T) *plan.Expr {
		var marker *plan.Expr
		switch retT {
		case types.T_date:
			marker = &plan.Expr{Typ: plan.Type{Id: int32(retT)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dateval{Dateval: 0}}}}
		case types.T_datetime:
			marker = &plan.Expr{Typ: plan.Type{Id: int32(retT)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Datetimeval{Datetimeval: 0}}}}
		case types.T_time:
			marker = &plan.Expr{Typ: plan.Type{Id: int32(retT)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Timeval{Timeval: 0}}}}
		}
		return &plan.Expr{
			Typ: plan.Type{Id: int32(retT)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STR_TO_DATE, overloadIdx), ObjName: "str_to_date"},
				Args: []*plan.Expr{val, sLit(fmtStr), marker},
			}},
		}
	}

	// Warning-bearing constants (invalid or truncated) must remain unfolded for runtime warning emission.
	for _, tc := range []struct {
		name string
		expr *plan.Expr
	}{
		{"invalid_date", makeStrToDate(sLit("2024-02-31"), "%Y-%m-%d", 1, types.T_date)},
		{"trailing_date", makeStrToDate(sLit("2024-01-02xyz"), "%Y-%m-%d", 1, types.T_date)},
		{"invalid_datetime", makeStrToDate(sLit("2024-02-30 10:30:45"), "%Y-%m-%d %H:%i:%s", 0, types.T_datetime)},
		{"invalid_time", makeStrToDate(sLit("25:61:00"), "%H:%i:%s", 2, types.T_time)},
	} {
		t.Run("unfolded/"+tc.name, func(t *testing.T) {
			overload, ok := function.GetFunctionByIdWithoutError(tc.expr.GetF().Func.Obj)
			require.True(t, ok)
			require.True(t, overload.HasRowScopedDiagnostics())
			require.False(t, overload.InvalidInSchema())

			qry := &plan.Query{}
			node := &plan.Node{ProjectList: []*plan.Expr{tc.expr}}
			NewConstantFold(false).Apply(node, qry, proc)
			require.NotNil(t, node.ProjectList[0].GetF(), "warning-bearing str_to_date must not fold")
			require.EqualValues(t, 1, qry.WarningExpressionCount)
		})
	}

	// Wrapping a warning-bearing STR_TO_DATE in IS NULL must also stay unfolded.
	t.Run("wrapped_is_null_unfolded", func(t *testing.T) {
		isNullFn, err := function.GetFunctionByName(proc.Ctx, "isnull", []types.Type{types.T_date.ToType()})
		require.NoError(t, err)
		wrapped := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: isNullFn.GetEncodedOverloadID(), ObjName: "isnull"},
				Args: []*plan.Expr{makeStrToDate(sLit("2024-02-31"), "%Y-%m-%d", 1, types.T_date)},
			}},
		}
		folded := NewConstantFold(false).constantFold(wrapped, proc)
		require.NotNil(t, folded.GetF())
		require.NotNil(t, folded.GetF().Args[0].GetF())
	})

	// Safe valid and NULL STR_TO_DATE constants still fold cleanly.
	for _, tc := range []struct {
		name     string
		expr     *plan.Expr
		wantNull bool
	}{
		{"valid_date", makeStrToDate(sLit("2024-01-02"), "%Y-%m-%d", 1, types.T_date), false},
		{"valid_datetime", makeStrToDate(sLit("2024-01-02 10:30:45"), "%Y-%m-%d %H:%i:%s", 0, types.T_datetime), false},
		{"valid_time", makeStrToDate(sLit("10:30:45"), "%H:%i:%s", 2, types.T_time), false},
		{"null_input", makeStrToDate(nullStr(), "%Y-%m-%d", 1, types.T_date), true},
	} {
		t.Run("folded/"+tc.name, func(t *testing.T) {
			folded := NewConstantFold(false).constantFold(tc.expr, proc)
			require.NotNil(t, folded.GetLit(), "safe str_to_date should fold")
			require.Equal(t, tc.wantNull, folded.GetLit().Isnull)
		})
	}
}

func TestConstantFoldListVectorSanitizesPlannerOnlyUCACharsets(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	for _, tc := range []struct {
		name        string
		enc         uint32
		wantCharset uint8
	}{
		{"0900_ai_ci_255", 255, 0},
		{"unicode_ci_224", 224, uint8(types.CharsetUTF8)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			litType := plan.Type{Id: int32(types.T_varchar), Width: 16, EnumEncoding: tc.enc}
			listExpr := &plan.Expr{
				Typ: litType,
				Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
					{Typ: litType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "x"}}}},
					{Typ: litType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "y"}}}},
				}}},
			}
			folded := NewConstantFold(false).constantFold(listExpr, proc)
			ev := folded.GetVec()
			require.NotNil(t, ev)
			var decoded vector.Vector
			require.NoError(t, decoded.UnmarshalBinary(ev.Data))
			require.Equal(t, tc.wantCharset, decoded.GetType().Charset)
			pbVec, err := vector.VectorToProtoVector(&decoded)
			require.NoError(t, err)
			_, err = vector.ProtoVectorToVector(pbVec)
			require.NoError(t, err)
		})
	}

	// Non-string list and isVec function-over-list folding paths.
	t.Run("non_string_and_isVec_paths", func(t *testing.T) {
		intTyp := plan.Type{Id: int32(types.T_int64)}
		intList := &plan.Expr{
			Typ: intTyp,
			Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
				{Typ: intTyp, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}},
				{Typ: intTyp, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 2}}}},
			}}},
		}
		foldedInt := NewConstantFold(false).constantFold(intList, proc)
		require.NotNil(t, foldedInt.GetVec())

		upperFn, err := function.GetFunctionByName(proc.Ctx, "upper", []types.Type{types.T_varchar.ToType()})
		require.NoError(t, err)
		lit255 := plan.Type{Id: int32(types.T_varchar), Width: 16, EnumEncoding: 255}
		vecFnExpr := &plan.Expr{
			Typ: lit255,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: upperFn.GetEncodedOverloadID(), ObjName: "upper"},
				Args: []*plan.Expr{{
					Typ: lit255,
					Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
						{Typ: lit255, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "a"}}}},
						{Typ: lit255, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "b"}}}},
					}}},
				}},
			}},
		}
		foldedVecFn := NewConstantFold(false).constantFold(vecFnExpr, proc)
		require.NotNil(t, foldedVecFn.GetVec())
		var decoded vector.Vector
		require.NoError(t, decoded.UnmarshalBinary(foldedVecFn.GetVec().Data))
		require.LessOrEqual(t, decoded.GetType().Charset, uint8(types.CharsetUTF8))
		pbVec, err := vector.VectorToProtoVector(&decoded)
		require.NoError(t, err)
		_, err = vector.ProtoVectorToVector(pbVec)
		require.NoError(t, err)
	})
}
