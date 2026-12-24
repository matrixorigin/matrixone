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
