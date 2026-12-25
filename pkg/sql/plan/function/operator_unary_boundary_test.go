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

package function

import (
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/constraints"
)

func checkUnaryRows[T, R constraints.Signed | constraints.Float](t *testing.T, name string, inputType, resultType types.T, values []T, want []R) {
	t.Helper()
	proc := testutil.NewProcess(t)
	for _, mode := range []struct {
		name  string
		nulls []bool
	}{
		{"all_rows", []bool{false, true, false}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			resolved, err := GetFunctionByName(proc.Ctx, name, []types.Type{inputType.ToType()})
			require.NoError(t, err)
			require.Equal(t, resultType, resolved.GetReturnType().Oid)
			ov, err := GetFunctionById(proc.Ctx, resolved.GetEncodedOverloadID())
			require.NoError(t, err)
			exec, _, _, _ := ov.GetExecuteMethod()
			in := vector.NewVec(inputType.ToType(), proc.Mp())
			defer in.Free(proc.Mp())
			require.NoError(t, vector.AppendFixedList(in, values, nil, proc.Mp()))
			in.GetNulls().Add(1)
			out := vector.NewFunctionResultWrapper(resolved.GetReturnType(), proc.Mp())
			defer out.Free()
			require.NoError(t, out.PreExtendAndReset(len(values)))
			require.NoError(t, exec([]*vector.Vector{in}, out, proc, len(values)))
			v := out.GetResultVector()
			require.Equal(t, len(values), v.Length())
			got := vector.MustFixedColNoTypeCheck[R](v)
			for i := range values {
				require.Equal(t, mode.nulls[i], v.GetNulls().Contains(uint64(i)))
				if !mode.nulls[i] {
					require.Equal(t, want[i], got[i])
				}
			}
		})
	}
}

func TestUnaryRegisteredType(t *testing.T) {
	for _, inputType := range []types.T{types.T_int8, types.T_int16, types.T_int32} {
		t.Run(inputType.String()+"_widening_plan", func(t *testing.T) {
			resolved, err := GetFunctionByName(t.Context(), "unary_minus", []types.Type{inputType.ToType()})
			require.NoError(t, err)
			targets, needCast := resolved.ShouldDoImplicitTypeCast()
			require.True(t, needCast)
			require.Equal(t, []types.Type{types.T_int64.ToType()}, targets)
			functionID, overloadID := DecodeOverloadID(resolved.GetEncodedOverloadID())
			require.Equal(t, int32(UNARY_MINUS), functionID)
			require.Equal(t, int32(3), overloadID)
			require.Equal(t, types.T_int64, resolved.GetReturnType().Oid)
		})
	}
	t.Run("widened_int8", func(t *testing.T) {
		checkUnaryRows(t, "unary_minus", types.T_int64, types.T_int64, []int64{math.MinInt8, 0, math.MaxInt8}, []int64{128, 0, -127})
	})
	t.Run("widened_int16", func(t *testing.T) {
		checkUnaryRows(t, "unary_minus", types.T_int64, types.T_int64, []int64{math.MinInt16, 0, math.MaxInt16}, []int64{32768, 0, -32767})
	})
	t.Run("widened_int32", func(t *testing.T) {
		checkUnaryRows(t, "unary_minus", types.T_int64, types.T_int64, []int64{math.MinInt32, 0, math.MaxInt32}, []int64{2147483648, 0, -2147483647})
	})
	t.Run("int64", func(t *testing.T) {
		checkUnaryRows(t, "unary_minus", types.T_int64, types.T_int64, []int64{math.MinInt64 + 1, 0, math.MaxInt64}, []int64{math.MaxInt64, 0, -math.MaxInt64})
	})
	t.Run("float32", func(t *testing.T) {
		checkUnaryRows(t, "unary_minus", types.T_float32, types.T_float32, []float32{math.MinInt64, 0, 1.5}, []float32{-float32(math.MinInt64), 0, -1.5})
	})
	t.Run("float64", func(t *testing.T) {
		checkUnaryRows(t, "unary_minus", types.T_float64, types.T_float64, []float64{math.MinInt64, 0, 1.5}, []float64{-float64(math.MinInt64), 0, -1.5})
	})
	t.Run("plus_int8", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		resolved, err := GetFunctionByName(proc.Ctx, "unary_plus", []types.Type{types.T_int8.ToType()})
		require.NoError(t, err)
		require.Equal(t, types.T_int8, resolved.GetReturnType().Oid)
		tc := NewFunctionTestCase(proc, []FunctionTestInput{NewFunctionTestInput(types.T_int8.ToType(), []int8{-128, 0, 127}, []bool{false, true, false})}, NewFunctionTestResult(resolved.GetReturnType(), false, []int8{-128, 0, 127}, []bool{false, true, false}), operatorUnaryPlus[int8])
		defer tc.Free()
		ok, info := tc.Run()
		require.True(t, ok, info)
	})
}

func TestUnaryMinusLegacyOverloadsPreserveSerializedContract(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, test := range []struct {
		name       string
		overloadID int64
		typ        types.T
		append     func(*vector.Vector, *mpool.MPool) error
		want       any
	}{
		{"int8", encodeOverloadID(UNARY_MINUS, 0), types.T_int8, func(v *vector.Vector, mp *mpool.MPool) error {
			return vector.AppendFixed(v, int8(1), false, mp)
		}, int8(-1)},
		{"int16", encodeOverloadID(UNARY_MINUS, 1), types.T_int16, func(v *vector.Vector, mp *mpool.MPool) error {
			return vector.AppendFixed(v, int16(1), false, mp)
		}, int16(-1)},
		{"int32", encodeOverloadID(UNARY_MINUS, 2), types.T_int32, func(v *vector.Vector, mp *mpool.MPool) error {
			return vector.AppendFixed(v, int32(1), false, mp)
		}, int32(-1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			overload, err := GetFunctionById(proc.Ctx, test.overloadID)
			require.NoError(t, err)
			in := vector.NewVec(test.typ.ToType(), proc.Mp())
			defer in.Free(proc.Mp())
			require.NoError(t, test.append(in, proc.Mp()))
			out := vector.NewFunctionResultWrapper(test.typ.ToType(), proc.Mp())
			defer out.Free()
			require.NoError(t, out.PreExtendAndReset(1))
			exec, _, _, _ := overload.GetExecuteMethod()
			require.NoError(t, exec([]*vector.Vector{in}, out, proc, 1))
			switch want := test.want.(type) {
			case int8:
				require.Equal(t, want, vector.MustFixedColNoTypeCheck[int8](out.GetResultVector())[0])
			case int16:
				require.Equal(t, want, vector.MustFixedColNoTypeCheck[int16](out.GetResultVector())[0])
			case int32:
				require.Equal(t, want, vector.MustFixedColNoTypeCheck[int32](out.GetResultVector())[0])
			}
		})
	}
}

func TestUnaryMinusInt64Overflow(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, constant := range []bool{false, true} {
		for _, mode := range []string{"overflow", "null"} {
			t.Run(mode+map[bool]string{false: "/vector", true: "/constant"}[constant], func(t *testing.T) {
				var in *vector.Vector
				if constant {
					var err error
					in, err = vector.NewConstFixed(types.T_int64.ToType(), int64(math.MinInt64), 3, proc.Mp())
					require.NoError(t, err)
				} else {
					in = vector.NewVec(types.T_int64.ToType(), proc.Mp())
					require.NoError(t, vector.AppendFixedList(in, []int64{math.MinInt64, math.MinInt64, math.MinInt64}, nil, proc.Mp()))
				}
				defer in.Free(proc.Mp())
				if mode == "null" {
					in.GetNulls().Add(0, 1, 2)
				}
				out := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
				defer out.Free()
				require.NoError(t, out.PreExtendAndReset(3))
				err := operatorUnaryMinus[int64]([]*vector.Vector{in}, out, proc, 3)
				if mode == "overflow" {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, 3, out.GetResultVector().Length())
				for i := uint64(0); i < 3; i++ {
					require.True(t, out.GetResultVector().GetNulls().Contains(i))
				}
			})
		}
	}
}

func TestUnarySignOperandOverload(t *testing.T) {
	stringTypes := []types.T{types.T_char, types.T_varchar, types.T_text, types.T_blob, types.T_binary, types.T_varbinary}
	check := func(ctx context.Context, name string, oid types.T, wantOverload int32, wantTarget types.T) {
		t.Helper()
		resolved, err := GetFunctionByName(ctx, name, []types.Type{oid.ToType()})
		require.NoError(t, err)
		_, overloadID := DecodeOverloadID(resolved.GetEncodedOverloadID())
		require.Equal(t, wantOverload, overloadID, "%s(%s)", name, oid)
		targets, needCast := resolved.ShouldDoImplicitTypeCast()
		require.True(t, needCast)
		require.Equal(t, []types.Type{wantTarget.ToType()}, targets, "%s(%s)", name, oid)
		require.Equal(t, wantTarget, resolved.GetReturnType().Oid)
	}

	for _, oid := range stringTypes {
		check(t.Context(), "unary_minus", oid, 3, types.T_int64)
		check(t.Context(), "unary_plus", oid, 7, types.T_int64)
	}
	check(t.Context(), "unary_minus", types.T_enum, 3, types.T_int64)
	check(t.Context(), "unary_plus", types.T_enum, 1, types.T_uint16)

	// Stored expressions keep the tree their catalog was written with.
	stored := WithStoredUnaryOperandBinding(t.Context())
	for _, oid := range []types.T{types.T_text, types.T_blob, types.T_binary, types.T_varbinary} {
		check(stored, "unary_minus", oid, 0, types.T_int8)
		check(stored, "unary_plus", oid, 0, types.T_uint8)
	}
	check(stored, "unary_minus", types.T_enum, 0, types.T_int8)
	check(stored, "unary_plus", types.T_enum, 1, types.T_uint16)
	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		check(stored, "unary_minus", oid, 3, types.T_int64)
		check(stored, "unary_plus", oid, 7, types.T_int64)
	}
}

// Only a NULL without a type may take an 8-bit overload by a cast: every other
// operand has values that do not fit.
func TestUnarySignNeverNarrowsOperand(t *testing.T) {
	for oid := range types.T(math.MaxUint8) {
		if oid == types.T_any {
			continue
		}
		for _, name := range []string{"unary_minus", "unary_plus"} {
			resolved, err := GetFunctionByName(t.Context(), name, []types.Type{{Oid: oid}})
			if err != nil {
				continue // the operand has no unary sign
			}
			if targets, needCast := resolved.ShouldDoImplicitTypeCast(); needCast {
				require.NotContains(t, []types.T{types.T_int8, types.T_uint8}, targets[0].Oid, "%s(%d)", name, oid)
			}
		}
	}
}
