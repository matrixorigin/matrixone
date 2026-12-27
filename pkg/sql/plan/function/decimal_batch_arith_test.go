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

package function

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type decimalBinaryBatchKernel[T templateDec] func(
	v1, v2, rs []T, scale1, scale2 int32, rsnull *nulls.Nulls) error

func checkDecimalConstantBatch[T templateDec](
	t *testing.T,
	leftType, rightType, resultType types.Type,
	left, right, want, poison T,
	length int,
	kernel decimalBinaryBatchKernel[T],
) {
	t.Helper()
	proc := testutil.NewProcess(t)
	leftVec, err := vector.NewConstFixed(leftType, left, length, proc.Mp())
	require.NoError(t, err)
	defer leftVec.Free(proc.Mp())
	rightVec, err := vector.NewConstFixed(rightType, right, length, proc.Mp())
	require.NoError(t, err)
	defer rightVec.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(resultType, proc.Mp())
	defer result.Free()

	// Reuse the same result allocation to catch stale values in unwritten slots.
	for round := 0; round < 2; round++ {
		require.NoError(t, result.PreExtendAndReset(length))
		values := vector.MustFixedColNoTypeCheck[T](result.GetResultVector())
		for i := range values {
			values[i] = poison
		}
		err = decimalBatchArith[T, T](
			[]*vector.Vector{leftVec, rightVec}, result, proc, length, kernel)
		require.NoError(t, err)
		for row, value := range values {
			require.Equal(t, want, value, "round %d row %d", round, row)
		}
	}
}

func TestDecimalBatchArithTwoConstants(t *testing.T) {
	d64Type := func(scale int32) types.Type {
		return types.New(types.T_decimal64, 18, scale)
	}
	d128Type := func(scale int32) types.Type {
		return types.New(types.T_decimal128, 38, scale)
	}
	d256Type := func(scale int32) types.Type {
		return types.New(types.T_decimal256, 65, scale)
	}

	t.Run("d64_add_same_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d64Type(2), d64Type(2), d64Type(2),
			types.Decimal64(1000), types.Decimal64(25), types.Decimal64(1025),
			types.Decimal64(math.MaxUint64), 3, d64Add)
	})
	t.Run("d64_add_mixed_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d64Type(1), d64Type(2), d64Type(2),
			types.Decimal64(100), types.Decimal64(25), types.Decimal64(1025),
			types.Decimal64(math.MaxUint64), 3, d64Add)
	})
	t.Run("d64_sub_same_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d64Type(2), d64Type(2), d64Type(2),
			types.Decimal64(1000), types.Decimal64(25), types.Decimal64(975),
			types.Decimal64(math.MaxUint64), 3, d64Sub)
	})
	t.Run("d64_sub_mixed_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d64Type(1), d64Type(2), d64Type(2),
			types.Decimal64(100), types.Decimal64(25), types.Decimal64(975),
			types.Decimal64(math.MaxUint64), 3, d64Sub)
	})
	t.Run("d128_add_same_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d128Type(2), d128Type(2), d128Type(2),
			types.Decimal128{B0_63: 1000}, types.Decimal128{B0_63: 25},
			types.Decimal128{B0_63: 1025},
			types.Decimal128{B0_63: math.MaxUint64, B64_127: math.MaxUint64}, 3, d128Add)
	})
	t.Run("d128_add_mixed_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d128Type(1), d128Type(2), d128Type(2),
			types.Decimal128{B0_63: 100}, types.Decimal128{B0_63: 25},
			types.Decimal128{B0_63: 1025},
			types.Decimal128{B0_63: math.MaxUint64, B64_127: math.MaxUint64}, 3, d128Add)
	})
	t.Run("d128_sub_same_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d128Type(2), d128Type(2), d128Type(2),
			types.Decimal128{B0_63: 1000}, types.Decimal128{B0_63: 25},
			types.Decimal128{B0_63: 975},
			types.Decimal128{B0_63: math.MaxUint64, B64_127: math.MaxUint64}, 3, d128Sub)
	})
	t.Run("d128_sub_mixed_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d128Type(1), d128Type(2), d128Type(2),
			types.Decimal128{B0_63: 100}, types.Decimal128{B0_63: 25},
			types.Decimal128{B0_63: 975},
			types.Decimal128{B0_63: math.MaxUint64, B64_127: math.MaxUint64}, 3, d128Sub)
	})
	t.Run("d256_add_same_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d256Type(2), d256Type(2), d256Type(2),
			types.Decimal256{B0_63: 1000}, types.Decimal256{B0_63: 25},
			types.Decimal256{B0_63: 1025},
			types.Decimal256{B0_63: math.MaxUint64, B64_127: math.MaxUint64,
				B128_191: math.MaxUint64, B192_255: math.MaxUint64}, 3, d256Add)
	})
	t.Run("d256_add_mixed_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d256Type(1), d256Type(2), d256Type(2),
			types.Decimal256{B0_63: 100}, types.Decimal256{B0_63: 25},
			types.Decimal256{B0_63: 1025},
			types.Decimal256{B0_63: math.MaxUint64, B64_127: math.MaxUint64,
				B128_191: math.MaxUint64, B192_255: math.MaxUint64}, 3, d256Add)
	})
	t.Run("d256_sub_same_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d256Type(2), d256Type(2), d256Type(2),
			types.Decimal256{B0_63: 1000}, types.Decimal256{B0_63: 25},
			types.Decimal256{B0_63: 975},
			types.Decimal256{B0_63: math.MaxUint64, B64_127: math.MaxUint64,
				B128_191: math.MaxUint64, B192_255: math.MaxUint64}, 3, d256Sub)
	})
	t.Run("d256_sub_mixed_scale", func(t *testing.T) {
		checkDecimalConstantBatch(t, d256Type(1), d256Type(2), d256Type(2),
			types.Decimal256{B0_63: 100}, types.Decimal256{B0_63: 25},
			types.Decimal256{B0_63: 975},
			types.Decimal256{B0_63: math.MaxUint64, B64_127: math.MaxUint64,
				B128_191: math.MaxUint64, B192_255: math.MaxUint64}, 3, d256Sub)
	})
}

func TestDecimalBatchArithConstantBoundaries(t *testing.T) {
	typ := types.New(types.T_decimal128, 38, 2)
	poison := types.Decimal128{B0_63: math.MaxUint64, B64_127: math.MaxUint64}

	t.Run("empty", func(t *testing.T) {
		checkDecimalConstantBatch(t, typ, typ, typ,
			types.Decimal128{B0_63: 1000}, types.Decimal128{B0_63: 25},
			types.Decimal128{B0_63: 1025}, poison, 0, d128Add)
	})
	t.Run("single_row", func(t *testing.T) {
		checkDecimalConstantBatch(t, typ, typ, typ,
			types.Decimal128{B0_63: 1000}, types.Decimal128{B0_63: 25},
			types.Decimal128{B0_63: 1025}, poison, 1, d128Add)
	})
	t.Run("partial_and_full_masks", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			masked []uint64
		}{
			{name: "first_row", masked: []uint64{0}},
			{name: "middle_row", masked: []uint64{1}},
			{name: "all_rows", masked: []uint64{0, 1, 2}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				left, err := vector.NewConstFixed(typ, types.Decimal128{B0_63: 1000}, 3, proc.Mp())
				require.NoError(t, err)
				defer left.Free(proc.Mp())
				right, err := vector.NewConstFixed(typ, types.Decimal128{B0_63: 25}, 3, proc.Mp())
				require.NoError(t, err)
				defer right.Free(proc.Mp())
				result := vector.NewFunctionResultWrapper(typ, proc.Mp())
				defer result.Free()
				require.NoError(t, result.PreExtendAndReset(3))
				values := vector.MustFixedColNoTypeCheck[types.Decimal128](result.GetResultVector())
				for i := range values {
					values[i] = poison
				}
				resultNulls := result.GetResultVector().GetNulls()
				resultNulls.Add(tc.masked...)
				require.NoError(t, decimalBatchArith[types.Decimal128, types.Decimal128](
					[]*vector.Vector{left, right}, result, proc, 3, d128Add))
				for row := 0; row < 3; row++ {
					masked := false
					for _, maskedRow := range tc.masked {
						masked = masked || maskedRow == uint64(row)
					}
					require.Equal(t, masked, resultNulls.Contains(uint64(row)), "row %d", row)
					if !masked {
						require.Equal(t, types.Decimal128{B0_63: 1025}, values[row], "row %d", row)
					}
				}
			})
		}
	})
	t.Run("null_constant", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		left := vector.NewConstNull(typ, 3, proc.Mp())
		defer left.Free(proc.Mp())
		right, err := vector.NewConstFixed(typ, types.Decimal128{B0_63: 25}, 3, proc.Mp())
		require.NoError(t, err)
		defer right.Free(proc.Mp())
		result := vector.NewFunctionResultWrapper(typ, proc.Mp())
		defer result.Free()
		require.NoError(t, result.PreExtendAndReset(3))
		require.NoError(t, decimalBatchArith[types.Decimal128, types.Decimal128](
			[]*vector.Vector{left, right}, result, proc, 3, d128Add))
		for row := 0; row < 3; row++ {
			require.True(t, result.GetResultVector().GetNulls().Contains(uint64(row)), "row %d", row)
		}
	})
	t.Run("single_constant_and_null_rows", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		left := testutil.NewVectorWithNulls(3, typ, proc.Mp(), false,
			[]bool{false, true, false},
			[]types.Decimal128{{B0_63: 1000}, {B0_63: 2000}, {B0_63: 3000}})
		defer left.Free(proc.Mp())
		right, err := vector.NewConstFixed(typ, types.Decimal128{B0_63: 25}, 3, proc.Mp())
		require.NoError(t, err)
		defer right.Free(proc.Mp())
		result := vector.NewFunctionResultWrapper(typ, proc.Mp())
		defer result.Free()
		require.NoError(t, result.PreExtendAndReset(3))
		require.NoError(t, decimalBatchArith[types.Decimal128, types.Decimal128](
			[]*vector.Vector{left, right}, result, proc, 3, d128Add))
		values := vector.MustFixedColNoTypeCheck[types.Decimal128](result.GetResultVector())
		require.Equal(t, types.Decimal128{B0_63: 1025}, values[0])
		require.True(t, result.GetResultVector().GetNulls().Contains(1))
		require.Equal(t, types.Decimal128{B0_63: 3025}, values[2])
	})
	t.Run("kernel_null_is_replicated", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		left, err := vector.NewConstFixed(typ, types.Decimal128{B0_63: 1000}, 3, proc.Mp())
		require.NoError(t, err)
		defer left.Free(proc.Mp())
		right, err := vector.NewConstFixed(typ, types.Decimal128{}, 3, proc.Mp())
		require.NoError(t, err)
		defer right.Free(proc.Mp())
		result := vector.NewFunctionResultWrapper(typ, proc.Mp())
		defer result.Free()
		require.NoError(t, result.PreExtendAndReset(3))
		require.NoError(t, decimalBatchArith[types.Decimal128, types.Decimal128](
			[]*vector.Vector{left, right}, result, proc, 3,
			func(v1, v2, rs []types.Decimal128, scale1, scale2 int32, ns *nulls.Nulls) error {
				return d128DivAtScale(v1, v2, rs, scale1, scale2, 2, ns, false)
			}))
		for row := 0; row < 3; row++ {
			require.True(t, result.GetResultVector().GetNulls().Contains(uint64(row)), "row %d", row)
		}
	})
	t.Run("overflow", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		left, err := vector.NewConstFixed(typ,
			types.Decimal128{B0_63: math.MaxUint64, B64_127: math.MaxInt64}, 3, proc.Mp())
		require.NoError(t, err)
		defer left.Free(proc.Mp())
		right, err := vector.NewConstFixed(typ, types.Decimal128{B0_63: 1}, 3, proc.Mp())
		require.NoError(t, err)
		defer right.Free(proc.Mp())
		result := vector.NewFunctionResultWrapper(typ, proc.Mp())
		defer result.Free()
		require.NoError(t, result.PreExtendAndReset(3))
		err = decimalBatchArith[types.Decimal128, types.Decimal128](
			[]*vector.Vector{left, right}, result, proc, 3, d128Add)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "error: %v", err)
	})
}

func checkDecimalConstantConsumer[TIn templateDec, TOut templateDecOut](
	t *testing.T,
	leftType, rightType, resultType types.Type,
	left, right TIn,
	want, poison TOut,
	kernel func([]TIn, []TIn, []TOut, int32, int32, *nulls.Nulls) error,
) {
	t.Helper()
	proc := testutil.NewProcess(t)
	leftVec, err := vector.NewConstFixed(leftType, left, 3, proc.Mp())
	require.NoError(t, err)
	defer leftVec.Free(proc.Mp())
	rightVec, err := vector.NewConstFixed(rightType, right, 3, proc.Mp())
	require.NoError(t, err)
	defer rightVec.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(resultType, proc.Mp())
	defer result.Free()
	for round := 0; round < 2; round++ {
		require.NoError(t, result.PreExtendAndReset(3))
		values := vector.MustFixedColNoTypeCheck[TOut](result.GetResultVector())
		for i := range values {
			values[i] = poison
		}
		require.NoError(t, decimalBatchArith[TIn, TOut](
			[]*vector.Vector{leftVec, rightVec}, result, proc, 3, kernel))
		for row, value := range values {
			require.Equal(t, want, value, "round %d row %d", round, row)
		}
	}
}

func TestDecimalBatchArithConstantConsumers(t *testing.T) {
	t.Run("widening_multiply", func(t *testing.T) {
		checkDecimalConstantConsumer(t,
			types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal64, 18, 2),
			types.New(types.T_decimal128, 38, 4),
			types.Decimal64(1000), types.Decimal64(200),
			types.Decimal128{B0_63: 200000},
			types.Decimal128{B0_63: math.MaxUint64, B64_127: math.MaxUint64}, d64Mul)
	})
	t.Run("signed_integer_div", func(t *testing.T) {
		typ := types.New(types.T_decimal128, 38, 0)
		checkDecimalConstantConsumer(t, typ, typ, types.T_int64.ToType(),
			types.Decimal128{B0_63: 100}, types.Decimal128{B0_63: 5},
			int64(20), int64(math.MaxInt64), d128IntDivKernel(nil))
	})
	t.Run("unsigned_integer_div", func(t *testing.T) {
		typ := types.New(types.T_decimal256, 65, 0)
		checkDecimalConstantConsumer(t, typ, typ, types.T_uint64.ToType(),
			types.Decimal256{B0_63: 100}, types.Decimal256{B0_63: 5},
			uint64(20), uint64(math.MaxUint64),
			func(v1, v2 []types.Decimal256, rs []uint64, scale1, scale2 int32, ns *nulls.Nulls) error {
				return decimalIntegerDivUnsigned(v1, v2, rs, scale1, scale2, ns, false)
			})
	})
	t.Run("mod_zero_nulls", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		typ := types.New(types.T_decimal64, 18, 2)
		left, err := vector.NewConstFixed(typ, types.Decimal64(1000), 3, proc.Mp())
		require.NoError(t, err)
		defer left.Free(proc.Mp())
		right, err := vector.NewConstFixed(typ, types.Decimal64(0), 3, proc.Mp())
		require.NoError(t, err)
		defer right.Free(proc.Mp())
		result := vector.NewFunctionResultWrapper(typ, proc.Mp())
		defer result.Free()
		require.NoError(t, result.PreExtendAndReset(3))
		require.NoError(t, decimalBatchArith[types.Decimal64, types.Decimal64](
			[]*vector.Vector{left, right}, result, proc, 3, d64ModKernel(false)))
		for row := 0; row < 3; row++ {
			require.True(t, result.GetResultVector().GetNulls().Contains(uint64(row)), "row %d", row)
		}
	})
}
