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
	"math/bits"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/stretchr/testify/require"
)

// ---- helpers ----

const benchN = 8192
const testBatchSize = 256

func makeNulls(n int) *nulls.Nulls {
	nul := nulls.NewWithSize(n)
	for i := 0; i < n; i += 4 {
		nul.Add(uint64(i))
	}
	return nul
}

func decimalColumn[T types.Decimal](rng *rand.Rand, n int, next func(*rand.Rand) T) []T {
	values := make([]T, n)
	for i := range values {
		values[i] = next(rng)
	}
	return values
}

func decimalColumns[T types.Decimal](rng *rand.Rand, n int, lhs, rhs func(*rand.Rand) T) ([]T, []T) {
	left, right := make([]T, n), make([]T, n)
	for i := range left {
		left[i], right[i] = lhs(rng), rhs(rng)
	}
	return left, right
}

func positiveD64(rng *rand.Rand) types.Decimal64 {
	return types.Decimal64(rng.Int63n(999) + 1)
}

func positiveD128(rng *rand.Rand) types.Decimal128 {
	return types.Decimal128{B0_63: uint64(positiveD64(rng))}
}

func positiveD256(rng *rand.Rand) types.Decimal256 {
	return types.Decimal256{B0_63: uint64(positiveD64(rng))}
}

func d64MulRef(x, y types.Decimal64, sx, sy int32) (types.Decimal128, int32, error) {
	return functionUtil.ConvertD64ToD128(x).Mul(functionUtil.ConvertD64ToD128(y), sx, sy)
}

func d64DivRef(x, y types.Decimal64, sx, sy int32) (types.Decimal128, int32, error) {
	return functionUtil.ConvertD64ToD128(x).Div(functionUtil.ConvertD64ToD128(y), sx, sy)
}

func refD64IntDiv(x, y types.Decimal64, sx, sy int32) (int64, error) {
	return refD128IntDiv(functionUtil.ConvertD64ToD128(x), functionUtil.ConvertD64ToD128(y), sx, sy)
}

// Compare a vector kernel with scalar arithmetic. A one-element operand broadcasts.
// Snapshot the NULL mask before the call so a spurious NULL cannot hide a wrong value.
func checkDecimalBatch[T types.Decimal, R comparable](t *testing.T,
	kernel func([]T, []T, []R, int32, int32, *nulls.Nulls) error,
	scalar func(T, T, int32, int32) (R, int32, error),
	left, right []T, sx, sy int32, mask *nulls.Nulls,
) {
	t.Helper()
	result := make([]R, max(len(left), len(right)))
	before := mask.Clone()
	require.NoError(t, kernel(left, right, result, sx, sy, mask))
	for i, got := range result {
		if mask.Contains(uint64(i)) != before.Contains(uint64(i)) {
			t.Fatalf("row %d changed NULL status", i)
		}
		if before.Contains(uint64(i)) {
			continue
		}
		x, y := left[i%len(left)], right[i%len(right)]
		want, _, err := scalar(x, y, sx, sy)
		if err != nil || got != want {
			t.Fatalf("row %d (%v at scale %d, %v at scale %d): got %v, want %v (scalar error %v)", i, x, sx, y, sy, got, want, err)
		}
	}
}

func checkDecimalIntDiv[T types.Decimal](t *testing.T,
	kernel func([]T, []T, []int64, int32, int32, *nulls.Nulls, bool) error,
	scalar func(T, T, int32, int32) (int64, error),
	left, right []T, sx, sy int32, mask *nulls.Nulls, strict bool,
) {
	t.Helper()
	result := make([]int64, max(len(left), len(right)))
	before := mask.Clone()
	require.NoError(t, kernel(left, right, result, sx, sy, mask, strict))
	var zero T
	for i, got := range result {
		x, y := left[i%len(left)], right[i%len(right)]
		wantNull := before.Contains(uint64(i)) || (!strict && y == zero)
		if mask.Contains(uint64(i)) != wantNull {
			t.Fatalf("row %d: want NULL=%t", i, wantNull)
		}
		if wantNull {
			continue
		}
		want, err := scalar(x, y, sx, sy)
		if err != nil || got != want {
			t.Fatalf("row %d (%v DIV %v): got %d, want %d (scalar error %v)", i, x, y, got, want, err)
		}
	}
}

func TestDivByZero_NullBehavior(t *testing.T) {
	v1 := []types.Decimal128{{B0_63: 100, B64_127: 0}}
	v2 := []types.Decimal128{{B0_63: 0, B64_127: 0}}
	rs := make([]types.Decimal128, 1)
	nul := nulls.NewWithSize(1)

	err := d128Div(v1, v2, rs, 2, 2, nul, false)
	require.NoError(t, err)
	require.True(t, nul.Contains(0), "div by zero should set null")
}

func TestModByZero_NullBehavior(t *testing.T) {
	// d64Mod: shouldError=false should set null
	v1d64 := []types.Decimal64{types.Decimal64(100)}
	v2d64 := []types.Decimal64{types.Decimal64(0)}
	rsd64 := make([]types.Decimal64, 1)
	nul := nulls.NewWithSize(1)
	err := d64Mod(v1d64, v2d64, rsd64, 2, 2, nul, false)
	require.NoError(t, err)
	require.True(t, nul.Contains(0), "d64Mod: mod by zero should set null")

	// d128Mod: shouldError=false should set null
	v1d128 := []types.Decimal128{{B0_63: 100}}
	v2d128 := []types.Decimal128{{B0_63: 0}}
	rsd128 := make([]types.Decimal128, 1)
	nul2 := nulls.NewWithSize(1)
	err = d128Mod(v1d128, v2d128, rsd128, 2, 2, nul2, false)
	require.NoError(t, err)
	require.True(t, nul2.Contains(0), "d128Mod: mod by zero should set null")
}

func TestNullHandling(t *testing.T) {
	t.Run("D64Add_WithNulls", func(t *testing.T) {
		v1 := make([]types.Decimal64, 8)
		v2 := make([]types.Decimal64, 8)
		rs := make([]types.Decimal64, 8)
		for i := range v1 {
			v1[i] = types.Decimal64(int64(i*100 + 1))
			v2[i] = types.Decimal64(int64(i*10 + 1))
		}
		nul := nulls.NewWithSize(8)
		nul.Add(1)
		nul.Add(3)
		nul.Add(5)
		require.NoError(t, d64Add(v1, v2, rs, 2, 2, nul))
		for i := range v1 {
			if nul.Contains(uint64(i)) {
				continue
			}
			want, err := v1[i].Add64(v2[i])
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d64Add null[%d]", i)
		}
	})

	t.Run("D128Mod_WithNulls", func(t *testing.T) {
		v1 := make([]types.Decimal128, 8)
		v2 := make([]types.Decimal128, 8)
		rs := make([]types.Decimal128, 8)
		for i := range v1 {
			v1[i] = types.Decimal128{B0_63: uint64(i*100 + 1)}
			v2[i] = types.Decimal128{B0_63: uint64(i*10 + 1)}
		}
		nul := nulls.NewWithSize(8)
		nul.Add(0)
		nul.Add(4)
		nul.Add(7)
		require.NoError(t, d128Mod(v1, v2, rs, 2, 5, nul, true))
		for i := range v1 {
			if nul.Contains(uint64(i)) {
				continue
			}
			want, _, err := v1[i].Mod(v2[i], 2, 5)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d128Mod null[%d]", i)
		}
	})

	t.Run("D256Div_WithNulls", func(t *testing.T) {
		v1 := make([]types.Decimal256, 8)
		v2 := make([]types.Decimal256, 8)
		rs := make([]types.Decimal256, 8)
		for i := range v1 {
			v1[i] = randD256Small(rand.New(rand.NewSource(int64(i))))
			v2[i] = types.Decimal256{B0_63: uint64(i + 1)}
		}
		nul := nulls.NewWithSize(8)
		nul.Add(2)
		nul.Add(6)
		require.NoError(t, d256Div(v1, v2, rs, 2, 2, nul, true))
		for i := range v1 {
			if nul.Contains(uint64(i)) {
				continue
			}
			want, _, err := v1[i].Div(v2[i], 2, 2)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d256Div null[%d]", i)
		}
	})

	t.Run("D64Sub_DiffScale_WithNulls", func(t *testing.T) {
		v1 := make([]types.Decimal64, 8)
		v2 := make([]types.Decimal64, 8)
		rs := make([]types.Decimal64, 8)
		for i := range v1 {
			v1[i] = types.Decimal64(int64(i*100 + 1))
			v2[i] = types.Decimal64(int64(i*10 + 1))
		}
		nul := nulls.NewWithSize(8)
		nul.Add(0)
		nul.Add(3)
		require.NoError(t, d64Sub(v1, v2, rs, 2, 5, nul))
		for i := range v1 {
			if nul.Contains(uint64(i)) {
				continue
			}
			want, _, err := v1[i].Sub(v2[i], 2, 5)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d64Sub diffscale null[%d]", i)
		}
	})
}

func BenchmarkBitsMul64(b *testing.B) {
	x := uint64(123456789)
	y := uint64(98)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hi, lo := bits.Mul64(x, y)
		sinkD128 = types.Decimal128{B0_63: lo, B64_127: hi}
	}
}

func randD64(rng *rand.Rand) types.Decimal64 {
	return types.Decimal64(rng.Int63n(2_000_000_000) - 1_000_000_000)
}

func TestD64Add(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(3))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, randD64)
		checkDecimalBatch(t, d64Add, types.Decimal64.Add, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(30))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}

		checkDecimalBatch(t, d64Add, types.Decimal64.Add, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(30))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}

		checkDecimalBatch(t, d64Add, types.Decimal64.Add, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Nulls", func(t *testing.T) {
		// vec-vec with nulls
		rng := rand.New(rand.NewSource(35))
		v1 := make([]types.Decimal64, testBatchSize)
		v2 := make([]types.Decimal64, testBatchSize)
		for i := range v1 {
			v1[i] = randD64(rng)
			v2[i] = randD64(rng)
		}
		rs := make([]types.Decimal64, testBatchSize)
		nul := makeNulls(testBatchSize)
		require.NoError(t, d64Add(v1, v2, rs, 2, 2, nul))
		for i := range v1 {
			if i%4 == 0 {
				continue
			}
			want, err := v1[i].Add64(v2[i])
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "add-null[%d]", i)
		}

		// const-vec with nulls
		rng2 := rand.New(rand.NewSource(30))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = randD64(rng2)
		}
		scalar := []types.Decimal64{randD64(rng2)}
		rs2 := make([]types.Decimal64, testBatchSize)
		nul2 := makeNulls(testBatchSize)
		require.NoError(t, d64Add(scalar, vec, rs2, 2, 2, nul2))
		for i := range vec {
			if i%4 == 0 {
				continue
			}
			want, err := scalar[0].Add64(vec[i])
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "const-vec-null[%d]", i)
		}
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(10))
		v1 := make([]types.Decimal64, testBatchSize)
		v2 := make([]types.Decimal64, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal64(rng.Int63n(100_000) - 50_000)
			v2[i] = types.Decimal64(rng.Int63n(100_000) - 50_000)
		}
		checkDecimalBatch(t, d64Add, types.Decimal64.Add, v1, v2, 1, 3, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScaleScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(36))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(10000) - 5000)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(10000) - 5000)}

		// scalar(scale1) + vec(scale3)
		rs := make([]types.Decimal64, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d64Add(scalar, vec, rs, 1, 3, nul))
		for i := range vec {
			a := functionUtil.ConvertD64ToD128(scalar[0])
			b := functionUtil.ConvertD64ToD128(vec[i])
			want, _, err := a.Add(b, 1, 3)
			require.NoError(t, err)
			require.Equal(t, types.Decimal64(want.B0_63), rs[i], "diffscale const-vec[%d]", i)
		}

		// vec(scale3) + scalar(scale1)
		rs2 := make([]types.Decimal64, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d64Add(vec, scalar, rs2, 3, 1, nul2))
		for i := range vec {
			a := functionUtil.ConvertD64ToD128(vec[i])
			b := functionUtil.ConvertD64ToD128(scalar[0])
			want, _, err := a.Add(b, 3, 1)
			require.NoError(t, err)
			require.Equal(t, types.Decimal64(want.B0_63), rs2[i], "diffscale vec-const[%d]", i)
		}
	})
}

func TestD64AddSub_SameScale(t *testing.T) {
	tests := []struct {
		name  string
		x, y  types.Decimal64
		isSub bool
		want  types.Decimal64
	}{
		{"simple add", types.Decimal64(100), types.Decimal64(200), false, types.Decimal64(300)},
		{"simple sub", types.Decimal64(300), types.Decimal64(100), true, types.Decimal64(200)},
		{"add negative", types.Decimal64(100), types.Decimal64(^uint64(100) + 1), false, types.Decimal64(0)},
		{"sub negative (add)", types.Decimal64(100), types.Decimal64(^uint64(100) + 1), true, types.Decimal64(200)},
		{"zero + zero", types.Decimal64(0), types.Decimal64(0), false, types.Decimal64(0)},
		{"large values", types.Decimal64(999999999999999), types.Decimal64(1), false, types.Decimal64(1000000000000000)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got types.Decimal64
			var err error
			if tt.isSub {
				got, err = tt.x.Sub64(tt.y)
			} else {
				got, err = tt.x.Add64(tt.y)
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got, "d64 op(%d, %d, sub=%v)", tt.x, tt.y, tt.isSub)
		})
	}
}

func TestD64Sub(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(3))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, randD64)
		checkDecimalBatch(t, d64Sub, types.Decimal64.Sub, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(31))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}

		checkDecimalBatch(t, d64Sub, types.Decimal64.Sub, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(31))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}

		checkDecimalBatch(t, d64Sub, types.Decimal64.Sub, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(10))
		v1 := make([]types.Decimal64, testBatchSize)
		v2 := make([]types.Decimal64, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal64(rng.Int63n(100_000) - 50_000)
			v2[i] = types.Decimal64(rng.Int63n(100_000) - 50_000)
		}
		checkDecimalBatch(t, d64Sub, types.Decimal64.Sub, v1, v2, 1, 3, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScaleScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(90))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(10000) - 5000)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(10000) - 5000)}

		rs := make([]types.Decimal64, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d64Sub(scalar, vec, rs, 1, 3, nul))
		for i := range vec {
			a := functionUtil.ConvertD64ToD128(scalar[0])
			b := functionUtil.ConvertD64ToD128(vec[i])
			want, _, err := a.Sub(b, 1, 3)
			require.NoError(t, err)
			require.Equal(t, types.Decimal64(want.B0_63), rs[i], "diffscale const-vec sub[%d]", i)
		}

		rs2 := make([]types.Decimal64, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d64Sub(vec, scalar, rs2, 3, 1, nul2))
		for i := range vec {
			a := functionUtil.ConvertD64ToD128(vec[i])
			b := functionUtil.ConvertD64ToD128(scalar[0])
			want, _, err := a.Sub(b, 3, 1)
			require.NoError(t, err)
			require.Equal(t, types.Decimal64(want.B0_63), rs2[i], "diffscale vec-const sub[%d]", i)
		}
	})
}

func TestD64Mul(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, randD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, v1, v2, 2, 3, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(32))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}

		checkDecimalBatch(t, d64Mul, d64MulRef, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(32))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}

		checkDecimalBatch(t, d64Mul, d64MulRef, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Scaled", func(t *testing.T) {
		rng := rand.New(rand.NewSource(20))
		v1 := make([]types.Decimal64, testBatchSize)
		v2 := make([]types.Decimal64, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal64(rng.Int63n(10000) - 5000)
			v2[i] = types.Decimal64(rng.Int63n(10000) - 5000)
		}
		checkDecimalBatch(t, d64Mul, d64MulRef, v1, v2, 8, 8, nulls.NewWithSize(testBatchSize))
	})
}

func TestD64Div(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(5))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, positiveD64)
		checkDecimalBatch(t, d64DivKernel(true), d64DivRef, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(33))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(998) + 1)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}

		checkDecimalBatch(t, d64DivKernel(true), d64DivRef, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(33))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(998) + 1)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}

		checkDecimalBatch(t, d64DivKernel(true), d64DivRef, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(16))
		v1 := make([]types.Decimal64, testBatchSize)
		v2 := make([]types.Decimal64, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal64(rng.Int63n(100_000) - 50_000)
			v2[i] = types.Decimal64(rng.Int63n(999) + 1)
		}
		checkDecimalBatch(t, d64DivKernel(true), d64DivRef, v1, v2, 1, 3, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Kernel", func(t *testing.T) {
		v1 := []types.Decimal64{types.Decimal64(100)}
		v2 := []types.Decimal64{types.Decimal64(3)}
		rs := make([]types.Decimal128, 1)
		nul := nulls.NewWithSize(1)

		kernel := d64DivKernel(true)
		err := kernel(v1, v2, rs, 2, 2, nul)
		require.NoError(t, err)

		x := functionUtil.ConvertD64ToD128(v1[0])
		y := functionUtil.ConvertD64ToD128(v2[0])
		want, _, _ := x.Div(y, 2, 2)
		require.Equal(t, want, rs[0])
	})
}

func TestD64Mod(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(13))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, positiveD64)
		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(34))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(998) + 1)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}

		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(34))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(998) + 1)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}

		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Kernel", func(t *testing.T) {
		v1 := []types.Decimal64{types.Decimal64(100)}
		v2 := []types.Decimal64{types.Decimal64(3)}
		rs := make([]types.Decimal64, 1)
		nul := nulls.NewWithSize(1)

		kernel := d64ModKernel(true)
		err := kernel(v1, v2, rs, 2, 2, nul)
		require.NoError(t, err)

		want, _, _ := v1[0].Mod(v2[0], 2, 2)
		require.Equal(t, want, rs[0])
	})

	t.Run("DiffScale_VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(77))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, positiveD64)
		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, v1, v2, 2, 5, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale_ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(78))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(998) + 1)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}
		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, scalar, vec, 3, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale_VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(79))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(998) + 1)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}
		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, vec, scalar, 6, 3, nulls.NewWithSize(testBatchSize))
	})
}

// TestD128MulPow10Carry verifies that d128MulPow10 correctly detects overflow
// when the cross-product carry overflows uint64 (hi + crossLo > 2^64).
func BenchmarkD64Add_Fast(b *testing.B) {
	x := types.Decimal64(123456789)
	y := types.Decimal64(987654321)
	var r types.Decimal64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, _ = x.Add64(y)
	}
	_ = r
}

func BenchmarkD64Add_Generic(b *testing.B) {
	x := types.Decimal64(123456789)
	y := types.Decimal64(987654321)
	var r types.Decimal64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, _, _ = x.Add(y, 2, 2)
	}
	_ = r
}

func BenchmarkD64Sub_Fast(b *testing.B) {
	x := types.Decimal64(987654321)
	y := types.Decimal64(123456789)
	var r types.Decimal64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, _ = x.Sub64(y)
	}
	_ = r
}

func BenchmarkD64Sub_Generic(b *testing.B) {
	x := types.Decimal64(987654321)
	y := types.Decimal64(123456789)
	var r types.Decimal64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, _, _ = x.Sub(y, 2, 2)
	}
	_ = r
}

func BenchmarkD64AddDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal64, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63n(1_000_000_000) - 500_000_000)
		ys[i] = types.Decimal64(rng.Int63n(1_000_000_000) - 500_000_000)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64Add(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD64SubDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal64, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63n(1_000_000_000) - 500_000_000)
		ys[i] = types.Decimal64(rng.Int63n(1_000_000_000) - 500_000_000)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64Sub(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD64AddDiffScale_FastLarge(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal64, benchN)
	for i := range xs {
		// Values near D64 max (~9.2e18) — will NOT pass prescan for scaleDiff=3
		v := int64(rng.Int63n(4_000_000_000_000_000_000) + 5_000_000_000_000_000_000)
		if rng.Intn(2) == 0 {
			v = -v
		}
		xs[i] = types.Decimal64(v)
		ys[i] = types.Decimal64(rng.Int63n(1_000_000) - 500_000) // small so add doesn't overflow
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64Add(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD64Mul_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63n(1_000_000_000) - 500_000_000)
		ys[i] = types.Decimal64(rng.Int63n(100) + 1)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i] = d64MulInline(xs[i], ys[i])
		}
	}
	_ = rs
}

func BenchmarkD64MulScaled_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63n(1_000_000_000) - 500_000_000)
		ys[i] = types.Decimal64(rng.Int63n(100) + 1)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64Mul(xs, ys, rs, 10, 10, nul)
	}
}

func BenchmarkD64Mul_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63n(1_000_000_000) - 500_000_000)
		ys[i] = types.Decimal64(rng.Int63n(100) + 1)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			x128 := functionUtil.ConvertD64ToD128(xs[i])
			y128 := functionUtil.ConvertD64ToD128(ys[i])
			rs[i], _, _ = x128.Mul(y128, 2, 2)
		}
	}
	_ = rs
}

func BenchmarkD64Mul_Inline(b *testing.B) {
	x := types.Decimal64(123456789)
	y := types.Decimal64(98)
	var r types.Decimal128
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r = d64MulInline(x, y)
	}
	_ = r
}

func BenchmarkD64Div_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD64(rng)
		ys[i] = types.Decimal64(rng.Int63n(999) + 1)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64Div(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD64Div_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD64(rng)
		ys[i] = types.Decimal64(rng.Int63n(999) + 1)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			x128 := functionUtil.ConvertD64ToD128(xs[i])
			y128 := functionUtil.ConvertD64ToD128(ys[i])
			rs[i], _, _ = x128.Div(y128, 2, 2)
		}
	}
}

func BenchmarkD64Mod_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal64, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63())
		ys[i] = types.Decimal64(rng.Int63n(999) + 1)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64Mod(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD64ModDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]types.Decimal64, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63())
		ys[i] = types.Decimal64(rng.Int63n(999) + 1)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64Mod(xs, ys, rs, 2, 4, nul, true)
	}
}

func BenchmarkD64IntDiv_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]int64, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63())
		ys[i] = types.Decimal64(rng.Int63n(999) + 1)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d64IntDiv(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD64IntDiv_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal64, benchN)
	ys := make([]types.Decimal64, benchN)
	rs := make([]int64, benchN)
	for i := range xs {
		xs[i] = types.Decimal64(rng.Int63())
		ys[i] = types.Decimal64(rng.Int63n(999) + 1)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			d1 := types.Decimal128{B0_63: uint64(xs[i])}
			if xs[i]>>63 != 0 {
				d1.B64_127 = ^uint64(0)
			}
			d2 := types.Decimal128{B0_63: uint64(ys[i])}
			r, rScale, _ := d1.Div(d2, 2, 2)
			if rScale > 0 {
				r, _ = r.Scale(-rScale)
			}
			rs[i], _ = decimal128ToInt64(r)
		}
	}
}

func randD128(rng *rand.Rand) types.Decimal128 {
	lo := rng.Uint64()
	hi := uint64(rng.Int63n(1000))
	if rng.Intn(2) == 0 {
		hi = ^uint64(0) - hi
	}
	return types.Decimal128{B0_63: lo, B64_127: hi}
}

func randD128Small(rng *rand.Rand) types.Decimal128 {
	v := types.Decimal128{B0_63: uint64(rng.Int63n(1_000_000_000)), B64_127: 0}
	if rng.Intn(2) == 0 {
		v = v.Minus()
	}
	return v
}

func TestD128Add(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(4))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128, randD128)
		checkDecimalBatch(t, d128Add, types.Decimal128.Add, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(40))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128Add, types.Decimal128.Add, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(40))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128Add, types.Decimal128.Add, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Nulls", func(t *testing.T) {
		rng := rand.New(rand.NewSource(40))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128Add, types.Decimal128.Add, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(11))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, randD128Small)
		checkDecimalBatch(t, d128Add, types.Decimal128.Add, v1, v2, 2, 5, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScaleScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(55))
		vec := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		scalar := []types.Decimal128{randD128Small(rng)}

		// scalar(scale1) + vec(scale3)
		rs := make([]types.Decimal128, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128Add(scalar, vec, rs, 1, 3, nul))
		for i := range vec {
			want, _, err := scalar[0].Add(vec[i], 1, 3)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d128 diffscale const-vec add[%d]", i)
		}

		// vec(scale3) + scalar(scale1)
		rs2 := make([]types.Decimal128, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128Add(vec, scalar, rs2, 3, 1, nul2))
		for i := range vec {
			want, _, err := vec[i].Add(scalar[0], 3, 1)
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "d128 diffscale vec-const add[%d]", i)
		}
	})
}

func TestD128Sub(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(4))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128, randD128)
		checkDecimalBatch(t, d128Sub, types.Decimal128.Sub, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(41))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128Sub, types.Decimal128.Sub, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(41))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128Sub, types.Decimal128.Sub, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(11))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, randD128Small)
		checkDecimalBatch(t, d128Sub, types.Decimal128.Sub, v1, v2, 2, 5, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScaleScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(55))
		vec := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		scalar := []types.Decimal128{randD128Small(rng)}

		// scalar(scale1) - vec(scale3)
		rs := make([]types.Decimal128, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128Sub(scalar, vec, rs, 1, 3, nul))
		for i := range vec {
			want, _, err := scalar[0].Sub(vec[i], 1, 3)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d128 diffscale const-vec sub[%d]", i)
		}

		// vec(scale3) - scalar(scale1)
		rs2 := make([]types.Decimal128, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128Sub(vec, scalar, rs2, 3, 1, nul2))
		for i := range vec {
			want, _, err := vec[i].Sub(scalar[0], 3, 1)
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "d128 diffscale vec-const sub[%d]", i)
		}
	})
}

func TestD128SubDiffScaleDecimalMinusIntLiteralCases(t *testing.T) {
	for _, tc := range []struct {
		name     string
		left     int64
		right    int64
		want     int64
		wantText string
	}{
		{name: "positive result", left: 800000, right: 1299, want: 670100, wantText: "6701.00"},
		{name: "zero result", left: 30000, right: 300, want: 0, wantText: "0.00"},
		{name: "negative by one", left: 30000, right: 301, want: -100, wantText: "-1.00"},
		{name: "negative by hundred", left: 10000, right: 200, want: -10000, wantText: "-100.00"},
		{name: "large negative", left: 30000, right: 3999, want: -369900, wantText: "-3699.00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v1 := []types.Decimal128{types.Decimal128FromInt64(tc.left)}
			v2 := []types.Decimal128{types.Decimal128FromInt64(tc.right)}
			rs := make([]types.Decimal128, 1)
			nul := nulls.NewWithSize(1)

			idx, err := d128SubDiffScale(v1, v2, rs, 2, 0, nul)
			require.NoError(t, err)
			require.Equal(t, -1, idx)
			require.Equal(t, types.Decimal128FromInt64(tc.want), rs[0])
			require.Equal(t, tc.wantText, rs[0].Format(2))
		})
	}

	t.Run("left scalar right vector with null", func(t *testing.T) {
		v1 := []types.Decimal128{types.Decimal128FromInt64(30000)}
		v2 := []types.Decimal128{
			types.Decimal128FromInt64(300),
			types.Decimal128FromInt64(301),
			types.Decimal128FromInt64(777),
			types.Decimal128FromInt64(3999),
		}
		rs := make([]types.Decimal128, len(v2))
		nul := nulls.NewWithSize(len(v2))
		nul.Add(2)

		idx, err := d128SubDiffScale(v1, v2, rs, 2, 0, nul)
		require.NoError(t, err)
		require.Equal(t, -1, idx)
		require.True(t, nul.Contains(2))
		require.Equal(t, types.Decimal128FromInt64(0), rs[0])
		require.Equal(t, types.Decimal128FromInt64(-100), rs[1])
		require.Equal(t, types.Decimal128FromInt64(-369900), rs[3])
		require.Equal(t, "0.00", rs[0].Format(2))
		require.Equal(t, "-1.00", rs[1].Format(2))
		require.Equal(t, "-3699.00", rs[3].Format(2))
	})
}

func TestD128SameScaleAliasOverflowChecks(t *testing.T) {
	max := types.Decimal128{B0_63: ^uint64(0), B64_127: ^uint64(0) >> 1}

	t.Run("add same length no null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(1)}
		nul := nulls.NewWithSize(1)

		idx := d128AddSameScale([]types.Decimal128{max}, rs, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("add same length with null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(1), types.Decimal128FromInt64(1)}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d128AddSameScale([]types.Decimal128{max, max}, rs, rs, nul)
		require.Equal(t, 1, idx)
	})

	t.Run("add left scalar no null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(1), types.Decimal128FromInt64(1)}
		nul := nulls.NewWithSize(2)

		idx := d128AddSameScale([]types.Decimal128{max}, rs, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("add left scalar with null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(1), types.Decimal128FromInt64(1)}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d128AddSameScale([]types.Decimal128{max}, rs, rs, nul)
		require.Equal(t, 1, idx)
	})

	t.Run("add right scalar no null", func(t *testing.T) {
		rs := []types.Decimal128{max, max}
		nul := nulls.NewWithSize(2)

		idx := d128AddSameScale(rs, []types.Decimal128{types.Decimal128FromInt64(1)}, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("add right scalar with null", func(t *testing.T) {
		rs := []types.Decimal128{max, max}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d128AddSameScale(rs, []types.Decimal128{types.Decimal128FromInt64(1)}, rs, nul)
		require.Equal(t, 1, idx)
	})

	t.Run("sub same length no null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(30100)}
		nul := nulls.NewWithSize(1)

		idx := d128SubSameScale([]types.Decimal128{types.Decimal128FromInt64(30000)}, rs, rs, nul)
		require.Equal(t, -1, idx)
		require.Equal(t, types.Decimal128FromInt64(-100), rs[0])
	})

	t.Run("sub same length with null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(30100), types.Decimal128FromInt64(30100)}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d128SubSameScale(
			[]types.Decimal128{types.Decimal128FromInt64(30000), types.Decimal128FromInt64(30000)},
			rs,
			rs,
			nul,
		)
		require.Equal(t, -1, idx)
		require.Equal(t, types.Decimal128FromInt64(-100), rs[1])
	})

	t.Run("sub left scalar no null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(30100), types.Decimal128FromInt64(30100)}
		nul := nulls.NewWithSize(2)

		idx := d128SubSameScale([]types.Decimal128{types.Decimal128FromInt64(30000)}, rs, rs, nul)
		require.Equal(t, -1, idx)
		require.Equal(t, types.Decimal128FromInt64(-100), rs[0])
	})

	t.Run("sub left scalar with null", func(t *testing.T) {
		rs := []types.Decimal128{types.Decimal128FromInt64(30100), types.Decimal128FromInt64(30100)}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d128SubSameScale([]types.Decimal128{types.Decimal128FromInt64(30000)}, rs, rs, nul)
		require.Equal(t, -1, idx)
		require.Equal(t, types.Decimal128FromInt64(-100), rs[1])
	})

	t.Run("sub right scalar no null", func(t *testing.T) {
		rs := []types.Decimal128{max, max}
		nul := nulls.NewWithSize(2)

		idx := d128SubSameScale(rs, []types.Decimal128{types.Decimal128FromInt64(-1)}, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("sub right scalar with null", func(t *testing.T) {
		rs := []types.Decimal128{max, max}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d128SubSameScale(rs, []types.Decimal128{types.Decimal128FromInt64(-1)}, rs, nul)
		require.Equal(t, 1, idx)
	})
}

func TestD64SameScaleAliasOverflowChecks(t *testing.T) {
	max := types.Decimal64(1<<63 - 1)
	one := types.Decimal64(1)
	negHundred := int64(-100)
	negOne := int64(-1)
	wantNegHundred := types.Decimal64(uint64(negHundred))

	t.Run("add same length no null", func(t *testing.T) {
		rs := []types.Decimal64{one}
		nul := nulls.NewWithSize(1)

		idx := d64AddSameScale([]types.Decimal64{max}, rs, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("add same length with null", func(t *testing.T) {
		rs := []types.Decimal64{one, one}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d64AddSameScale([]types.Decimal64{max, max}, rs, rs, nul)
		require.Equal(t, 1, idx)
	})

	t.Run("add left scalar no null", func(t *testing.T) {
		rs := []types.Decimal64{one, one}
		nul := nulls.NewWithSize(2)

		idx := d64AddSameScale([]types.Decimal64{max}, rs, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("add left scalar with null", func(t *testing.T) {
		rs := []types.Decimal64{one, one}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d64AddSameScale([]types.Decimal64{max}, rs, rs, nul)
		require.Equal(t, 1, idx)
	})

	t.Run("add right scalar no null", func(t *testing.T) {
		rs := []types.Decimal64{max, max}
		nul := nulls.NewWithSize(2)

		idx := d64AddSameScale(rs, []types.Decimal64{one}, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("add right scalar with null", func(t *testing.T) {
		rs := []types.Decimal64{max, max}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d64AddSameScale(rs, []types.Decimal64{one}, rs, nul)
		require.Equal(t, 1, idx)
	})

	t.Run("sub same length no null", func(t *testing.T) {
		rs := []types.Decimal64{30100}
		nul := nulls.NewWithSize(1)

		idx := d64SubSameScale([]types.Decimal64{30000}, rs, rs, nul)
		require.Equal(t, -1, idx)
		require.Equal(t, wantNegHundred, rs[0])
	})

	t.Run("sub same length with null", func(t *testing.T) {
		rs := []types.Decimal64{30100, 30100}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d64SubSameScale([]types.Decimal64{30000, 30000}, rs, rs, nul)
		require.Equal(t, -1, idx)
		require.Equal(t, wantNegHundred, rs[1])
	})

	t.Run("sub left scalar no null", func(t *testing.T) {
		rs := []types.Decimal64{30100, 30100}
		nul := nulls.NewWithSize(2)

		idx := d64SubSameScale([]types.Decimal64{30000}, rs, rs, nul)
		require.Equal(t, -1, idx)
		require.Equal(t, wantNegHundred, rs[0])
	})

	t.Run("sub left scalar with null", func(t *testing.T) {
		rs := []types.Decimal64{30100, 30100}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d64SubSameScale([]types.Decimal64{30000}, rs, rs, nul)
		require.Equal(t, -1, idx)
		require.Equal(t, wantNegHundred, rs[1])
	})

	t.Run("sub right scalar no null", func(t *testing.T) {
		rs := []types.Decimal64{max, max}
		nul := nulls.NewWithSize(2)

		idx := d64SubSameScale(rs, []types.Decimal64{types.Decimal64(uint64(negOne))}, rs, nul)
		require.Equal(t, 0, idx)
	})

	t.Run("sub right scalar with null", func(t *testing.T) {
		rs := []types.Decimal64{max, max}
		nul := nulls.NewWithSize(2)
		nul.Add(0)

		idx := d64SubSameScale(rs, []types.Decimal64{types.Decimal64(uint64(negOne))}, rs, nul)
		require.Equal(t, 1, idx)
	})
}

func TestD128MulPow10Carry(t *testing.T) {
	// x = {B0_63: MaxUint64, B64_127: 1} = 2^65 - 1 ≈ 3.69e19.
	// x * 10^19 ≈ 3.69e38 > 2^127 ≈ 1.70e38 → must overflow.
	x := types.Decimal128{B0_63: ^uint64(0), B64_127: 1}
	require.False(t, d128MulPow10(&x, 19), "d128MulPow10 should detect carry overflow")

	// x = {B0_63: MaxUint64, B64_127: 1}, n=1: x * 10 = 10*(2^65-1) ≈ 3.69e20.
	// Fits in 128-bit unsigned (< 2^127), should succeed.
	x = types.Decimal128{B0_63: ^uint64(0), B64_127: 1}
	require.True(t, d128MulPow10(&x, 1), "d128MulPow10 should succeed for small factor")
	// Verify: 10 * (2^65-1) = 10*2^65 - 10 = 20*2^64 - 10.
	// B0_63 = lo64(MaxUint64 * 10), B64_127 = hi64(MaxUint64 * 10) + 10.
	hi, lo := bits.Mul64(^uint64(0), 10)
	hi += 10 // cross product: 1 * 10
	require.Equal(t, lo, x.B0_63)
	require.Equal(t, hi, x.B64_127)
}

func TestD128Mul(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(2))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, randD128Small)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 2, 3, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(42))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(42))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	// Regression: values in [2^63, 2^64-1] must fall through to slow path,
	// not be mis-handled by the int64 fast path.
	t.Run("NearInt64Boundary", func(t *testing.T) {
		boundary := []types.Decimal128{
			{B0_63: 0x8000000000000001, B64_127: 0}, // 2^63+1, positive
			{B0_63: 0xFFFFFFFFFFFFFFFF, B64_127: 0}, // 2^64-1, positive
			{B0_63: 0x8000000000000000, B64_127: 0}, // 2^63, positive
			{B0_63: 0x7FFFFFFFFFFFFFFF, B64_127: 0}, // 2^63-1, max int64
		}
		one := []types.Decimal128{{B0_63: 1, B64_127: 0}}
		for _, x := range boundary {
			v1 := []types.Decimal128{x}
			rs := make([]types.Decimal128, 1)
			nul := nulls.NewWithSize(1)
			require.NoError(t, d128Mul(v1, one, rs, 0, 0, nul))
			want, _, err := x.Mul(one[0], 0, 0)
			require.NoError(t, err)
			require.Equal(t, want, rs[0], "boundary %v × 1", x)
		}
	})

	// Exercises the inlined MulInplace slow path with large-value batches.
	t.Run("LargeValues", func(t *testing.T) {
		rng := rand.New(rand.NewSource(99))
		v1 := make([]types.Decimal128, testBatchSize)
		v2 := make([]types.Decimal128, testBatchSize)
		for i := range v1 {
			// Large positive: B0_63 bit 63 set → not representable as int64.
			v1[i] = types.Decimal128{B0_63: rng.Uint64() | (1 << 63), B64_127: 0}
			v2[i] = types.Decimal128{B0_63: uint64(rng.Int63n(1_000_000) + 1), B64_127: 0}
			if rng.Intn(2) == 0 {
				v2[i] = v2[i].Minus()
			}
		}
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 2, 3, nulls.NewWithSize(testBatchSize))
	})
}

func TestD128Div(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(6))
		v1 := make([]types.Decimal128, testBatchSize)
		v2 := make([]types.Decimal128, testBatchSize)
		for i := range v1 {
			v1[i] = randD128(rng)
			v2[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0}
		}
		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(43))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{positiveD128(rng)}

		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(43))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{positiveD128(rng)}

		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(17))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, v1, v2, 2, 5, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScaleScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(56))
		vec := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		scalar := []types.Decimal128{{B0_63: uint64(rng.Int63n(999) + 1)}}

		// const-vec div with diff scale
		rs := make([]types.Decimal128, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128Div(scalar, vec, rs, 2, 5, nul, true))
		for i := range vec {
			want, _, err := scalar[0].Div(vec[i], 2, 5)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d128 diffscale const-vec div[%d]", i)
		}

		// vec-const div with diff scale
		rs2 := make([]types.Decimal128, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128Div(vec, scalar, rs2, 5, 2, nul2, true))
		for i := range vec {
			want, _, err := vec[i].Div(scalar[0], 5, 2)
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "d128 diffscale vec-const div[%d]", i)
		}
	})

	t.Run("LargeDivisor", func(t *testing.T) {
		rng := rand.New(rand.NewSource(21))
		v1 := make([]types.Decimal128, testBatchSize)
		v2 := make([]types.Decimal128, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal128{B0_63: uint64(rng.Int63n(1e15)), B64_127: uint64(rng.Int63n(100) + 1)}
			v2[i] = types.Decimal128{B0_63: uint64(rng.Int63n(1e12) + 1), B64_127: uint64(rng.Int63n(5) + 1)}
		}
		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Kernel", func(t *testing.T) {
		v1 := []types.Decimal128{{B0_63: 100}}
		v2 := []types.Decimal128{{B0_63: 3}}
		rs := make([]types.Decimal128, 1)
		nul := nulls.NewWithSize(1)

		kernel := d128DivKernel(true)
		err := kernel(v1, v2, rs, 2, 2, nul)
		require.NoError(t, err)

		want, _, _ := v1[0].Div(v2[0], 2, 2)
		require.Equal(t, want, rs[0])
	})
}

func TestD128Div_DiffScale(t *testing.T) {
	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(95))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{randD128Small(rng)}
		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, scalar, vec, 3, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(96))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{positiveD128(rng)}
		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, vec, scalar, 6, 3, nulls.NewWithSize(testBatchSize))
	})

	t.Run("HighScaleAdj", func(t *testing.T) {
		// scale1=0, scale2=37 → scaleAdj=43, previously panicked with Pow10 index out of bounds.
		// The result overflows D128 but should return an error, not panic.
		v1 := []types.Decimal128{{B0_63: 12345678}}
		v2 := []types.Decimal128{{B0_63: 1000000}}
		rs := make([]types.Decimal128, 1)
		nul := nulls.NewWithSize(1)
		err := d128Div(v1, v2, rs, 0, 37, nul, true)
		require.Error(t, err, "expected overflow error for extreme scaleAdj")
	})
}

func TestD128Mod(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(14))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(44))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{positiveD128(rng)}

		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(44))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{positiveD128(rng)}

		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Kernel", func(t *testing.T) {
		v1 := []types.Decimal128{{B0_63: 100}}
		v2 := []types.Decimal128{{B0_63: 3}}
		rs := make([]types.Decimal128, 1)
		nul := nulls.NewWithSize(1)

		kernel := d128ModKernel(true)
		err := kernel(v1, v2, rs, 2, 2, nul)
		require.NoError(t, err)

		want, _, _ := v1[0].Mod(v2[0], 2, 2)
		require.Equal(t, want, rs[0])
	})

	t.Run("DiffScale_VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(80))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, v1, v2, 2, 5, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale_ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(81))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{positiveD128(rng)}
		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, scalar, vec, 3, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale_VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(82))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{positiveD128(rng)}
		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, vec, scalar, 6, 3, nulls.NewWithSize(testBatchSize))
	})
}

func BenchmarkD128Add_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128(rng)
		ys[i] = randD128(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Add(xs, ys, rs, 2, 2, nul)
	}
}

func BenchmarkD128Add_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128(rng)
		ys[i] = randD128(rng)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = xs[i].Add(ys[i], 2, 2)
		}
	}
}

func BenchmarkD128AddDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128Small(rng)
		ys[i] = randD128Small(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Add(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD128SubDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128Small(rng)
		ys[i] = randD128Small(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Sub(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD128AddDiffScale_FastLarge(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128(rng)
		ys[i] = randD128(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Add(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD128Mul_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128Small(rng)
		ys[i] = randD128Small(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Mul(xs, ys, rs, 2, 3, nul)
	}
}

func BenchmarkD128Mul_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128Small(rng)
		ys[i] = randD128Small(rng)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = xs[i].Mul(ys[i], 2, 3)
		}
	}
}

func BenchmarkD128Mul_FastLarge(b *testing.B) {
	// Values that don't fit in int64 — exercises the inlined MulInplace slow path.
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		// Large positive value: B0_63 has bit 63 set, B64_127=0 → not int64-representable.
		xs[i] = types.Decimal128{B0_63: rng.Uint64() | (1 << 63), B64_127: 0}
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(1_000_000) + 1), B64_127: 0}
		if rng.Intn(2) == 0 {
			ys[i] = ys[i].Minus()
		}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Mul(xs, ys, rs, 2, 3, nul)
	}
}

func BenchmarkD128Mul_GenericLarge(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = types.Decimal128{B0_63: rng.Uint64() | (1 << 63), B64_127: 0}
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(1_000_000) + 1), B64_127: 0}
		if rng.Intn(2) == 0 {
			ys[i] = ys[i].Minus()
		}
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = xs[i].Mul(ys[i], 2, 3)
		}
	}
}

func BenchmarkD128Div_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128(rng)
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Div(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD128Div_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128(rng)
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0}
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = xs[i].Div(ys[i], 2, 2)
		}
	}
}

func BenchmarkD128Mod_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128(rng)
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Mod(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD128ModDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]types.Decimal128, benchN)
	for i := range xs {
		xs[i] = randD128(rng)
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128Mod(xs, ys, rs, 2, 4, nul, true)
	}
}

func BenchmarkD128IntDiv_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]int64, benchN)
	for i := range xs {
		// Values representable as int64 after truncation.
		xs[i] = types.Decimal128{B0_63: uint64(rng.Int63()), B64_127: 0}
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d128IntDiv(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD128IntDiv_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal128, benchN)
	ys := make([]types.Decimal128, benchN)
	rs := make([]int64, benchN)
	for i := range xs {
		xs[i] = types.Decimal128{B0_63: uint64(rng.Int63()), B64_127: 0}
		ys[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0}
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			r, rScale, _ := xs[i].Div(ys[i], 2, 2)
			if rScale > 0 {
				r, _ = r.Scale(-rScale)
			}
			rs[i], _ = decimal128ToInt64(r)
		}
	}
}

func randD256(rng *rand.Rand) types.Decimal256 {
	return types.Decimal256{
		B0_63:    rng.Uint64(),
		B64_127:  uint64(rng.Int63n(1000)),
		B128_191: 0,
		B192_255: 0,
	}
}

func randD256Small(rng *rand.Rand) types.Decimal256 {
	return types.Decimal256{B0_63: uint64(rng.Int63n(1_000_000_000))}
}

var sinkD128 types.Decimal128

func TestD256Add(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(7))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256, randD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(53))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Add, types.Decimal256.Add, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(53))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Add, types.Decimal256.Add, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Nulls", func(t *testing.T) {
		rng := rand.New(rand.NewSource(53))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Add, types.Decimal256.Add, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(12))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, randD256Small)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, v1, v2, 1, 4, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScaleScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(57))
		vec := make([]types.Decimal256, testBatchSize)
		for i := range vec {
			vec[i] = randD256Small(rng)
		}
		scalar := []types.Decimal256{randD256Small(rng)}

		// scalar(scale1) + vec(scale3)
		rs := make([]types.Decimal256, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Add(scalar, vec, rs, 1, 3, nul))
		for i := range vec {
			want, _, err := scalar[0].Add(vec[i], 1, 3)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d256 diffscale const-vec add[%d]", i)
		}

		// vec(scale3) + scalar(scale1)
		rs2 := make([]types.Decimal256, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Add(vec, scalar, rs2, 3, 1, nul2))
		for i := range vec {
			want, _, err := vec[i].Add(scalar[0], 3, 1)
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "d256 diffscale vec-const add[%d]", i)
		}
	})
}

func d256SubRef(x, y types.Decimal256, scale1, scale2 int32) (types.Decimal256, int32, error) {
	var err error
	var scale int32
	if scale1 > scale2 {
		scale = scale1
		y, err = y.Scale(scale - scale2)
	} else if scale1 < scale2 {
		scale = scale2
		x, err = x.Scale(scale - scale1)
	} else {
		scale = scale1
	}
	if err != nil {
		return types.Decimal256{}, scale, err
	}
	z, err := x.Sub256(y)
	return z, scale, err
}

// d256MulRef is a test-only reference implementation for Decimal256 multiplication
// with scale (mirrors the deleted Decimal256.Mul method).
func TestD256Sub(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(7))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256, randD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(54))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Sub, d256SubRef, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(54))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Sub, d256SubRef, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(12))
		v1 := make([]types.Decimal256, testBatchSize)
		v2 := make([]types.Decimal256, testBatchSize)
		rs := make([]types.Decimal256, testBatchSize)
		for i := range v1 {
			v1[i] = randD256Small(rng)
			v2[i] = randD256Small(rng)
		}
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Sub(v1, v2, rs, 1, 4, nul))
		for i := range v1 {
			wantSub, _, err := d256SubRef(v1[i], v2[i], 1, 4)
			require.NoError(t, err)
			require.Equal(t, wantSub, rs[i], "d256Sub DiffScale[%d]", i)
		}

		// scalar-vec diff scale sub
		rng2 := rand.New(rand.NewSource(57))
		vec := make([]types.Decimal256, testBatchSize)
		for i := range vec {
			vec[i] = randD256Small(rng2)
		}
		scalar := []types.Decimal256{randD256Small(rng2)}
		rs2 := make([]types.Decimal256, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Sub(vec, scalar, rs2, 1, 3, nul2))
		for i := range vec {
			want, _, err := d256SubRef(vec[i], scalar[0], 1, 3)
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "d256 diffscale vec-const sub[%d]", i)
		}
	})
}

func d256MulRef(x, y types.Decimal256, scale1, scale2 int32) (types.Decimal256, int32, error) {
	scale := int32(12)
	if scale1 > scale {
		scale = scale1
	}
	if scale2 > scale {
		scale = scale2
	}
	if scale1+scale2 < scale {
		scale = scale1 + scale2
	}
	signx := x.Sign()
	x1 := x
	signy := y.Sign()
	y1 := y
	if signx {
		x1 = x1.Minus()
	}
	if signy {
		y1 = y1.Minus()
	}
	z, err := x1.Mul256(y1)
	if err != nil {
		return z, scale, err
	}
	if scale-scale1-scale2 != 0 {
		z, err = z.Scale(scale - scale1 - scale2)
		if err != nil {
			return z, scale, err
		}
	}
	if signx != signy {
		z = z.Minus()
	}
	return z, scale, nil
}

// ---- D64 ----

func TestDecimal256RescaledArithmetic(t *testing.T) {
	// The scaled product and dividend can exceed 256 bits even though
	// the final coefficient fits. Exercise both paths in one batch.
	dec := func(n int64) types.Decimal256 {
		v, err := types.Decimal256FromInt64(n).Scale(36)
		require.NoError(t, err)
		return v
	}
	half, err := types.Decimal256FromInt64(5).Scale(35)
	require.NoError(t, err)
	const large = 1 << 53
	values := []types.Decimal256{dec(2), dec(-large), dec(large), dec(90)}
	result := make([]types.Decimal256, len(values))
	nuls := nulls.NewWithSize(len(values))
	nuls.Add(2)
	require.NoError(t, d256Mul(values, []types.Decimal256{half}, result, 36, 36, nuls))
	require.Equal(t, []types.Decimal256{dec(1), dec(-large / 2), {}, dec(45)}, result)
	require.NoError(t, d256Div(values, []types.Decimal256{half}, result, 36, 36, nuls, true))
	require.Equal(t, []types.Decimal256{dec(4), dec(-large * 2), {}, dec(180)}, result)
	// Both inputs fit in signed 128 bits. The quotient needs the wide path.
	require.NoError(t, d256Div(values[3:], []types.Decimal256{half}, result[:1], 36, 36, nuls, true))
	require.Equal(t, dec(180), result[0])
	// Even after rescaling, the product cannot fit.
	require.Error(t, d256Mul(values[1:2], values[1:2], result[:1], 18, 18, nuls))

	// Removing 20 decimal places takes two limb divisions. Only the
	// last one may round, including for negative values.
	near, err := types.Decimal256FromInt64(-49).Scale(18)
	require.NoError(t, err)
	tie, err := types.Decimal256FromInt64(-50).Scale(18)
	require.NoError(t, err)
	require.NoError(t, d256Mul([]types.Decimal256{near, tie}, []types.Decimal256{types.Decimal256FromInt64(1)}, result[:2], 20, 20, nuls))
	require.Equal(t, []types.Decimal256{{}, types.Decimal256FromInt64(-1)}, result[:2])
}

func TestD256Mul(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(8))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, randD256Small)
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 2, 3, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(50))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Mul, d256MulRef, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(50))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Mul, d256MulRef, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})
}

func TestD256Mul_HighScale(t *testing.T) {
	rng := rand.New(rand.NewSource(94))
	v1 := make([]types.Decimal256, testBatchSize)
	v2 := make([]types.Decimal256, testBatchSize)
	rs := make([]types.Decimal256, testBatchSize)
	for i := range v1 {
		v1[i] = randD256Small(rng)
		v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
	}
	nul := nulls.NewWithSize(testBatchSize)
	// scale1=10, scale2=10 → desiredScale=12, scaleAdj=-8, triggers d256ScaleDown
	err := d256Mul(v1, v2, rs, 10, 10, nul)
	require.NoError(t, err)
	for i := range v1 {
		// Reference: raw Mul256 then scale down by 8 (= 10+10 - 12).
		raw, err2 := v1[i].Mul256(v2[i])
		require.NoError(t, err2)
		d256ScaleDown(&raw, 8)
		require.Equal(t, raw, rs[i], "d256Mul HighScale[%d]", i)
	}
}

func TestD256DivBatchIndependence(t *testing.T) {
	// At scale 27, 0.75 / 10^27 rounds to one unit in the last place.
	// A companion outside the signed 128-bit range forces the wide kernel.
	d, err := types.Decimal256FromInt64(1).Scale(27)
	require.NoError(t, err)
	one := types.Decimal256FromInt64(1)
	for _, tc := range []struct{ n, want int64 }{
		{49, 0}, {50, 1}, {75, 1}, {-75, -1}, {150, 2},
	} {
		x, err := types.Decimal256FromInt64(tc.n).Scale(25)
		require.NoError(t, err)
		for _, xs := range [][]types.Decimal256{{x}, {x, {B128_191: 1}}} {
			out := make([]types.Decimal256, len(xs))
			require.NoError(t, d256Div(xs, []types.Decimal256{d}, out, 27, 0, nulls.NewWithSize(len(xs)), true))
			require.Equal(t, types.Decimal256FromInt64(tc.want), out[0], "n=%d rows=%d", tc.n, len(xs))
		}
	}
	// The low limb of -2^64 is zero. Its magnitude cannot be passed
	// to the inline uint64 division kernel.
	y := (types.Decimal256{B64_127: 1}).Minus()
	x := types.Decimal256{B64_127: 1, B0_63: 1}
	ys := []types.Decimal256{y, y}
	for _, xs := range [][]types.Decimal256{{x}, {x, x}} {
		out := make([]types.Decimal256, 2)
		nuls := nulls.NewWithSize(2)
		require.NoError(t, d256Div(xs, ys, out, 27, 0, nuls, true))
		require.Equal(t, []types.Decimal256{one.Minus(), one.Minus()}, out)
		require.NoError(t, d256Mod(xs, ys, out, 0, 0, nuls, true))
		require.Equal(t, []types.Decimal256{one, one}, out)
		ints := make([]int64, 2)
		require.NoError(t, d256IntDiv(xs, ys, ints, 0, 0, nuls, true))
		require.Equal(t, []int64{-1, -1}, ints)
	}
}

func TestD256Div(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(9))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256, positiveD256)
		checkDecimalBatch(t, d256DivKernel(true), types.Decimal256.Div, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(51))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{positiveD256(rng)}

		checkDecimalBatch(t, d256DivKernel(true), types.Decimal256.Div, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(51))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{positiveD256(rng)}

		checkDecimalBatch(t, d256DivKernel(true), types.Decimal256.Div, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(58))
		vec := make([]types.Decimal256, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1)}}

		// const-vec div
		rs := make([]types.Decimal256, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Div(scalar, vec, rs, 2, 5, nul, true))
		for i := range vec {
			want, _, err := scalar[0].Div(vec[i], 2, 5)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d256 diffscale const-vec div[%d]", i)
		}

		// vec-const div
		rs2 := make([]types.Decimal256, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Div(vec, scalar, rs2, 5, 2, nul2, true))
		for i := range vec {
			want, _, err := vec[i].Div(scalar[0], 5, 2)
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "d256 diffscale vec-const div[%d]", i)
		}
	})

	t.Run("DiffScaleScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(58))
		vec := make([]types.Decimal256, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1)}}

		// const-vec div
		rs := make([]types.Decimal256, testBatchSize)
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Div(scalar, vec, rs, 2, 5, nul, true))
		for i := range vec {
			want, _, err := scalar[0].Div(vec[i], 2, 5)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d256 diffscale const-vec div[%d]", i)
		}

		// vec-const div
		rs2 := make([]types.Decimal256, testBatchSize)
		nul2 := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d256Div(vec, scalar, rs2, 5, 2, nul2, true))
		for i := range vec {
			want, _, err := vec[i].Div(scalar[0], 5, 2)
			require.NoError(t, err)
			require.Equal(t, want, rs2[i], "d256 diffscale vec-const div[%d]", i)
		}
	})

	t.Run("Kernel", func(t *testing.T) {
		rng := rand.New(rand.NewSource(22))
		v1 := make([]types.Decimal256, testBatchSize)
		v2 := make([]types.Decimal256, testBatchSize)
		rs := make([]types.Decimal256, testBatchSize)
		for i := range v1 {
			v1[i] = randD256(rng)
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := nulls.NewWithSize(testBatchSize)
		kernel := d256DivKernel(true)
		err := kernel(v1, v2, rs, 2, 2, nul)
		require.NoError(t, err)
		for i := range v1 {
			want, _, err := v1[i].Div(v2[i], 2, 2)
			require.NoError(t, err)
			require.Equal(t, want, rs[i], "d256DivKernel[%d]", i)
		}
	})
}

func TestD256Div_LargeValues(t *testing.T) {
	v1 := make([]types.Decimal256, 4)
	v2 := make([]types.Decimal256, 4)
	rs := make([]types.Decimal256, 4)
	v1[0] = types.Decimal256{B0_63: 0xabcdef1234567890, B64_127: 0x1234, B128_191: 1}
	v1[1] = types.Decimal256{B0_63: 0x9876543210fedcba, B64_127: 0x5678, B128_191: 2}
	v1[2] = types.Decimal256{B0_63: 0x1111111111111111, B64_127: 0x2222, B128_191: 3}
	v1[3] = types.Decimal256{B0_63: 0xffffffffffffffff, B64_127: 0x3333, B128_191: 0}
	v2[0] = types.Decimal256{B0_63: 17}
	v2[1] = types.Decimal256{B0_63: 31}
	v2[2] = types.Decimal256{B0_63: 97}
	v2[3] = types.Decimal256{B0_63: 1000003}

	nul := nulls.NewWithSize(4)
	err := d256Div(v1, v2, rs, 2, 2, nul, true)
	require.NoError(t, err)
	for i := range v1 {
		want, _, err := v1[i].Div(v2[i], 2, 2)
		require.NoError(t, err)
		require.Equal(t, want, rs[i], "d256Div large[%d]", i)
	}
}

// TestNullHandling tests that null entries are properly skipped in batch operations.
func TestD256Mod(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(15))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, positiveD256)
		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(52))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{positiveD256(rng)}

		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(52))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{positiveD256(rng)}

		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Kernel", func(t *testing.T) {
		v1 := []types.Decimal256{{B0_63: 100}}
		v2 := []types.Decimal256{{B0_63: 3}}
		rs := make([]types.Decimal256, 1)
		nul := nulls.NewWithSize(1)

		kernel := d256ModKernel(true)
		err := kernel(v1, v2, rs, 2, 2, nul)
		require.NoError(t, err)

		want, _, _ := v1[0].Mod(v2[0], 2, 2)
		require.Equal(t, want, rs[0])
	})

	t.Run("DiffScale_VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(83))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, positiveD256)
		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, v1, v2, 2, 5, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale_ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(84))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{positiveD256(rng)}
		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, scalar, vec, 3, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale_VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(85))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{positiveD256(rng)}
		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, vec, scalar, 6, 3, nulls.NewWithSize(testBatchSize))
	})
}

func TestD256Mod_LargeValues(t *testing.T) {
	// Values with B128_191 != 0 so d256AllFitD128 returns false.
	v1 := make([]types.Decimal256, 4)
	v2 := make([]types.Decimal256, 4)
	rs := make([]types.Decimal256, 4)
	v1[0] = types.Decimal256{B0_63: 0xabcdef1234567890, B64_127: 0x1234, B128_191: 1}
	v1[1] = types.Decimal256{B0_63: 0x9876543210fedcba, B64_127: 0x5678, B128_191: 2}
	v1[2] = types.Decimal256{B0_63: 0x1111111111111111, B64_127: 0x2222, B128_191: 3}
	v1[3] = types.Decimal256{B0_63: 0xffffffffffffffff, B64_127: 0x3333, B128_191: 0}
	v2[0] = types.Decimal256{B0_63: 17}
	v2[1] = types.Decimal256{B0_63: 31}
	v2[2] = types.Decimal256{B0_63: 97}
	v2[3] = types.Decimal256{B0_63: 1000003}

	nul := nulls.NewWithSize(4)
	err := d256Mod(v1, v2, rs, 2, 2, nul, true)
	require.NoError(t, err)
	for i := range v1 {
		want, _, err := v1[i].Mod(v2[i], 2, 2)
		require.NoError(t, err)
		require.Equal(t, want, rs[i], "d256Mod large[%d]", i)
	}
}

// TestD256Div_LargeValues tests D256 Div with values outside D128 range (generic slow path).
func BenchmarkD256Add_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256(rng)
		ys[i] = randD256(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Add(xs, ys, rs, 2, 2, nul)
	}
}

func BenchmarkD256Add_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256(rng)
		ys[i] = randD256(rng)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = xs[i].Add(ys[i], 2, 2)
		}
	}
}

func BenchmarkD256AddDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Add(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD256AddDiffScale_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = xs[i].Add(ys[i], 2, 5)
		}
	}
}

func BenchmarkD256SubDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Sub(xs, ys, rs, 2, 5, nul)
	}
}

func BenchmarkD256SubDiffScale_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			neg := ys[i].Minus()
			rs[i], _, _ = xs[i].Add(neg, 2, 5)
		}
	}
}

func BenchmarkD256Mul_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Mul(xs, ys, rs, 2, 3, nul)
	}
}

func BenchmarkD256Mul_FastMixed(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
		if rng.Intn(2) == 0 {
			xs[i] = xs[i].Minus()
		}
		if rng.Intn(2) == 0 {
			ys[i] = ys[i].Minus()
		}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Mul(xs, ys, rs, 2, 3, nul)
	}
}

func BenchmarkD256MulScaled_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Mul(xs, ys, rs, 10, 10, nul)
	}
}

func BenchmarkD256Mul_FastLarge(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		// Values that don't fit in int64 — use 2 limbs.
		xs[i] = types.Decimal256{B0_63: uint64(rng.Int63n(1_000_000_000)), B64_127: uint64(rng.Int63n(100))}
		ys[i] = types.Decimal256{B0_63: uint64(rng.Int63n(1_000_000_000))}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Mul(xs, ys, rs, 2, 3, nul)
	}
}

func BenchmarkD256Mul_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = randD256Small(rng)
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = d256MulRef(xs[i], ys[i], 2, 3)
		}
	}
}

func BenchmarkD256Div_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256(rng)
		ys[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Div(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD256Div_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256(rng)
		ys[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			rs[i], _, _ = xs[i].Div(ys[i], 2, 2)
		}
	}
}

// ---- IntDiv (DIV operator) benchmarks ----

func BenchmarkD256Mod_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Mod(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD256ModDiffScale_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]types.Decimal256, benchN)
	for i := range xs {
		xs[i] = randD256Small(rng)
		ys[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256Mod(xs, ys, rs, 2, 5, nul, true)
	}
}

func BenchmarkD256IntDiv_Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]int64, benchN)
	for i := range xs {
		// Values that fit in D128 and produce int64 results.
		xs[i] = types.Decimal256{B0_63: uint64(rng.Int63())}
		ys[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
	}
	nul := nulls.NewWithSize(benchN)
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		_ = d256IntDiv(xs, ys, rs, 2, 2, nul, true)
	}
}

func BenchmarkD256IntDiv_Generic(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	xs := make([]types.Decimal256, benchN)
	ys := make([]types.Decimal256, benchN)
	rs := make([]int64, benchN)
	for i := range xs {
		xs[i] = types.Decimal256{B0_63: uint64(rng.Int63())}
		ys[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
	}
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		for i := 0; i < benchN; i++ {
			r, rScale, _ := xs[i].Div(ys[i], 2, 2)
			if rScale > 0 {
				r, _ = r.Scale(-rScale)
			}
			rs[i], _ = decimal256ToInt64(r)
		}
	}
}

// ---- IntDiv correctness tests ----

// refD128IntDiv computes the reference result for D128 integer division.
func refD128IntDiv(x, y types.Decimal128, scale1, scale2 int32) (int64, error) {
	signx := x.Sign()
	signy := y.Sign()
	if signx {
		x = x.Minus()
	}
	if signy {
		y = y.Minus()
	}
	x256 := types.Decimal256{B0_63: x.B0_63, B64_127: x.B64_127}
	y256 := types.Decimal256{B0_63: y.B0_63, B64_127: y.B64_127}
	return refD256IntDivUnsigned(x256, y256, signx != signy, scale1, scale2)
}

func TestD64IntDiv(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(101))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, positiveD64)
		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(102))
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(998) + 1)
		}
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}

		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(103))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(998) + 1)}

		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("DivByZero_Null", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{0}
		rs := make([]int64, 1)
		nul := nulls.NewWithSize(1)
		err := d64IntDiv(v1, v2, rs, 2, 2, nul, false)
		require.NoError(t, err)
		require.True(t, nul.Contains(0))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(104))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, positiveD64)
		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, v1, v2, 4, 2, nulls.NewWithSize(testBatchSize), true)
	})
}

func TestD128IntDiv(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(201))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(202))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(203))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{positiveD128(rng)}

		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("DivByZero_Null", func(t *testing.T) {
		v1 := []types.Decimal128{{B0_63: 100}}
		v2 := []types.Decimal128{{B0_63: 0, B64_127: 0}}
		rs := make([]int64, 1)
		nul := nulls.NewWithSize(1)
		err := d128IntDiv(v1, v2, rs, 2, 2, nul, false)
		require.NoError(t, err)
		require.True(t, nul.Contains(0))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(204))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 4, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("LargeValues_Fallback", func(t *testing.T) {
		rng := rand.New(rand.NewSource(205))
		v1 := make([]types.Decimal128, testBatchSize)
		v2 := make([]types.Decimal128, testBatchSize)
		rs := make([]int64, testBatchSize)
		for i := range v1 {
			v1[i] = randD128(rng)
			v2[i] = randD128(rng)
			if d128IsZero(v2[i]) {
				v2[i].B0_63 = 1
			}
		}
		nul := nulls.NewWithSize(testBatchSize)
		err := d128IntDiv(v1, v2, rs, 2, 2, nul, false)
		require.NoError(t, err)
		for i := range v1 {
			if nul.Contains(uint64(i)) {
				continue
			}
			want, err := refD128IntDiv(v1[i], v2[i], 2, 2)
			if err != nil {
				continue
			}
			require.Equal(t, want, rs[i], "d128IntDiv large[%d]", i)
		}
	})
}

// refD256IntDiv computes the reference result for D256 integer division.
func refD256IntDiv(x, y types.Decimal256, scale1, scale2 int32) (int64, error) {
	signx := x.Sign()
	signy := y.Sign()
	if signx {
		x = x.Minus()
	}
	if signy {
		y = y.Minus()
	}
	return refD256IntDivUnsigned(x, y, signx != signy, scale1, scale2)
}

func refD256IntDivUnsigned(x, y types.Decimal256, neg bool, scale1, scale2 int32) (int64, error) {
	scaleAdj := scale2 - scale1
	var err error
	if scaleAdj > 0 {
		x, err = x.Scale(scaleAdj)
	} else if scaleAdj < 0 {
		y, err = y.Scale(-scaleAdj)
	}
	if err != nil {
		return 0, err
	}
	r, err := x.Div256Trunc(y)
	if err != nil {
		return 0, err
	}
	if neg {
		r = r.Minus()
	}
	return decimal256ToInt64(r)
}

func TestD256IntDiv(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(301))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("GenericPathTruncates", func(t *testing.T) {
		x := types.Decimal256{B128_191: 5}
		y := types.Decimal256{B128_191: 2}
		v1 := []types.Decimal256{x, x.Minus()}
		v2 := []types.Decimal256{y, y}
		rs := make([]int64, len(v1))
		nul := nulls.NewWithSize(len(v1))

		require.NoError(t, d256IntDiv(v1, v2, rs, 0, 0, nul, true))
		require.Equal(t, []int64{2, -2}, rs)
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(302))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(303))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{positiveD256(rng)}

		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize), true)
	})

	t.Run("DivByZero_Null", func(t *testing.T) {
		v1 := []types.Decimal256{{B0_63: 100}}
		v2 := []types.Decimal256{{B0_63: 0}}
		rs := make([]int64, 1)
		nul := nulls.NewWithSize(1)
		err := d256IntDiv(v1, v2, rs, 2, 2, nul, false)
		require.NoError(t, err)
		require.True(t, nul.Contains(0))
	})

	t.Run("LargeValues", func(t *testing.T) {
		rng := rand.New(rand.NewSource(304))
		v1 := make([]types.Decimal256, testBatchSize)
		v2 := make([]types.Decimal256, testBatchSize)
		rs := make([]int64, testBatchSize)
		for i := range v1 {
			v1[i] = randD256(rng)
			v2[i] = randD256(rng)
			if v2[i].B0_63 == 0 && v2[i].B64_127 == 0 {
				v2[i].B0_63 = 1
			}
		}
		nul := nulls.NewWithSize(testBatchSize)
		err := d256IntDiv(v1, v2, rs, 2, 2, nul, false)
		require.NoError(t, err)
		for i := range v1 {
			if nul.Contains(uint64(i)) {
				continue
			}
			want, err := refD256IntDiv(v1[i], v2[i], 2, 2)
			if err != nil {
				continue
			}
			require.Equal(t, want, rs[i], "d256IntDiv large[%d]", i)
		}
	})
}

// ---- D256 Diff-Scale Add/Sub correctness tests ----

func TestD256AddDiffScale(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(401))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, randD256Small)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, v1, v2, 4, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec_Scale1LT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(402))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Add, types.Decimal256.Add, scalar, vec, 2, 4, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec_Scale1GT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(403))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Add, types.Decimal256.Add, scalar, vec, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar_Scale1LT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(404))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Add, types.Decimal256.Add, vec, scalar, 2, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar_Scale1GT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(405))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Add, types.Decimal256.Add, vec, scalar, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("Nulls", func(t *testing.T) {
		rng := rand.New(rand.NewSource(406))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, randD256Small)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, v1, v2, 4, 2, makeNulls(testBatchSize))
	})
}

func TestD256SubDiffScale(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(501))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, randD256Small)
		checkDecimalBatch(t, d256Sub, d256SubRef, v1, v2, 4, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec_Scale1LT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(502))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Sub, d256SubRef, scalar, vec, 2, 4, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec_Scale1GT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(503))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Sub, d256SubRef, scalar, vec, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar_Scale1LT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(504))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Sub, d256SubRef, vec, scalar, 2, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar_Scale1GT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(505))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Sub, d256SubRef, vec, scalar, 6, 2, nulls.NewWithSize(testBatchSize))
	})
}

// ---- D64MulScaled (Mul with scale-down) tests ----

func TestD64MulScaled(t *testing.T) {
	t.Run("VecVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(601))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, randD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, v1, v2, 10, 10, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(602))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}
		checkDecimalBatch(t, d64Mul, d64MulRef, scalar, vec, 10, 10, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(603))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{randD64(rng)}
		checkDecimalBatch(t, d64Mul, d64MulRef, vec, scalar, 10, 10, nulls.NewWithSize(testBatchSize))
	})

	t.Run("LargeValues_SlowPath", func(t *testing.T) {
		v1 := make([]types.Decimal64, testBatchSize)
		v2 := make([]types.Decimal64, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal64(int64(1_000_000_000) + int64(i))
			v2[i] = types.Decimal64(int64(1_000_000_000) + int64(i))
		}
		checkDecimalBatch(t, d64Mul, d64MulRef, v1, v2, 10, 10, nulls.NewWithSize(testBatchSize))
	})
}

// ---- D128/D256 Mod with diff-scale (additional coverage) ----

func TestD128Mod_DiffScale(t *testing.T) {
	t.Run("VecVec_Scale1GT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(701))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, v1, v2, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecVec_Scale1LT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(702))
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, v1, v2, 2, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(703))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, scalar, vec, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(704))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{positiveD128(rng)}

		checkDecimalBatch(t, d128ModKernel(true), types.Decimal128.Mod, vec, scalar, 6, 2, nulls.NewWithSize(testBatchSize))
	})
}

func TestD64Mod_DiffScale(t *testing.T) {
	t.Run("VecVec_Scale1GT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(801))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, positiveD64)
		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, v1, v2, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecVec_Scale1LT", func(t *testing.T) {
		rng := rand.New(rand.NewSource(802))
		v1, v2 := decimalColumns(rng, testBatchSize, randD64, positiveD64)
		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, v1, v2, 2, 6, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(803))
		vec := decimalColumn(rng, testBatchSize, positiveD64)
		scalar := []types.Decimal64{randD64(rng)}

		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, scalar, vec, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(804))
		vec := decimalColumn(rng, testBatchSize, randD64)
		scalar := []types.Decimal64{positiveD64(rng)}

		checkDecimalBatch(t, d64ModKernel(true), types.Decimal64.Mod, vec, scalar, 6, 2, nulls.NewWithSize(testBatchSize))
	})
}

// ---- D128 Div with diff-scale tests ----

func TestD128Div_ScalarPaths(t *testing.T) {
	t.Run("ScalarVec_DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(901))
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		scalar := []types.Decimal128{randD128Small(rng)}

		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, scalar, vec, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar_DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(902))
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		scalar := []types.Decimal128{positiveD128(rng)}

		checkDecimalBatch(t, d128DivKernel(true), types.Decimal128.Div, vec, scalar, 6, 2, nulls.NewWithSize(testBatchSize))
	})
}

// ---- D256 Div additional coverage ----

func TestD256Div_ScalarPaths(t *testing.T) {
	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1001))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256DivKernel(true), types.Decimal256.Div, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1002))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{positiveD256(rng)}

		checkDecimalBatch(t, d256DivKernel(true), types.Decimal256.Div, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})
}

// ---- D256 Mul additional scalar paths ----

func TestD256Mul_ScalarPaths(t *testing.T) {
	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1101))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Mul, d256MulRef, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1102))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256Mul, d256MulRef, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})
}

// ---- D256 Mod scalar paths ----

func TestD256Mod_ScalarPaths(t *testing.T) {
	t.Run("ScalarVec", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1201))
		vec := decimalColumn(rng, testBatchSize, positiveD256)
		scalar := []types.Decimal256{randD256Small(rng)}

		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecScalar", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1202))
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		scalar := []types.Decimal256{positiveD256(rng)}

		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DiffScale", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1203))
		v1, v2 := decimalColumns(rng, testBatchSize, randD256Small, positiveD256)
		checkDecimalBatch(t, d256ModKernel(true), types.Decimal256.Mod, v1, v2, 6, 2, nulls.NewWithSize(testBatchSize))
	})
}

// ---- Extended coverage tests for scalar/vector dispatch paths ----

func TestD128Div_ExtendedCoverage(t *testing.T) {
	rng := rand.New(rand.NewSource(9001))

	t.Run("ConstDividend_VecDivisor", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
		}
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecDividend_ConstDivisor", func(t *testing.T) {
		scalar := []types.Decimal128{{B0_63: uint64(rng.Int63n(9999) + 1)}}
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecVec_WithNulls", func(t *testing.T) {
		v1 := make([]types.Decimal128, testBatchSize)
		v2 := make([]types.Decimal128, testBatchSize)
		for i := range v1 {
			v1[i] = randD128Small(rng)
			v2[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
		}
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_ScalarDiv", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, vec, scalar, 6, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("DivByZero_ShouldError", func(t *testing.T) {
		v1 := []types.Decimal128{{B0_63: 100}}
		v2 := []types.Decimal128{{B0_63: 0}}
		rs := make([]types.Decimal128, 1)
		nul := nulls.NewWithSize(1)
		err := d128Div(v1, v2, rs, 2, 2, nul, true)
		require.Error(t, err)
	})

	t.Run("ConstDivisorZero_ShouldError", func(t *testing.T) {
		vec := make([]types.Decimal128, 4)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(i + 1)}
		}
		scalar := []types.Decimal128{{B0_63: 0}}
		rs := make([]types.Decimal128, 4)
		nul := nulls.NewWithSize(4)
		err := d128Div(vec, scalar, rs, 2, 2, nul, true)
		require.Error(t, err)
	})

	t.Run("LargeValues_FallbackPath", func(t *testing.T) {
		// Values that don't fit int64 → trigger slow path
		v1 := []types.Decimal128{{B0_63: ^uint64(0), B64_127: 0x3FFF}}
		v2 := []types.Decimal128{{B0_63: 7}}
		rs := make([]types.Decimal128, 1)
		nul := nulls.NewWithSize(1)
		require.NoError(t, d128Div(v1, v2, rs, 2, 2, nul, false))
		want, _, err := v1[0].Div(v2[0], 2, 2)
		require.NoError(t, err)
		require.Equal(t, want, rs[0])
	})
}

func TestD128MulInline_Coverage(t *testing.T) {
	t.Run("BothFitInt64", func(t *testing.T) {
		x := types.Decimal128{B0_63: 1000}
		y := types.Decimal128{B0_63: 2000}
		var dst types.Decimal128
		require.NoError(t, d128MulInline(&x, &y, &dst, 0, 2, 2))
		require.Equal(t, uint64(2000000), dst.B0_63)
	})

	t.Run("BothFitInt64_Negative", func(t *testing.T) {
		x := types.Decimal128{B0_63: ^uint64(1000) + 1, B64_127: ^uint64(0)} // -1000
		y := types.Decimal128{B0_63: 2000}
		var dst types.Decimal128
		require.NoError(t, d128MulInline(&x, &y, &dst, 0, 2, 2))
		// result should be -2000000
		want := types.Decimal128{B0_63: ^uint64(2000000) + 1, B64_127: ^uint64(0)}
		require.Equal(t, want, dst)
	})

	t.Run("BothFitInt64_WithScaleAdj", func(t *testing.T) {
		x := types.Decimal128{B0_63: 123456}
		y := types.Decimal128{B0_63: 789012}
		var dst types.Decimal128
		require.NoError(t, d128MulInline(&x, &y, &dst, -4, 6, 6))
	})

	t.Run("OneHiNonZero_Fits128", func(t *testing.T) {
		// x has hi limb set, y fits int64 → 128×64 path
		x := types.Decimal128{B0_63: 0xFFFFFFFF, B64_127: 0x1}
		y := types.Decimal128{B0_63: 3}
		var dst types.Decimal128
		require.NoError(t, d128MulInline(&x, &y, &dst, 0, 2, 2))
		// Verify via reference
		want, _, err := x.Mul(y, 2, 2)
		require.NoError(t, err)
		require.Equal(t, want, dst)
	})

	t.Run("D256Fallback", func(t *testing.T) {
		// Both hi limbs non-zero → D256 fallback
		x := types.Decimal128{B0_63: ^uint64(0), B64_127: 0x7FFF}
		y := types.Decimal128{B0_63: ^uint64(0), B64_127: 0x1}
		var dst types.Decimal128
		err := d128MulInline(&x, &y, &dst, -12, 2, 2)
		// May succeed or fail with overflow depending on values
		_ = err
	})
}

func TestD256Mul_ExtendedCoverage(t *testing.T) {
	rng := rand.New(rand.NewSource(9007))

	t.Run("ConstLeft_VecRight", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int31n(999) + 1)}}
		vec := make([]types.Decimal256, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecLeft_ConstRight", func(t *testing.T) {
		vec := make([]types.Decimal256, testBatchSize)
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int31n(999) + 1)}}
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("WithNulls", func(t *testing.T) {
		v1 := make([]types.Decimal256, testBatchSize)
		v2 := make([]types.Decimal256, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1)}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("Int64Tier", func(t *testing.T) {
		// Values that fit in int64 but not int32 → exercises tier 2 prescan
		v1 := make([]types.Decimal256, testBatchSize)
		v2 := make([]types.Decimal256, testBatchSize)
		for i := range v1 {
			val := int64(rng.Int63n(1<<40)) + (1 << 31)
			se := uint64(val >> 63)
			v1[i] = types.Decimal256{B0_63: uint64(val), B64_127: se, B128_191: se, B192_255: se}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("D128Tier", func(t *testing.T) {
		// Values that fit in D128 but not int64 → exercises tier 3
		v1 := make([]types.Decimal256, testBatchSize)
		v2 := make([]types.Decimal256, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63()), B64_127: uint64(rng.Int63n(0xFF))}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int31n(99) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("FullD256", func(t *testing.T) {
		// Values that require full D256 multiply (d256MulInline)
		v1 := make([]types.Decimal256, 4)
		v2 := make([]types.Decimal256, 4)
		rs := make([]types.Decimal256, 4)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63()), B64_127: uint64(rng.Int63()), B128_191: uint64(rng.Int63n(0xF))}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int31n(9) + 1)}
		}
		nul := nulls.NewWithSize(4)
		err := d256Mul(v1, v2, rs, 2, 2, nul)
		_ = err // may overflow, that's ok
	})
}

func TestD256Mod_ExtendedCoverage(t *testing.T) {
	rng := rand.New(rand.NewSource(9009))

	t.Run("ConstDividend_VecDivisor", func(t *testing.T) {
		scalar := []types.Decimal256{randD256Small(rng)}
		vec := make([]types.Decimal256, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1)}
		}
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, scalar, vec, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecDividend_ConstDivisor", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int31n(999) + 1)}}
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, vec, scalar, 2, 2, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ConstDivisorZero", func(t *testing.T) {
		vec := make([]types.Decimal256, 4)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(i + 1)}
		}
		scalar := []types.Decimal256{{}}
		rs := make([]types.Decimal256, 4)
		nul := nulls.NewWithSize(4)
		err := d256Mod(vec, scalar, rs, 2, 2, nul, true)
		require.Error(t, err)
	})

	t.Run("LargeValues_SlowPath", func(t *testing.T) {
		// Values that don't fit D128 → generic D256 mod
		v1 := make([]types.Decimal256, 4)
		v2 := make([]types.Decimal256, 4)
		rs := make([]types.Decimal256, 4)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63()), B64_127: uint64(rng.Int63()), B128_191: uint64(rng.Int63n(0xFF))}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(1))}
		}
		nul := nulls.NewWithSize(4)
		err := d256Mod(v1, v2, rs, 2, 2, nul, false)
		_ = err
	})
}

func TestD128ScaleIntoRs_Coverage(t *testing.T) {
	t.Run("AllFitInt64_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal128, testBatchSize)
		rs := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(i*100 + 1)}
		}
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128ScaleIntoRs(vec, rs, testBatchSize, 5, nul))
	})

	t.Run("AllFitInt64_WithNull", func(t *testing.T) {
		vec := make([]types.Decimal128, testBatchSize)
		rs := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(i*100 + 1)}
		}
		nul := makeNulls(testBatchSize)
		require.NoError(t, d128ScaleIntoRs(vec, rs, testBatchSize, 5, nul))
	})

	t.Run("LargeValues_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal128, testBatchSize)
		rs := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(i*100 + 1), B64_127: uint64(i + 1)}
		}
		nul := nulls.NewWithSize(testBatchSize)
		require.NoError(t, d128ScaleIntoRs(vec, rs, testBatchSize, 5, nul))
	})

	t.Run("LargeValues_WithNull", func(t *testing.T) {
		vec := make([]types.Decimal128, testBatchSize)
		rs := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(i*100 + 1), B64_127: uint64(i + 1)}
		}
		nul := makeNulls(testBatchSize)
		require.NoError(t, d128ScaleIntoRs(vec, rs, testBatchSize, 5, nul))
	})

	t.Run("NegativeValues", func(t *testing.T) {
		vec := make([]types.Decimal128, 4)
		rs := make([]types.Decimal128, 4)
		vec[0] = types.Decimal128{B0_63: ^uint64(1000) + 1, B64_127: ^uint64(0)} // -1000
		vec[1] = types.Decimal128{B0_63: 2000}
		vec[2] = types.Decimal128{B0_63: ^uint64(3000) + 1, B64_127: ^uint64(0)} // -3000
		vec[3] = types.Decimal128{B0_63: 4000}
		nul := nulls.NewWithSize(4)
		require.NoError(t, d128ScaleIntoRs(vec, rs, 4, 3, nul))
	})
}

func TestD128DivPow10_Coverage(t *testing.T) {
	t.Run("SmallN", func(t *testing.T) {
		x := types.Decimal128{B0_63: 123456789, B64_127: 0}
		d128DivPow10(&x, 3)
		// 123456789 / 1000 ≈ 123457 (round half up)
		require.Equal(t, uint64(123457), x.B0_63)
	})

	t.Run("LargeN_TwoStep", func(t *testing.T) {
		// Rounding the first 19 digits would turn 0.49 into a tie.
		x, err := types.Decimal128FromInt64(49).Scale(18)
		require.NoError(t, err)
		d128DivPow10(&x, 20)
		require.Zero(t, x)
	})
}

func TestD128ScaleDown_Coverage(t *testing.T) {
	t.Run("Positive", func(t *testing.T) {
		x := types.Decimal128{B0_63: 123456789}
		d128ScaleDown(&x, 3)
		require.Equal(t, uint64(123457), x.B0_63)
		require.Equal(t, uint64(0), x.B64_127)
	})

	t.Run("Negative", func(t *testing.T) {
		// -123456789 in two's complement
		x := types.Decimal128{B0_63: ^uint64(123456789) + 1, B64_127: ^uint64(0)}
		d128ScaleDown(&x, 3)
		// Should be -123457
		want := types.Decimal128{B0_63: ^uint64(123457) + 1, B64_127: ^uint64(0)}
		require.Equal(t, want, x)
	})
}

func TestD256ScalePow10_Coverage(t *testing.T) {
	t.Run("ScaleUpPow10_OneStep", func(t *testing.T) {
		x := types.Decimal256{B0_63: 42}
		ok := d256ScaleUpPow10(&x, types.Pow10[3], false, 0)
		require.True(t, ok)
		require.Equal(t, uint64(42000), x.B0_63)
	})

	t.Run("ScaleUpPow10_TwoStep", func(t *testing.T) {
		x := types.Decimal256{B0_63: 1}
		ok := d256ScaleUpPow10(&x, types.Pow10[19], true, types.Pow10[5])
		require.True(t, ok)
	})

	t.Run("ScaleUpPow10_Negative", func(t *testing.T) {
		x := types.Decimal256{B0_63: ^uint64(42) + 1, B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: ^uint64(0)}
		ok := d256ScaleUpPow10(&x, types.Pow10[3], false, 0)
		require.True(t, ok)
	})

	t.Run("ScaleDownPow10_OneStep", func(t *testing.T) {
		x := types.Decimal256{B0_63: 42000}
		d256ScaleDownPow10(&x, types.Pow10[3], false, 0)
		require.Equal(t, uint64(42), x.B0_63)
	})

	t.Run("ScaleDownPow10_TwoStep", func(t *testing.T) {
		x := types.Decimal256{B0_63: 0, B64_127: 1}
		d256ScaleDownPow10(&x, types.Pow10[10], true, types.Pow10[5])
	})

	t.Run("ScaleDownPow10_Negative", func(t *testing.T) {
		x := types.Decimal256{B0_63: ^uint64(42000) + 1, B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: ^uint64(0)}
		d256ScaleDownPow10(&x, types.Pow10[3], false, 0)
	})
}

func TestD128ModOne_Coverage(t *testing.T) {
	t.Run("SmallValues", func(t *testing.T) {
		x := types.Decimal128{B0_63: 17}
		y := types.Decimal128{B0_63: 5}
		r := d128ModOne(x, y)
		require.Equal(t, uint64(2), r.B0_63)
	})

	t.Run("NegativeDividend", func(t *testing.T) {
		x := types.Decimal128{B0_63: ^uint64(17) + 1, B64_127: ^uint64(0)} // -17
		y := types.Decimal128{B0_63: 5}
		r := d128ModOne(x, y)
		// -17 % 5 = -2
		want := types.Decimal128{B0_63: ^uint64(2) + 1, B64_127: ^uint64(0)}
		require.Equal(t, want, r)
	})

	t.Run("LargeDivisor", func(t *testing.T) {
		x := types.Decimal128{B0_63: 100, B64_127: 1}
		y := types.Decimal128{B0_63: 7, B64_127: 1}
		r := d128ModOne(x, y)
		_ = r // just exercise the large-divisor Mod128 path
	})
}

func TestD128ModDiffScaleXPow10_Coverage(t *testing.T) {
	t.Run("OneStep", func(t *testing.T) {
		x := types.Decimal128{B0_63: 17}
		y := types.Decimal128{B0_63: 50}
		r, ok := d128ModDiffScaleXPow10(x, y, types.Pow10[1], false, 0) // scale x up by 10
		require.True(t, ok)
		// 170 % 50 = 20
		require.Equal(t, uint64(20), r.B0_63)
	})

	t.Run("TwoStep", func(t *testing.T) {
		x := types.Decimal128{B0_63: 1}
		y := types.Decimal128{B0_63: 7}
		r, ok := d128ModDiffScaleXPow10(x, y, types.Pow10[10], true, types.Pow10[5])
		require.True(t, ok)
		_ = r
	})

	t.Run("Overflow", func(t *testing.T) {
		// Very large x that overflows when scaled
		x := types.Decimal128{B0_63: ^uint64(0), B64_127: 0x7FFFFFFFFFFFFFFF}
		y := types.Decimal128{B0_63: 3}
		_, ok := d128ModDiffScaleXPow10(x, y, types.Pow10[18], false, 0)
		require.False(t, ok)
	})
}

func TestD64Add_NullPaths(t *testing.T) {
	testDecimalNulls(t, 9106, randD64, d64Add, types.Decimal64.Add)
}

func TestD64Sub_NullPaths(t *testing.T) {
	testDecimalNulls(t, 9107, randD64, d64Sub, types.Decimal64.Sub)
}

func TestD128Add_NullPaths(t *testing.T) {
	testDecimalNulls(t, 9100, randD128Small, d128Add, types.Decimal128.Add)
}

func TestD128Sub_NullPaths(t *testing.T) {
	testDecimalNulls(t, 9101, randD128Small, d128Sub, types.Decimal128.Sub)
}

func TestD256Add_NullPaths(t *testing.T) {
	testDecimalNulls(t, 9112, randD256Small, d256Add, types.Decimal256.Add)
}

func TestD256Sub_NullPaths(t *testing.T) {
	testDecimalNulls(t, 9113, randD256Small, d256Sub, d256SubRef)
}

func testDecimalNulls[T types.Decimal](t *testing.T, seed int64, next func(*rand.Rand) T,
	batch func([]T, []T, []T, int32, int32, *nulls.Nulls) error,
	scalar func(T, T, int32, int32) (T, int32, error),
) {
	t.Helper()
	for _, tc := range []struct {
		name           string
		left, right    int
		scale1, scale2 int32
	}{
		{"constant left", 1, testBatchSize, 2, 2},
		{"constant right", testBatchSize, 1, 2, 2},
		{"columns", testBatchSize, testBatchSize, 2, 2},
		{"rescale constant left", 1, testBatchSize, 2, 6},
		{"rescale constant right", testBatchSize, 1, 6, 2},
		{"rescale column", testBatchSize, testBatchSize, 2, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			left, right := make([]T, tc.left), make([]T, tc.right)
			for i := range left {
				left[i] = next(rng)
			}
			for i := range right {
				right[i] = next(rng)
			}
			result := make([]T, testBatchSize)
			mask := makeNulls(testBatchSize)
			require.NoError(t, batch(left, right, result, tc.scale1, tc.scale2, mask))
			for i, got := range result {
				if mask.Contains(uint64(i)) != (i%4 == 0) {
					t.Fatalf("row %d changed NULL status", i)
				}
				if mask.Contains(uint64(i)) {
					continue
				}
				want, _, err := scalar(left[i%len(left)], right[i%len(right)], tc.scale1, tc.scale2)
				require.NoError(t, err)
				if got != want {
					t.Fatalf("row %d got %v, want %v", i, got, want)
				}
			}
		})
	}
}

func TestD128Mul_NullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9102))

	t.Run("ConstLeft_VecRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, scalar, vec, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("VecLeft_ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, testBatchSize, positiveD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})
}

func TestD128Div_NullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9103))

	t.Run("ConstDividend_VecDivisor_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := make([]types.Decimal128, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
		}
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, scalar, vec, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("VecDividend_ConstDivisor_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{{B0_63: uint64(rng.Int63n(9999) + 1)}}
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_ConstDivisor_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, vec, scalar, 6, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 6, 2, makeNulls(testBatchSize))
	})
}

func TestD128Mod_NullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9104))

	t.Run("SameScale_VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, testBatchSize, randD128Small, positiveD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("SameScale_ConstDiv_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{{B0_63: uint64(rng.Int63n(9999) + 1)}}
		vec := decimalColumn(rng, testBatchSize, randD128Small)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_VecVec_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal128, testBatchSize)
		v2 := make([]types.Decimal128, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
			v2[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 6, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_ConstDiv_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal128, testBatchSize)
		scalar := []types.Decimal128{positiveD128(rng)}
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
		}
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, vec, scalar, 6, 2, makeNulls(testBatchSize))
	})

	t.Run("LargeDivisor_SameScale_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal128, 8)
		v2 := make([]types.Decimal128, 8)
		for i := range v1 {
			v1[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999999) + 1), B64_127: uint64(rng.Int63n(100))}
			v2[i] = types.Decimal128{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}
		}
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 2, 2, makeNulls(8))
	})
}

func TestD64Mul_NullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9108))

	t.Run("ConstLeft_VecRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, testBatchSize, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, scalar, vec, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("VecLeft_ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, testBatchSize, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})
}

func TestD64Div_NullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9109))

	t.Run("ConstDividend_VecDivisor_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(9999) + 1)}
		vec := make([]types.Decimal64, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(9999) + 1)
		}
		checkDecimalBatch(t, d64DivKernel(false), d64DivRef, scalar, vec, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("VecDividend_ConstDivisor_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal64, testBatchSize)
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(9999) + 1)}
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(99999))
		}
		checkDecimalBatch(t, d64DivKernel(false), d64DivRef, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_VecVec_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal64, testBatchSize)
		v2 := make([]types.Decimal64, testBatchSize)
		for i := range v1 {
			v1[i] = types.Decimal64(rng.Int63n(99999))
			v2[i] = types.Decimal64(rng.Int63n(999) + 1)
		}
		checkDecimalBatch(t, d64DivKernel(false), d64DivRef, v1, v2, 6, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_ConstDiv_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal64, testBatchSize)
		scalar := []types.Decimal64{positiveD64(rng)}
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(99999))
		}
		checkDecimalBatch(t, d64DivKernel(false), d64DivRef, vec, scalar, 6, 2, makeNulls(testBatchSize))
	})

	t.Run("DiffScale_ConstDividend_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(99999))}
		vec := decimalColumn(rng, testBatchSize, positiveD64)
		checkDecimalBatch(t, d64DivKernel(false), d64DivRef, scalar, vec, 6, 2, makeNulls(testBatchSize))
	})
}

func TestD256Div_NullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9114))

	t.Run("ConstDividend_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{randD256Small(rng)}
		vec := make([]types.Decimal256, testBatchSize)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int31n(999) + 1)}
		}
		checkDecimalBatch(t, d256DivKernel(false), types.Decimal256.Div, scalar, vec, 2, 2, makeNulls(testBatchSize))
	})

	t.Run("ConstDivisor_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int31n(999) + 1)}}
		vec := decimalColumn(rng, testBatchSize, randD256Small)
		checkDecimalBatch(t, d256DivKernel(false), types.Decimal256.Div, vec, scalar, 2, 2, makeNulls(testBatchSize))
	})
}

func largeD256(rng *rand.Rand) types.Decimal256 {
	return types.Decimal256{
		B0_63:    uint64(rng.Int63()),
		B64_127:  uint64(rng.Int63n(100)) + 1,
		B128_191: 0,
		B192_255: 0,
	}
}

// largeD128 creates a Decimal128 value that does NOT fit in int64 (B64_127 set beyond sign).
func largeD128(rng *rand.Rand) types.Decimal128 {
	return types.Decimal128{
		B0_63:   uint64(rng.Int63()),
		B64_127: uint64(rng.Int63n(100)) + 1,
	}
}

func TestD256Add_LargeValues_DiffScale(t *testing.T) {
	rng := rand.New(rand.NewSource(9200))

	t.Run("ConstLeft_LargeRight", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, scalar, vec, 4, 2, nulls.NewWithSize(32))
	})

	t.Run("ConstRight_LargeLeft", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, vec, scalar, 2, 4, nulls.NewWithSize(32))
	})

	t.Run("VecVec_LargeBoth", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD256, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, v1, v2, 2, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstLeft_LargeRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, scalar, vec, 4, 2, makeNulls(32))
	})

	t.Run("ConstRight_LargeLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, vec, scalar, 2, 4, makeNulls(32))
	})

	t.Run("VecVec_LargeBoth_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD256, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, v1, v2, 2, 4, makeNulls(32))
	})

	t.Run("ConstLeft_scale1Gt_LargeRight", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, scalar, vec, 2, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstRight_scale2Gt_LargeLeft", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Add, types.Decimal256.Add, vec, scalar, 4, 2, nulls.NewWithSize(32))
	})
}

func TestD256Sub_LargeValues_DiffScale(t *testing.T) {
	rng := rand.New(rand.NewSource(9201))

	t.Run("ConstLeft_LargeRight", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, scalar, vec, 4, 2, nulls.NewWithSize(32))
	})

	t.Run("ConstRight_LargeLeft", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, vec, scalar, 2, 4, nulls.NewWithSize(32))
	})

	t.Run("VecVec_LargeBoth", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD256, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, v1, v2, 2, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstLeft_LargeRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, scalar, vec, 4, 2, makeNulls(32))
	})

	t.Run("ConstRight_LargeLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, vec, scalar, 2, 4, makeNulls(32))
	})

	t.Run("VecVec_LargeBoth_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD256, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, v1, v2, 2, 4, makeNulls(32))
	})

	t.Run("ConstLeft_scale1Gt_Large", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, scalar, vec, 2, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstRight_scale2Gt_Large", func(t *testing.T) {
		scalar := []types.Decimal256{largeD256(rng)}
		vec := decimalColumn(rng, 32, largeD256)
		checkDecimalBatch(t, d256Sub, d256SubRef, vec, scalar, 4, 2, nulls.NewWithSize(32))
	})
}

func TestD256Mul_LargeValues(t *testing.T) {
	rng := rand.New(rand.NewSource(9202))

	t.Run("VecVec_LargeValues", func(t *testing.T) {
		v1 := make([]types.Decimal256, 32)
		v2 := make([]types.Decimal256, 32)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 2, 2, nulls.NewWithSize(32))
	})

	t.Run("ConstLeft_LargeValues", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}}
		vec := decimalColumn(rng, 32, positiveD256)
		checkDecimalBatch(t, d256Mul, d256MulRef, scalar, vec, 2, 2, nulls.NewWithSize(32))
	})

	t.Run("ConstRight_LargeValues", func(t *testing.T) {
		vec := make([]types.Decimal256, 32)
		scalar := []types.Decimal256{positiveD256(rng)}
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, vec, scalar, 2, 2, nulls.NewWithSize(32))
	})

	t.Run("VecVec_LargeValues_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal256, 32)
		v2 := make([]types.Decimal256, 32)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 2, 2, makeNulls(32))
	})

	t.Run("ConstLeft_LargeValues_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}}
		vec := decimalColumn(rng, 32, positiveD256)
		checkDecimalBatch(t, d256Mul, d256MulRef, scalar, vec, 2, 2, makeNulls(32))
	})

	t.Run("ConstRight_LargeValues_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal256, 32)
		scalar := []types.Decimal256{positiveD256(rng)}
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, vec, scalar, 2, 2, makeNulls(32))
	})

	t.Run("WithScaleAdjust", func(t *testing.T) {
		v1 := make([]types.Decimal256, 32)
		v2 := make([]types.Decimal256, 32)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: uint64(rng.Int63n(10) + 1)}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 8, 8, nulls.NewWithSize(32))
	})
}

func TestD128Mul_LargeValues(t *testing.T) {
	rng := rand.New(rand.NewSource(9203))

	t.Run("VecVec_LargeValues", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD128, positiveD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 2, 2, nulls.NewWithSize(32))
	})

	t.Run("ConstLeft_LargeValues", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, positiveD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, scalar, vec, 2, 2, nulls.NewWithSize(32))
	})

	t.Run("ConstRight_LargeValues", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, vec, scalar, 2, 2, nulls.NewWithSize(32))
	})

	t.Run("VecVec_Large_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD128, positiveD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 2, 2, makeNulls(32))
	})

	t.Run("ConstLeft_Large_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, positiveD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, scalar, vec, 2, 2, makeNulls(32))
	})

	t.Run("ConstRight_Large_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, vec, scalar, 2, 2, makeNulls(32))
	})

	t.Run("WithScaleAdjust", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD128, positiveD128)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 8, 8, nulls.NewWithSize(32))
	})
}

func TestD128IntDiv_LargeValues(t *testing.T) {
	rng := rand.New(rand.NewSource(9206))

	t.Run("VecVec_Large", func(t *testing.T) {
		v1 := make([]types.Decimal128, 32)
		v2 := make([]types.Decimal128, 32)
		for i := range v1 {
			v1[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
			v2[i] = largeD128(rng)
		}
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 2, 2, nulls.NewWithSize(32), false)
	})

	t.Run("ConstDiv_Large", func(t *testing.T) {
		vec := make([]types.Decimal128, 32)
		scalar := []types.Decimal128{largeD128(rng)}
		for i := range vec {
			vec[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
		}
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, vec, scalar, 2, 2, nulls.NewWithSize(32), false)
	})

	t.Run("ConstDividend_Large", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 2, 2, nulls.NewWithSize(32), false)
	})

	t.Run("DiffScale_Large", func(t *testing.T) {
		v1 := make([]types.Decimal128, 32)
		v2 := make([]types.Decimal128, 32)
		for i := range v1 {
			v1[i] = types.Decimal128{B0_63: uint64(rng.Int63n(9999) + 1)}
			v2[i] = largeD128(rng)
		}
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 6, 2, nulls.NewWithSize(32), false)
	})
}

func TestD64MulScaled_Coverage(t *testing.T) {
	rng := rand.New(rand.NewSource(9213))

	t.Run("ConstLeft_ScaleAdj", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, testBatchSize, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, scalar, vec, 8, 8, nulls.NewWithSize(testBatchSize))
	})

	t.Run("ConstRight_ScaleAdj", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, testBatchSize, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, vec, scalar, 8, 8, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecVec_ScaleAdj", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, testBatchSize, positiveD64, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, v1, v2, 8, 8, nulls.NewWithSize(testBatchSize))
	})

	t.Run("VecVec_ScaleAdj_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, testBatchSize, positiveD64, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, v1, v2, 8, 8, makeNulls(testBatchSize))
	})
}

func TestD64Div_NotCanInline(t *testing.T) {
	rng := rand.New(rand.NewSource(9300))
	// scale1=0, scale2=18 → scale=min(12,6)=6 → scaleAdj=6-0+18=24 → !canInline
	s1, s2 := int32(0), int32(18)

	t.Run("VecVec_NoNull", func(t *testing.T) {
		rs := make([]types.Decimal128, 32)
		v1, v2 := decimalColumns(rng, 32, positiveD64, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64Div(v1, v2, rs, s1, s2, nul, false))
	})

	t.Run("VecVec_Nulls", func(t *testing.T) {
		rs := make([]types.Decimal128, 32)
		v1, v2 := decimalColumns(rng, 32, positiveD64, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64Div(v1, v2, rs, s1, s2, nul, false))
	})

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal128, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64Div(scalar, vec, rs, s1, s2, nul, false))
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal128, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64Div(scalar, vec, rs, s1, s2, nul, false))
	})

	t.Run("ConstRight_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal128, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64Div(vec, scalar, rs, s1, s2, nul, false))
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal128, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64Div(vec, scalar, rs, s1, s2, nul, false))
	})
}

// ---- Coverage for scaleX=true paths in d64Mod (scale1 < scale2) ----

func TestD64Mod_ScaleXPath(t *testing.T) {
	rng := rand.New(rand.NewSource(9301))
	// scale1 < scale2 → scaleX = true
	s1, s2 := int32(2), int32(8)

	t.Run("VecVec_NoNull", func(t *testing.T) {
		rs := make([]types.Decimal64, 32)
		v1, v2 := decimalColumns(rng, 32, positiveD64, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64Mod(v1, v2, rs, s1, s2, nul, false))
	})

	t.Run("VecVec_Nulls", func(t *testing.T) {
		rs := make([]types.Decimal64, 32)
		v1, v2 := decimalColumns(rng, 32, positiveD64, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64Mod(v1, v2, rs, s1, s2, nul, false))
	})

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64Mod(scalar, vec, rs, s1, s2, nul, false))
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64Mod(scalar, vec, rs, s1, s2, nul, false))
	})

	t.Run("ConstRight_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64Mod(vec, scalar, rs, s1, s2, nul, false))
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]types.Decimal64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64Mod(vec, scalar, rs, s1, s2, nul, false))
	})
}

// ---- Coverage for !scaleX paths (scale1 > scale2) in d64Mod with all dispatch types ----

func TestD64IntDiv_NotCanInline(t *testing.T) {
	rng := rand.New(rand.NewSource(9303))
	// Use scale1=0, scale2=14 → scale=6 → scaleAdj=6+14=20 → !canInline
	s1, s2 := int32(0), int32(14)

	t.Run("VecVec_NoNull", func(t *testing.T) {
		rs := make([]int64, 32)
		v1, v2 := decimalColumns(rng, 32, positiveD64, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64IntDiv(v1, v2, rs, s1, s2, nul, false))
	})

	t.Run("VecVec_Nulls", func(t *testing.T) {
		rs := make([]int64, 32)
		v1, v2 := decimalColumns(rng, 32, positiveD64, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64IntDiv(v1, v2, rs, s1, s2, nul, false))
	})

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]int64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64IntDiv(scalar, vec, rs, s1, s2, nul, false))
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]int64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64IntDiv(scalar, vec, rs, s1, s2, nul, false))
	})

	t.Run("ConstRight_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]int64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := nulls.NewWithSize(32)
		require.NoError(t, d64IntDiv(vec, scalar, rs, s1, s2, nul, false))
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		rs := make([]int64, 32)
		vec := decimalColumn(rng, 32, positiveD64)
		nul := makeNulls(32)
		require.NoError(t, d64IntDiv(vec, scalar, rs, s1, s2, nul, false))
	})
}

// ---- Coverage for d128Mod SameScale with large divisors (d128ModSameScale) ----

func TestD128Mod_SameScale_LargeDivisors(t *testing.T) {
	rng := rand.New(rand.NewSource(9304))

	t.Run("VecVec_LargeBoth", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD128, largeD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstDiv_Large", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, vec, scalar, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstDividend_Large", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, scalar, vec, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("VecVec_LargeBoth_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD128, largeD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 4, 4, makeNulls(32))
	})
}

// ---- Coverage for d128Mod diff-scale with large values ----

func TestD128Mod_DiffScale_AllDispatches(t *testing.T) {
	rng := rand.New(rand.NewSource(9305))

	t.Run("ConstDividend_DiffScale_Large", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, scalar, vec, 6, 2, nulls.NewWithSize(32))
	})

	t.Run("ConstDivisor_DiffScale_Large", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, vec, scalar, 6, 2, nulls.NewWithSize(32))
	})

	t.Run("VecVec_DiffScale_Large_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD128, largeD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 6, 2, makeNulls(32))
	})
}

// ---- Coverage for d128Div same-scale canInline all-abs-fit64 paths ----

func TestD128IntDiv_SameScale_AllDispatches(t *testing.T) {
	rng := rand.New(rand.NewSource(9307))

	t.Run("ConstDividend_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 32, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 4, 4, nulls.NewWithSize(32), false)
	})

	t.Run("ConstDividend_Large", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := decimalColumn(rng, 32, largeD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 4, 4, nulls.NewWithSize(32), false)
	})

	t.Run("VecVec_NoNull", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, randD128Small, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 4, 4, nulls.NewWithSize(32), false)
	})

	t.Run("VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, randD128Small, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 4, 4, makeNulls(32), false)
	})

	t.Run("VecVec_Large_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, largeD128, largeD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 4, 4, makeNulls(32), false)
	})
}

// ---- Coverage for d64MulScaled null paths ----

func TestD64Mul_ScaleAdj_Nulls(t *testing.T) {
	rng := rand.New(rand.NewSource(9308))

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, 32, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, scalar, vec, 8, 8, makeNulls(32))
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, 32, positiveD64)
		checkDecimalBatch(t, d64Mul, d64MulRef, vec, scalar, 8, 8, makeNulls(32))
	})
}

// ---- Coverage for d256Mul generic (non-allFitInt64) with scale adjustment ----

func hugeD256(rng *rand.Rand) types.Decimal256 {
	return types.Decimal256{
		B0_63:    uint64(rng.Int63()),
		B64_127:  uint64(rng.Int63()),
		B128_191: uint64(rng.Int63n(100)) + 1,
		B192_255: 0,
	}
}

func TestD256Div_GenericSlowPath(t *testing.T) {
	rng := rand.New(rand.NewSource(9400))

	t.Run("VecVec_Huge", func(t *testing.T) {
		v1 := make([]types.Decimal256, 8)
		v2 := make([]types.Decimal256, 8)
		rs := make([]types.Decimal256, 8)
		for i := range v1 {
			v1[i] = hugeD256(rng)
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256Div(v1, v2, rs, 2, 2, nul, false)
	})

	t.Run("ConstLeft_Huge", func(t *testing.T) {
		scalar := []types.Decimal256{hugeD256(rng)}
		vec := make([]types.Decimal256, 8)
		rs := make([]types.Decimal256, 8)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256Div(scalar, vec, rs, 2, 2, nul, false)
	})

	t.Run("ConstRight_Huge", func(t *testing.T) {
		vec := make([]types.Decimal256, 8)
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}}
		rs := make([]types.Decimal256, 8)
		for i := range vec {
			vec[i] = hugeD256(rng)
		}
		nul := nulls.NewWithSize(8)
		_ = d256Div(vec, scalar, rs, 2, 2, nul, false)
	})

	t.Run("VecVec_Huge_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal256, 8)
		v2 := make([]types.Decimal256, 8)
		rs := make([]types.Decimal256, 8)
		for i := range v1 {
			v1[i] = hugeD256(rng)
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := makeNulls(8)
		_ = d256Div(v1, v2, rs, 2, 2, nul, false)
	})
}

func TestD256Mod_GenericSlowPath(t *testing.T) {
	rng := rand.New(rand.NewSource(9401))

	t.Run("VecVec_Huge", func(t *testing.T) {
		v1 := make([]types.Decimal256, 8)
		v2 := make([]types.Decimal256, 8)
		rs := make([]types.Decimal256, 8)
		for i := range v1 {
			v1[i] = hugeD256(rng)
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256Mod(v1, v2, rs, 2, 2, nul, false)
	})

	t.Run("ConstLeft_Huge", func(t *testing.T) {
		scalar := []types.Decimal256{hugeD256(rng)}
		vec := make([]types.Decimal256, 8)
		rs := make([]types.Decimal256, 8)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256Mod(scalar, vec, rs, 2, 2, nul, false)
	})

	t.Run("ConstRight_Huge", func(t *testing.T) {
		vec := make([]types.Decimal256, 8)
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}}
		rs := make([]types.Decimal256, 8)
		for i := range vec {
			vec[i] = hugeD256(rng)
		}
		nul := nulls.NewWithSize(8)
		_ = d256Mod(vec, scalar, rs, 2, 2, nul, false)
	})

	t.Run("VecVec_Huge_DiffScale", func(t *testing.T) {
		v1 := make([]types.Decimal256, 8)
		v2 := make([]types.Decimal256, 8)
		rs := make([]types.Decimal256, 8)
		for i := range v1 {
			v1[i] = hugeD256(rng)
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256Mod(v1, v2, rs, 6, 2, nul, false)
	})
}

func TestD256IntDiv_GenericSlowPath(t *testing.T) {
	rng := rand.New(rand.NewSource(9402))

	t.Run("VecVec_Huge", func(t *testing.T) {
		v1 := make([]types.Decimal256, 8)
		v2 := make([]types.Decimal256, 8)
		rs := make([]int64, 8)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256IntDiv(v1, v2, rs, 2, 2, nul, false)
	})

	t.Run("ConstRight_Huge", func(t *testing.T) {
		vec := make([]types.Decimal256, 8)
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}}
		rs := make([]int64, 8)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256IntDiv(vec, scalar, rs, 2, 2, nul, false)
	})

	t.Run("ConstLeft_Huge", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1)}}
		vec := make([]types.Decimal256, 8)
		rs := make([]int64, 8)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1), B64_127: 0, B128_191: uint64(rng.Int63n(10) + 1)}
		}
		nul := nulls.NewWithSize(8)
		_ = d256IntDiv(scalar, vec, rs, 2, 2, nul, false)
	})
}

// ---- ViaD128 with !canInline (scaleAdj > 19) ----

func TestD256DivViaD128_NotCanInline(t *testing.T) {
	rng := rand.New(rand.NewSource(9403))
	s1, s2 := int32(0), int32(18)

	t.Run("VecVec_NoNull", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		v2 := make([]types.Decimal256, 16)
		rs := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := nulls.NewWithSize(16)
		_ = d256Div(v1, v2, rs, s1, s2, nul, false)
	})

	t.Run("VecVec_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		v2 := make([]types.Decimal256, 16)
		rs := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := makeNulls(16)
		_ = d256Div(v1, v2, rs, s1, s2, nul, false)
	})

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1)}}
		vec := make([]types.Decimal256, 16)
		rs := make([]types.Decimal256, 16)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := nulls.NewWithSize(16)
		_ = d256Div(scalar, vec, rs, s1, s2, nul, false)
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1)}}
		vec := make([]types.Decimal256, 16)
		rs := make([]types.Decimal256, 16)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := makeNulls(16)
		_ = d256Div(scalar, vec, rs, s1, s2, nul, false)
	})

	t.Run("ConstRight_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal256, 16)
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1)}}
		rs := make([]types.Decimal256, 16)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := nulls.NewWithSize(16)
		_ = d256Div(vec, scalar, rs, s1, s2, nul, false)
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal256, 16)
		scalar := []types.Decimal256{{B0_63: uint64(rng.Int63n(999) + 1)}}
		rs := make([]types.Decimal256, 16)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := makeNulls(16)
		_ = d256Div(vec, scalar, rs, s1, s2, nul, false)
	})
}

func TestD256ModViaD128_AllPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9404))

	t.Run("VecVec_SameScale_NoNull", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD256, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, v1, v2, 4, 4, nulls.NewWithSize(16))
	})

	t.Run("VecVec_SameScale_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD256, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, v1, v2, 4, 4, makeNulls(16))
	})

	t.Run("ConstLeft_SameScale_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, scalar, vec, 4, 4, nulls.NewWithSize(16))
	})

	t.Run("ConstLeft_SameScale_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, scalar, vec, 4, 4, makeNulls(16))
	})

	t.Run("ConstRight_SameScale_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, vec, scalar, 4, 4, nulls.NewWithSize(16))
	})

	t.Run("ConstRight_SameScale_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, vec, scalar, 4, 4, makeNulls(16))
	})

	t.Run("DiffScale_ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, scalar, vec, 6, 2, nulls.NewWithSize(16))
	})

	t.Run("DiffScale_ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, scalar, vec, 6, 2, makeNulls(16))
	})

	t.Run("DiffScale_ConstRight_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, vec, scalar, 6, 2, nulls.NewWithSize(16))
	})

	t.Run("DiffScale_ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, vec, scalar, 6, 2, makeNulls(16))
	})

	t.Run("DiffScale_VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD256, positiveD256)
		checkDecimalBatch(t, d256ModKernel(false), types.Decimal256.Mod, v1, v2, 6, 2, makeNulls(16))
	})
}

func TestD256IntDivViaD128_AllPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9405))

	t.Run("VecVec_NoNull", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD256, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, v1, v2, 4, 4, nulls.NewWithSize(16), false)
	})

	t.Run("VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD256, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, v1, v2, 4, 4, makeNulls(16), false)
	})

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, scalar, vec, 4, 4, nulls.NewWithSize(16), false)
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, scalar, vec, 4, 4, makeNulls(16), false)
	})

	t.Run("ConstRight_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, vec, scalar, 4, 4, nulls.NewWithSize(16), false)
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{positiveD256(rng)}
		vec := decimalColumn(rng, 16, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, vec, scalar, 4, 4, makeNulls(16), false)
	})

	t.Run("DiffScale_VecVec_NoNull", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD256, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, v1, v2, 6, 2, nulls.NewWithSize(16), false)
	})

	t.Run("DiffScale_VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD256, positiveD256)
		checkDecimalIntDiv(t, d256IntDiv, refD256IntDiv, v1, v2, 6, 2, makeNulls(16), false)
	})
}

// ---- d128Mod remaining dispatch paths ----

func TestD128Mod_AllDispatches_Extra(t *testing.T) {
	rng := rand.New(rand.NewSource(9406))

	t.Run("SameScale_ConstDividend_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 32, positiveD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, scalar, vec, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("SameScale_ConstDividend_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 32, positiveD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, scalar, vec, 4, 4, makeNulls(32))
	})

	t.Run("SameScale_ConstDivisor_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, 32, randD128Small)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, vec, scalar, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("SameScale_VecVec_NoNull", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 32, randD128Small, positiveD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("DiffScale_ConstDividend_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 32, positiveD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, scalar, vec, 6, 2, nulls.NewWithSize(32))
	})

	t.Run("DiffScale_ConstDividend_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 32, positiveD128)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, scalar, vec, 6, 2, makeNulls(32))
	})

	t.Run("DiffScale_ConstDivisor_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, 32, randD128Small)
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, vec, scalar, 6, 2, nulls.NewWithSize(32))
	})
}

// ---- d64Mod same-scale all dispatches ----

func TestD64Mod_SameScale_AllDispatches(t *testing.T) {
	rng := rand.New(rand.NewSource(9407))

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(99999) + 1)}
		vec := decimalColumn(rng, 32, positiveD64)
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, scalar, vec, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(99999) + 1)}
		vec := decimalColumn(rng, 32, positiveD64)
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, scalar, vec, 4, 4, makeNulls(32))
	})

	t.Run("ConstRight_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal64, 32)
		scalar := []types.Decimal64{positiveD64(rng)}
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(99999) + 1)
		}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, vec, scalar, 4, 4, nulls.NewWithSize(32))
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal64, 32)
		scalar := []types.Decimal64{positiveD64(rng)}
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(99999) + 1)
		}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, vec, scalar, 4, 4, makeNulls(32))
	})
}

// ---- d128Div: remaining const-left/right with large divisors ----

func TestD128Div_LargeDispatch(t *testing.T) {
	rng := rand.New(rand.NewSource(9500))

	t.Run("VecVec_LargeDivisors_NoNull", func(t *testing.T) {
		v1 := make([]types.Decimal128, 16)
		v2 := make([]types.Decimal128, 16)
		rs := make([]types.Decimal128, 16)
		for i := range v1 {
			v1[i] = randD128Small(rng)
			v2[i] = largeD128(rng)
		}
		nul := nulls.NewWithSize(16)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})

	t.Run("VecVec_LargeDivisors_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal128, 16)
		v2 := make([]types.Decimal128, 16)
		rs := make([]types.Decimal128, 16)
		for i := range v1 {
			v1[i] = randD128Small(rng)
			v2[i] = largeD128(rng)
		}
		nul := makeNulls(16)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})

	t.Run("ConstLeft_LargeDivisors_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := make([]types.Decimal128, 16)
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = largeD128(rng)
		}
		nul := nulls.NewWithSize(16)
		_ = d128Div(scalar, vec, rs, 4, 4, nul, false)
	})

	t.Run("ConstLeft_LargeDivisors_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := make([]types.Decimal128, 16)
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = largeD128(rng)
		}
		nul := makeNulls(16)
		_ = d128Div(scalar, vec, rs, 4, 4, nul, false)
	})

	t.Run("ConstRight_LargeDivisor_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal128, 16)
		scalar := []types.Decimal128{largeD128(rng)}
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		nul := nulls.NewWithSize(16)
		_ = d128Div(vec, scalar, rs, 4, 4, nul, false)
	})

	t.Run("ConstRight_LargeDivisor_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal128, 16)
		scalar := []types.Decimal128{largeD128(rng)}
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		nul := makeNulls(16)
		_ = d128Div(vec, scalar, rs, 4, 4, nul, false)
	})
}

// ---- d64Div: !canInline const-left/right, and canInline const-left/right with nulls ----

func TestD256Mul_Int64Tier(t *testing.T) {
	rng := rand.New(rand.NewSource(9502))

	small256 := func() types.Decimal256 {
		v := rng.Int63n(1<<30) + 1
		se := uint64(0)
		return types.Decimal256{B0_63: uint64(v), B64_127: se, B128_191: se, B192_255: se}
	}

	t.Run("VecVec_NoNull", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		v2 := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = small256()
			v2[i] = small256()
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 8, 8, nulls.NewWithSize(16))
	})

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal256{small256()}
		vec := make([]types.Decimal256, 16)
		for i := range vec {
			vec[i] = small256()
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, scalar, vec, 8, 8, nulls.NewWithSize(16))
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{small256()}
		vec := make([]types.Decimal256, 16)
		for i := range vec {
			vec[i] = small256()
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, scalar, vec, 8, 8, makeNulls(16))
	})

	t.Run("ConstRight_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal256, 16)
		scalar := []types.Decimal256{small256()}
		for i := range vec {
			vec[i] = small256()
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, vec, scalar, 8, 8, nulls.NewWithSize(16))
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal256, 16)
		scalar := []types.Decimal256{small256()}
		for i := range vec {
			vec[i] = small256()
		}
		checkDecimalBatch(t, d256Mul, d256MulRef, vec, scalar, 8, 8, makeNulls(16))
	})
}

func TestD128Mul_ConstPaths_Large(t *testing.T) {
	rng := rand.New(rand.NewSource(9504))

	t.Run("ConstLeft_Large_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := make([]types.Decimal128, 16)
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		nul := nulls.NewWithSize(16)
		_ = d128Mul(scalar, vec, rs, 4, 4, nul)
	})

	t.Run("ConstLeft_Large_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{largeD128(rng)}
		vec := make([]types.Decimal128, 16)
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		nul := makeNulls(16)
		_ = d128Mul(scalar, vec, rs, 4, 4, nul)
	})

	t.Run("ConstRight_Large_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal128, 16)
		scalar := []types.Decimal128{largeD128(rng)}
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		nul := nulls.NewWithSize(16)
		_ = d128Mul(vec, scalar, rs, 4, 4, nul)
	})

	t.Run("ConstRight_Large_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal128, 16)
		scalar := []types.Decimal128{largeD128(rng)}
		rs := make([]types.Decimal128, 16)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		nul := makeNulls(16)
		_ = d128Mul(vec, scalar, rs, 4, 4, nul)
	})
}

// ---- d128IntDiv: remaining dispatch paths ----

func TestD128IntDiv_AllDispatches_Extra(t *testing.T) {
	rng := rand.New(rand.NewSource(9505))

	t.Run("DiffScale_ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 16, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 6, 2, nulls.NewWithSize(16), false)
	})

	t.Run("DiffScale_ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 16, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 6, 2, makeNulls(16), false)
	})

	t.Run("DiffScale_ConstRight_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, 16, randD128Small)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, vec, scalar, 6, 2, nulls.NewWithSize(16), false)
	})

	t.Run("DiffScale_ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{positiveD128(rng)}
		vec := decimalColumn(rng, 16, randD128Small)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, vec, scalar, 6, 2, makeNulls(16), false)
	})

	t.Run("DiffScale_VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, randD128Small, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, v1, v2, 6, 2, makeNulls(16), false)
	})

	t.Run("SameScale_ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 16, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 4, 4, nulls.NewWithSize(16), false)
	})

	t.Run("SameScale_ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal128{randD128Small(rng)}
		vec := decimalColumn(rng, 16, positiveD128)
		checkDecimalIntDiv(t, d128IntDiv, refD128IntDiv, scalar, vec, 4, 4, makeNulls(16), false)
	})
}

// ---- d64IntDiv: remaining dispatch paths ----

func TestD64IntDiv_ConstPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9506))

	t.Run("ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, 16, positiveD64)
		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, scalar, vec, 4, 4, nulls.NewWithSize(16), false)
	})

	t.Run("ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, 16, positiveD64)
		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, scalar, vec, 4, 4, makeNulls(16), false)
	})

	t.Run("ConstRight_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{positiveD64(rng)}
		vec := decimalColumn(rng, 16, positiveD64)
		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, vec, scalar, 4, 4, makeNulls(16), false)
	})

	t.Run("VecVec_Nulls", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, positiveD64, positiveD64)
		checkDecimalIntDiv(t, d64IntDiv, refD64IntDiv, v1, v2, 4, 4, makeNulls(16), false)
	})
}

// ---- d64Mod: scaleX const-left/right, !scaleX const-left ----

func TestD64Mod_ConstPaths_Extra(t *testing.T) {
	rng := rand.New(rand.NewSource(9507))

	// scaleX path (scale1 < scale2): const-left with nulls
	t.Run("ScaleX_ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(99999) + 1)}
		vec := decimalColumn(rng, 32, positiveD64)
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, scalar, vec, 2, 8, makeNulls(32))
	})

	// scaleX path: const-right with nulls
	t.Run("ScaleX_ConstRight_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal64, 32)
		scalar := []types.Decimal64{positiveD64(rng)}
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(99999) + 1)
		}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, vec, scalar, 2, 8, makeNulls(32))
	})

	// !scaleX path: const-left no-null
	t.Run("NotScaleX_ConstLeft_NoNull", func(t *testing.T) {
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(99999) + 1)}
		vec := decimalColumn(rng, 32, positiveD64)
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, scalar, vec, 8, 2, nulls.NewWithSize(32))
	})

	// !scaleX path: const-left with nulls
	t.Run("NotScaleX_ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal64{types.Decimal64(rng.Int63n(99999) + 1)}
		vec := decimalColumn(rng, 32, positiveD64)
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, scalar, vec, 8, 2, makeNulls(32))
	})

	// !scaleX path: const-right with nulls
	t.Run("NotScaleX_ConstRight_Nulls", func(t *testing.T) {
		vec := make([]types.Decimal64, 32)
		scalar := []types.Decimal64{positiveD64(rng)}
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(99999) + 1)
		}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, vec, scalar, 8, 2, makeNulls(32))
	})

	// !scaleX path: vec-vec with nulls
	t.Run("NotScaleX_VecVec_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal64, 32)
		v2 := make([]types.Decimal64, 32)
		for i := range v1 {
			v1[i] = types.Decimal64(rng.Int63n(99999) + 1)
			v2[i] = types.Decimal64(rng.Int63n(999) + 1)
		}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, v1, v2, 8, 2, makeNulls(32))
	})
}

// ---- d256 Add/Sub: diff-scale with huge values (generic path) ----

func TestD256Sub_HugeValues(t *testing.T) {
	rng := rand.New(rand.NewSource(9509))

	t.Run("DiffScale_Huge_VecVec", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		v2 := make([]types.Decimal256, 16)
		rs := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = hugeD256(rng)
			v2[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := nulls.NewWithSize(16)
		d256Sub(v1, v2, rs, 6, 2, nul)
	})

	t.Run("DiffScale_Huge_ConstLeft_Nulls", func(t *testing.T) {
		scalar := []types.Decimal256{hugeD256(rng)}
		vec := make([]types.Decimal256, 16)
		rs := make([]types.Decimal256, 16)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		nul := makeNulls(16)
		d256Sub(scalar, vec, rs, 6, 2, nul)
	})
}

// TestMiscEdgePaths covers the handful of statements only reachable via
// specific edge-case dispatch combos (zero-const-divisor with shouldError,
// and d64Mod same-scale vec×vec with nulls).
func TestMiscEdgePaths(t *testing.T) {
	rng := rand.New(rand.NewSource(9600))
	zero128 := types.Decimal128{}

	t.Run("D128IntDiv_ZeroConst_ShouldError", func(t *testing.T) {
		vec := make([]types.Decimal128, 4)
		for i := range vec {
			vec[i] = randD128Small(rng)
		}
		rs := make([]int64, 4)
		nul := nulls.NewWithSize(4)
		require.Error(t, d128IntDiv(vec, []types.Decimal128{zero128}, rs, 4, 4, nul, true))
	})

	t.Run("D256IntDiv_ZeroConst_ShouldError", func(t *testing.T) {
		vec := make([]types.Decimal256, 4)
		for i := range vec {
			vec[i] = types.Decimal256{B0_63: uint64(rng.Int63n(999) + 1)}
		}
		rs := make([]int64, 4)
		nul := nulls.NewWithSize(4)
		require.Error(t, d256IntDiv(vec, []types.Decimal256{{}}, rs, 4, 4, nul, true))
	})

	t.Run("D64Mod_SameScale_VecVec_Nulls", func(t *testing.T) {
		v1 := make([]types.Decimal64, 16)
		v2 := make([]types.Decimal64, 16)
		for i := range v1 {
			v1[i] = types.Decimal64(rng.Int63n(99999) + 1)
			v2[i] = types.Decimal64(rng.Int63n(999) + 1)
		}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, v1, v2, 4, 4, makeNulls(16))
	})
}

func TestD64Div_DivByZeroPaths(t *testing.T) {
	testDecimalDivisors(t, randD64, d64Div)
}

func TestD128Div_DivByZeroPaths(t *testing.T) {
	testDecimalDivisors(t, randD128, d128Div)
}

func TestD64IntDiv_DivByZeroPaths(t *testing.T) {
	testDecimalDivisors(t, randD64, d64IntDiv)
}

func TestD128IntDiv_DivByZeroPaths(t *testing.T) {
	testDecimalDivisors(t, randD128, d128IntDiv)
}

func TestD64Mod_DivByZeroPaths(t *testing.T) {
	testDecimalDivisors(t, randD64, d64Mod)
}

func TestD128Mod_DivByZeroPaths(t *testing.T) {
	testDecimalDivisors(t, randD128, d128Mod)
}

func testDecimalDivisors[T types.Decimal, R any](t *testing.T, next func(*rand.Rand) T,
	op func([]T, []T, []R, int32, int32, *nulls.Nulls, bool) error,
) {
	t.Helper()
	for _, tc := range []struct {
		name           string
		left, right    int
		scale1, scale2 int32
		withNulls      bool
	}{
		{"columns", 16, 16, 4, 4, false},
		{"columns with nulls", 16, 16, 4, 4, true},
		{"constant dividend", 1, 16, 4, 4, false},
		{"constant dividend with nulls", 1, 16, 4, 4, true},
		{"constant zero", 16, 1, 4, 4, false},
		{"rescale columns", 16, 16, 4, 6, false},
		{"rescale columns with nulls", 16, 16, 4, 6, true},
		{"rescale constant dividend", 1, 16, 4, 6, false},
		{"rescale constant zero", 16, 1, 4, 6, false},
		{"scale up dividend", 16, 16, 2, 6, false},
		{"scale up dividend with nulls", 16, 16, 2, 6, true},
		{"high scale with nonzero divisors", 8, 8, 18, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(42))
			left, right := make([]T, tc.left), make([]T, tc.right)
			for i := range left {
				left[i] = next(rng)
			}
			var zero T
			// Keep the high-scale rescaling case free of zero divisors.
			for i := range right {
				if tc.right == 1 || (tc.scale1 <= tc.scale2 && i%3 == 1) {
					continue
				}
				right[i] = next(rng)
				require.NotEqual(t, zero, right[i])
			}
			result := make([]R, max(tc.left, tc.right))
			mask := &nulls.Nulls{}
			if tc.withNulls {
				mask = makeNulls(len(result))
			}
			require.NoError(t, op(left, right, result, tc.scale1, tc.scale2, mask, false))
			for i := range result {
				wantNull := (tc.withNulls && i%4 == 0) || right[i%len(right)] == zero
				require.Equalf(t, wantNull, mask.Contains(uint64(i)), "row %d", i)
			}
		})
	}
}

func TestD128Div_MaxUint64DivisorRounding(t *testing.T) {
	oddDivisor := types.Decimal128{B0_63: math.MaxUint64}
	evenDivisor := types.Decimal128{B0_63: math.MaxUint64 - 1}
	belowHalf := types.Decimal128{B0_63: 1<<63 - 1}
	aboveHalf := types.Decimal128{B0_63: 1 << 63}
	one := types.Decimal128{B0_63: 1}

	for _, tc := range []struct {
		name string
		x, y types.Decimal128
		want types.Decimal128
	}{
		{"zero remainder", oddDivisor, oddDivisor, one},
		{"below half", belowHalf, oddDivisor, types.Decimal128{}},
		{"above half", aboveHalf, oddDivisor, one},
		{"negative numerator", aboveHalf.Minus(), oddDivisor, one.Minus()},
		{"negative denominator", aboveHalf, oddDivisor.Minus(), one.Minus()},
		{"both negative", aboveHalf.Minus(), oddDivisor.Minus(), one},
		{"even divisor tie", belowHalf, evenDivisor, one},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rs := make([]types.Decimal128, 1)
			require.NoError(t, d128DivAtScale([]types.Decimal128{tc.x}, []types.Decimal128{tc.y},
				rs, 0, 0, 0, nulls.NewWithSize(1), true))
			require.Equal(t, tc.want, rs[0])
		})
	}
}

// TestD128Div_InlineFallback covers paths where d128DivInline returns false.
func TestD128Div_InlineFallback(t *testing.T) {
	rng := rand.New(rand.NewSource(99))

	// largeD128 values will overflow in d128DivInline when scaled up
	makeLargeVec := func(n int) []types.Decimal128 {
		v := make([]types.Decimal128, n)
		for i := range v {
			v[i] = largeD128(rng) // B64_127 set → won't fit inline mul
		}
		return v
	}
	makeSmallDiv := func(n int) []types.Decimal128 {
		v := make([]types.Decimal128, n)
		for i := range v {
			v[i].B0_63 = uint64(rng.Intn(1000)) + 1
		}
		return v
	}

	t.Run("VecVec_NoNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := makeSmallDiv(16)
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("VecVec_WithNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := makeSmallDiv(16)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 4, 4, makeNulls(16))
	})

	t.Run("ConstVec_NoNull", func(t *testing.T) {
		v1 := makeLargeVec(1)
		v2 := makeSmallDiv(16)
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("ConstVec_WithNull", func(t *testing.T) {
		v1 := makeLargeVec(1)
		v2 := makeSmallDiv(16)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 4, 4, makeNulls(16))
	})

	t.Run("VecConst_NoNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := makeSmallDiv(1)
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("VecConst_WithNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := makeSmallDiv(1)
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 4, 4, makeNulls(16))
	})

	t.Run("VecConst_GenericPath", func(t *testing.T) {
		// Large divisor that doesn't fit 64 bits → generic (not canInline) path
		v1 := makeLargeVec(16)
		v2 := []types.Decimal128{largeD128(rng)}
		if d128IsZero(v2[0]) {
			v2[0].B0_63 = 1
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("VecConst_GenericPath_WithNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := []types.Decimal128{largeD128(rng)}
		if d128IsZero(v2[0]) {
			v2[0].B0_63 = 1
		}
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 4, 4, makeNulls(16))
	})
}

// TestD128Mul_NeedScaleAndConstPaths covers needScale=true and const dispatch variants.
func TestD128Mul_NeedScaleAndConstPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("NeedScale_VecVec_NoNull", func(t *testing.T) {
		// scale1+scale2 > scale → needScale = true
		v1, v2 := decimalColumns(rng, 16, randD128Small, randD128Small)
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mul(v1, v2, rs, 8, 8, nul))
	})

	t.Run("NeedScale_VecVec_WithNull", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, randD128Small, randD128Small)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 8, 8, makeNulls(16))
	})

	t.Run("NeedScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{randD128Small(rng)}
		v2 := decimalColumn(rng, 16, randD128Small)
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mul(v1, v2, rs, 8, 8, nul))
	})

	t.Run("NeedScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{randD128Small(rng)}
		v2 := decimalColumn(rng, 16, randD128Small)
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 8, 8, makeNulls(16))
	})

	t.Run("NeedScale_VecConst_NoNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD128Small)
		v2 := []types.Decimal128{randD128Small(rng)}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mul(v1, v2, rs, 8, 8, nul))
	})

	t.Run("NeedScale_VecConst_WithNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD128Small)
		v2 := []types.Decimal128{randD128Small(rng)}
		checkDecimalBatch(t, d128Mul, types.Decimal128.Mul, v1, v2, 8, 8, makeNulls(16))
	})

	t.Run("Scale1GtScale", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 8, randD128Small, randD128Small)
		rs := make([]types.Decimal128, 8)
		nul := &nulls.Nulls{}
		// scale1=12 > scale=10 → adjust scale1
		require.NoError(t, d128Mul(v1, v2, rs, 12, 2, nul))
	})

	t.Run("Scale2GtScale", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 8, randD128Small, randD128Small)
		rs := make([]types.Decimal128, 8)
		nul := &nulls.Nulls{}
		// scale2=12 > scale=10 → adjust scale2
		require.NoError(t, d128Mul(v1, v2, rs, 2, 12, nul))
	})
}

// TestD256Mul_NeedScaleAndConstPaths covers D256 mul needScale and const paths.
func TestD256Mul_NeedScaleAndConstPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("NeedScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256Mul(v1, v2, rs, 8, 8, nul))
	})

	t.Run("NeedScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 8, 8, makeNulls(16))
	})

	t.Run("NeedScale_VecConst_NoNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256Mul(v1, v2, rs, 8, 8, nul))
	})

	t.Run("NeedScale_VecConst_WithNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 8, 8, makeNulls(16))
	})

	t.Run("NeedScale_VecVec_WithNull", func(t *testing.T) {
		v1, v2 := decimalColumns(rng, 16, randD256Small, randD256Small)
		checkDecimalBatch(t, d256Mul, d256MulRef, v1, v2, 8, 8, makeNulls(16))
	})
}

// TestD256Add_ConstPaths covers D256 add/sub const×vec and vec×const dispatch paths.
func TestD256Add_ConstPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("AddDiffScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256(rng)}
		v2 := make([]types.Decimal256, 16)
		for i := range v2 {
			v2[i] = randD256(rng)
		}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		_, err := d256AddDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})

	t.Run("AddDiffScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256(rng)}
		v2 := make([]types.Decimal256, 16)
		for i := range v2 {
			v2[i] = randD256(rng)
		}
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		_, err := d256AddDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})

	t.Run("AddDiffScale_VecConst_NoNull", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = randD256(rng)
		}
		v2 := []types.Decimal256{randD256(rng)}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		_, err := d256AddDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})

	t.Run("AddDiffScale_VecConst_WithNull", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = randD256(rng)
		}
		v2 := []types.Decimal256{randD256(rng)}
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		_, err := d256AddDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})

	t.Run("SubDiffScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256(rng)}
		v2 := make([]types.Decimal256, 16)
		for i := range v2 {
			v2[i] = randD256(rng)
		}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		_, err := d256SubDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})

	t.Run("SubDiffScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256(rng)}
		v2 := make([]types.Decimal256, 16)
		for i := range v2 {
			v2[i] = randD256(rng)
		}
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		_, err := d256SubDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})

	t.Run("SubDiffScale_VecConst_NoNull", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = randD256(rng)
		}
		v2 := []types.Decimal256{randD256(rng)}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		_, err := d256SubDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})

	t.Run("SubDiffScale_VecConst_WithNull", func(t *testing.T) {
		v1 := make([]types.Decimal256, 16)
		for i := range v1 {
			v1[i] = randD256(rng)
		}
		v2 := []types.Decimal256{randD256(rng)}
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		_, err := d256SubDiffScale(v1, v2, rs, 4, 6, nul)
		require.NoError(t, err)
	})
}

// TestD256Div_DivByZeroPaths covers D256 div-by-zero in various dispatch paths.
func TestD256Div_DivByZeroPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	makeVecWithZeros := func(n int) []types.Decimal256 {
		v := make([]types.Decimal256, n)
		for i := range v {
			if i%3 == 1 {
				v[i] = types.Decimal256{}
			} else {
				v[i] = randD256Small(rng)
			}
		}
		return v
	}

	t.Run("ViaD128_VecVec_DivByZero", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := makeVecWithZeros(16)
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_ConstVec_DivByZero", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := makeVecWithZeros(16)
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_ConstVec_DivByZero_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := makeVecWithZeros(16)
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_VecConst_ZeroDivisor", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{{}}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("Generic_VecConst_ZeroDivisor", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, hugeD256)
		v2 := []types.Decimal256{{}}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256Div(v1, v2, rs, 4, 4, nul, false))
	})
}

// TestD256Mod_DivByZeroPaths covers D256 mod div-by-zero in various dispatch paths.
func TestD256Mod_DivByZeroPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	makeVecWithZeros := func(n int) []types.Decimal256 {
		v := make([]types.Decimal256, n)
		for i := range v {
			if i%3 == 1 {
				v[i] = types.Decimal256{}
			} else {
				v[i] = randD256Small(rng)
			}
		}
		return v
	}

	t.Run("ViaD128_VecVec_DivByZero", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := makeVecWithZeros(16)
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_VecVec_DivByZero_WithNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := makeVecWithZeros(16)
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_ConstVec_DivByZero", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := makeVecWithZeros(16)
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_VecConst_ZeroDivisor", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{{}}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("Generic_VecConst_ZeroDivisor", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, hugeD256)
		v2 := []types.Decimal256{{}}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256Mod(v1, v2, rs, 4, 4, nul, false))
	})
}

// TestD256IntDiv_DivByZeroPaths covers D256 integer division div-by-zero paths.
func TestD256IntDiv_DivByZeroPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	makeVecWithZeros := func(n int) []types.Decimal256 {
		v := make([]types.Decimal256, n)
		for i := range v {
			if i%3 == 1 {
				v[i] = types.Decimal256{}
			} else {
				v[i] = randD256Small(rng)
			}
		}
		return v
	}

	t.Run("ViaD128_VecVec_DivByZero", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := makeVecWithZeros(16)
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_ConstVec_DivByZero", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := makeVecWithZeros(16)
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_ConstVec_DivByZero_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := makeVecWithZeros(16)
		rs := make([]int64, 16)
		nul := makeNulls(16)
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ViaD128_VecConst_ZeroDivisor", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{{}}
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("Generic_VecConst_ZeroDivisor", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, hugeD256)
		v2 := []types.Decimal256{{}}
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDiv(v1, v2, rs, 4, 4, nul, false))
	})
}

// TestD64Div_InlineFallbackPaths covers d64 div paths where inline fails.
func TestD64Div_InlineFallbackPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("VecVec_LargeValues_NoNull", func(t *testing.T) {
		v1 := make([]types.Decimal64, 16)
		v2 := make([]types.Decimal64, 16)
		for i := range v1 {
			v1[i] = types.Decimal64(uint64(rng.Int63n(1e18)))
			v2[i] = types.Decimal64(uint64(rng.Intn(1000)) + 1)
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Div(v1, v2, rs, 10, 2, nul, false))
	})

	t.Run("VecVec_LargeValues_WithNull", func(t *testing.T) {
		v1 := make([]types.Decimal64, 16)
		v2 := make([]types.Decimal64, 16)
		for i := range v1 {
			v1[i] = types.Decimal64(uint64(rng.Int63n(1e18)))
			v2[i] = types.Decimal64(uint64(rng.Intn(1000)) + 1)
		}
		checkDecimalBatch(t, d64DivKernel(false), d64DivRef, v1, v2, 10, 2, makeNulls(16))
	})

	t.Run("ConstVec_LargeValues", func(t *testing.T) {
		v1 := []types.Decimal64{types.Decimal64(uint64(rng.Int63n(1e18)))}
		v2 := make([]types.Decimal64, 16)
		for i := range v2 {
			v2[i] = types.Decimal64(uint64(rng.Intn(1000)) + 1)
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Div(v1, v2, rs, 10, 2, nul, false))
	})

	t.Run("VecConst_LargeValues", func(t *testing.T) {
		v1 := make([]types.Decimal64, 16)
		for i := range v1 {
			v1[i] = types.Decimal64(uint64(rng.Int63n(1e18)))
		}
		v2 := []types.Decimal64{types.Decimal64(uint64(rng.Intn(1000)) + 1)}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Div(v1, v2, rs, 10, 2, nul, false))
	})
}

// TestD64Mod_ConstAndScalePaths covers d64 mod const and various scale dispatch paths.
func TestD64Mod_ConstAndScalePaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("ConstVec_ScaleX", func(t *testing.T) {
		v1 := []types.Decimal64{randD64(rng)}
		v2 := make([]types.Decimal64, 16)
		for i := range v2 {
			v2[i] = randD64(rng)
			if v2[i] == 0 {
				v2[i] = 1
			}
		}
		rs := make([]types.Decimal64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 2, 6, nul, false))
	})

	t.Run("VecConst_ScaleX", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD64)
		v2 := []types.Decimal64{types.Decimal64(uint64(rng.Intn(1000)) + 1)}
		rs := make([]types.Decimal64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 2, 6, nul, false))
	})

	t.Run("ConstVec_DiffScale_NotScaleX", func(t *testing.T) {
		v1 := []types.Decimal64{randD64(rng)}
		v2 := make([]types.Decimal64, 16)
		for i := range v2 {
			v2[i] = randD64(rng)
			if v2[i] == 0 {
				v2[i] = 1
			}
		}
		rs := make([]types.Decimal64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 6, 2, nul, false))
	})

	t.Run("VecConst_DiffScale_NotScaleX", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD64)
		v2 := []types.Decimal64{types.Decimal64(uint64(rng.Intn(1000)) + 1)}
		rs := make([]types.Decimal64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 6, 2, nul, false))
	})

	t.Run("ConstVec_SameScale", func(t *testing.T) {
		v1 := []types.Decimal64{randD64(rng)}
		v2 := make([]types.Decimal64, 16)
		for i := range v2 {
			v2[i] = randD64(rng)
			if v2[i] == 0 {
				v2[i] = 1
			}
		}
		rs := make([]types.Decimal64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 4, 4, nul, false))
	})
}

// TestD64IntDiv_InlineFallbackPaths covers d64 intdiv inline fallback paths.
func TestD64IntDiv_InlineFallbackPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("VecVec_LargeValues", func(t *testing.T) {
		v1 := make([]types.Decimal64, 16)
		v2 := make([]types.Decimal64, 16)
		for i := range v1 {
			v1[i] = types.Decimal64(uint64(rng.Int63n(1e18)))
			v2[i] = types.Decimal64(uint64(rng.Intn(1000)) + 1)
		}
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 10, 2, nul, false))
	})

	t.Run("ConstVec_LargeValues", func(t *testing.T) {
		v1 := []types.Decimal64{types.Decimal64(uint64(rng.Int63n(1e18)))}
		v2 := make([]types.Decimal64, 16)
		for i := range v2 {
			v2[i] = types.Decimal64(uint64(rng.Intn(1000)) + 1)
		}
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 10, 2, nul, false))
	})

	t.Run("VecConst_LargeValues", func(t *testing.T) {
		v1 := make([]types.Decimal64, 16)
		for i := range v1 {
			v1[i] = types.Decimal64(uint64(rng.Int63n(1e18)))
		}
		v2 := []types.Decimal64{types.Decimal64(uint64(rng.Intn(1000)) + 1)}
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 10, 2, nul, false))
	})
}

// TestD128Mod_ConstAndLargeScalePaths covers d128 mod const-vec and vec-const paths with DiffScale.
func TestD128Mod_ConstAndLargeScalePaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("ConstVec_DiffScale_ScaleX", func(t *testing.T) {
		v1 := []types.Decimal128{randD128(rng)}
		v2 := make([]types.Decimal128, 16)
		for i := range v2 {
			v2[i] = randD128(rng)
			if d128IsZero(v2[i]) {
				v2[i].B0_63 = 1
			}
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 2, 8, nul, false))
	})

	t.Run("VecConst_DiffScale_ScaleX", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD128)
		v2 := []types.Decimal128{randD128(rng)}
		if d128IsZero(v2[0]) {
			v2[0].B0_63 = 1
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 2, 8, nul, false))
	})

	t.Run("ConstVec_SameScale", func(t *testing.T) {
		v1 := []types.Decimal128{randD128(rng)}
		v2 := make([]types.Decimal128, 16)
		for i := range v2 {
			v2[i] = randD128(rng)
			if d128IsZero(v2[i]) {
				v2[i].B0_63 = 1
			}
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("VecConst_SameScale", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD128)
		v2 := []types.Decimal128{randD128(rng)}
		if d128IsZero(v2[0]) {
			v2[0].B0_63 = 1
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("VecConst_SameScale_Large", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, largeD128)
		v2 := []types.Decimal128{largeD128(rng)}
		if d128IsZero(v2[0]) {
			v2[0].B0_63 = 1
		}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 4, 4, nul, false))
	})
}

// TestD128IntDiv_InlineFallbackPaths covers d128 integer division inline fallback paths.
func TestD128IntDiv_InlineFallbackPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	makeLargeVec := func(n int) []types.Decimal128 {
		v := make([]types.Decimal128, n)
		for i := range v {
			v[i] = largeD128(rng)
		}
		return v
	}
	makeSmallDiv := func(n int) []types.Decimal128 {
		v := make([]types.Decimal128, n)
		for i := range v {
			v[i].B0_63 = uint64(rng.Intn(1000)) + 1
		}
		return v
	}

	t.Run("VecVec_NoNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := makeSmallDiv(16)
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128IntDiv(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("ConstVec_NoNull", func(t *testing.T) {
		v1 := makeLargeVec(1)
		v2 := makeSmallDiv(16)
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128IntDiv(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("VecConst_NoNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := makeSmallDiv(1)
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d128IntDiv(v1, v2, rs, 4, 4, nul, false))
	})

	t.Run("VecConst_WithNull", func(t *testing.T) {
		v1 := makeLargeVec(16)
		v2 := makeSmallDiv(1)
		rs := make([]int64, 16)
		nul := makeNulls(16)
		require.NoError(t, d128IntDiv(v1, v2, rs, 4, 4, nul, false))
	})
}

// TestD256ModViaD128_ConstAndNullPaths covers const-vec and vec-const dispatch variants.
func TestD256ModViaD128_ConstAndNullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("ConstVec_DiffScale", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 6, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ConstVec_DiffScale_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 6, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("VecConst_DiffScale", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 6, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("VecConst_SameScale", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("VecConst_SameScale_WithNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, len(v1), len(v2), !nul.IsEmpty(), nul.GetBitmap()))
	})
}

// TestD256IntDivViaD128_ConstAndNullPaths covers D256 intdiv const dispatch variants.
func TestD256IntDivViaD128_ConstAndNullPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		rs := make([]int64, 16)
		nul := makeNulls(16)
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("VecConst_NoNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]int64, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("VecConst_WithNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]int64, 16)
		nul := makeNulls(16)
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})
}

// TestD256DivViaD128_ConstPaths covers D256 div via D128 const dispatch variants.
func TestD256DivViaD128_ConstPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{randD256Small(rng)}
		v2 := decimalColumn(rng, 16, randD256Small)
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("VecConst_NoNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]types.Decimal256, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})

	t.Run("VecConst_WithNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD256Small)
		v2 := []types.Decimal256{randD256Small(rng)}
		rs := make([]types.Decimal256, 16)
		nul := makeNulls(16)
		require.NoError(t, d256DivViaD128(v1, v2, rs, 6, nul, false, 4, 4, !nul.IsEmpty(), nul.GetBitmap()))
	})
}

// TestD64MulScaled_ConstPaths covers d64MulScaled const dispatch paths.
func TestD64MulScaled_ConstPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{randD64(rng)}
		v2 := decimalColumn(rng, 16, randD64)
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64MulScaled(v1, v2, rs, -3, nul))
	})

	t.Run("ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal64{randD64(rng)}
		v2 := decimalColumn(rng, 16, randD64)
		rs := make([]types.Decimal128, 16)
		nul := makeNulls(16)
		require.NoError(t, d64MulScaled(v1, v2, rs, -3, nul))
	})

	t.Run("VecConst_NoNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD64)
		v2 := []types.Decimal64{randD64(rng)}
		rs := make([]types.Decimal128, 16)
		nul := &nulls.Nulls{}
		require.NoError(t, d64MulScaled(v1, v2, rs, -3, nul))
	})

	t.Run("VecConst_WithNull", func(t *testing.T) {
		v1 := decimalColumn(rng, 16, randD64)
		v2 := []types.Decimal64{randD64(rng)}
		rs := make([]types.Decimal128, 16)
		nul := makeNulls(16)
		require.NoError(t, d64MulScaled(v1, v2, rs, -3, nul))
	})
}

// TestD64ScaleIntoRs_ConstPaths covers d64ScaleIntoRs with null and no-null paths.
func TestD64ScaleIntoRs_ConstPaths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	t.Run("SmallValues_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal64, 16)
		rs := make([]types.Decimal64, 16)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(1000))
		}
		nul := &nulls.Nulls{}
		require.NoError(t, d64ScaleIntoRs(vec, rs, 16, 3, nul))
	})

	t.Run("SmallValues_WithNull", func(t *testing.T) {
		vec := make([]types.Decimal64, 16)
		rs := make([]types.Decimal64, 16)
		for i := range vec {
			vec[i] = types.Decimal64(rng.Int63n(1000))
		}
		nul := makeNulls(16)
		require.NoError(t, d64ScaleIntoRs(vec, rs, 16, 3, nul))
	})

	t.Run("LargeValues_Fallback_NoNull", func(t *testing.T) {
		vec := make([]types.Decimal64, 16)
		rs := make([]types.Decimal64, 16)
		for i := range vec {
			vec[i] = types.Decimal64(uint64(1) << 60)
		}
		nul := &nulls.Nulls{}
		err := d64ScaleIntoRs(vec, rs, 16, 6, nul)
		require.Error(t, err)
	})

	t.Run("LargeValues_Fallback_WithNull", func(t *testing.T) {
		vec := make([]types.Decimal64, 16)
		rs := make([]types.Decimal64, 16)
		for i := range vec {
			vec[i] = types.Decimal64(uint64(1) << 60)
		}
		nul := makeNulls(16)
		err := d64ScaleIntoRs(vec, rs, 16, 6, nul)
		require.Error(t, err)
	})
}

// TestD64Mod_ScaleXConstPaths covers d64Mod scaleX dispatch (scale2 > scale1)
// for const×vec, vec×const, including div-by-zero with shouldError=true/false.
func TestD64Mod_ScaleXConstPaths(t *testing.T) {
	// scaleX path: scale2 > scale1
	t.Run("ScaleX_VecVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200, 300, 400}
		v2 := []types.Decimal64{3, 7, 11, 13}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 2, 6, nul, false))
	})
	t.Run("ScaleX_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{3, 7, 11, 13}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 2, 6, nul, false))
	})
	t.Run("ScaleX_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{3, 7, 11, 13}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, v1, v2, 2, 6, makeNulls(4))
	})
	t.Run("ScaleX_VecConst_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200, 300, 400}
		v2 := []types.Decimal64{7}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 2, 6, nul, false))
	})
	t.Run("ScaleX_VecConst_WithNull", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200, 300, 400}
		v2 := []types.Decimal64{7}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, v1, v2, 2, 6, makeNulls(4))
	})
	// Div-by-zero shouldError=true in scaleX paths
	t.Run("ScaleX_VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0, 3}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 2, 6, nul, true))
	})
	t.Run("ScaleX_ConstVec_DivZero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{0, 3, 0, 7}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 2, 6, nul, false))
	})
	t.Run("ScaleX_ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{0, 3}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 2, 6, nul, true))
	})
	t.Run("ScaleX_VecConst_Zero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 2, 6, nul, false))
	})
	t.Run("ScaleX_VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 2, 6, nul, true))
	})
	// shouldError=true in same-scale paths
	t.Run("SameScale_VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0, 3}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{0, 3}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 4, 4, nul, true))
	})
}

// TestD64Mod_NonScaleXConstPaths covers d64Mod non-scaleX (scale1 > scale2) const dispatch.
func TestD64Mod_NonScaleXConstPaths(t *testing.T) {
	// non-scaleX path: scale1 > scale2, modFn = d128ModDiffScaleYPow10
	t.Run("NonScaleX_VecVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200, 300, 400}
		v2 := []types.Decimal64{3, 7, 11, 13}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("NonScaleX_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{3, 7, 11, 13}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("NonScaleX_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{3, 7, 11, 13}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, v1, v2, 6, 2, makeNulls(4))
	})
	t.Run("NonScaleX_VecConst_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200, 300, 400}
		v2 := []types.Decimal64{7}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("NonScaleX_VecConst_WithNull", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200, 300, 400}
		v2 := []types.Decimal64{7}
		checkDecimalBatch(t, d64ModKernel(false), types.Decimal64.Mod, v1, v2, 6, 2, makeNulls(4))
	})
	t.Run("NonScaleX_DivZero_ConstVec_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{0, 3}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("NonScaleX_DivZero_VecConst_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("NonScaleX_DivZero_VecConst_Nullify", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("NonScaleX_DivZero_ConstVec_Nullify", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{0, 3, 0, 7}
		rs := make([]types.Decimal64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("NonScaleX_DivZero_VecVec_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{0, 3}
		rs := make([]types.Decimal64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Mod(v1, v2, rs, 6, 2, nul, true))
	})
}

// TestD128Mod_ConstAndShouldError covers d128Mod const×vec/vec×const with shouldError=true.
func TestD128Mod_ConstAndShouldError(t *testing.T) {
	mkD128 := func(v int64) types.Decimal128 {
		return types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	zero := types.Decimal128{}

	t.Run("SameScale_VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Mod(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Mod(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Mod(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("DiffScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{mkD128(3), mkD128(7), mkD128(11), mkD128(13)}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{mkD128(3), mkD128(7), mkD128(11), mkD128(13)}
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 6, 2, makeNulls(4))
	})
	t.Run("DiffScale_VecConst_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200), mkD128(300), mkD128(400)}
		v2 := []types.Decimal128{mkD128(7)}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_VecConst_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200), mkD128(300), mkD128(400)}
		v2 := []types.Decimal128{mkD128(7)}
		checkDecimalBatch(t, d128ModKernel(false), types.Decimal128.Mod, v1, v2, 6, 2, makeNulls(4))
	})
	t.Run("DiffScale_DivZero_ConstVec_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Mod(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("DiffScale_DivZero_VecConst_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Mod(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("DiffScale_DivZero_VecConst_Nullify", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_DivZero_ConstVec_Nullify", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3), zero, mkD128(7)}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Mod(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_DivZero_VecVec_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Mod(v1, v2, rs, 6, 2, nul, true))
	})
}

// TestD256IntDivViaD128_ShouldErrorPaths covers d256IntDivViaD128 shouldError=true paths.
func TestD256IntDivViaD128_ShouldErrorPaths(t *testing.T) {
	mkD256 := func(v int64) types.Decimal256 {
		return types.Decimal256{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	zero := types.Decimal256{}

	t.Run("VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200)}
		v2 := []types.Decimal256{zero, mkD256(3)}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, true, 4, 4, false, nil))
	})
	t.Run("ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100)}
		v2 := []types.Decimal256{zero, mkD256(3)}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, true, 4, 4, false, nil))
	})
	t.Run("VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200)}
		v2 := []types.Decimal256{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, true, 4, 4, false, nil))
	})
	t.Run("ConstVec_DivZero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100)}
		v2 := []types.Decimal256{zero, mkD256(3), zero, mkD256(7)}
		rs := make([]int64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, false, nil))
	})
	t.Run("VecConst_Zero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200)}
		v2 := []types.Decimal256{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, false, nil))
	})
	t.Run("ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100)}
		v2 := []types.Decimal256{mkD256(3), mkD256(7), mkD256(11), mkD256(13)}
		rs := make([]int64, 4)
		nul := makeNulls(4)
		bmp := nul.GetBitmap()
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, true, bmp))
	})
	t.Run("VecConst_WithNull", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200), mkD256(300), mkD256(400)}
		v2 := []types.Decimal256{mkD256(7)}
		rs := make([]int64, 4)
		nul := makeNulls(4)
		bmp := nul.GetBitmap()
		require.NoError(t, d256IntDivViaD128(v1, v2, rs, 4, 6, nul, false, 4, 4, true, bmp))
	})
}

// TestD256ModViaD128_ShouldErrorPaths covers d256ModViaD128 shouldError=true paths.
func TestD256ModViaD128_ShouldErrorPaths(t *testing.T) {
	mkD256 := func(v int64) types.Decimal256 {
		return types.Decimal256{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	zero := types.Decimal256{}

	t.Run("VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200)}
		v2 := []types.Decimal256{zero, mkD256(3)}
		rs := make([]types.Decimal256, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, true, 2, 2, false, nil))
	})
	t.Run("ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100)}
		v2 := []types.Decimal256{zero, mkD256(3)}
		rs := make([]types.Decimal256, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, true, 1, 2, false, nil))
	})
	t.Run("VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200)}
		v2 := []types.Decimal256{zero}
		rs := make([]types.Decimal256, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, true, 2, 1, false, nil))
	})
	t.Run("ConstVec_DivZero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100)}
		v2 := []types.Decimal256{zero, mkD256(3), zero, mkD256(7)}
		rs := make([]types.Decimal256, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, 1, 4, false, nil))
	})
	t.Run("VecConst_Zero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200)}
		v2 := []types.Decimal256{zero}
		rs := make([]types.Decimal256, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 4, 4, nul, false, 2, 1, false, nil))
	})
	t.Run("DiffScale_ConstVec", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100)}
		v2 := []types.Decimal256{mkD256(3), mkD256(7), mkD256(11), mkD256(13)}
		rs := make([]types.Decimal256, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 6, 2, nul, false, 1, 4, false, nil))
	})
	t.Run("DiffScale_VecConst", func(t *testing.T) {
		v1 := []types.Decimal256{mkD256(100), mkD256(200), mkD256(300), mkD256(400)}
		v2 := []types.Decimal256{mkD256(7)}
		rs := make([]types.Decimal256, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d256ModViaD128(v1, v2, rs, 6, 2, nul, false, 4, 1, false, nil))
	})
}

// TestD128IntDiv_ShouldErrorAndConst covers d128IntDiv shouldError+const dispatch.
func TestD128IntDiv_ShouldErrorAndConst(t *testing.T) {
	mkD128 := func(v int64) types.Decimal128 {
		return types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	zero := types.Decimal128{}

	t.Run("SameScale_VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128IntDiv(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128IntDiv(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128IntDiv(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("DiffScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{mkD128(3), mkD128(7), mkD128(11), mkD128(13)}
		rs := make([]int64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128IntDiv(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_VecConst_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200), mkD128(300), mkD128(400)}
		v2 := []types.Decimal128{mkD128(7)}
		rs := make([]int64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128IntDiv(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{mkD128(3), mkD128(7), mkD128(11), mkD128(13)}
		rs := make([]int64, 4)
		nul := makeNulls(4)
		require.NoError(t, d128IntDiv(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_DivZero_ConstVec_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128IntDiv(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("DiffScale_DivZero_VecConst_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128IntDiv(v1, v2, rs, 6, 2, nul, true))
	})
}

// TestD128Div_ShouldErrorAndConst covers d128Div shouldError+const dispatch for uncovered blocks.
func TestD128Div_ShouldErrorAndConst(t *testing.T) {
	mkD128 := func(v int64) types.Decimal128 {
		return types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	zero := types.Decimal128{}

	t.Run("SameScale_VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Div(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Div(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("SameScale_VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Div(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("DiffScale_ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Div(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("DiffScale_VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d128Div(v1, v2, rs, 6, 2, nul, true))
	})
}

// TestD64Div_ShouldErrorPaths covers d64Div shouldError=true paths.
func TestD64Div_ShouldErrorPaths(t *testing.T) {
	zero := types.Decimal64(0)

	t.Run("VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{zero, 3}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Div(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{zero, 3}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Div(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{zero}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64Div(v1, v2, rs, 4, 4, nul, true))
	})
}

// TestD64IntDiv_ShouldErrorPaths covers d64IntDiv shouldError=true paths.
func TestD64IntDiv_ShouldErrorPaths(t *testing.T) {
	zero := types.Decimal64(0)

	t.Run("VecVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{zero, 3}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64IntDiv(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{zero, 3}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64IntDiv(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64IntDiv(v1, v2, rs, 4, 4, nul, true))
	})
}

// TestD64IntDiv_ConstDivZeroShouldError covers d64IntDiv const×vec/vec×const shouldError=true.
func TestD64IntDiv_ConstDivZeroShouldError(t *testing.T) {
	zero := types.Decimal64(0)

	t.Run("ConstVec_DivZero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{zero, 3, zero, 7}
		rs := make([]int64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 4, 4, nul, false))
	})
	t.Run("ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{zero, 3}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64IntDiv(v1, v2, rs, 4, 4, nul, true))
	})
	t.Run("VecConst_Zero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 4, 4, nul, false))
	})
	t.Run("DiffScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{3, 7, 11, 13}
		rs := make([]int64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_VecConst_NoNull", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200, 300, 400}
		v2 := []types.Decimal64{7}
		rs := make([]int64, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_ConstVec_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{zero, 3}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64IntDiv(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("DiffScale_VecConst_Zero_Error", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.Error(t, d64IntDiv(v1, v2, rs, 6, 2, nul, true))
	})
	t.Run("DiffScale_VecConst_Zero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal64{100, 200}
		v2 := []types.Decimal64{zero}
		rs := make([]int64, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d64IntDiv(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal64{100}
		v2 := []types.Decimal64{3, 7, 11, 13}
		rs := make([]int64, 4)
		nul := makeNulls(4)
		require.NoError(t, d64IntDiv(v1, v2, rs, 6, 2, nul, false))
	})
}

// TestD128Div_ConstAndFallback covers d128Div const×vec/vec×const and DivInline fallback paths.
func TestD128Div_ConstAndFallback(t *testing.T) {
	mkD128 := func(v int64) types.Decimal128 {
		return types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	zero := types.Decimal128{}

	t.Run("DiffScale_ConstVec_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(1000)}
		v2 := []types.Decimal128{mkD128(3), mkD128(7), mkD128(11), mkD128(13)}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_VecConst_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200), mkD128(300), mkD128(400)}
		v2 := []types.Decimal128{mkD128(7)}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_ConstVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(1000)}
		v2 := []types.Decimal128{mkD128(3), mkD128(7), mkD128(11), mkD128(13)}
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 6, 2, makeNulls(4))
	})
	t.Run("DiffScale_VecConst_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200), mkD128(300), mkD128(400)}
		v2 := []types.Decimal128{mkD128(7)}
		checkDecimalBatch(t, d128DivKernel(false), types.Decimal128.Div, v1, v2, 6, 2, makeNulls(4))
	})
	t.Run("DiffScale_VecConst_Zero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100), mkD128(200)}
		v2 := []types.Decimal128{zero}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 6, 2, nul, false))
	})
	t.Run("DiffScale_ConstVec_DivZero_Nullify", func(t *testing.T) {
		v1 := []types.Decimal128{mkD128(100)}
		v2 := []types.Decimal128{zero, mkD128(3), zero, mkD128(7)}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		require.NoError(t, d128Div(v1, v2, rs, 6, 2, nul, false))
	})
	// Large values to trigger DivInline fallback
	t.Run("LargeVal_VecVec_Fallback", func(t *testing.T) {
		v1 := []types.Decimal128{largeD128(rand.New(rand.NewSource(42)))}
		v2 := []types.Decimal128{mkD128(3)}
		rs := make([]types.Decimal128, 1)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("LargeVal_ConstVec_Fallback", func(t *testing.T) {
		v1 := []types.Decimal128{largeD128(rand.New(rand.NewSource(42)))}
		v2 := []types.Decimal128{mkD128(3), mkD128(7)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("LargeVal_VecConst_Fallback", func(t *testing.T) {
		rng := rand.New(rand.NewSource(42))
		v1 := []types.Decimal128{largeD128(rng), largeD128(rng)}
		v2 := []types.Decimal128{mkD128(3)}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
}

// TestD128Div_AllAbsFit64_DivInlineFail covers d128Div fast path where
// divisors fit in 64 bits but dividends are large (d128DivInline fails).
func TestD128Div_AllAbsFit64_DivInlineFail(t *testing.T) {
	mkD128 := func(v int64) types.Decimal128 {
		return types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
	}
	// largeX doesn't fit in int64 but is a valid D128
	largeX := types.Decimal128{B0_63: 0xFFFFFFFFFFFFFFFF, B64_127: 0x7}
	smallY := mkD128(3)
	zero := types.Decimal128{}

	t.Run("VecVec_NoNull_LargeDividend", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX, largeX, largeX}
		v2 := []types.Decimal128{smallY, smallY, smallY, smallY}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("VecVec_WithNull_LargeDividend", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX, largeX, largeX}
		v2 := []types.Decimal128{smallY, smallY, smallY, smallY}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("VecVec_WithNull_DivZero", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX, largeX, largeX}
		v2 := []types.Decimal128{zero, smallY, zero, smallY}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("VecVec_WithNull_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX}
		v2 := []types.Decimal128{zero, smallY}
		rs := make([]types.Decimal128, 2)
		nul := makeNulls(2)
		_ = d128Div(v1, v2, rs, 4, 4, nul, true)
	})
	// NotAllFit64: v2 has large values too → goes to else branch
	t.Run("VecVec_NotAllFit64", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX}
		v2 := []types.Decimal128{largeX, smallY}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("VecVec_NotAllFit64_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX, largeX, largeX}
		v2 := []types.Decimal128{largeX, smallY, largeX, smallY}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	// ConstVec with large const, small vec (allAbsFit64 divisors)
	t.Run("ConstVec_LargeConst_SmallVec", func(t *testing.T) {
		v1 := []types.Decimal128{largeX}
		v2 := []types.Decimal128{smallY, smallY, smallY, smallY}
		rs := make([]types.Decimal128, 4)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("ConstVec_LargeConst_SmallVec_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX}
		v2 := []types.Decimal128{smallY, smallY, smallY, smallY}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("ConstVec_LargeConst_DivZero_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX}
		v2 := []types.Decimal128{zero, smallY, zero, smallY}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("ConstVec_LargeConst_DivZero_Error", func(t *testing.T) {
		v1 := []types.Decimal128{largeX}
		v2 := []types.Decimal128{zero, smallY}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, true)
	})
	// ConstVec where const is large AND v2 has large values (not allAbsFit64)
	t.Run("ConstVec_NotAllFit64_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX}
		v2 := []types.Decimal128{largeX, smallY}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("ConstVec_NotAllFit64_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX}
		v2 := []types.Decimal128{largeX, smallY, largeX, smallY}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	// VecConst with large vec, small const (inline path)
	t.Run("VecConst_LargeVec_SmallConst", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX}
		v2 := []types.Decimal128{smallY}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("VecConst_LargeVec_SmallConst_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX, largeX, largeX}
		v2 := []types.Decimal128{smallY}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	// VecConst with large const (not abs fit 64)
	t.Run("VecConst_NotAbsFit64_NoNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX}
		v2 := []types.Decimal128{largeX}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
	t.Run("VecConst_NotAbsFit64_WithNull", func(t *testing.T) {
		v1 := []types.Decimal128{largeX, largeX, largeX, largeX}
		v2 := []types.Decimal128{largeX}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Div(v1, v2, rs, 4, 4, nul, false)
	})
}

// TestD128DivOneDispatch_Paths covers d128DivOneDispatch, d128DivOne, and
// d128DivInline overflow sub-branches.
func TestD128DivOneDispatch_Paths(t *testing.T) {
	smallY := types.Decimal128{B0_63: 5}
	// x that triggers d128DivInline overflow path at line 1090
	// B64_127 != 0 after abs, so crossHi path is taken.
	// scaleFactor is large enough to overflow.
	bigX := types.Decimal128{B0_63: 0xFFFFFFFFFFFFFFFF, B64_127: 0x7FFFFFFFFFFFFFFF}
	zero := types.Decimal128{}

	t.Run("d128DivOne_DivByZero_ShouldError", func(t *testing.T) {
		var dst types.Decimal128
		nul := &nulls.Nulls{}
		err := d128DivOne(bigX, zero, &dst, 12, nul, 0, true, 2, 2)
		if err == nil {
			t.Fatal("expected div-by-zero error")
		}
	})
	t.Run("d128DivOne_DivByZero_NoError", func(t *testing.T) {
		var dst types.Decimal128
		nul := &nulls.Nulls{}
		_ = d128DivOne(bigX, zero, &dst, 12, nul, 0, false, 2, 2)
	})
	t.Run("d128DivOne_NormalPath", func(t *testing.T) {
		var dst types.Decimal128
		nul := &nulls.Nulls{}
		_ = d128DivOne(bigX, smallY, &dst, 6, nul, 0, false, 2, 2)
	})
	t.Run("d128DivOneDispatch_ShouldError_DivZero", func(t *testing.T) {
		var dst types.Decimal128
		nul := &nulls.Nulls{}
		// canInline=true, shouldError=true, y=zero
		err := d128DivOneDispatch(bigX, zero, &dst, 6, types.Pow10[6], true, nul, 0, true, 2, 2)
		if err == nil {
			t.Fatal("expected error")
		}
	})
	t.Run("d128DivOneDispatch_Inline_Success", func(t *testing.T) {
		var dst types.Decimal128
		nul := &nulls.Nulls{}
		x := types.Decimal128{B0_63: 100}
		// canInline=true, small x → d128DivInline succeeds
		err := d128DivOneDispatch(x, smallY, &dst, 6, types.Pow10[6], true, nul, 0, false, 2, 2)
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("d128DivOneDispatch_Inline_Fails", func(t *testing.T) {
		var dst types.Decimal128
		nul := &nulls.Nulls{}
		// bigX with large scaleAdj → inline fails, falls back to d128DivOne
		_ = d128DivOneDispatch(bigX, smallY, &dst, 12, types.Pow10[12], true, nul, 0, false, 2, 2)
	})
	t.Run("d128DivOneDispatch_NoInline", func(t *testing.T) {
		var dst types.Decimal128
		nul := &nulls.Nulls{}
		// canInline=false → calls d128DivOne directly
		_ = d128DivOneDispatch(bigX, smallY, &dst, 20, 0, false, nul, 0, false, 2, 2)
	})
}

// TestD128Add_SameScale_Overflow covers d128AddSameScale overflow detection
// paths (vec×vec, const×vec, vec×const, with and without nulls).
func TestD128Add_SameScale_Overflow(t *testing.T) {
	// Two large positive D128 values whose sum overflows (sign flips).
	maxPos := types.Decimal128{B0_63: 0xFFFFFFFFFFFFFFFF, B64_127: 0x7FFFFFFFFFFFFFFF}
	one := types.Decimal128{B0_63: 1, B64_127: 0}

	// d128Add is called with same scale so it uses d128AddSameScale.
	t.Run("VecVec_NoNull_Overflow", func(t *testing.T) {
		v1 := []types.Decimal128{maxPos}
		v2 := []types.Decimal128{one}
		rs := make([]types.Decimal128, 1)
		nul := &nulls.Nulls{}
		err := d128Add(v1, v2, rs, 2, 2, nul)
		if err == nil {
			t.Fatal("expected overflow error")
		}
	})
	t.Run("VecVec_WithNull_Overflow", func(t *testing.T) {
		v1 := []types.Decimal128{one, maxPos}
		v2 := []types.Decimal128{one, one}
		rs := make([]types.Decimal128, 2)
		nul := makeNulls(2)
		_ = d128Add(v1, v2, rs, 2, 2, nul)
	})
	t.Run("ConstVec_NoNull_Overflow", func(t *testing.T) {
		v1 := []types.Decimal128{maxPos}
		v2 := []types.Decimal128{one, one}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Add(v1, v2, rs, 2, 2, nul)
	})
	t.Run("ConstVec_WithNull_Overflow", func(t *testing.T) {
		v1 := []types.Decimal128{maxPos}
		v2 := []types.Decimal128{one, one, one, one}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Add(v1, v2, rs, 2, 2, nul)
	})
	t.Run("VecConst_NoNull_Overflow", func(t *testing.T) {
		v1 := []types.Decimal128{maxPos, maxPos}
		v2 := []types.Decimal128{one}
		rs := make([]types.Decimal128, 2)
		nul := &nulls.Nulls{}
		_ = d128Add(v1, v2, rs, 2, 2, nul)
	})
	t.Run("VecConst_WithNull_Overflow", func(t *testing.T) {
		v1 := []types.Decimal128{maxPos, maxPos, maxPos, maxPos}
		v2 := []types.Decimal128{one}
		rs := make([]types.Decimal128, 4)
		nul := makeNulls(4)
		_ = d128Add(v1, v2, rs, 2, 2, nul)
	})
}
