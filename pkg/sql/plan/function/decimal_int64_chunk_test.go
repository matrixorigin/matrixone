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
	"math/big"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestDecimalInt64Chunk checks every op, row by row, against big.Int: a row
// whose exact result fits int64 must produce it, and a call must report
// failure exactly when some row's exact result does not fit.
func TestDecimalInt64Chunk(t *testing.T) {
	randomCases := 200
	if testing.Short() {
		randomCases = 50
	}
	edges := append(make([]int64, 0, 20+2*randomCases), []int64{
		0, 1, -1, 2, -2, 3, math.MaxInt32, math.MinInt32, 1 << 32, -(1 << 32),
		math.MaxInt64, math.MinInt64, math.MaxInt64 - 1, math.MinInt64 + 1,
		math.MaxInt64 / 2, math.MinInt64 / 2, 3037000499, -3037000499, 3037000500, -3037000500,
	}...)
	r := rand.New(rand.NewSource(11))
	for range randomCases {
		edges = append(edges, r.Int63()-r.Int63(), int64(r.Uint64()))
	}
	exact := func(op int32, a, b int64) *big.Int {
		x, y := big.NewInt(a), big.NewInt(b)
		switch op {
		case PLUS:
			return x.Add(x, y)
		case MINUS:
			return x.Sub(x, y)
		default:
			return x.Mul(x, y)
		}
	}
	minInt, maxInt := big.NewInt(math.MinInt64), big.NewInt(math.MaxInt64)
	fits := func(v *big.Int) bool { return v.Cmp(minInt) >= 0 && v.Cmp(maxInt) <= 0 }
	for _, op := range []int32{PLUS, MINUS, MULTI} {
		for _, a := range edges {
			for _, b := range edges {
				want := exact(op, a, b)
				dst := make([]int64, 1)
				bad := DecimalInt64Chunk(op, []int64{a}, []int64{b}, dst, -1, -1)
				require.Equal(t, !fits(want), bad != 0, "op %d: %d, %d", op, a, b)
				if fits(want) {
					require.Equal(t, want.Int64(), dst[0], "op %d: %d, %d", op, a, b)
				}
			}
		}
		// Every operand shape, row by row: a call fails exactly when a row's
		// exact result does not fit, and every fitting row is exact.
		check := func(x, y []int64, xm, ym int) {
			n := 1
			if xm != 0 {
				n = len(x)
			} else if ym != 0 {
				n = len(y)
			}
			dst := make([]int64, n)
			bad := DecimalInt64Chunk(op, x, y, dst, xm, ym)
			anyBad := false
			for i := range dst {
				want := exact(op, x[i&xm], y[i&ym])
				if !fits(want) {
					anyBad = true
					continue
				}
				if bad == 0 {
					require.Equal(t, want.Int64(), dst[i], "op %d shape %d/%d row %d", op, xm, ym, i)
				}
			}
			require.Equal(t, anyBad, bad != 0, "op %d shape %d/%d", op, xm, ym)
		}
		for _, c := range edges[:24] {
			check(edges, []int64{c}, -1, 0)
			check([]int64{c}, edges, 0, -1)
			check([]int64{c}, []int64{c}, 0, 0)
			for _, d := range edges[:24] {
				check([]int64{c, d, c}, []int64{d, c, d}, -1, -1)
			}
		}
		// A constant operand broadcasts; one bad row fails the whole call.
		// MaxInt64 op c leaves int64 for c = MaxInt64 (PLUS, MULTI) and c = -1 (MINUS).
		c := int64(math.MaxInt64)
		if op == MINUS {
			c = -1
		}
		x := []int64{5, 7, math.MaxInt64, 9}
		dst := make([]int64, len(x))
		require.NotZero(t, DecimalInt64Chunk(op, x, []int64{c}, dst, -1, 0))
		require.Zero(t, DecimalInt64Chunk(op, []int64{3}, []int64{1, 2, 3, 4}, dst, 0, -1))
		for i, b := range []int64{1, 2, 3, 4} {
			require.Equal(t, exact(op, 3, b).Int64(), dst[i])
		}
	}
	require.NotZero(t, DecimalInt64Chunk(DIV, []int64{1}, []int64{1}, make([]int64, 1), -1, -1))
}

func TestDecimalInt64ChunkMultiplyInPlace(t *testing.T) {
	// Two full blocks and every tail length. A single bad product, even
	// in the first block, must invalidate the entire result.
	x := []int64{0, 1, -2, 3, -4, 5, -6, 7, -8, 9, -10}
	y := []int64{2, -3, 4, -5, 6, -7, 8, -9, 10, -11, 12}
	for n := 8; n <= len(x); n++ {
		dst := append([]int64(nil), x[:n]...)
		require.Zero(t, DecimalInt64Chunk(MULTI, dst, y, dst, -1, -1))
		for i := range dst {
			require.Equal(t, x[i]*y[i], dst[i])
		}
		for i := range dst {
			copy(dst, x)
			dst[i] = math.MaxInt64
			require.NotZero(t, DecimalInt64Chunk(MULTI, dst, y, dst, -1, -1), "overflow at row %d of %d", i, n)
		}
	}
}

func TestDecimalInt64MulDictChunk(t *testing.T) {
	var table [256]int64
	table[0], table[1], table[255] = 2, 0, -1
	for _, n := range []int{0, 1, 2, 3, 4, 5, 254, 255, 256} {
		x, codes := make([]int64, n), make([]uint8, n)
		want := make([]int64, n)
		for i := range x {
			x[i] = int64(i*43 - 137)
			codes[i] = []uint8{0, 1, 255}[i%3]
			want[i] = x[i] * table[codes[i]]
		}
		require.Zero(t, DecimalInt64MulDictChunk(x, &table, codes, x))
		require.Equal(t, want, x)
	}
	// A single overflow in any lane or tail invalidates the whole chunk.
	x := make([]int64, 11)
	codes := make([]uint8, len(x))
	for i := range x {
		x[i], codes[i] = math.MinInt64, 255
		require.NotZero(t, DecimalInt64MulDictChunk(x, &table, codes, x), "negative overflow row %d", i)
		x[i], codes[i] = math.MaxInt64, 0
		require.NotZero(t, DecimalInt64MulDictChunk(x, &table, codes, x), "positive overflow row %d", i)
		x[i] = 0
	}
}

func BenchmarkDecimalInt64ChunkMultiply(b *testing.B) {
	var x, y, dst [256]int64
	for i := range x {
		x[i] = int64(i*14 - 134)
		y[i] = int64(i*17 + 140)
	}
	for b.Loop() {
		DecimalInt64Chunk(MULTI, x[:], y[:], dst[:], -1, -1)
	}
}

func TestWidenInt64Chunk(t *testing.T) {
	mp := mpool.MustNewZero()
	src := []int64{0, 1, -1, math.MaxInt64, math.MinInt64}
	for _, typ := range []types.Type{
		types.New(types.T_decimal64, 18, 2),
		types.New(types.T_decimal128, 38, 2),
		types.New(types.T_decimal256, 65, 2),
	} {
		out := vector.NewVec(typ, mp)
		require.NoError(t, out.PreExtend(len(src)+3, mp))
		out.SetLength(len(src) + 3)
		require.True(t, WidenInt64Chunk(src, out, 3))
		for i, v := range src {
			want := new(big.Int).SetInt64(v).String()
			var got string
			switch typ.Oid {
			case types.T_decimal64:
				got = vector.GetFixedAtNoTypeCheck[types.Decimal64](out, 3+i).Format(0)
			case types.T_decimal128:
				got = vector.GetFixedAtNoTypeCheck[types.Decimal128](out, 3+i).Format(0)
			default:
				got = vector.GetFixedAtNoTypeCheck[types.Decimal256](out, 3+i).Format(0)
			}
			require.Equal(t, want, got, "%s row %d", typ, i)
		}
		out.Free(mp)
	}
	other := vector.NewVec(types.T_int64.ToType(), mp)
	require.False(t, WidenInt64Chunk(src, other, 0))
	other.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestNarrowDecimalChunk(t *testing.T) {
	fits := []int64{0, 1, -1, math.MaxInt64, math.MinInt64, 12345, -98765}
	d128 := make([]types.Decimal128, len(fits))
	d256 := make([]types.Decimal256, len(fits))
	for i, v := range fits {
		e := uint64(v >> 63)
		d128[i] = types.Decimal128{B0_63: uint64(v), B64_127: e}
		d256[i] = types.Decimal256{B0_63: uint64(v), B64_127: e, B128_191: e, B192_255: e}
	}
	dst := make([]int64, len(fits))
	require.True(t, NarrowDecimal128Chunk(d128, dst))
	require.Equal(t, fits, dst)
	require.True(t, NarrowDecimal256Chunk(d256, dst))
	require.Equal(t, fits, dst)
	// 2^63, -2^63-1 and a value above 2^128 do not fit; one row fails the call.
	for _, v := range []types.Decimal128{{B0_63: 1 << 63}, {B0_63: math.MaxInt64, B64_127: math.MaxUint64}, {B64_127: 1}} {
		require.False(t, NarrowDecimal128Chunk([]types.Decimal128{d128[1], v}, dst[:2]))
	}
	for _, v := range []types.Decimal256{{B0_63: 1 << 63}, {B64_127: 1}, {B128_191: 1}, {B192_255: 1}, {B0_63: 1, B64_127: math.MaxUint64, B128_191: math.MaxUint64}} {
		require.False(t, NarrowDecimal256Chunk([]types.Decimal256{d256[1], v}, dst[:2]))
	}
}
