// Copyright 2021 Matrix Origin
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

package index

import (
	"bytes"
	"math"
	"math/big"
	"strconv"

	"testing"

	"golang.org/x/exp/constraints"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/compute"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/stretchr/testify/require"
)

// zonemapLowPrecCase verifies the zonemap of one low-precision float type is maintained
// and pruned by float VALUE, not raw bits. The negative bound is the discriminator: a
// negative float's raw uint bits exceed a positive's, so a bit-wise zonemap would order
// min/max backwards and prune wrongly. Values are exactly representable in all four formats.
func zonemapLowPrecCase[T types.LowPrecFloat](t *testing.T, oid types.T, from func(float32) T, mp *mpool.MPool) {
	// min=-3.0, max=2.0 fed in reversed order so Update must value-order them.
	zm := NewZM(oid, 0)
	UpdateZM(zm, types.EncodeFixed(from(2.0)))
	UpdateZM(zm, types.EncodeFixed(from(-3.0)))

	// getValue must decode by value: min = -3.0, max = 2.0.
	require.InDelta(t, float32(-3.0), zm.GetMin().(T).ToFloat32(), 1e-6)
	require.InDelta(t, float32(2.0), zm.GetMax().(T).ToFloat32(), 1e-6)

	// Contains (via compute.Compare) is value-aware: -1.0 is inside [-3,2], the bounds
	// are inclusive, and 6.0 is outside.
	require.True(t, zm.Contains(from(-1.0)))
	require.True(t, zm.Contains(from(-3.0)))
	require.True(t, zm.Contains(from(2.0)))
	require.False(t, zm.Contains(from(6.0)))

	// SubVecIn on a value-sorted column prunes by value. Use >3 rows so SubVecIn
	// passes its small-vector early return and reaches the per-type bound search.
	vec := vector.NewVec(oid.ToType(), mp)
	defer vec.Free(mp)
	for _, f := range []float32{-3.0, -1.0, 0.5, 2.0} {
		require.NoError(t, vector.AppendFixed(vec, from(f), false, mp))
	}
	require.True(t, zm.AnyIn(vec))
	lower, upper := zm.SubVecIn(vec)
	require.Equal(t, 0, lower)
	require.Equal(t, vec.Length(), upper)

	// AnyIn prunes by value: no value of these sorted vectors lies in [-3, 2]
	for _, outside := range [][]float32{{3, 4, 6}, {-6, -4}, {-6, 3, 4}} {
		out := vector.NewVec(oid.ToType(), mp)
		for _, f := range outside {
			require.NoError(t, vector.AppendFixed(out, from(f), false, mp))
		}
		require.False(t, zm.AnyIn(out), "%s %v", oid, outside)
		out.Free(mp)
	}

	// ZMToVector materializes the bounds as a two-row vector of the column type
	bounds, err := ZMToVector(zm, nil, mp)
	require.NoError(t, err)
	minVal, ok := vector.GetLowPrecisionFloatAt(bounds, 0)
	require.True(t, ok)
	maxVal, ok := vector.GetLowPrecisionFloatAt(bounds, 1)
	require.True(t, ok)
	require.Equal(t, []float32{-3, 2}, []float32{minVal, maxVal})
	bounds.Free(mp)
}

func TestZonemapLowPrecFloat(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Run("bf16", func(t *testing.T) { zonemapLowPrecCase(t, types.T_bf16, types.BF16FromFloat32, mp) })
	t.Run("float16", func(t *testing.T) { zonemapLowPrecCase(t, types.T_float16, types.Float16FromFloat32, mp) })
	t.Run("float8", func(t *testing.T) { zonemapLowPrecCase(t, types.T_float8, types.Float8FromFloat32, mp) })
	t.Run("float4", func(t *testing.T) { zonemapLowPrecCase(t, types.T_float4, types.Float4FromFloat32, mp) })
}

func TestTruncatedOverlap(t *testing.T) {

	p := types.NewPacker()

	var zm1, zm2, zm3 ZM
	{
		p.Reset()
		p.EncodeStringType([]byte("2185"))
		p.EncodeStringType([]byte("5636"))
		p.EncodeStringType([]byte("82331"))
		p.EncodeStringType([]byte("4522205"))

		zm1 = BuildZM(types.T_varchar, p.Bytes())
		p.Reset()
		p.EncodeStringType([]byte("-1"))
		p.EncodeStringType([]byte("-1"))
		p.EncodeStringType([]byte("-1"))
		p.EncodeStringType([]byte("-1"))
		zm1.updateMinString(p.Bytes())
	}
	{
		p.Reset()
		p.EncodeStringType([]byte("2185"))
		p.EncodeStringType([]byte("5636"))
		p.EncodeStringType([]byte("82331"))
		p.EncodeStringType([]byte("4522206"))
		zm2 = BuildZM(types.T_varchar, p.Bytes())
		p.Reset()
		p.EncodeStringType([]byte("3421"))
		p.EncodeStringType([]byte("1636"))
		p.EncodeStringType([]byte("89331"))
		p.EncodeStringType([]byte("5522206"))
		zm2.updateMaxString(p.Bytes())
	}

	{
		p.Reset()
		p.EncodeStringType([]byte("2185"))
		p.EncodeStringType([]byte("67923"))
		zm3 = BuildZM(types.T_varchar, p.Bytes())
	}

	// Overlapped!
	require.Positive(t, compute.CompareGeneric(zm1.GetMax(), zm2.GetMin(), types.T_varchar))
	require.True(t, zm1.FastIntersect(zm2))

	// Not overlapped!
	require.Negative(t, StrictlyCompareZmMaxAndMin(zm1.GetMaxBuf(), zm2.GetMinBuf(), zm1.GetType(), zm1.GetScale(), zm2.GetScale()))

	require.Negative(t, StrictlyCompareZmMaxAndMin(zm1.GetMaxBuf(), zm3.GetMinBuf(), zm1.GetType(), zm1.GetScale(), zm3.GetScale()))

	require.Negative(t, StrictlyCompareZmMaxAndMin(
		append(bytes.Repeat([]byte{0xff}, 28), 0x00, 0x00),
		bytes.Repeat([]byte{0xff}, 28),
		zm1.GetType(), zm1.GetScale(), zm3.GetScale()))

	require.Positive(t, StrictlyCompareZmMaxAndMin(
		append(bytes.Repeat([]byte{0xff}, 28), 0x00, 0x01),
		bytes.Repeat([]byte{0xff}, 28),
		zm1.GetType(), zm1.GetScale(), zm3.GetScale()))

	require.Negative(t, StrictlyCompareZmMaxAndMin(
		bytes.Repeat([]byte{0xff}, 30),
		append(bytes.Repeat([]byte{0xff}, 29), 0x20),
		zm1.GetType(), zm1.GetScale(), zm3.GetScale()))

	require.Positive(t, StrictlyCompareZmMaxAndMin(
		append(bytes.Repeat([]byte{0xff}, 29), 0x22),
		append(bytes.Repeat([]byte{0xff}, 29), 0x20),
		zm1.GetType(), zm1.GetScale(), zm3.GetScale()))

	require.Positive(t, StrictlyCompareZmMaxAndMin(
		bytes.Repeat([]byte{0xff}, 30),
		bytes.Repeat([]byte{0x20}, 30),
		zm1.GetType(), zm1.GetScale(), zm3.GetScale()))

}

type testArithRes struct {
	zm ZM
	ok bool
}

type testCase struct {
	v1 ZM
	v2 ZM

	// gt,lt,ge,le,inter,and,or,
	expects [][2]bool
	// +,-,*
	arithExpects []*testArithRes
	idx          int
}

var testCases = []*testCase{
	{
		v1: makeZM(types.T_int64, 0, int64(-10), int64(10)),
		v2: makeZM(types.T_int32, 0, int32(-10), int32(-10)),
		expects: [][2]bool{
			{false, false}, {false, false}, {false, false}, {false, false},
			{false, false}, {false, false}, {false, false},
		},
		arithExpects: []*testArithRes{
			{ZM{}, false}, {ZM{}, false}, {ZM{}, false},
		},
		idx: 0,
	},
	{
		v1: makeZM(types.T_int32, 0, int32(-10), int32(10)),
		v2: makeZM(types.T_int32, 0, int32(5), int32(20)),
		expects: [][2]bool{
			{true, true}, {true, true}, {true, true}, {true, true},
			{true, true}, {false, false}, {false, false},
		},
		arithExpects: []*testArithRes{
			{makeZM(types.T_int32, 0, int32(-5), int32(30)), true},
			{makeZM(types.T_int32, 0, int32(-30), int32(5)), true},
			{makeZM(types.T_int32, 0, int32(-200), int32(200)), true},
		},
		idx: 1,
	},
	{
		v1: makeZM(types.T_int16, 0, int16(-10), int16(10)),
		v2: makeZM(types.T_int16, 0, int16(10), int16(20)),
		expects: [][2]bool{
			{false, true}, {true, true}, {true, true}, {true, true},
			{true, true}, {false, false}, {false, false},
		},
		arithExpects: []*testArithRes{
			{makeZM(types.T_int16, 0, int16(0), int16(30)), true},
			{makeZM(types.T_int16, 0, int16(-30), int16(0)), true},
			{makeZM(types.T_int16, 0, int16(-200), int16(200)), true},
		},
		idx: 2,
	},
	{
		v1: makeZM(types.T_decimal128, 5, types.Decimal128{B0_63: 3, B64_127: 0}, types.Decimal128{B0_63: 20, B64_127: 0}),
		v2: makeZM(types.T_decimal128, 8, types.Decimal128{B0_63: 1, B64_127: 0}, types.Decimal128{B0_63: 4, B64_127: 0}),
		expects: [][2]bool{
			{true, true}, {false, true}, {true, true}, {false, true},
			{false, true}, {false, false}, {false, false},
		},
		arithExpects: []*testArithRes{
			{makeZM(types.T_decimal128, 8, types.Decimal128{B0_63: 3001, B64_127: 0}, types.Decimal128{B0_63: 20004, B64_127: 0}), true},
			{makeZM(types.T_decimal128, 8, types.Decimal128{B0_63: 2996, B64_127: 0}, types.Decimal128{B0_63: 19999, B64_127: 0}), true},
			{makeZM(types.T_decimal128, 12, types.Decimal128{B0_63: 0, B64_127: 0}, types.Decimal128{B0_63: 8, B64_127: 0}), true},
		},
		idx: 3,
	},
	{
		v1: makeZM(types.T_decimal64, 5, types.Decimal64(3), types.Decimal64(20)),
		v2: makeZM(types.T_decimal64, 8, types.Decimal64(1), types.Decimal64(4)),
		expects: [][2]bool{
			{true, true}, {false, true}, {true, true}, {false, true},
			{false, true}, {false, false}, {false, false},
		},
		arithExpects: []*testArithRes{
			{makeZM(types.T_decimal64, 8, types.Decimal64(3001), types.Decimal64(20004)), true},
			{makeZM(types.T_decimal64, 8, types.Decimal64(2996), types.Decimal64(19999)), true},
			{makeZM(types.T_decimal64, 12, types.Decimal64(0), types.Decimal64(8)), true},
		},
		idx: 4,
	},
}

func makeZM(t types.T, scale int32, minv, maxv any) ZM {
	zm := NewZM(t, scale)
	zm.Update(minv)
	zm.Update(maxv)
	return zm
}

func runCompare(tc *testCase) [][2]bool {
	r := make([][2]bool, 0, 7)

	res, ok := tc.v1.AnyGT(tc.v2)
	r = append(r, [2]bool{res, ok})
	res, ok = tc.v1.AnyLT(tc.v2)
	r = append(r, [2]bool{res, ok})
	res, ok = tc.v1.AnyGE(tc.v2)
	r = append(r, [2]bool{res, ok})
	res, ok = tc.v1.AnyLE(tc.v2)
	r = append(r, [2]bool{res, ok})
	res, ok = tc.v1.Intersect(tc.v2)
	r = append(r, [2]bool{res, ok})
	res, ok = tc.v1.And(tc.v2)
	r = append(r, [2]bool{res, ok})
	res, ok = tc.v1.Or(tc.v2)
	r = append(r, [2]bool{res, ok})

	return r
}

func runArith(tc *testCase) []*testArithRes {
	r := make([]*testArithRes, 0, 3)
	res := ZMPlus(tc.v1, tc.v2, nil)
	r = append(r, &testArithRes{res, res.IsInited()})
	res = ZMMinus(tc.v1, tc.v2, nil)
	r = append(r, &testArithRes{res, res.IsInited()})
	res = ZMMulti(tc.v1, tc.v2, nil)
	r = append(r, &testArithRes{res, res.IsInited()})
	return r
}

func TestZMOp(t *testing.T) {
	for _, tc := range testCases[0:5] {
		res1 := runCompare(tc)
		for i := range tc.expects {
			require.Equalf(t, tc.expects[i], res1[i], "[%d]compare-%d", tc.idx, i)
		}
		res2 := runArith(tc)
		for i := range tc.arithExpects {
			expect, actual := tc.arithExpects[i], res2[i]
			if expect.ok {
				require.Truef(t, actual.ok, "[%d]arith-%d", tc.idx, i)
				t.Log(expect.zm.String())
				t.Log(actual.zm.String())
				require.Equalf(t, expect.zm, actual.zm, "[%d]arith-%d", tc.idx, i)
			} else {
				require.Falsef(t, actual.ok, "[%d]arith-%d", tc.idx, i)
			}
		}
	}
}

func TestVectorZM(t *testing.T) {
	m := mpool.MustNew(t.Name())
	zm := NewZM(types.T_uint32, 0)
	zm.Update(uint32(12))
	zm.Update(uint32(22))

	vec, err := ZMToVector(zm, nil, m)
	require.NoError(t, err)
	require.Equal(t, 2, vec.Length())
	require.False(t, vec.IsConst())
	require.False(t, vec.GetNulls().Any())
	require.Equal(t, uint32(12), vector.GetFixedAtWithTypeCheck[uint32](vec, 0))
	require.Equal(t, uint32(22), vector.GetFixedAtWithTypeCheck[uint32](vec, 1))

	zm2 := VectorToZM(vec, nil)
	require.Equal(t, zm, zm2)
	vec.Free(m)

	zm = NewZM(types.T_char, 0)
	zm.Update([]byte("abc"))
	zm.Update([]byte("xyz"))

	vec, err = ZMToVector(zm, nil, m)
	require.NoError(t, err)
	require.Equal(t, 2, vec.Length())
	require.False(t, vec.IsConst())
	require.False(t, vec.GetNulls().Any())
	require.Equal(t, []byte("abc"), vec.GetBytesAt(0))
	require.Equal(t, []byte("xyz"), vec.GetBytesAt(1))

	zm2 = VectorToZM(vec, nil)
	require.Equal(t, zm, zm2)
	vec.Free(m)

	zm.Update(MaxBytesValue)
	require.True(t, zm.MaxTruncated())

	vec, err = ZMToVector(zm, nil, m)
	require.NoError(t, err)
	require.Equal(t, 2, vec.Length())
	require.False(t, vec.IsConst())
	require.False(t, vec.GetNulls().Contains(0))
	require.True(t, vec.GetNulls().Contains(1))
	require.Equal(t, []byte("abc"), vec.GetBytesAt(0))

	zm2 = VectorToZM(vec, nil)
	require.True(t, zm2.MaxTruncated())
	require.Equal(t, []byte("abc"), zm2.GetMinBuf())
	require.Equal(t, zm, zm2)

	vec.Free(m)

	zm = NewZM(types.T_uint16, 0)
	vec = vector.NewVec(types.T_uint16.ToType(), m)
	vec, err = ZMToVector(zm, vec, m)

	require.NoError(t, err)
	require.Equal(t, 2, vec.Length())
	require.True(t, vec.IsConstNull())

	zm2 = VectorToZM(vec, nil)
	require.False(t, zm2.IsInited())

	vec.Free(m)

	require.Zero(t, m.CurrNB())
}

func TestZoneMapAnyInSkipsNulls(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer vec.Free(mp)

	require.NoError(t, vector.AppendBytes(vec, []byte("aaa"), false, mp))
	require.NoError(t, vector.AppendBytes(vec, []byte("key"), false, mp))
	require.NoError(t, vector.AppendBytes(vec, []byte("keep"), false, mp))
	require.NoError(t, vector.AppendBytes(vec, nil, true, mp))

	zm := NewZM(types.T_varchar, 0)
	UpdateZM(zm, []byte("key"))
	UpdateZM(zm, []byte("keep"))

	require.True(t, zm.AnyIn(vec))
	lower, upper := zm.SubVecIn(vec)
	require.Equal(t, 0, lower)
	require.Equal(t, vec.Length(), upper)
}

func TestZoneMapAnyInSkipsNullsForFixedTypes(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_int32.ToType(), mp)
	defer vec.Free(mp)

	require.NoError(t, vector.AppendFixed(vec, int32(1), false, mp))
	require.NoError(t, vector.AppendFixed(vec, int32(2), false, mp))
	require.NoError(t, vector.AppendFixed(vec, int32(0), true, mp))

	minVal, maxVal := int32(2), int32(4)
	zm := NewZM(types.T_int32, 0)
	UpdateZM(zm, types.EncodeInt32(&minVal))
	UpdateZM(zm, types.EncodeInt32(&maxVal))

	require.True(t, zm.AnyIn(vec))
	lower, upper := zm.SubVecIn(vec)
	require.Equal(t, 0, lower)
	require.Equal(t, vec.Length(), upper)
}

func TestZoneMapAnyInAllNulls(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer vec.Free(mp)

	require.NoError(t, vector.AppendBytes(vec, nil, true, mp))

	zm := NewZM(types.T_varchar, 0)
	UpdateZM(zm, []byte("key"))

	require.False(t, zm.AnyIn(vec))
}

func TestZoneMapAnyInConstNull(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewConstNull(types.T_varchar.ToType(), 1, mp)
	defer vec.Free(mp)

	zm := NewZM(types.T_varchar, 0)
	UpdateZM(zm, []byte("key"))

	require.False(t, zm.AnyIn(vec))
	lower, upper := zm.SubVecIn(vec)
	require.Equal(t, 0, lower)
	require.Equal(t, 0, upper)
}

func TestZoneMapFloatNaNPruningContract(t *testing.T) {
	t.Run("float32", func(t *testing.T) {
		testZoneMapFloatNaNPruningContract(
			t, types.T_float32, float32(math.NaN()))
	})
	t.Run("float64", func(t *testing.T) {
		testZoneMapFloatNaNPruningContract(
			t, types.T_float64, math.NaN())
	})
}

func testZoneMapFloatNaNPruningContract[T ~float32 | ~float64](
	t *testing.T,
	oid types.T,
	nan T,
) {
	t.Helper()
	mp := mpool.MustNewZero()
	defer func() {
		require.Zero(t, mp.CurrNB())
	}()

	// New metadata ignores NaN regardless of its batch position.
	for _, values := range [][]T{{nan, 7}, {7, nan}} {
		input := newSortedFloatTestVector(t, mp, oid, values, false)
		zm := NewZM(oid, 0)
		require.NoError(t, BatchUpdateZM(zm, input))
		input.Free(mp)
		require.True(t, zm.IsInited())
		require.Equal(t, T(7), zm.GetMin())
		require.Equal(t, T(7), zm.GetMax())
	}

	allNaN := newSortedFloatTestVector(t, mp, oid, []T{nan, nan}, false)
	allNaNZM := NewZM(oid, 0)
	require.NoError(t, BatchUpdateZM(allNaNZM, allNaN))
	allNaN.Free(mp)
	require.False(t, allNaNZM.IsInited())

	// A legacy [NaN, NaN] summary might have hidden ordinary values. It must
	// disable every negative pruning decision, including the Bloom subrange
	// and the sorted seek/quick-break predicates.
	legacyPoisoned := NewZM(oid, 0)
	UpdateZM(legacyPoisoned, types.EncodeValue(nan, oid))
	keys := newSortedFloatTestVector(
		t, mp, oid, []T{-100, 7, 100, 200}, true)
	require.True(t, legacyPoisoned.AnyIn(keys))
	lower, upper := legacyPoisoned.SubVecIn(keys)
	require.Equal(t, 0, lower)
	require.Equal(t, keys.Length(), upper)
	seven := types.EncodeValue(T(7), oid)
	require.True(t, legacyPoisoned.AnyGEByValue(seven))
	require.True(t, legacyPoisoned.AnyLEByValue(seven))
	keys.Free(mp)

	// Current vectors use slices' total float order (NaN first). Zonemap
	// binary searches must use the same order and narrow Bloom's window to the
	// one ordinary candidate which can overlap [1, 9].
	ordinary := NewZM(oid, 0)
	UpdateZM(ordinary, types.EncodeValue(T(1), oid))
	UpdateZM(ordinary, types.EncodeValue(T(9), oid))
	sortedKeys := newSortedFloatTestVector(
		t, mp, oid, []T{nan, -5, 7, 10}, true)
	require.True(t, ordinary.AnyIn(sortedKeys))
	lower, upper = ordinary.SubVecIn(sortedKeys)
	require.Equal(t, 2, lower)
	require.Equal(t, 3, upper)
	sortedKeys.Free(mp)

	onlyNaNKeys := newSortedFloatTestVector(
		t, mp, oid, []T{nan, nan, nan, nan}, true)
	require.False(t, ordinary.AnyIn(onlyNaNKeys))
	onlyNaNKeys.Free(mp)
}

func newSortedFloatTestVector[T ~float32 | ~float64](
	t *testing.T,
	mp *mpool.MPool,
	oid types.T,
	values []T,
	sortValues bool,
) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(oid.ToType(), mp)
	for _, value := range values {
		require.NoError(t, vector.AppendFixed(vec, value, false, mp))
	}
	if sortValues {
		require.NoError(t, vec.InplaceSort(mp))
	}
	return vec
}

func TestZMArray(t *testing.T) {
	zm := NewZM(types.T_array_float32, 0)
	zm.Update(types.ArrayToBytes[float32]([]float32{1, 1, 1}))
	zm.Update(types.ArrayToBytes[float32]([]float32{5, 5, 5}))

	require.True(t, zm.IsArray())
	require.False(t, zm.IsInited())

	require.Nil(t, zm.GetMin())
	require.Nil(t, zm.GetMax())

	require.Equal(t, 0, len(zm.GetMinBuf()))
	require.Equal(t, 0, len(zm.GetMaxBuf()))

	require.False(t, zm.ContainsKey(types.ArrayToBytes[float32]([]float32{1, 1, 1})))
	require.False(t, zm.ContainsKey(types.ArrayToBytes[float32]([]float32{5, 5, 5})))
	require.False(t, zm.ContainsKey(types.ArrayToBytes[float32]([]float32{3, 3, 3})))
}

func TestZMNull(t *testing.T) {
	zm := NewZM(types.T_int64, 0)
	x := zm.GetMin()
	require.Nil(t, x)
	y := zm.GetMax()
	require.Nil(t, y)

	require.Equal(t, 8, len(zm.GetMinBuf()))
	require.Equal(t, 8, len(zm.GetMaxBuf()))

	require.False(t, zm.Contains(int64(-1)))
	require.False(t, zm.Contains(int64(0)))
	require.False(t, zm.Contains(int64(1)))
}

func TestZMDecimal256IsSkipped(t *testing.T) {
	zm := NewZM(types.T_decimal256, 4)
	value, err := types.ParseDecimal256("12.3400", 65, 4)
	require.NoError(t, err)

	UpdateZM(zm, types.EncodeDecimal256(&value))
	require.False(t, zm.IsInited())
	require.Nil(t, zm.GetMin())
	require.Nil(t, zm.GetMax())

	zm.setInited()
	require.Nil(t, zm.GetMin())
	require.Nil(t, zm.GetMax())
}

func TestZmStringCompose(t *testing.T) {
	packer := types.NewPacker()
	packer.EncodeStringType([]byte("0123456789.0123456789.0123456789."))
	packer.EncodeInt32(42)

	zm1 := BuildZM(types.T_varchar, packer.Bytes())
	require.NotPanics(t, func() {
		t.Log(zm1.StringForCompose())
	})

	packer.Reset()

	packer.EncodeStringType([]byte("0123456789."))
	packer.EncodeInt32(42)

	zm2 := BuildZM(types.T_varchar, packer.Bytes())
	require.NotPanics(t, func() {
		t.Log(zm2.StringForCompose())
	})

}

func TestZM(t *testing.T) {
	int64v := int64(100)
	zm1 := BuildZM(types.T_int64, types.EncodeInt64(&int64v))
	require.Equal(t, int64v, zm1.GetMin())
	require.Equal(t, int64v, zm1.GetMax())

	i64l := int64v - 200
	i64h := int64v + 100
	require.True(t, zm1.ContainsKey(types.EncodeInt64(&int64v)))
	require.False(t, zm1.ContainsKey(types.EncodeInt64(&i64l)))
	require.False(t, zm1.ContainsKey(types.EncodeInt64(&i64h)))

	UpdateZMAny(zm1, i64l)
	t.Log(zm1.String())
	require.True(t, zm1.ContainsKey(types.EncodeInt64(&int64v)))
	require.True(t, zm1.ContainsKey(types.EncodeInt64(&i64l)))
	require.False(t, zm1.ContainsKey(types.EncodeInt64(&i64h)))

	UpdateZMAny(zm1, i64h)
	t.Log(zm1.String())
	require.True(t, zm1.ContainsKey(types.EncodeInt64(&int64v)))
	require.True(t, zm1.ContainsKey(types.EncodeInt64(&i64l)))
	require.True(t, zm1.ContainsKey(types.EncodeInt64(&i64h)))

	minv := bytes.Repeat([]byte{0x00}, 31)
	maxv := bytes.Repeat([]byte{0xff}, 31)
	maxv[3] = 0x00

	v2 := bytes.Repeat([]byte{0x00}, 29)
	v3 := bytes.Repeat([]byte{0x00}, 30)

	zm2 := BuildZM(types.T_varchar, minv)
	require.False(t, zm2.ContainsKey([]byte("")))
	require.False(t, zm2.ContainsKey(v2))
	require.True(t, zm2.ContainsKey(v3))

	UpdateZM(zm2, maxv)
	require.False(t, zm2.MaxTruncated())
	t.Log(zm2.String())
	require.True(t, zm2.ContainsKey(maxv))

	maxv[3] = 0xff
	UpdateZM(zm2, maxv)
	t.Log(zm2.String())
	require.True(t, zm2.MaxTruncated())

	v4 := bytes.Repeat([]byte{0xff}, 100)
	require.True(t, zm2.ContainsKey(v4))

	buf, _ := zm2.Marshal()
	zm3 := DecodeZM(buf)
	t.Log(zm3.String())
	require.Equal(t, zm2.GetMinBuf(), zm3.GetMinBuf())
	require.Equal(t, zm2.GetMaxBuf(), zm3.GetMaxBuf())
	require.True(t, zm3.MaxTruncated())

	{ // bit
		v := uint64(500)
		zm := BuildZM(types.T_bit, types.EncodeUint64(&v))
		require.Equal(t, v, zm.GetMin())
		require.Equal(t, v, zm.GetMax())

		vMin := v - 200
		vMax := v + 100
		require.True(t, zm.ContainsKey(types.EncodeUint64(&v)))
		require.False(t, zm.ContainsKey(types.EncodeUint64(&vMin)))
		require.False(t, zm.ContainsKey(types.EncodeUint64(&vMax)))

		UpdateZMAny(zm, vMin)
		t.Log(zm.String())
		require.True(t, zm.ContainsKey(types.EncodeUint64(&v)))
		require.True(t, zm.ContainsKey(types.EncodeUint64(&vMin)))
		require.False(t, zm.ContainsKey(types.EncodeUint64(&vMax)))

		UpdateZMAny(zm, vMax)
		t.Log(zm.String())
		require.True(t, zm.ContainsKey(types.EncodeUint64(&v)))
		require.True(t, zm.ContainsKey(types.EncodeUint64(&vMin)))
		require.True(t, zm.ContainsKey(types.EncodeUint64(&vMax)))

		require.Equal(t, vMin, zm.GetMin())
		require.Equal(t, vMax, zm.GetMax())
	}
}

func TestPrefixInRange(t *testing.T) {
	zm := BuildZM(types.T_varchar, []byte("bbb"))
	UpdateZM(zm, []byte("ddd"))

	// hint=0: [lb, ub] — same as PrefixBetween
	require.True(t, zm.PrefixInRange([]byte("aaa"), []byte("eee"), 0))
	require.True(t, zm.PrefixInRange([]byte("bbb"), []byte("ddd"), 0))
	require.False(t, zm.PrefixInRange([]byte("eee"), []byte("fff"), 0))

	// hint=1: (lb, ub] — max must be strictly > lb
	require.True(t, zm.PrefixInRange([]byte("aaa"), []byte("ccc"), 1))
	require.True(t, zm.PrefixInRange([]byte("bbb"), []byte("ddd"), 1))
	require.False(t, zm.PrefixInRange([]byte("ddd"), []byte("fff"), 1))

	// hint=2: [lb, ub) — min must be strictly < ub
	require.True(t, zm.PrefixInRange([]byte("aaa"), []byte("eee"), 2))
	require.True(t, zm.PrefixInRange([]byte("bbb"), []byte("ddd"), 2))
	require.False(t, zm.PrefixInRange([]byte("aaa"), []byte("bbb"), 2))

	// hint=3: (lb, ub) — both strict
	require.True(t, zm.PrefixInRange([]byte("aaa"), []byte("eee"), 3))
	require.False(t, zm.PrefixInRange([]byte("ddd"), []byte("fff"), 3))
	require.False(t, zm.PrefixInRange([]byte("aaa"), []byte("bbb"), 3))
}

func TestPrefixInIsIndependentOfNeedleOrder(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	zm := BuildZM(types.T_varchar, []byte("az"))
	UpdateZM(zm, []byte("c"))

	for _, needles := range [][]string{
		{"a", "ab"},
		{"ab", "a"},
		{"x", "a", "ab"},
	} {
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		for _, needle := range needles {
			require.NoError(t, vector.AppendBytes(vec, []byte(needle), false, mp))
		}
		require.True(t, zm.PrefixIn(vec), "needles %v must match", needles)
		vec.Free(mp)
	}

	miss := vector.NewVec(types.T_varchar.ToType(), mp)
	defer miss.Free(mp)
	for _, needle := range []string{"x", "xy"} {
		require.NoError(t, vector.AppendBytes(miss, []byte(needle), false, mp))
	}
	require.False(t, zm.PrefixIn(miss))
}

func TestInRangeZM(t *testing.T) {
	v10 := int64(10)
	v20 := int64(20)
	zm := BuildZM(types.T_int64, types.EncodeInt64(&v10))
	UpdateZMAny(zm, v20)

	lb5 := types.EncodeInt64(&[]int64{5}[0])
	ub25 := types.EncodeInt64(&[]int64{25}[0])
	lb10 := types.EncodeInt64(&v10)
	ub20 := types.EncodeInt64(&v20)

	// hint=0: [lb, ub]
	require.True(t, zm.InRange(lb5, ub25, 0))
	require.True(t, zm.InRange(lb10, ub20, 0))

	// hint=1: (lb, ub] — must have values > lb
	require.True(t, zm.InRange(lb5, ub25, 1))
	require.True(t, zm.InRange(lb10, ub20, 1))
	ub10 := types.EncodeInt64(&v10)
	lb20 := types.EncodeInt64(&v20)
	require.False(t, zm.InRange(lb20, ub25, 1))

	// hint=2: [lb, ub) — must have values < ub
	require.True(t, zm.InRange(lb5, ub25, 2))
	require.False(t, zm.InRange(lb5, ub10, 2))

	// hint=3: (lb, ub) — both strict
	require.True(t, zm.InRange(lb5, ub25, 3))
	require.False(t, zm.InRange(lb20, ub25, 3))
	require.False(t, zm.InRange(lb5, ub10, 3))
}

func TestZMSum(t *testing.T) {
	testIntSum(t, types.T_int8)
	testIntSum(t, types.T_int16)
	testIntSum(t, types.T_int32)
	testIntSum(t, types.T_int64)
	testUIntSum(t, types.T_uint8)
	testUIntSum(t, types.T_uint16)
	testUIntSum(t, types.T_uint32)
	testUIntSum(t, types.T_uint64)
	testUIntSum(t, types.T_bit)
	testFloatSum(t, types.T_float32)
	testFloatSum(t, types.T_float64)
	testDecimal64Sum(t)
}

func testIntSum(t *testing.T, zmType types.T) {
	zm := NewZM(zmType, 0)
	zm.setInited()
	require.Equal(t, int64(0), zm.GetSum())
	sum := int64(100)
	zm.SetSum(types.EncodeFixed(sum))
	require.Equal(t, sum, zm.GetSum())
}

func testUIntSum(t *testing.T, zmType types.T) {
	zm := NewZM(zmType, 0)
	zm.setInited()
	require.Equal(t, uint64(0), zm.GetSum())
	sum := uint64(100)
	zm.SetSum(types.EncodeFixed(sum))
	require.Equal(t, sum, zm.GetSum())
}

func testFloatSum(t *testing.T, zmType types.T) {
	zm := NewZM(zmType, 0)
	zm.setInited()
	require.Equal(t, float64(0), zm.GetSum())
	sum := float64(100)
	zm.SetSum(types.EncodeFixed(sum))
	require.Equal(t, sum, zm.GetSum())
}

func testDecimal64Sum(t *testing.T) {
	zm := NewZM(types.T_decimal64, 0)
	zm.setInited()
	require.Equal(t, types.Decimal64(0), zm.GetSum())
	sum := types.Decimal64(100)
	zm.SetSum(types.EncodeFixed(sum))
	require.Equal(t, sum, zm.GetSum())
}

func BenchmarkZM(b *testing.B) {
	vec := testutils.MockVector(types.T_char.ToType(), 10000, true, nil)
	defer containers.ReleaseVector(vec)
	var bs [][]byte
	for i := 0; i < vec.Length(); i++ {
		bs = append(bs, vec.GetValue(i).([]byte))
	}

	zm := NewZM(vec.GetType().Oid, 0)
	b.Run("build-bytes-zm", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			UpdateZM(zm, bs[i%vec.Length()])
		}
	})
	b.Run("get-bytes-zm", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			zm.GetMin()
		}
	})

	vec = testutils.MockVector(types.T_float64.ToType(), 10000, true, nil)
	defer containers.ReleaseVector(vec)
	var vs []float64
	for i := 0; i < vec.Length(); i++ {
		vs = append(vs, vec.GetValue(i).(float64))
	}

	zm = NewZM(vec.GetType().Oid, 0)
	b.Run("build-f64-zm", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N*5; i++ {
			k := types.EncodeFloat64(&vs[i%vec.Length()])
			UpdateZM(zm, k)
		}
	})
	b.Run("get-f64-zm", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N*5; i++ {
			zm.GetMax()
		}
	})
}

func BenchmarkUpdateZMVector(b *testing.B) {
	zm := NewZM(types.T_int64, 0)
	tnVec := testutils.MockVector(types.T_int64.ToType(), 10000, false, nil)
	defer containers.ReleaseVector(tnVec)
	vec := tnVec

	b.Run("update-vector", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			BatchUpdateZM(zm, vec)
		}
	})
}

// ZM.getValue enumerated only vecf32/vecf64 and PANICS on its default, so a
// bf16/f16/int8/uint8 vector ZM crashed the process. The user-visible symptom
// was mo_table_col_max panicking on a table that merely CONTAINED such a column.
//
// Array ZMs are not inited by the normal update path (see TestZMArray), so this
// drives getValue through GetMin/GetMax on a ZM whose buffers are set directly —
// the shape a persisted/legacy inited array ZM takes.
func TestZMNarrowVectorGetValue(t *testing.T) {
	check := func(name string, oid types.T, payload []byte, want any) {
		t.Helper()
		zm := NewZM(oid, 0)
		// updateMinString/updateMaxString also write the length header byte;
		// copying into GetMinBuf() alone is a no-op on a fresh ZM (its length
		// starts at 0). Payloads here are <= 30 bytes so nothing is truncated.
		require.LessOrEqual(t, len(payload), 30, name+" payload fits the ZM buffer")
		zm.updateMinString(payload)
		zm.updateMaxString(payload)
		zm.setInited()
		require.NotPanics(t, func() {
			require.Equal(t, want, zm.GetMin(), name+" min")
			require.Equal(t, want, zm.GetMax(), name+" max")
		}, name)
	}

	bf := types.Float32ToBF16Slice([]float32{1, 2, 3})
	check("bf16", types.T_array_bf16, types.ArrayToBytes[types.BF16](bf), bf)

	f16 := types.Float32ToFloat16Slice([]float32{1, 2, 3})
	check("f16", types.T_array_float16, types.ArrayToBytes[types.Float16](f16), f16)

	i8 := []int8{-1, 0, 7}
	check("int8", types.T_array_int8, types.ArrayToBytes[int8](i8), i8)

	u8 := []uint8{1, 128, 255}
	check("uint8", types.T_array_uint8, types.ArrayToBytes[uint8](u8), u8)
}

func TestZMArithmeticOverflowIsUnknown(t *testing.T) {
	for _, tc := range []struct {
		name        string
		typ         types.T
		left, right any
		op          byte
	}{
		{"signed addition", types.T_int64, int64(math.MaxInt64), int64(1), '+'},
		{"signed subtraction", types.T_int64, int64(math.MinInt64), int64(1), '-'},
		{"signed multiplication", types.T_int64, int64(math.MinInt64), int64(-1), '*'},
		{"unsigned addition", types.T_uint64, uint64(math.MaxUint64), uint64(1), '+'},
		{"unsigned subtraction", types.T_uint64, uint64(0), uint64(1), '-'},
		{"unsigned multiplication", types.T_uint64, uint64(math.MaxUint64), uint64(2), '*'},
		{"float32 overflow", types.T_float32, float32(math.MaxFloat32), float32(2), '*'},
		{"float64 overflow", types.T_float64, float64(math.MaxFloat64), float64(2), '*'},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := makeZM(tc.typ, 0, tc.left, tc.left)
			right := makeZM(tc.typ, 0, tc.right, tc.right)
			scratch := makeZM(tc.typ, 0, tc.left, tc.left)
			var result ZM
			switch tc.op {
			case '+':
				result = ZMPlus(left, right, scratch)
			case '-':
				result = ZMMinus(left, right, scratch)
			case '*':
				result = ZMMulti(left, right, scratch)
			}
			require.False(t, result.IsInited(), "overflow must retain the block for row evaluation")
		})
	}
}

// big.Int supplies an independent oracle for every integer width, including
// multiplication's asymmetric MinInt / -1 boundary.
func checkIntegerArithmeticOracle[T constraints.Integer](t *testing.T, values []T, minimum, maximum string) {
	t.Helper()
	low, _ := new(big.Int).SetString(minimum, 10)
	high, _ := new(big.Int).SetString(maximum, 10)
	number := func(v T) *big.Int {
		var text string
		if v < 0 {
			text = strconv.FormatInt(int64(v), 10)
		} else {
			text = strconv.FormatUint(uint64(v), 10)
		}
		n, ok := new(big.Int).SetString(text, 10)
		require.True(t, ok)
		return n
	}
	for _, a := range values {
		for _, b := range values {
			for _, op := range []byte{'+', '-', '*'} {
				expected := new(big.Int)
				switch op {
				case '+':
					expected.Add(number(a), number(b))
				case '-':
					expected.Sub(number(a), number(b))
				case '*':
					expected.Mul(number(a), number(b))
				}
				result, valid := checkedIntegerArithmetic(a, b, op)
				require.Equal(t, expected.Cmp(low) >= 0 && expected.Cmp(high) <= 0, valid, "%v %c %v", a, op, b)
				if valid {
					require.Equal(t, expected.String(), number(result).String(), "%v %c %v", a, op, b)
				}
			}
		}
	}
}

func TestCheckedIntegerArithmeticOracle(t *testing.T) {
	checkIntegerArithmeticOracle(t, []int8{math.MinInt8, -65, -1, 0, 1, 64, math.MaxInt8}, "-128", "127")
	checkIntegerArithmeticOracle(t, []int16{math.MinInt16, -16385, -1, 0, 1, 16384, math.MaxInt16}, "-32768", "32767")
	checkIntegerArithmeticOracle(t, []int32{math.MinInt32, -1073741825, -1, 0, 1, 1073741824, math.MaxInt32}, "-2147483648", "2147483647")
	checkIntegerArithmeticOracle(t, []int64{math.MinInt64, math.MinInt64 + 1, -4611686018427387905, -1, 0, 1, 4611686018427387904, math.MaxInt64}, "-9223372036854775808", "9223372036854775807")
	checkIntegerArithmeticOracle(t, []uint8{0, 1, 127, 128, math.MaxUint8}, "0", "255")
	checkIntegerArithmeticOracle(t, []uint16{0, 1, 32767, 32768, math.MaxUint16}, "0", "65535")
	checkIntegerArithmeticOracle(t, []uint32{0, 1, 2147483647, 2147483648, math.MaxUint32}, "0", "4294967295")
	checkIntegerArithmeticOracle(t, []uint64{0, 1, 9223372036854775807, 9223372036854775808, math.MaxUint64}, "0", "18446744073709551615")
}

func BenchmarkZMArithmetic(b *testing.B) {
	for _, tc := range []struct {
		name     string
		typ      types.T
		min, max any
	}{
		{"int64", types.T_int64, int64(-100), int64(100)},
		{"float64", types.T_float64, float64(-100), float64(100)},
	} {
		left, right := makeZM(tc.typ, 0, tc.min, tc.max), makeZM(tc.typ, 0, tc.min, tc.max)
		for _, op := range []struct {
			name     string
			evaluate func(ZM, ZM, ZM) ZM
		}{
			{"add", ZMPlus}, {"subtract", ZMMinus}, {"multiply", ZMMulti},
		} {
			b.Run(tc.name+"/"+op.name, func(b *testing.B) {
				scratch := NewZM(tc.typ, 0)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					scratch = op.evaluate(left, right, scratch)
				}
				if !scratch.IsInited() {
					b.Fatal("finite in-range arithmetic must retain usable metadata")
				}
			})
		}
	}
}

func TestZMFloatArithmeticBounds(t *testing.T) {
	for _, typ := range []types.T{types.T_float32, types.T_float64} {
		maximum, smallest := float64(math.MaxFloat64), math.SmallestNonzeroFloat64
		if typ == types.T_float32 {
			maximum, smallest = float64(math.MaxFloat32), float64(math.SmallestNonzeroFloat32)
		}
		for _, tc := range []struct {
			name                             string
			op                               byte
			min1, max1, min2, max2, min, max float64
			valid                            bool
		}{
			{"rounded addition", '+', 1e-30, 1e-30, 1, 1, 1, 1, true},
			{"underflow remains usable", '*', smallest, smallest, 0.5, 0.5, 0, 0, true},
			{"addition overflow", '+', maximum, maximum, maximum, maximum, 0, 0, false},
			{"subtraction overflow", '-', -maximum, -maximum, maximum, maximum, 0, 0, false},
			{"one unsafe endpoint", '+', -maximum, 0, -maximum, 0, 0, 0, false},
			{"one unsafe corner", '*', -1, maximum, 0, 2, 0, 0, false},
			{"nonfinite input", '*', math.Inf(1), math.Inf(1), 0, 0, 0, 0, false},
			{"NaN input", '+', math.NaN(), math.NaN(), 1, 1, 0, 0, false},
		} {
			t.Run(typ.String()+"/"+tc.name, func(t *testing.T) {
				makeFloatZM := func(min, max float64) ZM {
					if typ == types.T_float32 {
						return makeZM(typ, 0, float32(min), float32(max))
					}
					return makeZM(typ, 0, min, max)
				}
				left, right := makeFloatZM(tc.min1, tc.max1), makeFloatZM(tc.min2, tc.max2)
				var result ZM
				switch tc.op {
				case '+':
					result = ZMPlus(left, right, nil)
				case '-':
					result = ZMMinus(left, right, nil)
				case '*':
					result = ZMMulti(left, right, nil)
				}
				require.Equal(t, tc.valid, result.IsInited())
				if tc.valid {
					require.Equal(t, makeFloatZM(tc.min, tc.max), result)
				}
			})
		}
	}
}

// TestZMJsonBoundIsRawPrefix builds the zone map of a JSON document longer
// than a bound holds: the bounds are 30-byte prefixes, not documents, so
// reading or printing them must not decode them as JSON.
func TestZMJsonBoundIsRawPrefix(t *testing.T) {
	mp := mpool.MustNewZero()
	doc, err := types.ParseStringToByteJson(`{"name":"a fairly long json document","tags":["x","y","z"],"n":12345}`)
	require.NoError(t, err)
	raw, err := types.EncodeJson(doc)
	require.NoError(t, err)
	require.Greater(t, len(raw), 30)

	vec := vector.NewVec(types.T_json.ToType(), mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendBytes(vec, raw, false, mp))
	zm := NewZM(types.T_json, 0)
	require.NoError(t, BatchUpdateZM(zm, vec))

	require.NotPanics(t, func() {
		require.Equal(t, raw[:30], zm.GetMin())
		require.Len(t, zm.GetMax(), 30)
		_ = zm.String()
	})
}
