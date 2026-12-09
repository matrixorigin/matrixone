// Copyright 2022 Matrix Origin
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

package docfilter

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestCbitmapFilter(t *testing.T) {
	mp := mpool.MustNewZero()
	present := []int64{1, 2, 3, 4, 5}
	v := buildIntVec(t, mp, types.T_int64.ToType(), present, nil)
	defer v.Free(mp)

	payload, ok, err := BuildCbitmapBytes(v)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, payload)

	f, err := NewCbitmapFilter(payload)
	require.NoError(t, err)
	require.True(t, f.Valid())

	for i := range present {
		require.True(t, f.Test(v.GetRawBytesAt(i)), "value %d present", present[i])
	}
	absent := buildIntVec(t, mp, types.T_int64.ToType(), []int64{0, 6, 999, 1 << 20}, nil)
	defer absent.Free(mp)
	for i := 0; i < absent.Length(); i++ {
		require.False(t, f.Test(absent.GetRawBytesAt(i)))
	}

	probe := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 6, 5, 0}, map[int]bool{3: true})
	defer probe.Free(mp)
	require.Equal(t, []uint8{1, 0, 1, 0}, f.TestVector(probe, nil))

	// share independence
	a := f.Share()
	a.Free()
	require.True(t, f.Valid())
	require.True(t, f.Test(v.GetRawBytesAt(0)))

	// over-budget id SPAN -> ok=false (caller selects Sorted64). With the
	// base offset on (default), feasibility is span-based, so a lone huge value
	// (span 0) is feasible — it's a set whose SPAN exceeds the cap that falls
	// back. {0, MaxCbitmapBits+10} spans past the cap either way (base 0).
	big := buildIntVec(t, mp, types.T_int64.ToType(), []int64{0, int64(MaxCbitmapBits) + 10}, nil)
	defer big.Free(mp)
	_, ok, err = buildCbitmapBytesCap(big, MaxCbitmapBits, CbitmapUseOffset)
	require.NoError(t, err)
	require.False(t, ok)
}

// TestCbitmapNegativeInt32 verifies negative int32 values — which zero-extend to
// large uint64 (int32 -1 -> 0xFFFFFFFF = 4294967295, NOT the int64 -1 pattern) —
// are handled consistently across build (C decode), Test (Go rawIntToUint64),
// and TestVector (C decode). It also shows the offset layout makes a clustered
// all-negative set feasible, where the value-indexed layout cannot (max ~4.3B).
func TestCbitmapNegativeInt32(t *testing.T) {
	mp := mpool.MustNewZero()
	orig := CbitmapUseOffset
	defer func() { CbitmapUseOffset = orig }()

	// All-negative, clustered: uint64(int32(-1)) ~= 4.29B (max), uint64(int32(
	// -1000)) (min) -> span ~999.
	present := []int32{-1000, -100, -50, -1}
	v := buildIntVec(t, mp, types.T_int32.ToType(), present, nil)
	defer v.Free(mp)

	// Without offset: max ~4.29B >> MaxCbitmapBits -> infeasible -> CRoaring.
	CbitmapUseOffset = false
	_, ok, err := buildCbitmapBytesCap(v, MaxCbitmapBits, CbitmapUseOffset)
	require.NoError(t, err)
	require.False(t, ok, "negative int32 max (~4.3B) exceeds the cap without offset")

	// With offset: span ~999 -> feasible, membership exact.
	CbitmapUseOffset = true
	payload, ok, err := buildCbitmapBytesCap(v, MaxCbitmapBits, CbitmapUseOffset)
	require.NoError(t, err)
	require.True(t, ok, "offset makes the narrow negative span feasible")

	f, err := NewCbitmapFilter(payload)
	require.NoError(t, err)
	defer f.Free()

	for i := range present {
		require.True(t, f.Test(v.GetRawBytesAt(i)), "value %d present", present[i])
	}
	// absent: negatives inside the span but unset, plus positives (below base).
	absent := buildIntVec(t, mp, types.T_int32.ToType(), []int32{-2, -999, -101, 0, 5}, nil)
	defer absent.Free(mp)
	for i := 0; i < absent.Length(); i++ {
		require.False(t, f.Test(absent.GetRawBytesAt(i)), "row %d should be absent", i)
	}
	// TestVector (C decode) must agree with Test (Go decode) on the same data.
	require.Equal(t, []uint8{1, 1, 1, 1}, f.TestVector(v, nil))
}

func TestCbitmapConstVector(t *testing.T) {
	runConstVectorFilterTest(t, func(t *testing.T, v *vector.Vector) constProbeFilter {
		data, ok, err := buildCbitmapBytesCap(v, MaxCbitmapBits, CbitmapUseOffset)
		require.NoError(t, err)
		require.True(t, ok, "small ints should fit a dense cbitmap")
		f, err := NewCbitmapFilter(data)
		require.NoError(t, err)
		return f
	})
}

func TestBuildIntegerFilterStaleNullBits(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, nil)
	defer v.Free(mp)
	v.SetNull(18)
	require.Equal(t, uint64(10), integerValueCountUpperBound(v))

	payload, err := BuildSorted64Bytes(v)
	require.NoError(t, err)
	f, err := NewSorted64Filter(payload)
	require.NoError(t, err)
	defer f.Free()
	require.Equal(t, []uint8{1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, f.TestVector(v, nil))
}

// integerValueRangeRowwise is the row-by-row reference of integerValueRange.
func integerValueRangeRowwise(v *vector.Vector) integerRange {
	rows := v.Length()
	if v.IsConst() {
		if v.IsConstNull() || rows == 0 {
			rows = 0
		} else {
			rows = 1
		}
	}
	var r integerRange
	for i := 0; i < rows; i++ {
		if v.IsNull(uint64(i)) {
			continue
		}
		value := rawIntToUint64(v.GetRawBytesAt(i))
		if r.count == 0 {
			r.min, r.max = value, value
		} else {
			r.min = min(r.min, value)
			r.max = max(r.max, value)
		}
		r.count++
	}
	return r
}

func checkIntegerValueRange[T int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64](t *testing.T, mp *mpool.MPool, typ types.Type, rng *rand.Rand) {
	for _, n := range []int{0, 1, 2, 7, 64, 65, 1000, 5000} {
		for _, nullRate := range []float64{0, 0.005, 0.3, 1} {
			vals := make([]T, n)
			nullRows := map[int]bool{}
			for i := range vals {
				vals[i] = T(rng.Uint64())
				if rng.Float64() < nullRate {
					nullRows[i] = true
				}
			}
			v := buildIntVec(t, mp, typ, vals, nullRows)
			got, ok := integerValueRange(v)
			require.True(t, ok)
			require.Equal(t, integerValueRangeRowwise(v), got, "%s n=%d nullRate=%v", typ.String(), n, nullRate)
			if n > 1 {
				v.SetLength(n / 2)
				got, ok = integerValueRange(v)
				require.True(t, ok)
				require.Equal(t, integerValueRangeRowwise(v), got, "%s shrunk n=%d nullRate=%v", typ.String(), n, nullRate)
			}
			v.Free(mp)
		}
	}
	c, err := vector.NewConstFixed(typ, T(rng.Uint64()), 5, mp)
	require.NoError(t, err)
	got, ok := integerValueRange(c)
	require.True(t, ok)
	require.Equal(t, integerValueRangeRowwise(c), got)
	require.Equal(t, uint64(1), got.count)
	c.Free(mp)
	c = vector.NewConstNull(typ, 5, mp)
	got, ok = integerValueRange(c)
	require.True(t, ok)
	require.Equal(t, integerRange{}, got)
	c.Free(mp)
}

// integerValueRange over the typed column equals the row-by-row reference for
// every integer type, with and without NULLs.
func TestIntegerValueRangeMatchesRowwise(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewPCG(1, 2))
	checkIntegerValueRange[int8](t, mp, types.T_int8.ToType(), rng)
	checkIntegerValueRange[int16](t, mp, types.T_int16.ToType(), rng)
	checkIntegerValueRange[int32](t, mp, types.T_int32.ToType(), rng)
	checkIntegerValueRange[int64](t, mp, types.T_int64.ToType(), rng)
	checkIntegerValueRange[uint8](t, mp, types.T_uint8.ToType(), rng)
	checkIntegerValueRange[uint16](t, mp, types.T_uint16.ToType(), rng)
	checkIntegerValueRange[uint32](t, mp, types.T_uint32.ToType(), rng)
	checkIntegerValueRange[uint64](t, mp, types.T_uint64.ToType(), rng)
	_, ok := integerValueRange(vector.NewVec(types.T_varchar.ToType(), mp))
	require.False(t, ok)
	_, ok = integerValueRange(nil)
	require.False(t, ok)
}

func TestPagedBitmap(t *testing.T) {
	mp := mpool.MustNewZero()
	int64Vec := func(values []int64, nulls ...uint64) *vector.Vector {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(v, values, nil, mp))
		for _, row := range nulls {
			v.GetNulls().Add(row)
		}
		return v
	}
	for _, tc := range []struct {
		name   string
		chunks [][]int64
		sparse bool
		want   MembershipFilter
	}{
		{name: "dense across a page", chunks: [][]int64{{65530, 65535, 65531}, {65536, 65540, 65531}}, want: &CbitmapFilter{}},
		{name: "negative keys", chunks: [][]int64{{-1, -2, 0, 4}}, want: &CSorted64Filter{}},
		{name: "wide range", chunks: [][]int64{{1, 1 << 40, 1 << 50}}, want: &CSorted64Filter{}},
		{name: "sparse pages", chunks: [][]int64{func() []int64 {
			keys := make([]int64, 200)
			for i := range keys {
				keys[i] = int64(i) << 20
			}
			return keys
		}()}, sparse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admission := &recordingMemoryAdmission{grant: true}
			p, err := NewPagedBitmap(admission)
			require.NoError(t, err)
			defer p.Free()
			var all []int64
			sparse := false
			for _, chunk := range tc.chunks {
				v := int64Vec(append(chunk, 99), uint64(len(chunk)))
				got, err := p.Add(v)
				v.Free(mp)
				require.NoError(t, err)
				sparse = sparse || got
				all = append(all, chunk...)
			}
			require.Equal(t, tc.sparse, sparse)
			if tc.sparse {
				return
			}
			keys, free, err := p.Keys()
			require.NoError(t, err)
			got := vector.MustFixedColNoTypeCheck[uint64](keys)
			require.True(t, slices.IsSorted(got))
			free()
			f, count, err := p.Build(context.Background(), admission)
			require.NoError(t, err)
			defer f.Free()
			require.IsType(t, tc.want, f)
			distinct := map[int64]bool{}
			for _, k := range all {
				distinct[k] = true
				require.True(t, f.Test(types.EncodeFixed(k)), k)
			}
			require.EqualValues(t, len(distinct), count)
			require.Len(t, got, len(distinct))
			n, err := ExactKeyCount(f)
			require.NoError(t, err)
			require.Equal(t, count, n)
			require.False(t, f.Test(types.EncodeFixed(int64(99))), "NULL rows are not added")
		})
	}
	empty, err := NewPagedBitmap(nil)
	require.NoError(t, err)
	f, count, err := empty.Build(context.Background(), nil)
	require.NoError(t, err)
	require.Nil(t, f)
	require.Zero(t, count)
	empty.Free()
}

func TestPagedBitmapMembership(t *testing.T) {
	mp := mpool.MustNewZero()
	var keys []int64
	for i := int64(0); i < 10000; i++ {
		keys = append(keys, 60000+i, 1<<40+i)
	}
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
	admission := &recordingMemoryAdmission{grant: true}
	p, err := NewPagedBitmap(admission)
	require.NoError(t, err)
	sparse, err := p.Add(v)
	require.NoError(t, err)
	require.False(t, sparse)
	f, count, err := p.Build(context.Background(), admission)
	require.NoError(t, err)
	p.Free()
	require.IsType(t, &CPagedBitmapFilter{}, f)
	require.EqualValues(t, len(keys), count)

	present := map[int64]bool{}
	for _, k := range keys {
		present[k] = true
	}
	probe := append([]int64{0, 59999, 65535, 65536, 69999, 70000, 1<<40 - 1, 1<<40 + 9999, 1<<40 + 10000, -1}, keys[:100]...)
	for _, k := range probe {
		require.Equal(t, present[k], f.Test(types.EncodeFixed(k)), k)
	}
	pv := vector.NewVec(types.T_int64.ToType(), mp)
	defer pv.Free(mp)
	require.NoError(t, vector.AppendFixedList(pv, probe, nil, mp))
	pv.GetNulls().Add(2)
	got := f.TestVector(pv, nil)
	for i, k := range probe {
		require.Equal(t, present[k] && i != 2, got[i] == 1, k)
	}

	n, err := ExactKeyCount(f)
	require.NoError(t, err)
	require.EqualValues(t, len(keys), n)
	all, err := CExactMembershipKeys(f)
	require.NoError(t, err)
	require.Len(t, all, len(keys))
	require.True(t, slices.IsSorted(all))
	m, err := CExactMembershipOf(f)
	require.NoError(t, err)
	require.Equal(t, TagPagedBitmap, m.Kind)

	data, err := MarshalWithMemoryAdmission(f, nil)
	require.NoError(t, err)
	require.Equal(t, TagPagedBitmap, data[0])
	g, err := New(data)
	require.NoError(t, err)
	for _, k := range probe {
		require.Equal(t, present[k], g.Test(types.EncodeFixed(k)), k)
	}
	g.Free()
	_, err = New(data[:len(data)-8])
	require.Error(t, err)
	dup := append(append([]byte{}, data...), data[9:]...)
	dup[1] = 3
	_, err = New(dup)
	require.Error(t, err)

	share := TryShare(f)
	require.NotNil(t, share)
	released := len(admission.released)
	f.Free()
	require.True(t, share.Test(types.EncodeFixed(keys[0])))
	require.Len(t, admission.released, released, "a share keeps the pages reserved")
	share.Free()
	require.Greater(t, len(admission.released), released)
	require.Nil(t, TryShare(f))
}

func TestPagedBitmapReservesBeforeAllocating(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendFixedList(v, []int64{1, 1 << 16, 2 << 16}, nil, mp))

	refused := &recordingMemoryAdmission{grant: false}
	p, err := NewPagedBitmap(refused)
	require.NoError(t, err)
	_, err = p.Add(v)
	require.Error(t, err)
	require.NotEmpty(t, refused.acquired)
	require.Zero(t, p.Count(), "a refused add allocates no page")
	p.Free()

	granted := &recordingMemoryAdmission{grant: true}
	p, err = NewPagedBitmap(granted)
	require.NoError(t, err)
	_, err = p.Add(v)
	require.NoError(t, err)
	require.Equal(t, 3*pagedBitmapPageBytes, p.reserved, "the reservation settles to the pages")
	other, err := NewPagedBitmap(granted)
	require.NoError(t, err)
	_, err = other.Add(v)
	require.NoError(t, err)
	require.NoError(t, p.Merge(other))
	require.Equal(t, 3*pagedBitmapPageBytes, p.reserved)
	p.Free()
	var acquired, released int64
	for _, b := range granted.acquired {
		acquired += b
	}
	for _, b := range granted.released {
		released += b
	}
	require.Equal(t, acquired, released)
}
