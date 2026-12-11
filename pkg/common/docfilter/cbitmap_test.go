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
	"encoding/binary"
	"maps"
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
		want   MembershipFilter
	}{
		{name: "dense across a page", chunks: [][]int64{{65530, 65535, 65531}, {65536, 65540, 65531}}, want: &CbitmapFilter{}},
		{name: "negative keys", chunks: [][]int64{{-1, -2, 0, 4}}, want: &CPagedBitmapFilter{}},
		{name: "wide range", chunks: [][]int64{{1, 1 << 40, 1 << 50}}, want: &CPagedBitmapFilter{}},
		{name: "lone keys", chunks: [][]int64{func() []int64 {
			keys := make([]int64, 200)
			for i := range keys {
				keys[i] = int64(i) << 20
			}
			return keys
		}()}, want: &CPagedBitmapFilter{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admission := &recordingMemoryAdmission{grant: true}
			p, err := NewPagedBitmap(admission)
			require.NoError(t, err)
			defer p.Free()
			var all []int64
			for _, chunk := range tc.chunks {
				v := int64Vec(append(chunk, 99), uint64(len(chunk)))
				err := p.Add(v)
				v.Free(mp)
				require.NoError(t, err)
				all = append(all, chunk...)
			}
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
	require.NoError(t, p.Add(v))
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
	m, err := CExactMembershipOf(f)
	require.NoError(t, err)
	require.Equal(t, TagPagedBitmap, m.Kind)

	data, err := Marshal(f)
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

// A build with a canceled context returns the cancellation, whether or not admission
// grants the memory to finalize.
func TestPagedBitmapBuildCanceled(t *testing.T) {
	for _, grant := range []bool{true, false} {
		mp := mpool.MustNewZero()
		v := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(v, []int64{1, 1 << 40}, nil, mp))
		admission := &recordingMemoryAdmission{grant: true}
		p, err := NewPagedBitmap(admission)
		require.NoError(t, err)
		require.NoError(t, p.Add(v))
		v.Free(mp)
		admission.grant = grant
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		f, _, err := p.Build(ctx, admission)
		require.Nil(t, f)
		require.ErrorIs(t, err, context.Canceled, "grant %v", grant)
		p.Free()
	}
}

// A loaded paged bitmap holds its payload's copy and a header, within the load bound,
// and answers as the set it was built from, for flat keys, offsets and bitmaps.
func TestPagedBitmapLoadBytesBoundsPayload(t *testing.T) {
	mp := mpool.MustNewZero()
	page := int64(1) << 13
	for _, tc := range []struct {
		name string
		keys func() []int64
	}{
		{"flat keys", func() []int64 {
			k := make([]int64, 0, 70000)
			for i := int64(0); i < 70000; i++ {
				k = append(k, i*2*page)
			}
			return k
		}},
		{"offsets", func() []int64 {
			k := make([]int64, 0, 65536*16)
			for p := int64(0); p < 65536; p++ {
				for j := int64(0); j < 16; j++ {
					k = append(k, p*2*page+j*7)
				}
			}
			return k
		}},
		{"bitmaps and a far key", func() []int64 {
			k := make([]int64, 0, 4*page+1)
			for i := int64(0); i < 4*page; i++ {
				k = append(k, i)
			}
			return append(k, 1<<60)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := tc.keys()
			v := vector.NewVec(types.T_int64.ToType(), mp)
			defer v.Free(mp)
			require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
			p, err := NewPagedBitmap(nil)
			require.NoError(t, err)
			require.NoError(t, p.Add(v))
			built, count, err := p.Build(context.Background(), nil)
			require.NoError(t, err)
			defer built.Free()
			require.IsType(t, &CPagedBitmapFilter{}, built)
			require.Equal(t, uint64(len(keys)), count)
			data, err := Marshal(built)
			require.NoError(t, err)
			require.Equal(t, TagPagedBitmap, data[0])
			f, err := NewCPagedBitmapFilter(data[1:])
			require.NoError(t, err)
			defer f.Free()
			bound, ok := pagedBitmapLoadBytes(data[1:])
			require.True(t, ok)
			held := (&PagedBitmap{ptr: f.ptr}).bytes()
			require.LessOrEqual(t, int64(len(data)-1), held)
			require.LessOrEqual(t, held, bound)
			n, err := ExactKeyCount(f)
			require.NoError(t, err)
			require.Equal(t, uint64(len(keys)), n)
			got := f.TestVector(v, nil)
			for i, hit := range got {
				require.Equal(t, uint8(1), hit, "key %d", keys[i])
			}
			miss := []byte{0, 0, 0, 0, 0, 0, 0, 0}
			binary.LittleEndian.PutUint64(miss, uint64(keys[0]+1))
			require.Equal(t, keys[1] == keys[0]+1, f.Test(miss))
			data[len(data)-1] ^= 0xff
			_, err = NewCPagedBitmapFilter(data[1 : len(data)-1])
			require.Error(t, err)
		})
	}
}

func TestPagedBitmapReservesBeforeAllocating(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendFixedList(v, []int64{1, 1 << 16, 2 << 16}, nil, mp))

	refused := &recordingMemoryAdmission{grant: false}
	p, err := NewPagedBitmap(refused)
	require.NoError(t, err)
	require.Error(t, p.Add(v))
	require.NotEmpty(t, refused.acquired)
	require.Zero(t, p.bytes(), "a refused add allocates nothing")
	p.Free()

	granted := &recordingMemoryAdmission{grant: true}
	p, err = NewPagedBitmap(granted)
	require.NoError(t, err)
	require.NoError(t, p.Add(v))
	require.Equal(t, p.bytes(), p.reserved, "the reservation settles to the memory held")
	other, err := NewPagedBitmap(granted)
	require.NoError(t, err)
	require.NoError(t, other.Add(v))
	require.NoError(t, p.Merge(other))
	require.Equal(t, p.bytes(), p.reserved)
	require.NoError(t, p.finalize())
	require.EqualValues(t, 3, p.count())
	require.Equal(t, p.bytes(), p.reserved)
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

type peakMemoryAdmission struct{ curr, peak int64 }

func (a *peakMemoryAdmission) Acquire(bytes int64) (int64, bool) {
	a.curr += bytes
	a.peak = max(a.peak, a.curr)
	return a.curr, true
}

func (a *peakMemoryAdmission) Release(bytes int64) int64 {
	a.curr -= bytes
	return a.curr
}

// The memory reserved stays within a step of the memory held: about 0.125 bytes per
// key for dense keys and 8 bytes per key plus the flat keys' bucket index, plus the key
// buffer's growth, for lone keys.
func TestPagedBitmapReservationFollowsMemoryHeld(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name    string
		key     func(int) int64
		perKey  float64
		peakKey float64
	}{
		{"dense", func(i int) int64 { return int64(i) }, 0.2, 0.3},
		{"lone", func(i int) int64 { return int64(i) << 20 }, 8.1, 24.5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admission := &peakMemoryAdmission{}
			p, err := NewPagedBitmap(admission)
			require.NoError(t, err)
			const batches, rows = 128, 8192
			for b := 0; b < batches; b++ {
				values := make([]int64, rows)
				for i := range values {
					values[i] = tc.key(b*rows + i)
				}
				v := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
				err := p.Add(v)
				v.Free(mp)
				require.NoError(t, err)
				require.Equal(t, p.bytes(), p.reserved)
			}
			require.NoError(t, p.finalize())
			n := float64(batches * rows)
			require.EqualValues(t, batches*rows, p.count())
			require.LessOrEqual(t, float64(p.bytes())/n, tc.perKey)
			require.LessOrEqual(t, float64(admission.peak), tc.peakKey*n+float64(pagedBitmapStepBytes))
			p.Free()
			require.Zero(t, admission.curr)
		})
	}
}

// sorted64 payloads are the ascending distinct keys, built from one vector or from
// chunks.
func TestSorted64SortsDistinctKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewPCG(7, 11))
	for _, tc := range []struct {
		name string
		n    int
		key  func() int64
	}{
		{"random", 100000, func() int64 { return int64(rng.Uint64()) }},
		{"duplicates", 50000, func() int64 { return int64(rng.IntN(3000)) << 44 }},
		{"few", 63, func() int64 { return int64(rng.Uint64()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([]int64, tc.n)
			want := map[uint64]bool{}
			for i := range values {
				values[i] = tc.key()
				want[uint64(values[i])] = true
			}
			expect := slices.Sorted(maps.Keys(want))
			half := len(values) / 2
			first := buildIntVec(t, mp, types.T_int64.ToType(), values[:half], nil)
			defer first.Free(mp)
			second := buildIntVec(t, mp, types.T_int64.ToType(), values[half:], nil)
			defer second.Free(mp)
			whole := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
			defer whole.Free(mp)
			one, err := NewForC(whole, nil)
			require.NoError(t, err)
			defer one.Free()
			chunks, err := newForCChunks(func(fn func(*vector.Vector) error) error {
				if err := fn(first); err != nil {
					return err
				}
				return fn(second)
			}, uint64(len(values)), 0, nil)
			require.NoError(t, err)
			defer chunks.Free()
			for _, f := range []MembershipFilter{one, chunks} {
				require.IsType(t, &CSorted64Filter{}, f)
				data, err := f.(*CSorted64Filter).taggedBytes()
				require.NoError(t, err)
				got := make([]uint64, (len(data)-9)/8)
				for i := range got {
					got[i] = types.DecodeFixed[uint64](data[9+8*i : 17+8*i])
				}
				require.Equal(t, expect, got)
			}
		})
	}
}

// TestVectorInto writes an exact C membership's result into the buffer, with every
// stale byte overwritten, and returns what TestVector returns.
func TestTestVectorIntoReusesBuffer(t *testing.T) {
	mp := mpool.MustNewZero()
	keys := make([]int64, 2000)
	for i := range keys {
		keys[i] = int64(i) * 3
	}
	kv := buildIntVec(t, mp, types.T_int64.ToType(), keys, nil)
	defer kv.Free(mp)
	cbm, err := NewForC(kv, nil)
	require.NoError(t, err)
	defer cbm.Free()
	sparse := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 1 << 40, 1 << 50, 3}, nil)
	defer sparse.Free(mp)
	sorted, err := NewForC(sparse, nil)
	require.NoError(t, err)
	defer sorted.Free()
	roaring, err := NewCRoaringFilter(must(BuildCRoaringBytes(kv)))
	require.NoError(t, err)
	defer roaring.Free()
	p, err := NewPagedBitmap(nil)
	require.NoError(t, err)
	require.NoError(t, p.Add(kv))
	require.NoError(t, p.finalize())
	paged := p.membership()
	p.Free()
	defer paged.Free()

	probe := make([]int64, 100)
	for i := range probe {
		probe[i] = int64(i)
	}
	probe[1] = 1 << 40
	pv := buildIntVec(t, mp, types.T_int64.ToType(), probe, map[int]bool{3: true, 99: true})
	defer pv.Free(mp)
	for _, f := range []MembershipFilter{cbm, sorted, roaring, paged} {
		buf := slices.Repeat([]uint8{1}, 128)
		got := TestVectorInto(f, pv, buf)
		require.Equal(t, f.TestVector(pv, nil), got)
		require.Same(t, &buf[0], &got[0])
		require.Len(t, got, len(probe))
		require.Len(t, TestVectorInto(f, pv, nil), len(probe))
	}
}

// A merge of collectors holding disjoint dense pages reserves memory a few times, not
// once per allocation step: each refused budget repeats the merge.
func TestPagedBitmapMergeReservesOnce(t *testing.T) {
	mp := mpool.MustNewZero()
	admission := &recordingMemoryAdmission{grant: true}
	parts := make([]*PagedBitmap, 12)
	for c := range parts {
		p, err := NewPagedBitmap(admission)
		require.NoError(t, err)
		for b := 0; b < 200; b++ {
			values := make([]int64, 4096)
			base := int64((c*200 + b) * 8192)
			for i := range values {
				values[i] = base + int64(i)*2
			}
			v := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
			require.NoError(t, p.Add(v))
			v.Free(mp)
		}
		require.NoError(t, p.Finish())
		parts[c] = p
	}
	before := len(admission.acquired)
	require.NoError(t, parts[0].Merge(parts[1:]...))
	require.LessOrEqual(t, len(admission.acquired)-before, 4)
	require.NoError(t, parts[0].finalize())
	require.EqualValues(t, 12*200*4096, parts[0].count())
	parts[0].Free()
}
