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

package docfilter

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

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
			if _, sparse := f.(*CPagedBitmapFilter); sparse {
				// A sparse build hands the bitmap to f and leaves the collector empty.
				empty, n, err := p.Build(context.Background(), admission)
				require.NoError(t, err)
				require.Nil(t, empty)
				require.Zero(t, n)
				v := int64Vec([]int64{99})
				defer v.Free(mp)
				require.Error(t, p.Add(v))
			}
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
			chunks, err := NewForCVectors(context.Background(), []*vector.Vector{first, second}, 0, nil)
			require.NoError(t, err)
			defer chunks.Free()
			for _, f := range []MembershipFilter{one, chunks} {
				require.IsType(t, &Sorted64Filter{}, f)
				data, err := Marshal(f)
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

// TestVectorInto writes a paged bitmap's result into the buffer, with every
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
	for _, f := range []MembershipFilter{cbm, sorted, paged} {
		buf := slices.Repeat([]uint8{1}, 128)
		got := TestVectorInto(f, pv, buf)
		require.Equal(t, f.TestVector(pv, nil), got)
		if f == paged {
			require.Same(t, &buf[0], &got[0])
		}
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

// NewForCVectors chooses the representation from the distinct count, so repeated keys
// and NULLs across vectors build the same set NewForCKeys builds for the unique keys.
func TestNewForCVectorsMatchesUniqueKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name string
		step int64
		kind byte
	}{
		{"dense", 1, TagCbitmap},
		{"one key every 100", 100, TagSorted64},
		{"one key every 2^32", 1 << 32, TagSorted64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([]int64, 5000)
			for i := range values {
				values[i] = 7 + int64(i)*tc.step
			}
			first := buildIntVec(t, mp, types.T_int64.ToType(), values[:3000], nil)
			defer first.Free(mp)
			second := buildIntVec(t, mp, types.T_int64.ToType(), append(append([]int64(nil), values[2000:]...), 0), map[int]bool{3000: true})
			defer second.Free(mp)
			admission := &recordingMemoryAdmission{grant: true}
			f, err := NewForCVectors(context.Background(), []*vector.Vector{first, second}, uint64(len(values)), admission)
			require.NoError(t, err)
			require.Equal(t, tc.kind, f.(CFilter).CKind())
			for _, value := range values {
				require.True(t, f.Test(types.EncodeFixed(value)))
			}
			require.False(t, f.Test(types.EncodeFixed(int64(0))), "a NULL is not a key")
			require.False(t, f.Test(types.EncodeFixed(int64(6))))
			require.Len(t, admission.acquired, 1)
			shared := TryShare(f)
			require.NotNil(t, shared)
			f.Free()
			require.Empty(t, admission.released)
			shared.Free()
			require.Equal(t, admission.acquired, admission.released)
			require.Nil(t, TryShare(f))
		})
	}

	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1}, nil)
	defer v.Free(mp)
	_, err := NewForCVectors(context.Background(), []*vector.Vector{v}, 1, &recordingMemoryAdmission{})
	var admissionErr *MemoryAdmissionError
	require.ErrorAs(t, err, &admissionErr)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = NewForCVectors(ctx, []*vector.Vector{v}, 1, nil)
	require.ErrorIs(t, err, context.Canceled)
}

// BloomKeys parts with one size and seed merge into a filter holding every key; their
// reservations follow the filter, and parts with another seed do not merge.
func TestBloomKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	admission := &recordingMemoryAdmission{grant: true}
	vec := func(keys ...string) *vector.Vector {
		v := vector.NewVec(types.T_varchar.ToType(), mp)
		for _, k := range keys {
			require.NoError(t, vector.AppendBytes(v, []byte(k), false, mp))
		}
		require.NoError(t, vector.AppendBytes(v, nil, true, mp))
		return v
	}
	a, b := NewBloomKeys(7, 0, admission), NewBloomKeys(7, 0, admission)
	va, vb := vec("k1", "k2"), vec("k3")
	defer va.Free(mp)
	defer vb.Free(mp)
	require.NoError(t, a.Add(va))
	require.NoError(t, b.Add(vb))
	require.NoError(t, a.Merge(b))
	require.EqualValues(t, 3, a.Keys(), "NULL rows are not added")
	f, added, err := a.Build()
	require.NoError(t, err)
	require.EqualValues(t, 3, added)
	require.False(t, f.Exact())
	for _, k := range []string{"k1", "k2", "k3"} {
		require.True(t, f.Test([]byte(k)))
	}
	require.False(t, f.Test([]byte("k4")))
	require.Len(t, admission.acquired, 3, "two hash buffers and the filter")
	require.Len(t, admission.released, 2, "Build releases the hash buffers")
	f.Free()
	require.Len(t, admission.released, 3)

	c, d := NewBloomKeys(7, 0, nil), NewBloomKeys(8, 0, nil)
	require.Error(t, c.Merge(d))
	c.Free()

	e := NewBloomKeys(7, 0, nil)
	f, added, err = e.Build()
	require.NoError(t, err)
	require.Nil(t, f)
	require.Zero(t, added)

	refused := NewBloomKeys(7, 0, &recordingMemoryAdmission{grant: false})
	require.Error(t, refused.Add(va))
	refused.Free()
}

// MarshalWithMemoryAdmission reserves exactly the marshaled bytes before allocating them,
// for every producer filter, and returns no bytes when the reservation is refused.
func TestMarshalWithMemoryAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	values := make([]int64, 5000)
	for i := range values {
		values[i] = 7 + int64(i)*(1<<20)
	}
	v := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
	defer v.Free(mp)
	exact, err := NewForC(v, nil)
	require.NoError(t, err)
	defer exact.Free()
	bloom, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, uint64(len(values)), 0, nil)
	require.NoError(t, err)
	defer bloom.Free()
	pb, err := NewPagedBitmap(nil)
	require.NoError(t, err)
	require.NoError(t, pb.Add(v))
	paged, _, err := pb.Build(context.Background(), nil)
	require.NoError(t, err)
	defer paged.Free()
	require.IsType(t, &CPagedBitmapFilter{}, paged)
	for _, f := range []MembershipFilter{exact, bloom, paged} {
		size, err := MarshaledSize(f)
		require.NoError(t, err)

		refused := &recordingMemoryAdmission{grant: false}
		data, release, err := MarshalWithMemoryAdmission(f, refused)
		require.Error(t, err)
		require.Nil(t, data)
		require.Nil(t, release)
		require.Equal(t, []int64{size}, refused.acquired)

		granted := &recordingMemoryAdmission{grant: true}
		data, release, err = MarshalWithMemoryAdmission(f, granted)
		require.NoError(t, err)
		require.Equal(t, size, int64(len(data)), "%T", f)
		require.Equal(t, []int64{size}, granted.acquired)
		require.Empty(t, granted.released)
		release()
		require.Equal(t, []int64{size}, granted.released)
	}
}

// The tagged bytes of every producer filter reconstruct the same membership.
func TestMarshalProducerFilters(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, step := range []int64{1, 100, 1 << 32} {
		values := make([]int64, 5000)
		for i := range values {
			values[i] = 7 + int64(i)*step
		}
		v := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
		f, err := NewForC(v, nil)
		require.NoError(t, err)
		data, err := Marshal(f)
		require.NoError(t, err)
		require.Equal(t, f.(CFilter).CKind(), data[0])
		g, err := New(data)
		require.NoError(t, err)
		for _, value := range values {
			require.True(t, g.Test(types.EncodeFixed(value)))
		}
		require.False(t, g.Test(types.EncodeFixed(int64(6))))
		g.Free()

		bloom, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, uint64(len(values)), 0, nil)
		require.NoError(t, err)
		require.False(t, bloom.Exact())
		data, err = Marshal(bloom)
		require.NoError(t, err)
		require.Equal(t, TagBloom, data[0])
		g, err = New(data)
		require.NoError(t, err)
		require.True(t, g.Test(types.EncodeFixed(values[0])))
		g.Free()
		bloom.Free()
		f.Free()
		v.Free(mp)
	}
	_, err := Marshal(nil)
	require.Error(t, err)
}

func TestBloomMembershipSharesOneReference(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendBytes(v, []byte("a"), false, mp))
	admission := &recordingMemoryAdmission{grant: true}
	owner, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, 0, admission)
	require.NoError(t, err)
	reader := TryShare(owner)
	require.NotNil(t, reader)
	owner.Free()
	again := TryShare(owner)
	require.NotNil(t, again, "a holder's reference keeps every handle valid")
	require.True(t, again.Test([]byte("a")))
	again.Free()
	require.Empty(t, admission.released)
	reader.Free()
	require.Nil(t, TryShare(owner))
	require.Len(t, admission.released, 1)
}

// TryShare of a bloom raced against its last Free either shares a live bloom or returns nil,
// and the admission is released exactly once.
func TestTryShareBloomRacesLastFree(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendBytes(v, []byte("a"), false, mp))
	for i := 0; i < 2000; i++ {
		admission := &recordingMemoryAdmission{grant: true}
		owner, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, 0, admission)
		require.NoError(t, err)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(5)
		go func() {
			defer wg.Done()
			<-start
			owner.Free()
		}()
		for g := 0; g < 4; g++ {
			go func() {
				defer wg.Done()
				<-start
				if share := TryShare(owner); share != nil {
					if !share.Test([]byte("a")) {
						t.Error("a shared bloom lost its key")
					}
					share.Free()
				}
			}()
		}
		close(start)
		wg.Wait()
		admission.mu.Lock()
		released := len(admission.released)
		admission.mu.Unlock()
		require.Equal(t, 1, released, "iteration %d", i)
		require.Nil(t, TryShare(owner))
	}
}

// BenchmarkIntegerValueRange measures the key range pass over 500k int64 keys,
// against the row-by-row reference.
func BenchmarkIntegerValueRange(b *testing.B) {
	mp := mpool.MustNewZero()
	for _, withNulls := range []bool{false, true} {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		for i := 0; i < 500_000; i++ {
			if err := vector.AppendFixed(v, int64(i*3+7), withNulls && i%10 == 0, mp); err != nil {
				b.Fatal(err)
			}
		}
		b.Run(fmt.Sprintf("typed/nulls=%v", withNulls), func(b *testing.B) {
			for range b.N {
				integerValueRange(v)
			}
		})
		b.Run(fmt.Sprintf("rowwise/nulls=%v", withNulls), func(b *testing.B) {
			for range b.N {
				integerValueRangeRowwise(v)
			}
		})
		v.Free(mp)
	}
}

// BenchmarkNewForCVectorsDense builds the cbitmap membership of 500k int64 keys
// spread over a 1M-bit span.
func BenchmarkNewForCVectorsDense(b *testing.B) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	for i := 0; i < 500_000; i++ {
		if err := vector.AppendFixed(v, int64(i*2), false, mp); err != nil {
			b.Fatal(err)
		}
	}
	for range b.N {
		f, err := NewForCVectors(context.Background(), []*vector.Vector{v}, 500_000, nil)
		if err != nil {
			b.Fatal(err)
		}
		f.Free()
	}
}

// BenchmarkPagedBitmap compares the paged bitmap with cbitmap built from the
// same keys: the build, and TestVector of a sorted block from a random offset and of
// random keys across the span.
func BenchmarkPagedBitmap(b *testing.B) {
	mp := mpool.MustNewZero()
	const probeRows = 8192
	for _, n := range []int{1000000, 10000000, 20000000, 88000000} {
		keyvec := makeInt64Vec(b, mp, n)
		block := vector.NewVec(types.T_int64.ToType(), mp)
		random := vector.NewVec(types.T_int64.ToType(), mp)
		start := int64(n / 3)
		for i := 0; i < probeRows; i++ {
			_ = vector.AppendFixed(block, start+int64(i), false, mp)
			_ = vector.AppendFixed(random, int64(uint64(i)*2654435761%uint64(2*n)), false, mp)
		}
		b.Run(fmt.Sprintf("build/paged/N=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				p, err := NewPagedBitmap(nil)
				if err != nil {
					b.Fatal(err)
				}
				if err := p.Add(keyvec); err != nil {
					b.Fatal(err)
				}
				if err := p.finalize(); err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(p.bytes()), "bytes")
				p.Free()
			}
		})
		b.Run(fmt.Sprintf("build/cbitmap/N=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				f, err := NewForCVectors(context.Background(), []*vector.Vector{keyvec}, 0, nil)
				if err != nil {
					b.Fatal(err)
				}
				f.Free()
			}
		})
		p, err := NewPagedBitmap(nil)
		if err != nil {
			b.Fatal(err)
		}
		if err := p.Add(keyvec); err != nil {
			b.Fatal(err)
		}
		if err := p.finalize(); err != nil {
			b.Fatal(err)
		}
		paged := p.membership()
		p.Free()
		cbm, err := NewCbitmapFilter(mustCbitmap(b, keyvec))
		if err != nil {
			b.Fatal(err)
		}
		for _, probe := range []struct {
			name string
			v    *vector.Vector
		}{{"block", block}, {"random", random}} {
			for _, f := range []struct {
				name string
				f    MembershipFilter
			}{{"paged", paged}, {"cbitmap", cbm}} {
				b.Run(fmt.Sprintf("test/%s/%s/N=%d", probe.name, f.name, n), func(b *testing.B) {
					for i := 0; i < b.N; i++ {
						f.f.TestVector(probe.v, nil)
					}
				})
			}
		}
		paged.Free()
		cbm.Free()
		keyvec.Free(mp)
		block.Free(mp)
		random.Free(mp)
	}
}
