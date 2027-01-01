// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package docfilter

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func fixedTestVector[T int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64](
	t testing.TB, mp *mpool.MPool, typ types.T, rows int, nullEvery int, next func() T) *vector.Vector {
	v := vector.NewVec(typ.ToType(), mp)
	t.Cleanup(func() { v.Free(mp) })
	for i := range rows {
		require.NoError(t, vector.AppendFixed(v, next(), nullEvery > 0 && i%nullEvery == 0, mp))
	}
	return v
}

func checkFixed[T int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64](t *testing.T, typ types.T, base, span uint64) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewPCG(uint64(typ), base))
	for _, nullEvery := range []int{0, 3} {
		build := fixedTestVector(t, mp, typ, 500, nullEvery, func() T { return T(base + rng.Uint64N(span)) })
		lo, hi, count, ok := IntegerKeyRange(build)
		require.True(t, ok)
		require.Equal(t, 500-build.GetNulls().Count(), count)
		bytes, ok := CbitmapBytes(hi - lo + 1)
		require.True(t, ok)
		buf := make([]uint64, bytes/8+1)
		for i := range buf {
			buf[i] = ^uint64(0) // what the memory held before
		}
		f, err := NewCbitmapFilterIn(types.EncodeSlice(buf), lo, hi-lo+1)
		require.NoError(t, err)
		require.True(t, f.AddFixedVector(build))
		require.Equal(t, ^uint64(0), buf[len(buf)-1], "nothing behind the filter is written")

		// Any value of the type: inside and on both sides of the range.
		probe := fixedTestVector(t, mp, typ, 3000, nullEvery, func() T {
			if rng.IntN(2) == 0 {
				return T(rng.Uint64())
			}
			return T(base + rng.Uint64N(span+4) - 2)
		})
		got := make([]uint8, probe.Length())
		require.True(t, f.TestFixedVectorInto(probe, got))
		require.Equal(t, f.TestVector(probe, nil), got)
		members := map[T]bool{}
		for i, k := range vector.MustFixedColNoTypeCheck[T](build) {
			if !build.IsNull(uint64(i)) {
				members[k] = true
			}
		}
		for i, k := range vector.MustFixedColNoTypeCheck[T](probe) {
			require.Equal(t, members[k] && !probe.IsNull(uint64(i)), got[i] == 1, "key %v", k)
		}
		f.Free()
	}
}

func TestCbitmapFixedVectors(t *testing.T) {
	checkFixed[int8](t, types.T_int8, 5, 90)
	checkFixed[uint8](t, types.T_uint8, 100, 156)
	checkFixed[int16](t, types.T_int16, 0, 1000)
	checkFixed[uint16](t, types.T_uint16, 65000, 536)
	checkFixed[int32](t, types.T_int32, 1, 5000)
	checkFixed[uint32](t, types.T_uint32, 1<<32-4000, 4000)
	checkFixed[int64](t, types.T_int64, 1<<40, 100000)
	checkFixed[uint64](t, types.T_uint64, 1<<63, 64)
	checkFixed[int64](t, types.T_int64, 77, 1)
}

func TestCbitmapAddInt64Atomic(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	buf := make([]uint64, 5)
	f, err := NewCbitmapFilterIn(types.EncodeSlice(buf), 17, 129)
	require.NoError(t, err)
	defer f.Free()
	makeVec := func(values ...int64) *vector.Vector {
		i := 0
		return fixedTestVector(t, mp, types.T_int64, len(values), 0, func() int64 {
			i++
			return values[i-1]
		})
	}
	require.True(t, f.AddInt64Atomic(makeVec()))
	var writers [64]*vector.Vector
	for i := range writers {
		// All writers share the first word and duplicate the last key.
		writers[i] = makeVec(17+int64(i), 145, 145)
	}
	done := make(chan bool, len(writers))
	start := make(chan struct{})
	// Join the writers on every exit, before the bitmap and vectors are freed.
	var running sync.WaitGroup
	defer running.Wait()
	for _, v := range writers {
		running.Go(func() {
			select {
			case <-start:
				done <- f.AddInt64Atomic(v)
			case <-time.After(30 * time.Second):
				done <- false
			}
		})
	}
	close(start)
	for range writers {
		select {
		case ok := <-done:
			if !ok {
				t.Error("concurrent fill failed")
			}
		case <-time.After(30 * time.Second):
			t.Fatal("concurrent fill did not finish")
		}
	}
	require.Equal(t, []uint64{math.MaxUint64, 0, 1}, buf[2:])
	for _, k := range []int64{math.MinInt64, -1, 16, 146, math.MaxInt64} {
		require.False(t, f.AddInt64Atomic(makeVec(17, k)))
	}
	require.False(t, f.AddInt64Atomic(nil))
	require.False(t, f.AddInt64Atomic(fixedTestVector(t, mp, types.T_int64, 2, 2, func() int64 { return 17 })))
	require.False(t, f.AddInt64Atomic(fixedTestVector(t, mp, types.T_uint64, 1, 0, func() uint64 { return 17 })))
	v, err := vector.NewConstFixed(types.T_int64.ToType(), int64(17), 8, mp)
	require.NoError(t, err)
	defer v.Free(mp)
	require.False(t, f.AddInt64Atomic(v))
}

func BenchmarkCbitmapAddInt64Atomic(b *testing.B) {
	const span = 600_000_000
	size, ok := CbitmapBytes(span)
	require.True(b, ok)
	words := make([]uint64, size/8)
	f, err := NewCbitmapFilterIn(types.EncodeSlice(words), 1, span)
	require.NoError(b, err)
	defer f.Free()
	keys := make([]int64, 8192)
	r := rand.New(rand.NewPCG(1, 2))
	for i := range keys {
		keys[i] = 1 + r.Int64N(span)
	}
	v := vector.NewVecWithData(types.T_int64.ToType(), len(keys), types.EncodeSlice(keys), nil, nil)
	defer v.Free(nil)
	b.ReportAllocs()
	for b.Loop() {
		if !f.AddInt64Atomic(v) {
			b.Fatal("valid batch refused")
		}
	}
}

func TestCbitmapFixedConstantAndOtherVectors(t *testing.T) {
	mp := mpool.MustNewZero()
	buf := make([]uint64, 8)
	f, err := NewCbitmapFilterIn(types.EncodeSlice(buf), 10, 100)
	require.NoError(t, err)
	seven, err := vector.NewConstFixed(types.T_int64.ToType(), int64(17), 3, mp)
	require.NoError(t, err)
	defer seven.Free(mp)
	lo, hi, count, ok := IntegerKeyRange(seven)
	require.Equal(t, []uint64{17, 17, 1}, []uint64{lo, hi, uint64(count)})
	require.True(t, ok)
	require.True(t, f.AddFixedVector(seven))
	got := []uint8{9, 9, 9, 9}
	require.True(t, f.TestFixedVectorInto(seven, got))
	require.Equal(t, []uint8{1, 1, 1, 9}, got)

	null := vector.NewConstNull(types.T_int64.ToType(), 3, mp)
	defer null.Free(mp)
	require.True(t, f.TestFixedVectorInto(null, got))
	require.Equal(t, []uint8{0, 0, 0, 9}, got)
	_, _, count, ok = IntegerKeyRange(null)
	require.True(t, ok)
	require.Zero(t, count)

	require.False(t, f.TestFixedVectorInto(seven, got[:2]), "short result")
	text := vector.NewVec(types.T_varchar.ToType(), mp)
	defer text.Free(mp)
	require.False(t, f.TestFixedVectorInto(text, got))
	require.False(t, f.AddFixedVector(text))
	_, _, _, ok = IntegerKeyRange(text)
	require.False(t, ok)
	_, err = NewCbitmapFilterIn(types.EncodeSlice(buf), 0, 64*64)
	require.Error(t, err, "larger than the buffer")
}

// BenchmarkCbitmapTestFixed probes with half of the keys outside the range.
func BenchmarkCbitmapTestFixed(b *testing.B) {
	mp := mpool.MustNewZero()
	for _, span := range []uint64{1_000_000, 15_000_000} {
		bytes, _ := CbitmapBytes(span)
		f, err := NewCbitmapFilterIn(types.EncodeSlice(make([]uint64, bytes/8)), 1, span)
		require.NoError(b, err)
		rng := rand.New(rand.NewPCG(1, 2))
		vecs := make([]*vector.Vector, 64)
		for i := range vecs {
			vecs[i] = fixedTestVector(b, mp, types.T_int32, 8192, 0, func() int32 { return int32(rng.Uint64N(2 * span)) })
			require.True(b, f.TestFixedVectorInto(vecs[i], make([]uint8, 8192)))
		}
		b.Run(fmt.Sprintf("span=%d", span), func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				out := make([]uint8, 8192)
				for i := 0; pb.Next(); i++ {
					f.TestFixedVectorInto(vecs[i%len(vecs)], out)
				}
			})
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/8192, "ns/row")
		})
	}
}

func TestDistinctNeighbors(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, test := range []struct {
		keys              []int64
		limit             int
		sampled, distinct int
	}{
		{keys: []int64{0, 0, 0, 1, 1, 0}, limit: 10, sampled: 6, distinct: 3},
		{keys: []int64{-1, 2, 3, 3}, limit: 3, sampled: 3, distinct: 3},
		{keys: []int64{7}, limit: 0},
		{limit: 5},
	} {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(vec, test.keys, nil, mp))
		sampled, distinct := DistinctNeighbors(vec, test.limit)
		require.Equal(t, []int{test.sampled, test.distinct}, []int{sampled, distinct})
		vec.Free(mp)
	}
	con, err := vector.NewConstFixed(types.T_int32.ToType(), int32(4), 9, mp)
	require.NoError(t, err)
	sampled, distinct := DistinctNeighbors(con, 5)
	require.Equal(t, []int{5, 1}, []int{sampled, distinct})
	con.Free(mp)
}
