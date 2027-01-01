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

package bloomfilter

import (
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

type blockedFilterKey interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

func newTestBlockedFilter(t *testing.T, keys int64) *BlockedFilter {
	t.Helper()
	f, ok := NewBlockedFilter(keys)
	require.True(t, ok)
	t.Cleanup(f.Free)
	return f
}

// blockedFilterVector keeps each value in its row, NULL or not, as a column
// read from storage may: a NULL row's bytes are not necessarily zero.
func blockedFilterVector[T blockedFilterKey](t *testing.T, mp *mpool.MPool, oid types.T, values []T, null func(int) bool) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(oid.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
	for i := range values {
		if null != nil && null(i) {
			vec.GetNulls().Set(uint64(i))
		}
	}
	t.Cleanup(func() { vec.Free(mp) })
	return vec
}

// blockedFilterMembers tests values in batches and returns the result per value.
func blockedFilterMembers[T blockedFilterKey](t *testing.T, mp *mpool.MPool, f *BlockedFilter, oid types.T, values []T) []uint8 {
	t.Helper()
	out := make([]uint8, 0, len(values))
	for len(values) > 0 {
		n := min(len(values), 8192)
		result := make([]uint8, n)
		require.True(t, f.TestFixedVectorInto(blockedFilterVector(t, mp, oid, values[:n], nil), result))
		out, values = append(out, result...), values[n:]
	}
	return out
}

func TestBlockedFilterHasNoFalseNegatives(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Run("int8", func(t *testing.T) { checkBlockedFilterMembership[int8](t, mp, types.T_int8) })
	t.Run("int16", func(t *testing.T) { checkBlockedFilterMembership[int16](t, mp, types.T_int16) })
	t.Run("int32", func(t *testing.T) { checkBlockedFilterMembership[int32](t, mp, types.T_int32) })
	t.Run("int64", func(t *testing.T) { checkBlockedFilterMembership[int64](t, mp, types.T_int64) })
	t.Run("uint8", func(t *testing.T) { checkBlockedFilterMembership[uint8](t, mp, types.T_uint8) })
	t.Run("uint16", func(t *testing.T) { checkBlockedFilterMembership[uint16](t, mp, types.T_uint16) })
	t.Run("uint32", func(t *testing.T) { checkBlockedFilterMembership[uint32](t, mp, types.T_uint32) })
	t.Run("uint64", func(t *testing.T) { checkBlockedFilterMembership[uint64](t, mp, types.T_uint64) })
}

// checkBlockedFilterMembership adds a vector whose every seventh row is NULL.
// Every non-NULL value must test present, and NULL rows test absent. Values
// that appear only in NULL rows were never added: with the filter sized for
// far more keys than it holds, they must test absent as well. NULL rows hold
// odd values and the others even ones, so 8-bit keys keep some of the former.
func checkBlockedFilterMembership[T blockedFilterKey](t *testing.T, mp *mpool.MPool, oid types.T) {
	null := func(i int) bool { return i%7 == 3 }
	r := rand.New(rand.NewPCG(1, uint64(oid)))
	values := make([]T, 3000)
	for i := range values {
		if null(i) {
			values[i] = T(r.Uint64() | 1)
		} else {
			values[i] = T(r.Uint64() &^ 1)
		}
	}
	// Width and sign boundaries, in non-NULL rows.
	top := T(1) << (8*oid.ToType().TypeSize() - 1)
	values[0], values[1], values[2], values[4], values[5] = 0, 1, ^T(0), top, top-1
	f := newTestBlockedFilter(t, 1<<20)
	require.True(t, f.AddVector(blockedFilterVector(t, mp, oid, values, null)))

	// Under each NULL, probe a value that was added, so only NULL handling
	// can make the row test absent.
	probe := slices.Clone(values)
	for i := range probe {
		if null(i) {
			probe[i] = values[0]
		}
	}
	result := make([]uint8, len(values))
	vec := blockedFilterVector(t, mp, oid, probe, null)
	require.True(t, f.TestFixedVectorInto(vec, result))
	// Cross chunk boundaries, with both NULLs and non-NULLs and high bits set.
	rows := []int64{0, 1, 2, 3, 4, 5}
	for i := 7; i < len(probe); i += 3 {
		rows = append(rows, int64(i))
	}
	selected := make([]uint8, len(rows)+1)
	selected[len(rows)] = 9
	require.True(t, f.TestSelectedInto(vec, rows, selected))
	for i, row := range rows {
		require.Equal(t, result[row], selected[i])
	}
	require.EqualValues(t, 9, selected[len(rows)])
	require.False(t, f.TestSelectedInto(vec, rows, selected[:len(rows)-1]))
	require.False(t, f.TestSelectedInto(vec, []int64{-1}, selected))
	require.False(t, f.TestSelectedInto(vec, []int64{int64(vec.Length())}, selected))
	added := make(map[T]bool)
	for i, v := range values {
		if null(i) {
			require.Zero(t, result[i], "NULL row %d", i)
		} else {
			require.EqualValues(t, 1, result[i], "row %d value %v", i, v)
			added[v] = true
		}
	}

	var absent []T
	for i, v := range values {
		if null(i) && !added[v] {
			absent = append(absent, v)
		}
	}
	require.NotEmpty(t, absent)
	for i, member := range blockedFilterMembers(t, mp, f, oid, absent) {
		require.Zero(t, member, "value %v appears only in NULL rows", absent[i])
	}
}

func TestBlockedFilterFalsePositiveRate(t *testing.T) {
	// Sized for n keys, the filter holds 10.5 bits per key: about 1% of
	// absent keys should pass. Primary keys are dense, so test dense keys as
	// well as random ones.
	const n, probes = 100_000, 1_000_000
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewPCG(3, 4))
	for _, keys := range []struct {
		name  string
		value func(i int64) int64
	}{
		{"dense", func(i int64) int64 { return i + 1 }},
		{"random", func(int64) int64 { return int64(r.Uint64() | 1) }},
	} {
		t.Run(keys.name, func(t *testing.T) {
			added := make([]int64, n)
			for i := range added {
				added[i] = keys.value(int64(i))
			}
			f := newTestBlockedFilter(t, n)
			require.True(t, f.AddVector(blockedFilterVector(t, mp, types.T_int64, added, nil)))
			for _, member := range blockedFilterMembers(t, mp, f, types.T_int64, added) {
				require.EqualValues(t, 1, member)
			}
			// Dense: the next keys. Random: even keys, never added.
			absent := make([]int64, probes)
			for i := range absent {
				absent[i] = n + 1 + int64(i)
				if keys.name == "random" {
					absent[i] = int64(r.Uint64() &^ 1)
				}
			}
			passed := 0
			for _, member := range blockedFilterMembers(t, mp, f, types.T_int64, absent) {
				passed += int(member)
			}
			require.Less(t, float64(passed)/probes, 0.02)
		})
	}
}

func TestBlockedFilterShrinkEqualsDirectBuild(t *testing.T) {
	const n = 10_000
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewPCG(5, 6))
	keys := make([]int64, n)
	for i := range keys {
		keys[i] = int64(r.Uint64())
	}
	direct := newTestBlockedFilter(t, n)
	shrunk := newTestBlockedFilter(t, 64*n)
	require.True(t, direct.AddVector(blockedFilterVector(t, mp, types.T_int64, keys, nil)))
	require.True(t, shrunk.AddVector(blockedFilterVector(t, mp, types.T_int64, keys, nil)))

	large := shrunk.Bytes()
	shrunk.Shrink(128 * n)
	require.Equal(t, large, shrunk.Bytes(), "Shrink never grows the filter")
	shrunk.Shrink(n)
	require.Equal(t, direct.Bytes(), shrunk.Bytes())
	require.Less(t, shrunk.Bytes(), large)

	probes := append([]int64(nil), keys...)
	for range 200_000 {
		probes = append(probes, int64(r.Uint64()))
	}
	require.Equal(t,
		blockedFilterMembers(t, mp, direct, types.T_int64, probes),
		blockedFilterMembers(t, mp, shrunk, types.T_int64, probes))
}

func TestBlockedFilterVectorForms(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	typ := types.T_int64.ToType()
	f := newTestBlockedFilter(t, 1<<20)

	present, err := vector.NewConstFixed[int64](typ, 42, 3, mp)
	require.NoError(t, err)
	t.Cleanup(func() { present.Free(mp) })
	require.True(t, f.AddVector(present))
	result := []uint8{9, 9, 9, 9}
	require.False(t, f.TestSelectedInto(present, []int64{0}, result))
	require.True(t, f.TestFixedVectorInto(present, result))
	require.Equal(t, []uint8{1, 1, 1, 9}, result, "a constant covers its logical rows only")

	absent, err := vector.NewConstFixed[int64](typ, 43, 3, mp)
	require.NoError(t, err)
	t.Cleanup(func() { absent.Free(mp) })
	result = []uint8{9, 9, 9, 9}
	require.True(t, f.TestFixedVectorInto(absent, result))
	require.Equal(t, []uint8{0, 0, 0, 9}, result)

	null := vector.NewConstNull(typ, 3, mp)
	t.Cleanup(func() { null.Free(mp) })
	require.True(t, f.AddVector(null))
	result = []uint8{9, 9, 9, 9}
	require.True(t, f.TestFixedVectorInto(null, result))
	require.Equal(t, []uint8{0, 0, 0, 9}, result)

	require.False(t, f.TestFixedVectorInto(present, make([]uint8, 2)), "a short result is refused")

	// Even across the scratch boundary a constant has just one physical key.
	for _, n := range []int{7, 8, 9, 15, 16, 17, 63, 64, 65} {
		present.SetLength(n)
		null.SetLength(n)
		result = make([]uint8, n+1)
		result[n] = 9
		require.True(t, f.TestFixedVectorInto(present, result))
		require.Equal(t, slices.Repeat([]uint8{1}, n), result[:n])
		require.True(t, f.TestFixedVectorInto(null, result))
		require.Equal(t, make([]uint8, n), result[:n])
		require.Equal(t, uint8(9), result[n])
	}

	empty := vector.NewVec(typ, mp)
	t.Cleanup(func() { empty.Free(mp) })
	require.True(t, f.AddVector(empty))
	require.True(t, f.TestFixedVectorInto(empty, nil))

	for _, other := range []types.Type{types.T_float64.ToType(), types.T_varchar.ToType(), types.T_date.ToType()} {
		vec := vector.NewVec(other, mp)
		require.NoError(t, vector.AppendAny(vec, nil, true, mp))
		require.False(t, f.AddVector(vec), other.String())
		require.False(t, f.TestFixedVectorInto(vec, make([]uint8, 1)), other.String())
		vec.Free(mp)
	}
	require.False(t, f.AddVector(nil))
}

func TestBlockedFilterSizing(t *testing.T) {
	// 10 bits per key, rounded up to a power of two blocks of 256 bits.
	bytes, ok := BlockedFilterBytes(1_000_000)
	require.True(t, ok)
	// The request is a power of two: a size-class allocator backs it exactly,
	// not with the next class.
	require.EqualValues(t, 2<<20, bytes)
	backing, err := malloc.BackingSize(malloc.GetDefault(nil), 2<<20)
	require.NoError(t, err)
	require.Equal(t, backing, bytes)
	f := newTestBlockedFilter(t, 1_000_000)
	require.EqualValues(t, 2<<20, f.Bytes())
	f.Shrink(100_000)
	require.EqualValues(t, 128<<10, f.Bytes())
	f.Shrink(0)
	require.EqualValues(t, 32, f.Bytes())

	bytes, ok = BlockedFilterBytes(0)
	require.True(t, ok)
	require.EqualValues(t, 32, bytes, "one block")
	_, ok = BlockedFilterBytes(maxBlockedFilterKeys + 1)
	require.False(t, ok)
	_, ok = NewBlockedFilter(maxBlockedFilterKeys + 1)
	require.False(t, ok)
}

// liveMappings returns the mapped regions of the process and their bytes.
func liveMappings() [2]int64 {
	count, bytes := mpool.MappedRegions()
	return [2]int64{int64(count), bytes}
}

// A filter on huge pages holds the same bits as an allocated one at every
// step of its life. Only a filter that fills huge pages is mapped, and Free
// returns all of it, once.
func TestHugeBlockedFilter(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	rng := rand.New(rand.NewPCG(5, 6))
	values := make([]int64, 8192)
	for i := range values {
		values[i] = rng.Int64()
	}
	vec := blockedFilterVector(t, mp, types.T_int64, values, nil)
	mappings := liveMappings()
	for _, size := range []int64{1 << 20, 2 << 20, 8 << 20} {
		t.Run(fmt.Sprintf("%dMiB", size>>20), func(t *testing.T) {
			keys := size * 8 / blockedFilterBitsPerKey
			plain := newTestBlockedFilter(t, keys)
			huge, ok := NewHugeBlockedFilter(keys)
			require.True(t, ok)
			defer huge.Free()
			mapped := int64(0)
			if page := mpool.HugePageSize(); page > 0 && size%page == 0 {
				mapped = size
			}
			require.Equal(t, mapped > 0, huge.mapped)
			require.Equal(t, mappings[1]+mapped, liveMappings()[1])
			admitted, ok := BlockedFilterBytes(keys)
			require.True(t, ok)
			require.LessOrEqual(t, uint64(len(huge.Storage())), admitted)

			require.True(t, plain.AddVector(vec))
			require.True(t, huge.AddVector(vec))
			require.True(t, slices.Equal(plain.blocks, huge.blocks))
			plain.Shrink(int64(len(values)))
			huge.Shrink(int64(len(values)))
			require.True(t, slices.Equal(plain.blocks, huge.blocks))
			require.Len(t, huge.Storage(), int(size), "Shrink keeps the memory")
			clear(huge.Storage())

			huge.Free()
			huge.Free()
			require.Equal(t, mappings, liveMappings())
		})
	}
	_, ok := NewHugeBlockedFilter(maxBlockedFilterKeys + 1)
	require.False(t, ok)
}

// A mapping that is refused costs the filter nothing but its huge pages.
func TestHugeBlockedFilterFallsBack(t *testing.T) {
	asked := false
	mapBlocks := mapHugeBlocks
	t.Cleanup(func() { mapHugeBlocks = mapBlocks })
	mapHugeBlocks = func(int) ([][8]uint32, error) {
		asked = true
		return nil, unix.ENOMEM
	}
	mappings := liveMappings()
	f, ok := NewHugeBlockedFilter(1_000_000)
	require.True(t, ok)
	t.Cleanup(f.Free) // Free is idempotent
	page := mpool.HugePageSize()
	require.Equal(t, page > 0 && 2<<20%page == 0, asked)
	require.False(t, f.mapped)
	require.EqualValues(t, 2<<20, f.Bytes())
	require.Equal(t, mappings, liveMappings())
	f.Free()
	require.Nil(t, f.blocks)
}

// BenchmarkHugeBlockedFilter compares a filter on ordinary and on huge pages
// (the same on a host without them): probes of random keys that were not
// added, from one goroutine, and a whole life of allocate, add, shrink and
// free.
func BenchmarkHugeBlockedFilter(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 1))
	const batch = 8192
	// Added keys, enough to fill the largest filter, are even and probed keys
	// are odd.
	keys, absent := make([]int64, 32<<20*8/blockedFilterBitsPerKey), make([]int64, 1024*batch)
	for i := range keys {
		keys[i] = rng.Int64() &^ 1
	}
	for i := range absent {
		absent[i] = rng.Int64() | 1
	}
	create := func(b *testing.B, size int64, huge bool) *BlockedFilter {
		var f *BlockedFilter
		var ok bool
		if huge {
			f, ok = NewHugeBlockedFilter(size * 8 / blockedFilterBitsPerKey)
		} else {
			f, ok = NewBlockedFilter(size * 8 / blockedFilterBitsPerKey)
		}
		if !ok {
			b.Fatal("alloc")
		}
		return f
	}
	for _, size := range []int64{1 << 20, 2 << 20, 8 << 20, 16 << 20, 32 << 20} {
		for _, huge := range []bool{false, true} {
			name := fmt.Sprintf("%dMiB/huge=%t", size>>20, huge)
			b.Run("probe/"+name, func(b *testing.B) {
				f := create(b, size, huge)
				defer f.Free()
				blockedFilterAdd(f.blocks, keys[:size*8/blockedFilterBitsPerKey], nil)
				var result [batch]uint8
				i := 0
				for b.Loop() {
					blockedFilterTest(f.blocks, absent[i:i+batch], result[:])
					i = (i + batch) % len(absent)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batch), "ns/key")
			})
			// Full, and sized for far more keys than arrive.
			for _, share := range []int64{1, 64} {
				n := size * 8 / blockedFilterBitsPerKey / share
				b.Run(fmt.Sprintf("life/%s/fill=1in%d", name, share), func(b *testing.B) {
					for b.Loop() {
						f := create(b, size, huge)
						blockedFilterAdd(f.blocks, keys[:n], nil)
						f.Shrink(n)
						f.Free()
					}
				})
			}
		}
	}
}

// Check the multipliers loaded by ARM64 probes against the scalar build
// hash even when the test runs without SIMD.
func TestBlockedFilterProbeHashMatchesBuild(t *testing.T) {
	m1, m2 := blockedFilterHashMul[0], blockedFilterHashMul[1]
	for _, key := range []uint64{1, 1 << 32, 1 << 63, math.MaxUint64} {
		require.Equal(t, blockedFilterHash(key), blockedFilterHashWith(key, m1, m2), "key %x", key)
	}
}

func TestBlockedFilterScalarRequiresEveryWord(t *testing.T) {
	const key = 73
	var blocks [1][8]uint32
	blockedFilterAddScalar(blocks[:], []int32{key}, nil)
	h := uint32(blockedFilterHash(key))
	require.Equal(t, uint8(1), blockedFilterTestBlockScalar(&blocks[0], h))
	for j := range blocks[0] {
		block := blocks[0]
		block[j] = 0
		require.Equal(t, uint8(0), blockedFilterTestBlockScalar(&block, h), "missing word %d", j)
	}
}

// The add and probe kernels in use (SIMD where the build has it) agree with
// the scalar loops for every key width, on random keys, sorted keys and runs
// of repeated keys that cross the probe's chunks, including the absent keys
// that pass by chance.
func TestBlockedFilterProbeMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 7))
	for _, size := range []int64{1, 100, 50_000} {
		f := newTestBlockedFilter(t, size)
		added := make([]int64, size)
		for i := range added {
			added[i] = rng.Int64N(4 * size)
		}
		nulls := []uint64{0x8000_0000_0000_0002} // rows 1 and 63
		blockedFilterAdd(f.blocks, added, nulls)
		scalar := make([][8]uint32, len(f.blocks))
		blockedFilterAddScalar(scalar, added, nulls)
		require.Equal(t, scalar, f.blocks, "the add kernel in use builds the scalar loop's blocks")
		probe := make([]int64, 4096)
		for i := range probe {
			probe[i] = rng.Int64N(8 * size)
		}
		sorted := slices.Clone(probe)
		slices.Sort(sorted)
		runs := make([]int64, 0, 5000)
		for k := int64(0); len(runs) < cap(runs); k += 1 + rng.Int64N(3) {
			for r := 1 + rng.IntN(7); r > 0 && len(runs) < cap(runs); r-- {
				runs = append(runs, k)
			}
		}
		for _, keys := range [][]int64{probe, sorted, runs, runs[blockedFilterProbeChunk-3 : blockedFilterProbeChunk+5]} {
			checkProbeMatchesScalar(t, f.blocks, keys)
			checkProbeMatchesScalar(t, f.blocks, convertKeys[int32](keys))
			checkProbeMatchesScalar(t, f.blocks, convertKeys[int16](keys))
			checkProbeMatchesScalar(t, f.blocks, convertKeys[int8](keys))
		}
	}
}

// Compare with the scalar loop around the run expansion and chunk
// boundaries, including a large filter and the limits of each key width.
func TestBlockedFilterTestKeysMatchesScalar(t *testing.T) {
	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 20, 31, 32, 33, 63, 64, 65, 255, 256, 257, 1023, 1024, 1025, 8191, 8192, 8193}
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	require.Len(t, newTestBlockedFilter(t, 1).blocks, 1)
	for _, size := range []int64{1, 20_000, 2_000_000} {
		f := newTestBlockedFilter(t, size)
		blockedFilterAddScalar(f.blocks, []int64{math.MinInt64, math.MaxInt64, math.MinInt32, math.MaxInt32,
			math.MinInt16, math.MaxInt16, math.MinInt8, math.MaxInt8, -1, 0}, nil)
		for _, n := range lengths {
			checkTestKeysMatchesScalar[int64](t, mp, f, types.T_int64, n, math.MinInt64, math.MaxInt64)
			checkTestKeysMatchesScalar[int32](t, mp, f, types.T_int32, n, math.MinInt32, math.MaxInt32)
			checkTestKeysMatchesScalar[int16](t, mp, f, types.T_int16, n, math.MinInt16, math.MaxInt16)
			checkTestKeysMatchesScalar[int8](t, mp, f, types.T_int8, n, math.MinInt8, math.MaxInt8)
		}
	}
}

// Cover mixtures within and across the chunk that selects direct probes.
func TestBlockedFilterProbeChangingRuns(t *testing.T) {
	f := newTestBlockedFilter(t, 2_000_000)
	keys := make([]int64, 4*blockedFilterProbeChunk+3)
	for i := range keys {
		keys[i] = int64(i)
		if i%5 == 0 {
			blockedFilterAddScalar(f.blocks, keys[i:i+1], nil)
		}
	}
	clear(keys[:64])
	checkProbeMatchesScalar(t, f.blocks, keys)
	slices.Reverse(keys)
	checkProbeMatchesScalar(t, f.blocks, keys)

	for _, prefix := range []int{64, blockedFilterProbeChunk} {
		for _, width := range []int{8, 32} {
			for i := range keys {
				k := i
				if i >= prefix {
					k = prefix + (i-prefix)/width
				}
				keys[i] = int64(k)
			}
			checkProbeMatchesScalar(t, f.blocks, keys)
		}
	}

	// Cross run 255 inside a SIMD group and keep enough repeats for
	// the final, short chunk to use the same scratch as the first.
	for i := range keys {
		keys[i] = int64((i + 1) / 3)
	}
	for _, tail := range []int{1, 7, 8, 9, 15, 16, 17, 20, 63, 64, 65} {
		checkProbeMatchesScalar(t, f.blocks, keys[:blockedFilterProbeChunk+tail])
	}

	// A small set of non-adjacent keys can stay hot in a large filter.
	for i := range keys {
		keys[i] = int64(i % 128)
	}
	checkProbeMatchesScalar(t, f.blocks, keys)
}

// Force the run path even on distinct keys. A single repeat shifts each
// 256-run boundary into a lookup table. With no repeats, the last lookup
// ends exactly at the end of the result scratch.
func TestBlockedFilterRunExpansion(t *testing.T) {
	f := newTestBlockedFilter(t, 2000)
	keys := make([]int64, blockedFilterProbeChunk)
	for i := range keys {
		keys[i] = int64(i - 500)
		if i%3 == 0 {
			blockedFilterAddScalar(f.blocks, keys[i:i+1], nil)
		}
	}
	for _, repeats := range []int{0, 1, 7, 15, len(keys) - 1} {
		for i := 1; i <= repeats; i++ {
			keys[i] = keys[0]
		}
		want := make([]uint8, len(keys))
		blockedFilterTestKeysScalar(f.blocks, keys, want)
		for _, size := range []int{blockedFilterShortProbe, blockedFilterProbeChunk} {
			for tail := range 16 {
				n := size - tail
				got := make([]uint8, n+1)
				got[n] = 9
				blockedFilterTest(f.blocks, keys[:n], got[:n])
				require.Equal(t, want[:n], got[:n])
				require.Equal(t, uint8(9), got[n])
			}
		}
	}
}

func checkTestKeysMatchesScalar[T blockedFilterInt](t *testing.T, mp *mpool.MPool, f *BlockedFilter, oid types.T, n int, lowest, highest T) {
	t.Helper()
	present := []T{lowest, highest, 0}
	mixed, all, null := make([]T, n), make([]T, n), func(i int) bool { return i%7 == 3 }
	for i := range n {
		mixed[i], all[i] = T(i*2654435761), present[i%len(present)]
		if i%5 == 0 {
			mixed[i] = all[i]
		}
	}
	for _, keys := range [][]T{mixed, all, make([]T, n)} {
		want, got := make([]uint8, n), make([]uint8, n)
		unset := func() []uint8 { // every answer must be written
			for i := range got {
				got[i] = 9
			}
			return got
		}
		blockedFilterTestKeysScalar(f.blocks, keys, want)
		blockedFilterTestKeys(f.blocks, keys, unset())
		require.Equal(t, want, got)
		require.True(t, f.TestFixedVectorInto(blockedFilterVector(t, mp, oid, keys, nil), unset()))
		require.Equal(t, want, got)
		for i := range want {
			if null(i) {
				want[i] = 0
			}
		}
		require.True(t, f.TestFixedVectorInto(blockedFilterVector(t, mp, oid, keys, null), unset()))
		require.Equal(t, want, got)
	}
}

func convertKeys[T blockedFilterInt](keys []int64) []T {
	out := make([]T, len(keys))
	for i, k := range keys {
		out[i] = T(k)
	}
	return out
}

func checkProbeMatchesScalar[T blockedFilterInt](t *testing.T, blocks [][8]uint32, keys []T) {
	t.Helper()
	want, got := make([]uint8, len(keys)), make([]uint8, len(keys))
	blockedFilterTestKeysScalar(blocks, keys, want)
	blockedFilterTest(blocks, keys, got)
	require.Equal(t, want, got)
	hits := 0
	for _, r := range want {
		hits += int(r)
	}
	if len(keys) > 100 {
		require.Positive(t, hits)
		require.Less(t, hits, len(keys))
	}
}

// A filtered batch can contain a single run of equal keys without being
// a constant vector. Cover the direct probe and both scratch sizes.
func BenchmarkBlockedFilterShortRun(b *testing.B) {
	var blocks [1][8]uint32
	const short = blockedFilterShortProbe
	var keys [short + 1]int64
	for i := range keys {
		keys[i] = -73
	}
	blockedFilterAdd(blocks[:], keys[:1], nil)
	for _, n := range []int{1, 4, 7, 8, 9, 15, 16, 17, 20, short - 1, short, short + 1} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			var result [len(keys)]uint8
			for b.Loop() {
				blockedFilterTest(blocks[:], keys[:n], result[:n])
			}
		})
	}
}

// A random mix of hits and misses exposes branches on the probe result.
// Run with SIMD disabled to measure the portable kernel.
func BenchmarkBlockedFilterHalfHits(b *testing.B) {
	const size, batch = 2_000_000, 8192
	f, ok := NewBlockedFilter(size)
	if !ok {
		b.Fatal("alloc")
	}
	defer f.Free()
	var keys [batch]int32
	for start := 0; start < size; start += batch {
		for i := range keys {
			keys[i] = int32(start + i)
		}
		blockedFilterAdd(f.blocks, keys[:min(batch, size-start)], nil)
	}

	rng := rand.New(rand.NewPCG(1, 1))
	probe := make([]int32, 128*batch)
	for i := range probe {
		probe[i] = rng.Int32N(2 * size)
	}
	var result [batch]uint8
	start := 0
	for b.Loop() {
		blockedFilterTest(f.blocks, probe[start:start+batch], result[:])
		start = (start + batch) % len(probe)
	}
}

// BenchmarkBlockedFilterTest probes filters of the sizes TPC-H Q21 builds
// (40K, 664K and 15.2M order keys) on 8192-row batches as lineitem scans
// present them, from GOMAXPROCS goroutines. Keys are TPC-H order keys, which
// use 8 of every 32 values, repeated once per line (1 to 7). The batches span
// 16M rows, so the whole filter is in play as in a real scan.
func BenchmarkBlockedFilterTest(b *testing.B) {
	const orders = 150_000_000
	orderKey := func(j int) int64 { return int64(j/8*32 + j%8 + 1) }
	rng := rand.New(rand.NewPCG(1, 1))
	keys := make([]int64, 0, 16_000_000+8)
	for j := 0; len(keys) < 16_000_000; j++ {
		for r := 1 + rng.IntN(7); r > 0; r-- {
			keys = append(keys, orderKey(j))
		}
	}
	const batch = 8192
	batches := len(keys) / batch
	for _, n := range []int64{40_000, 664_000, 15_200_000} {
		f, ok := NewBlockedFilter(n)
		if !ok {
			b.Fatal("alloc")
		}
		build := make([]int64, n)
		for i := range build {
			build[i] = orderKey(rng.IntN(orders))
		}
		blockedFilterAdd(f.blocks, build, nil)
		b.Run(fmt.Sprintf("keys=%d/%dKiB", n, f.Bytes()>>10), func(b *testing.B) {
			var next atomic.Int64
			b.RunParallel(func(pb *testing.PB) {
				result := make([]uint8, batch)
				for pb.Next() {
					i := int(next.Add(7919) % int64(batches))
					blockedFilterTest(f.blocks, keys[i*batch:(i+1)*batch], result)
				}
			})
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())*float64(runtime.GOMAXPROCS(0))/float64(b.N*batch), "ns/row")
		})
		f.Free()
	}
}

// FalsePositiveRate predicts the share of absent keys that pass, both for a
// filter at its sized load and for one holding many more keys than it was
// sized for.
func TestBlockedFilterEstimatesItsFalsePositiveRate(t *testing.T) {
	const n, probes = 20_000, 400_000
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewPCG(7, 8))
	require.Zero(t, newTestBlockedFilter(t, n).FalsePositiveRate(), "an empty filter passes nothing")
	for _, load := range []int{1, 3, 9} {
		t.Run(fmt.Sprintf("%dx", load), func(t *testing.T) {
			f := newTestBlockedFilter(t, n)
			added := make([]int64, n*load)
			for i := range added {
				added[i] = int64(r.Uint64() | 1)
			}
			require.True(t, f.AddVector(blockedFilterVector(t, mp, types.T_int64, added, nil)))
			absent := make([]int64, probes)
			for i := range absent {
				absent[i] = int64(r.Uint64() &^ 1)
			}
			passed := 0
			for _, member := range blockedFilterMembers(t, mp, f, types.T_int64, absent) {
				passed += int(member)
			}
			measured, predicted := float64(passed)/probes, f.FalsePositiveRate()
			require.InDelta(t, measured, predicted, 0.002+0.05*measured, "load %dx", load)
		})
	}
}

// Striped adds from several writers set exactly the bits serial adds do,
// whatever the order: in a filter of many blocks per stripe and in one of
// fewer blocks than stripes, with both full and partial buffers and NULLs.
func TestBlockedFilterAddStripedMatchesSerial(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	// One type of each key width, and an unsigned one.
	for _, oid := range []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64, types.T_uint64} {
		for _, size := range []int64{8 * 5000, 40} {
			const writers, perWriter = 8, 5000
			serial, shared := newTestBlockedFilter(t, size), newTestBlockedFilter(t, size)
			vecs := make([]*vector.Vector, writers)
			for w := range vecs {
				vecs[w] = vector.NewVec(oid.ToType(), mp)
				for i := 0; i < perWriter; i++ {
					// Writers overlap on a third of their keys, and some rows are NULL.
					key := int64(w*perWriter*2/3 + i)
					if i < blockedFilterStripeKeys+4 {
						// Fill a stripe even in the larger, unsaturated filter.
						key = int64(-1 - w)
					}
					require.NoError(t, vector.AppendAny(vecs[w], castTestKey(oid, key), i%97 == 0, mp))
				}
				require.True(t, serial.AddVector(vecs[w]))
			}
			var locks BlockedFilterLocks
			var wg sync.WaitGroup
			added := make([]bool, writers)
			for w, vec := range vecs {
				wg.Go(func() {
					added[w] = shared.AddVectorStriped(vec, &locks, new(BlockedFilterScratch))
				})
			}
			wg.Wait()
			require.NotContains(t, added, false)
			require.Equal(t, serial.blocks, shared.blocks, "%s, %d blocks", oid.String(), len(shared.blocks))
			for _, vec := range vecs {
				vec.Free(mp)
			}
		}
	}
	unsupported := vector.NewVec(types.T_varchar.ToType(), mp)
	defer unsupported.Free(mp)
	require.False(t, newTestBlockedFilter(t, 40).AddVectorStriped(unsupported, &BlockedFilterLocks{}, new(BlockedFilterScratch)))
	require.Equal(t, uintptr(BlockedFilterScratchBytes), reflect.TypeFor[BlockedFilterScratch]().Size())
}

// A writer can fill a stripe across short vectors.
// Flush must publish the tails once, even after a NULL or invalid input.
func TestBlockedFilterBufferedAdds(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	// A one-block filter forces every key into the same stripe.
	f := newTestBlockedFilter(t, 1)
	var locks BlockedFilterLocks
	var scratch BlockedFilterScratch
	first := make([]int64, blockedFilterStripeKeys)
	first[0] = 77 // ignored NULL
	v := blockedFilterVector(t, mp, types.T_int64, first, func(i int) bool { return i == 0 })
	require.True(t, scratch.AddVector(f, v, &locks))
	require.Zero(t, f.blocks[0], "short inputs stay in the writer's scratch")
	require.False(t, scratch.AddVector(f, nil, &locks))
	require.True(t, scratch.AddVector(f, blockedFilterVector(t, mp, types.T_int64, []int64{1, 2}, nil), &locks))

	want := make([][8]uint32, 1)
	blockedFilterAddScalar(want, []int64{0, 1}, nil)
	require.Equal(t, want, f.blocks, "a full buffer is added before Flush")
	scratch.Flush(f, &locks)
	blockedFilterAddScalar(want, []int64{2}, nil)
	require.Equal(t, want, f.blocks)
	clear(f.blocks)
	scratch.Flush(f, &locks)
	require.Zero(t, f.blocks[0], "Flush leaves no pending hashes")
}

// BenchmarkBlockedFilterAddWriters fills a filter of TPC-H Q7's size (10
// sources of 1.2M orders keys) from 8192-row batches: by one writer, and by 10
// writers sharing a mutex (AddVector) or the stripe locks (buffered adds).
func BenchmarkBlockedFilterAddWriters(b *testing.B) {
	const perWriter, batch = 1_200_000, 8192
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewPCG(1, 1))
	vecs := make([][]*vector.Vector, 10)
	for w := range vecs {
		for left := perWriter; left > 0; left -= batch {
			vec := vector.NewVec(types.T_int64.ToType(), mp)
			for range min(left, batch) {
				if err := vector.AppendFixed(vec, rng.Int64(), false, mp); err != nil {
					b.Fatal(err)
				}
			}
			vecs[w] = append(vecs[w], vec)
		}
	}
	for _, c := range []struct {
		name    string
		writers int
		striped bool
	}{{"writers=1/plain", 1, false}, {"writers=1/striped", 1, true}, {"writers=10/mutex", 10, false}, {"writers=10/striped", 10, true}} {
		b.Run(c.name, func(b *testing.B) {
			f, ok := NewBlockedFilter(int64(perWriter * len(vecs)))
			if !ok {
				b.Fatal("alloc")
			}
			defer f.Free()
			var mu sync.Mutex
			var locks BlockedFilterLocks
			scratch := make([]BlockedFilterScratch, c.writers)
			for b.Loop() {
				clear(f.blocks)
				var wg sync.WaitGroup
				for w := range c.writers {
					wg.Go(func() {
						for _, vec := range vecs[w] {
							if c.striped {
								scratch[w].AddVector(f, vec, &locks)
								continue
							}
							mu.Lock()
							f.AddVector(vec)
							mu.Unlock()
						}
						if c.striped {
							scratch[w].Flush(f, &locks)
						}
					})
				}
				wg.Wait()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*c.writers*perWriter), "ns/key")
		})
	}
	for _, w := range vecs {
		for _, vec := range w {
			vec.Free(mp)
		}
	}
}

// The vector add of hashed keys sets the bits the portable loop does.
func TestBlockedFilterAddHashesMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 3))
	hashes := make([]uint64, 20_000)
	for i := range hashes {
		hashes[i] = blockedFilterHash(rng.Uint64())
	}
	vec, scalar := newTestBlockedFilter(t, 5000), newTestBlockedFilter(t, 5000)
	blockedFilterAddHashes(vec.blocks, hashes)
	blockedFilterAddHashesScalar(scalar.blocks, hashes)
	require.Equal(t, scalar.blocks, vec.blocks)
}

func castTestKey(oid types.T, v int64) any {
	switch oid {
	case types.T_int8:
		return int8(v)
	case types.T_int16:
		return int16(v)
	case types.T_int32:
		return int32(v)
	case types.T_uint64:
		return uint64(v)
	}
	return v
}
