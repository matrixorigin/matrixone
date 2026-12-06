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
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

type blockedFilterKey interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

func newTestBlockedFilter(t testing.TB, keys int64) *BlockedFilter {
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
	require.True(t, f.TestFixedVectorInto(blockedFilterVector(t, mp, oid, probe, null), result))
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
	typ := types.T_int64.ToType()
	f := newTestBlockedFilter(t, 1<<20)

	present, err := vector.NewConstFixed[int64](typ, 42, 3, mp)
	require.NoError(t, err)
	t.Cleanup(func() { present.Free(mp) })
	require.True(t, f.AddVector(present))
	result := []uint8{9, 9, 9, 9}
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
	require.EqualValues(t, 2<<20, bytes)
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

// TestBlockedFilterReusesRunAnswers: with reuse, a kernel answers a key equal
// to the previous row's from that row. Runs of members and non-members
// alternate, and every row must match its key tested alone, for both kernels
// with and without reuse.
func TestBlockedFilterReusesRunAnswers(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 21))
	f := newTestBlockedFilter(t, 1<<10)
	members := make([]int64, 200)
	for i := range members {
		members[i] = int64(i * 2)
	}
	addKeysScalar(f.words, f.mask, members, nil)

	var probe []int64
	for len(probe) < 8192 {
		key := int64(r.IntN(400)) // members are even, about half the keys
		for range 1 + r.IntN(6) {
			probe = append(probe, key)
		}
	}
	probe = probe[:8192]
	for _, simd := range []bool{false, true} {
		for _, reuse := range []bool{false, true} {
			result := make([]uint8, len(probe))
			if simd {
				testKeysSIMD(f.words, f.mask, probe, result, reuse)
			} else {
				testKeysScalar(f.words, f.mask, probe, result, reuse)
			}
			for i, key := range probe {
				require.Equal(t, containsScalar(f.words, f.mask, uint64(key)), result[i], "simd=%v reuse=%v row %d key %d", simd, reuse, i, key)
				if key%2 == 0 {
					require.EqualValues(t, 1, result[i], "member %d", key)
				}
			}
		}
	}
}

// TestBlockedFilterReusesAboveThreshold: the SIMD kernels reuse answers only
// for a filter larger than blockReuseBytes; either way TestFixedVectorInto
// answers every row, NULL rows included, as testing its key alone does.
func TestBlockedFilterReusesAboveThreshold(t *testing.T) {
	mp := mpool.MustNewZero()
	small := newTestBlockedFilter(t, 1000)
	large := newTestBlockedFilter(t, 4<<20)
	require.LessOrEqual(t, small.Bytes(), uint64(blockReuseBytes))
	require.Greater(t, large.Bytes(), uint64(blockReuseBytes))
	keys := make([]int64, 3000)
	for i := range keys {
		keys[i] = int64(i / 3)
	}
	for _, f := range []*BlockedFilter{small, large} {
		require.True(t, f.AddVector(blockedFilterVector(t, mp, types.T_int64, keys[:1500], nil)))
		result := make([]uint8, len(keys))
		require.True(t, f.TestFixedVectorInto(blockedFilterVector(t, mp, types.T_int64, keys, func(i int) bool { return i%7 == 1 }), result))
		for i, k := range keys {
			want := containsScalar(f.words, f.mask, uint64(k))
			if i%7 == 1 {
				want = 0
			}
			require.Equal(t, want, result[i], "row %d", i)
			if i < 1500 && i%7 != 1 {
				require.EqualValues(t, 1, result[i])
			}
		}
	}
}

// TestBlockedFilterSaltBits: one key sets exactly bit (h * blockSalt[j]) >> 27
// in each word j of its block and nothing else, in both kernels, so the
// scalar kernels' constants and the SIMD kernels' salt vector agree.
func TestBlockedFilterSaltBits(t *testing.T) {
	for _, simd := range []bool{false, true} {
		for _, key := range []int64{0, 1, -1, 1 << 40, -12345} {
			f := newTestBlockedFilter(t, 1000)
			if simd {
				addKeysSIMD(f.words, f.mask, []int64{key}, nil)
			} else {
				addKeysScalar(f.words, f.mask, []int64{key}, nil)
			}
			h := blockHash(uint64(key))
			want := make([]uint32, len(f.words))
			block := ((h >> 32) & f.mask) * 8
			for j, salt := range blockSalt {
				want[block+uint64(j)] = 1 << ((uint32(h) * salt) >> 27)
			}
			require.Equal(t, want, f.words, "simd=%v key=%d", simd, key)
		}
	}
}
