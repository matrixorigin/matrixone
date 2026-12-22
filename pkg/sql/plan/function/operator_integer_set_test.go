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

package function

import (
	"math"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/exp/constraints"
)

// checkIntegerSet builds a set from members and compares every probe with a
// Go map built from the same members.
func checkIntegerSet[T constraints.Integer](t *testing.T, members, probes []T) {
	t.Helper()
	want := make(map[T]bool, len(members))
	set := newIntegerSet[T](len(members))
	for _, v := range members {
		want[v] = true
		set.add(v)
	}
	for _, v := range append(probes, members...) {
		require.Equal(t, want[v], set.contains(v), "value %v", v)
	}
	require.GreaterOrEqual(t, len(set.slots), 2*len(want), "at most half full")
	require.Zero(t, len(set.slots)&(len(set.slots)-1), "power of two")
}

func TestIntegerSetMatchesMap(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	t.Run("empty", func(t *testing.T) { checkIntegerSet[int64](t, nil, []int64{0, 1, -1}) })
	t.Run("zero_member", func(t *testing.T) { checkIntegerSet(t, []int64{0, 5}, []int64{0, 5, 6}) })
	t.Run("zero_absent", func(t *testing.T) { checkIntegerSet(t, []int64{4, 5}, []int64{0}) })
	t.Run("duplicates", func(t *testing.T) { checkIntegerSet(t, []int32{7, 7, 7, 9, 9}, []int32{7, 8, 9}) })
	t.Run("extremes", func(t *testing.T) {
		checkIntegerSet(t, []int64{math.MinInt64, math.MaxInt64, -1},
			[]int64{math.MinInt64 + 1, math.MaxInt64 - 1, 1})
		checkIntegerSet(t, []uint64{math.MaxUint64, 1 << 63}, []uint64{math.MaxUint64 - 1, 0})
	})
	t.Run("int8_full_domain", func(t *testing.T) {
		var members, probes []int8
		for v := math.MinInt8; v <= math.MaxInt8; v++ {
			probes = append(probes, int8(v))
			if v%3 == 0 {
				members = append(members, int8(v))
			}
		}
		checkIntegerSet(t, members, probes)
		checkIntegerSet(t, probes, probes) // every value: 256 members
	})
	t.Run("uint16_strided", func(t *testing.T) {
		var members, probes []uint16
		for v := 0; v < 1<<16; v += 97 {
			members = append(members, uint16(v))
			probes = append(probes, uint16(v+1))
		}
		checkIntegerSet(t, members, probes)
	})
	t.Run("int64_random", func(t *testing.T) {
		for _, n := range []int{9, 16, 17, 1000, 100_000} {
			members := make([]int64, n)
			probes := make([]int64, n)
			for i := range members {
				members[i] = rng.Int64() >> rng.IntN(63)
				probes[i] = rng.Int64() >> rng.IntN(63)
			}
			checkIntegerSet(t, members, probes)
		}
	})
	t.Run("int64_sequential_ids", func(t *testing.T) {
		// LDBC-style ids: a large base plus consecutive offsets, with a
		// stride that is a multiple of the table size.
		var members, probes []int64
		for i := int64(0); i < 5000; i++ {
			members = append(members, 1<<41+i*1<<14)
			probes = append(probes, 1<<41+i*1<<14+1)
		}
		checkIntegerSet(t, members, probes)
	})
}

// Every IN expression allocates one operator. Keep it within the 64-byte
// size class main used, so short lists do not pay for the set's pointer.
func TestIntegerInOperatorSize(t *testing.T) {
	require.LessOrEqual(t, reflect.TypeOf(opOperatorIntegerIn[int64]{}).Size(), uintptr(64))
	require.LessOrEqual(t, reflect.TypeOf(opOperatorIntegerIn[int8]{}).Size(), uintptr(64))
}
