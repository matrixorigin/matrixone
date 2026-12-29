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

package frontend

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/stretchr/testify/require"
)

func TestDataBranchVisibleMultisetEquality(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	makeBag := func(t *testing.T, counts [3]int, reverse bool, opts ...databranchutils.BranchHashmapOption) databranchutils.BranchHashmap {
		t.Helper()
		bag, err := databranchutils.NewBranchHashmap(append(opts, databranchutils.WithBranchHashmapShardCount(1))...)
		require.NoError(t, err)
		ids := vector.NewVec(types.T_int32.ToType(), mp)
		vals := vector.NewVec(types.T_varchar.ToType(), mp)
		defer ids.Free(mp)
		defer vals.Free(mp)
		// Composite visible rows; two share their first column, and the
		// NULL row is a separate member, not an empty string.
		for i := range counts {
			k := i
			if reverse {
				k = len(counts) - 1 - i
			}
			for j := 0; j < counts[k]; j++ {
				id := int32(1)
				if k == 2 {
					id = 2
				}
				require.NoError(t, vector.AppendFixed(ids, id, false, mp))
				require.NoError(t, vector.AppendBytes(vals, []byte(strings.Repeat("alpha", 60)), k == 1, mp))
			}
		}
		if ids.Length() > 0 {
			require.NoError(t, databranchutils.PutCountedRows(t.Context(), bag, []*vector.Vector{ids, vals}, []int{0, 1}, mp))
		}
		return bag
	}
	counts := func(n int) [3]int { return [3]int{n % 4, n / 4 % 4, n / 16 % 4} }
	for a := 0; a < 64; a++ {
		for b := 0; b < 64; b++ {
			t.Run(fmt.Sprintf("%d/%d", a, b), func(t *testing.T) {
				left := makeBag(t, counts(a), false)
				defer func() { require.NoError(t, left.Close()) }()
				right := makeBag(t, counts(b), true)
				defer func() { require.NoError(t, right.Close()) }()
				eq, err := equalDataBranchVisibleMultisets(t.Context(), left, right)
				require.NoError(t, err)
				require.Equal(t, a == b, eq)
				if eq {
					require.Zero(t, right.ItemCount())
				}
			})
		}
	}
	// Exercise the batched spilled-probe path with duplicates, equal counts
	// but unequal membership, and equal membership in different order.
	for _, r := range [][3]int{{4, 3, 2}, {2, 3, 4}, {4, 4, 1}, {4, 3, 1}} {
		t.Run(fmt.Sprint("spilled-", r), func(t *testing.T) {
			newOptions := func() []databranchutils.BranchHashmapOption {
				return []databranchutils.BranchHashmapOption{
					databranchutils.WithBranchHashmapAllocator(&branchHashmapAllocator{
						upstream:  &trackingHashmapAllocator{},
						throttler: rscthrottler.NewMemThrottler(t.Name(), 1, rscthrottler.WithConstLimit(800)),
					}),
					databranchutils.WithBranchHashmapSpillRoot(t.TempDir()),
					databranchutils.WithBranchHashmapSpillBucketCount(8),
				}
			}
			left := makeBag(t, [3]int{4, 3, 2}, false, newOptions()...)
			defer func() { require.NoError(t, left.Close()) }()
			right := makeBag(t, r, true, newOptions()...)
			defer func() { require.NoError(t, right.Close()) }()
			require.False(t, right.CanProbeInMemory())
			equal, err := equalDataBranchVisibleMultisets(t.Context(), left, right)
			require.NoError(t, err)
			require.Equal(t, r == [3]int{4, 3, 2}, equal)
		})
	}
}

func TestDataBranchVisibleMultisetCountChunks(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	makeCounts := func(t *testing.T, chunks []int) databranchutils.BranchHashmap {
		t.Helper()
		bag, err := databranchutils.NewBranchHashmap()
		require.NoError(t, err)
		for _, size := range chunks {
			vec := vector.NewVec(types.T_int64.ToType(), mp)
			for i := 0; i < size; i++ {
				require.NoError(t, vector.AppendFixed(vec, int64(42), false, mp))
			}
			require.NoError(t, databranchutils.PutCountedRows(t.Context(), bag, []*vector.Vector{vec}, []int{0}, mp))
			vec.Free(mp)
		}
		// One count record per distinct key within each chunk, never one
		// open-addressed hash entry for each duplicate physical row.
		require.Equal(t, int64(len(chunks)), bag.ItemCount())
		return bag
	}
	for _, rightChunks := range [][]int{{90001}, {30000, 30000, 30001}, {30000, 30000, 30000}, {90002}} {
		t.Run(fmt.Sprint(rightChunks), func(t *testing.T) {
			left := makeCounts(t, []int{90001})
			defer func() { require.NoError(t, left.Close()) }()
			right := makeCounts(t, rightChunks)
			defer func() { require.NoError(t, right.Close()) }()
			total := 0
			for _, n := range rightChunks {
				total += n
			}
			eq, err := equalDataBranchVisibleMultisets(t.Context(), left, right)
			require.NoError(t, err)
			require.Equal(t, total == 90001, eq)
		})
	}
}

func TestDataBranchVisibleMultisetManyDistinctKeyChunks(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	const distinct = 5001 // exceeds both counted put and compare windows
	for _, mismatch := range []bool{false, true} {
		t.Run(fmt.Sprint(mismatch), func(t *testing.T) {
			left, err := databranchutils.NewBranchHashmap()
			require.NoError(t, err)
			defer func() { require.NoError(t, left.Close()) }()
			right, err := databranchutils.NewBranchHashmap()
			require.NoError(t, err)
			defer func() { require.NoError(t, right.Close()) }()
			put := func(dst databranchutils.BranchHashmap, values []int64) {
				vec := vector.NewVec(types.T_int64.ToType(), mp)
				defer vec.Free(mp)
				require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
				require.NoError(t, databranchutils.PutCountedRows(t.Context(), dst, []*vector.Vector{vec}, []int{0}, mp))
			}
			one := make([]int64, distinct)
			two := make([]int64, distinct*2)
			for i := 0; i < distinct; i++ {
				one[i] = int64(i)
				two[2*i], two[2*i+1] = int64(distinct-1-i), int64(distinct-1-i)
			}
			put(left, one)
			put(left, one)
			if mismatch {
				two[len(two)-1] = 1
			} // same total, unequal counts
			put(right, two)
			equal, err := equalDataBranchVisibleMultisets(t.Context(), left, right)
			require.NoError(t, err)
			require.Equal(t, !mismatch, equal)
		})
	}
}

// Ordinary inequality must not be conflated with cancellation, a failed
// scratch store or corrupt counted-row payload.
func TestDataBranchVisibleMultisetComparisonErrors(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	makeRaw := func(t *testing.T, counts ...uint64) databranchutils.BranchHashmap {
		t.Helper()
		bag, err := databranchutils.NewBranchHashmap(databranchutils.WithBranchHashmapShardCount(1))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, bag.Close()) })
		keys := vector.NewVec(types.T_varbinary.ToType(), mp)
		values := vector.NewVec(types.T_uint64.ToType(), mp)
		defer keys.Free(mp)
		defer values.Free(mp)
		for _, count := range counts {
			require.NoError(t, vector.AppendBytes(keys, []byte("exact-key"), false, mp))
			require.NoError(t, vector.AppendFixed(values, count, false, mp))
		}
		if len(counts) > 0 {
			require.NoError(t, bag.PutByVectorsWithContext(t.Context(), []*vector.Vector{keys, values}, []int{0}))
		}
		return bag
	}
	for _, counts := range [][]uint64{nil, {1}, {1, 2}} {
		t.Run(fmt.Sprintf("cancelled-%v", counts), func(t *testing.T) {
			left, right := makeRaw(t, counts...), makeRaw(t, 1)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			equal, err := equalDataBranchVisibleMultisets(ctx, left, right)
			require.False(t, equal)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
	for _, closeLeft := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed-left-%t", closeLeft), func(t *testing.T) {
			left, right := makeRaw(t, 1), makeRaw(t, 1)
			if closeLeft {
				require.NoError(t, left.Close())
			} else {
				require.NoError(t, right.Close())
			}
			equal, err := equalDataBranchVisibleMultisets(t.Context(), left, right)
			require.False(t, equal)
			require.Error(t, err)
		})
	}
	for _, counts := range [][]uint64{{0}, {math.MaxUint64, 1}} {
		for _, badOnLeft := range []bool{false, true} {
			t.Run(fmt.Sprintf("invalid-%v-left-%t", counts, badOnLeft), func(t *testing.T) {
				left, right := makeRaw(t, counts...), makeRaw(t, 1)
				if !badOnLeft {
					left, right = right, left
				}
				equal, err := equalDataBranchVisibleMultisets(t.Context(), left, right)
				require.False(t, equal)
				require.ErrorContains(t, err, "invalid visible row count")
			})
		}
	}
}
