// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_scan

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestScanRunBoundaries(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 0)
	for _, n := range []int{255, 256, 257, 513} {
		var keys, values []int64
		var keep [][2]int64
		var starts []int
		for k := 0; k < n; k++ {
			if k != 0 {
				starts = append(starts, len(keys))
			}
			size := 1 + k%7
			// A long final run in a full chunk must not be split.
			if k == 255 {
				size = 67
			}
			for j := 0; j < size; j++ {
				key := int64(k - 128)
				val := int64(-1)
				if k%8 == 0 && j == size-1 {
					val = 1
				}
				keys = append(keys, key)
				values = append(values, val)
				if k == 0 || k == n-1 || k%8 == 0 {
					keep = append(keep, [2]int64{key, val})
				}
			}
		}
		for _, capacity := range []int{0, 7, 8, 255, 256, len(keys)} {
			got, ok := keyBounds(make([]int, 0, capacity), keys)
			require.True(t, ok)
			require.Equal(t, starts, got)
		}
		require.False(t, tooFewDropped(len(keys)-len(keep), len(keys)))
		scan.setHavingInput(t, proc, keys, values, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
		require.Equal(t, keep, scan.havingRows())
	}
}

func TestRunBoundaryOrder(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	v := vector.NewVec(types.T_uint64.ToType(), mp)
	defer v.Free(mp)
	keys := make([]uint64, 2*groupHavingRuns)
	for i := range keys {
		keys[i] = math.MaxInt64 - 128 + uint64(i)
	}
	require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
	x := vector.MustFixedColNoTypeCheck[uint64](v)
	var bounds [groupHavingRuns + 1]int32
	require.Equal(t, groupHavingRuns, findRuns(v, 0, len(x), &bounds))
	require.Equal(t, int32(groupHavingRuns), bounds[groupHavingRuns])
	require.Equal(t, groupHavingRuns, findRuns(v, groupHavingRuns, len(x), &bounds))
	x[groupHavingRuns] = x[groupHavingRuns-1]
	require.Zero(t, findRuns(v, groupHavingRuns, len(x), &bounds))

	// A decrease in any position of an equal-ended window invalidates the
	// entire batch, even after many completed runs.
	for j := 1; j <= 8; j++ {
		copy(x, keys)
		for i := 128; i < len(x); i++ {
			x[i] = math.MaxUint64
		}
		x[128+j] = 0
		require.Zero(t, findRuns(v, 0, len(x), &bounds))
		got, ok := keyBounds(make([]int, 0, len(x)), x)
		require.False(t, ok)
		require.Empty(t, got)
	}
}

func BenchmarkScanRunBoundaries(b *testing.B) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, kind := range []string{"mixed", "equal", "unique", "long"} {
		rng := rand.New(rand.NewPCG(37, 932))
		var blocks [16]*vector.Vector
		for i := range blocks {
			v := vector.NewVec(types.T_int64.ToType(), mp)
			defer v.Free(mp)
			blocks[i] = v
			var keys [8192]int64
			for j, k := 0, int64(-1024); j < len(keys); k++ {
				length := 1 + rng.IntN(7)
				switch kind {
				case "equal":
					length = len(keys)
				case "long":
					length = 64
				case "unique":
					length = 1
				}
				for range min(length, len(keys)-j) {
					keys[j] = k
					j++
				}
			}
			require.NoError(b, vector.AppendFixedList(v, keys[:], nil, mp))
		}
		b.Run("having/"+kind, func(b *testing.B) {
			var bounds [groupHavingRuns + 1]int32
			for i := 0; i < b.N; i++ {
				v := blocks[i%len(blocks)]
				for start := 0; start < v.Length(); {
					n := findKeyRuns[int64](v, start, v.Length(), &bounds)
					if n == 0 {
						b.Fatal("disordered input")
					}
					start = int(bounds[n])
				}
			}
		})
		b.Run("witness/"+kind, func(b *testing.B) {
			buf := make([]int, 0, 8192)
			for i := 0; i < b.N; i++ {
				keys := vector.MustFixedColNoTypeCheck[int64](blocks[i%len(blocks)])
				if _, ok := keyBounds(buf, keys); !ok {
					b.Fatal("disordered input")
				}
			}
		})
	}
}
