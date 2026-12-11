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
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// nonZeroRowsReference is the obvious per-row loop appendNonZeroRows replaces.
func nonZeroRowsReference(rows []int64, mask []uint8) []int64 {
	for row, keep := range mask {
		if keep != 0 {
			rows = append(rows, int64(row))
		}
	}
	return rows
}

func TestAppendNonZeroRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	// Lengths cover empty, shorter than one word, exact words and a tail.
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 8191, 8192} {
		// keep is the chance a row is kept; 0 and 1 cover all-zero and
		// all-kept words, the others mixed words and zero-word skipping.
		for _, keep := range []float64{0, 0.01, 0.3, 0.5, 0.99, 1} {
			mask := make([]uint8, n)
			for i := range mask {
				if rng.Float64() < keep {
					// Any non-zero byte keeps the row, not only 1.
					mask[i] = uint8(1 + rng.IntN(255))
				}
			}
			for _, prefix := range [][]int64{nil, {-1, -2}} {
				want := nonZeroRowsReference(append([]int64(nil), prefix...), mask)
				got := appendNonZeroRows(append([]int64(nil), prefix...), mask)
				require.True(t, slices.Equal(want, got), "n=%d keep=%v prefix=%v: want %v got %v", n, keep, prefix, want, got)
			}
		}
	}
}

func TestAppendNonZeroRowsReusesCapacity(t *testing.T) {
	mask := make([]uint8, 100)
	mask[3], mask[64], mask[99] = 1, 1, 1
	rows := make([]int64, 0, len(mask))
	got := appendNonZeroRows(rows, mask)
	require.Equal(t, []int64{3, 64, 99}, got)
	require.Equal(t, &rows[:1][0], &got[0], "must not reallocate when capacity suffices")
}

func BenchmarkAppendNonZeroRows(b *testing.B) {
	const rows, masks = 8192, 64
	for _, keep := range []float64{0.0066, 0.04, 0.15, 0.5, 1} {
		// Cycle through many masks: with one, the branch predictor learns
		// the pattern and hides the mispredictions a real scan pays.
		rng := rand.New(rand.NewPCG(3, 4))
		set := make([][]uint8, masks)
		for m := range set {
			set[m] = make([]uint8, rows)
			for i := range set[m] {
				if rng.Float64() < keep {
					set[m][i] = 1
				}
			}
		}
		out := make([]int64, 0, rows)
		b.Run(fmt.Sprintf("keep=%v/branchy", keep), func(b *testing.B) {
			for i := range b.N {
				out = nonZeroRowsReference(out[:0], set[i%masks])
			}
		})
		b.Run(fmt.Sprintf("keep=%v/branchfree", keep), func(b *testing.B) {
			for i := range b.N {
				out = appendNonZeroRows(out[:0], set[i%masks])
			}
		})
	}
}
