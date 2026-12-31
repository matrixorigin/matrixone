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

package table_scan

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// Evaluate EXISTS and NOT EXISTS for each candidate independently of the
// classifier and its boundaries. The two edge keys go to the final merge.
func witnessIndices(rows [][5]int64) []int64 {
	passes := func(a [5]int64) bool { return a[4]&12 == 0 && a[2] > a[3] }
	var want []int64
	for lo := 0; lo < len(rows); {
		hi := lo + 1
		for hi < len(rows) && rows[hi][0] == rows[lo][0] {
			hi++
		}
		if lo > 0 && hi < len(rows) {
			for i := lo; i < hi; i++ {
				a := rows[i]
				if a[4]&2 != 0 || !passes(a) {
					continue
				}
				other, conflict := false, false
				for _, b := range rows[lo:hi] {
					if b[4]&2 == 0 && b[1] != a[1] {
						other = true
						conflict = conflict || passes(b)
					}
				}
				if other && !conflict {
					want = append(want, int64(i))
				}
			}
		}
		lo = hi
	}
	return want
}

func TestWitnessGroupSelection(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	out := witnessBatch(mp)
	defer out.Clean(mp)
	input := &witnessInput{marked: true}
	readers := []engine.Reader{input}
	WrapWitnessReaders(readers, witnessSpec, nil)
	r := readers[0].(*witnessReader)
	defer r.Close()
	read := func() {
		t.Helper()
		end, err := r.Read(t.Context(), []string{"k", "v", "x", "y"}, nil, mp, out)
		require.NoError(t, err)
		require.False(t, end)
	}

	// Use the same reader across changes in batch shape. Positive numbers
	// pass, negative numbers fail, and the absolute value identifies a value.
	var key int64
	sizes := []int{4, 511, 512, 513, 8191, 8192, 8193}
	edgeKeys := make([]int64, 0, 2*len(sizes))
	for _, n := range sizes {
		rows := make([][5]int64, 0, n)
		add := func(group ...int64) {
			key++
			for _, v := range group {
				a := [5]int64{key, v, math.MaxInt32, math.MinInt32, 0}
				if v < 0 {
					a[1], a[2], a[3] = -v, 0, 0
				}
				rows = append(rows, a)
			}
		}
		add(-1)
		if n >= 511 {
			add(1, -2, 1) // equal endpoints with a distinct interior witness
			add(1, 1, 1)
			// First group starts at bit seven. Exercise the last bit of the
			// unaligned word, then a group too large to fit.
			for _, length := range []int{57, 58} {
				g := make([]int64, length)
				for i := range g {
					g[i] = -2
				}
				g[0], g[length-1] = 1, 1
				add(g...)
			}
			add(1, 1, -2, 1)
			add(1, 1, -2, 3)
			for len(rows)+7 < n-3 {
				if (len(rows) < n/2) == (n%2 == 0) {
					add(1, 2, 3)
				} else {
					add(-2, 1, -3, 1)
					add(2)
					add(-1, -2)
				}
			}
		}
		for len(rows) < n-3 {
			add(1)
		}
		add(-2, 1)
		add(3)
		if n == 513 {
			rows[2][4] = 4 // UNKNOWN predicate can still witness a different value
			rows[4][1], rows[4][4] = 3, 2
			rows[n-2][4] = 8
		}
		input.rows = rows
		read()
		want := witnessIndices(rows)
		require.NotEmpty(t, want)
		require.Equal(t, want, r.selected, "rows=%d", n)
		require.Equal(t, len(want), out.RowCount())
		for i, j := range want {
			require.Equal(t, rows[j][0], r.key.read(out.Vecs[0], i))
			require.Equal(t, rows[j][1], r.value.read(out.Vecs[1], i))
		}
		// Complete the right edge in a separate batch, with a duplicate.
		edgeKeys = append(edgeKeys, key, key)
		input.rows = [][5]int64{{key, 3, 1, 0, 0}, {key, 4, 0, 0, 0}}
		read()
		require.Empty(t, r.selected)
	}
	read()
	require.Equal(t, len(edgeKeys), out.RowCount())
	for i, k := range edgeKeys {
		require.Equal(t, k, r.key.read(out.Vecs[0], i))
		require.Equal(t, int64(3), r.value.read(out.Vecs[1], i))
	}
}

func TestWitnessSelectorTies(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := witnessBatch(mp)
	defer b.Clean(mp)
	r := &witnessReader{spec: witnessSpec, set: &witnessSet{active: 1}}
	defer r.Close()
	require.NoError(t, r.bind(t.Context(), b))

	// Two edge keys and 128 complete groups. Vary the first four
	// groups of each half, including ties approached from both sides.
	for _, step := range []struct {
		conflicts int
		scalar    bool
	}{{7, true}, {6, true}, {5, false}, {6, false}} {
		rows := make([][5]int64, 0, 4*130)
		for i := range 130 {
			k := int64(i)
			rows = append(rows, [5]int64{k, 1, 1, 0, 0}, [5]int64{k, 2, 0, 0, 0}, [5]int64{k, 1, 0, 0, 0}, [5]int64{k, 1, 1, 0, 0})
		}
		for _, i := range []int{1, 2, 3, 4, 65, 66, 67, 68}[:step.conflicts] {
			rows[4*i+1][2] = 1
		}
		b.CleanOnlyData()
		input := witnessInput{rows: rows}
		_, err := input.Read(t.Context(), nil, nil, mp, b)
		require.NoError(t, err)
		require.NoError(t, r.classify(t.Context(), b, true))
		require.Equal(t, step.scalar, r.preferScalar)
		require.Equal(t, witnessIndices(rows), r.selected)
	}
}

func TestWitnessMask(t *testing.T) {
	// Exercise every tail length with the same comparisons in the full
	// word and in the tail. Either direction can overflow int32 subtraction.
	var left, right [128]int32
	for i := range left {
		switch i % 5 {
		case 0:
			left[i], right[i] = math.MinInt32, math.MaxInt32
		case 1:
			left[i], right[i] = math.MaxInt32, math.MinInt32
		case 2:
			left[i], right[i] = -1, -2
		case 3:
			left[i], right[i] = 0, 1
		}
	}
	for n := 64; n <= len(left); n++ {
		var got, want witnessMask
		got.pack(left[:n], right[:n])
		for i := range n {
			if left[i] > right[i] {
				want[i/8] |= 1 << uint(i%8)
			}
		}
		require.Equal(t, want, got, "length %d", n)
	}
}
