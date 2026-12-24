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

package vector

import (
	"fmt"
	"math/bits"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// scatterNullsByRuns is the former scatterNullsByMask, which marked the
// unselected rows a run at a time. It is the reference of the tests below.
func scatterNullsByRuns(v, w *Vector, mask *bitmap.Bitmap, rows, out int) {
	words := (rows + 63) / 64
	mr := newMaskReader(mask)
	have := mask.NumWords()
	for i := 0; i < words; i++ {
		var word uint64
		if i < have {
			word = mr.word(i)
		}
		valid := ^uint64(0)
		if i == words-1 && rows%64 != 0 {
			valid >>= uint(64 - rows%64)
		}
		for u := ^word & valid; u != 0; {
			start := bits.TrailingZeros64(u)
			n := bits.TrailingZeros64(^(u >> uint(start)))
			v.nsp.AddRange(uint64(out+64*i+start), uint64(out+64*i+start+n))
			if start+n == 64 {
				break
			}
			u &= ^uint64(0) << uint(start+n)
		}
	}
	if w.IsConst() || w.nsp.IsEmpty() {
		return
	}
	in := 0
	forSelectedRows(mask, rows, func(r int) {
		if w.nsp.Contains(uint64(in)) {
			v.nsp.Add(uint64(out + r))
		}
		in++
	})
}

// maskWithShare selects rows of a mask of rows rows: share is the selected
// share (-1 selects one row); runs makes the unselected rows long runs
// instead of scattered single rows.
func maskWithShare(t testing.TB, mp *mpool.MPool, r *rand.Rand, rows int, share float64, runs bool) *bitmap.Bitmap {
	mask := &bitmap.Bitmap{}
	require.NoError(t, mask.InitWithSize(int64(rows), mp))
	switch {
	case share < 0:
		mask.Add(uint64(r.Intn(rows)))
	case runs:
		// One run of selected rows, the rest unselected.
		n := int(float64(rows) * share)
		start := 0
		if rows > n {
			start = r.Intn(rows - n + 1)
		}
		mask.AddRange(uint64(start), uint64(start+n))
	default:
		for i := 0; i < rows; i++ {
			if r.Float64() < share {
				mask.Add(uint64(i))
			}
		}
	}
	return mask
}

// newScatterSource is a vector of the selected rows, nullShare of them NULL.
func newScatterSource(t testing.TB, mp *mpool.MPool, r *rand.Rand, n int, nullShare float64) *Vector {
	w := NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < n; i++ {
		require.NoError(t, AppendFixed(w, int64(i), r.Float64() < nullShare, mp))
	}
	return w
}

// The word-at-a-time marking of the unselected rows gives exactly the NULL rows
// of the former run-at-a-time loop, for any mask, size and output offset.
func TestScatterNullsByMaskMatchesRuns(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(35522))
	for _, rows := range []int{1, 63, 64, 65, 1000, 8192} {
		for _, out := range []int{0, 1, 63, 64, 100} {
			for _, share := range []float64{0, -1, 0.01, 0.5, 0.99, 1} {
				for _, runs := range []bool{false, true} {
					for _, nullShare := range []float64{0, 0.3} {
						mask := maskWithShare(t, mp, r, rows, share, runs)
						cnt := mask.CountRange(0, uint64(rows))
						w := newScatterSource(t, mp, r, cnt, nullShare)
						got, want := NewVec(types.T_int64.ToType(), mp), NewVec(types.T_int64.ToType(), mp)
						// Rows below out are already in the vector, some NULL.
						for i := 0; i < out; i++ {
							null := i%3 == 0
							require.NoError(t, AppendFixed(got, int64(i), null, mp))
							require.NoError(t, AppendFixed(want, int64(i), null, mp))
						}
						scatterNullsByMask(got, w, mask, rows, out)
						scatterNullsByRuns(want, w, mask, rows, out)
						name := fmt.Sprintf("rows=%d out=%d share=%v runs=%v nulls=%v", rows, out, share, runs, nullShare)
						for row := 0; row < out+rows; row++ {
							require.Equal(t, want.nsp.Contains(uint64(row)), got.nsp.Contains(uint64(row)), "%s row %d", name, row)
						}
						got.Free(mp)
						want.Free(mp)
						w.Free(mp)
						mask.Free()
					}
				}
			}
		}
	}
}

// BenchmarkScatterNullsByMask compares the word-at-a-time marking with the
// former run-at-a-time loop over selected shares, mask shapes and sizes.
func BenchmarkScatterNullsByMask(b *testing.B) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(35522))
	shares := []struct {
		name  string
		share float64
	}{{"none", 0}, {"one", -1}, {"1pct", 0.01}, {"50pct", 0.5}, {"99pct", 0.99}, {"all", 1}}
	for _, rows := range []int{1, 63, 64, 65, 1000, 8192} {
		for _, s := range shares {
			for _, runs := range []bool{false, true} {
				shape := "sparse"
				if runs {
					shape = "dense"
				}
				mask := maskWithShare(b, mp, r, rows, s.share, runs)
				w := newScatterSource(b, mp, r, mask.CountRange(0, uint64(rows)), 0)
				for _, impl := range []struct {
					name string
					fn   func(v, w *Vector, mask *bitmap.Bitmap, rows, out int)
				}{{"runs", scatterNullsByRuns}, {"words", scatterNullsByMask}} {
					b.Run(fmt.Sprintf("rows=%d/sel=%s/%s/%s", rows, s.name, shape, impl.name), func(b *testing.B) {
						v := NewVec(types.T_int64.ToType(), mp)
						require.NoError(b, v.PreExtend(rows, mp))
						b.ResetTimer()
						for i := 0; i < b.N; i++ {
							v.nsp.Reset()
							impl.fn(v, w, mask, rows, 0)
						}
						b.StopTimer()
						v.Free(mp)
					})
				}
				w.Free(mp)
				mask.Free()
			}
		}
	}
	require.Zero(b, mp.CurrNB(), "the benchmark frees its inputs")
}
