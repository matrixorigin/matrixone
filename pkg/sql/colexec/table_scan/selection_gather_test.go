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
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// compactInto gathers a selection of several columns through one decoded row
// list, and of one column by mask; both match Union over the selected rows.
func TestCompactIntoGathersThroughRowList(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(3))
	const n = 300
	ints := vector.NewVec(types.T_int64.ToType(), mp)
	strs := vector.NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < n; i++ {
		require.NoError(t, vector.AppendFixed(ints, int64(i), i%7 == 0, mp))
		s := fmt.Sprintf("s%d", i)
		if i%3 == 0 {
			s = strings.Repeat(s, 12)
		}
		require.NoError(t, vector.AppendBytes(strs, []byte(s), i%11 == 0, mp))
	}
	empty := vector.NewVec(types.T_int32.ToType(), mp)
	sel := new(bitmap.Bitmap)
	require.NoError(t, sel.InitWithSize(n, mp))
	var rows []int64
	for i := 0; i < n; i++ {
		if rng.Intn(10) < 4 {
			sel.Add(uint64(i))
			rows = append(rows, int64(i))
		}
	}

	check := func(vecs []*vector.Vector) {
		out := batch.NewWithSize(len(vecs))
		copy(out.Vecs, vecs)
		out.SetRowCount(n)
		out.SetSelection(sel)
		var s selectionState
		compact, err := s.compactInto(out, mp)
		require.NoError(t, err)
		require.Equal(t, len(rows), compact.RowCount())
		for i, vec := range vecs {
			switch {
			case vec == nil:
				require.Nil(t, compact.Vecs[i])
			case vec.Length() == 0:
				require.Zero(t, compact.Vecs[i].Length())
			default:
				want := vector.NewVec(*vec.GetType(), mp)
				require.NoError(t, want.Union(vec, rows, mp))
				require.Equal(t, want.Length(), compact.Vecs[i].Length())
				for r := 0; r < want.Length(); r++ {
					require.Equal(t, want.IsNull(uint64(r)), compact.Vecs[i].IsNull(uint64(r)))
					if !want.IsNull(uint64(r)) {
						require.Equal(t, want.GetRawBytesAt(r), compact.Vecs[i].GetRawBytesAt(r), "col %d row %d", i, r)
					}
				}
				want.Free(mp)
			}
		}
		s.free(mp)
	}
	check([]*vector.Vector{ints, strs, nil, empty}) // row list
	check([]*vector.Vector{strs})                   // by mask

	ints.Free(mp)
	strs.Free(mp)
	empty.Free(mp)
	sel.Free()
	require.Zero(t, mp.CurrNB())
}

func TestSelectionGatherRows(t *testing.T) {
	mp := mpool.MustNewZero()
	var s selectionState
	sel := new(bitmap.Bitmap)
	require.NoError(t, sel.InitWithSize(200, mp))
	for _, r := range []uint64{1, 64, 130, 199} {
		sel.Add(r)
	}
	require.Equal(t, []int64{1, 64, 130, 199}, s.gatherRows(sel, 200))
	// A row past the source: the caller gathers by mask.
	require.Nil(t, s.gatherRows(sel, 150))
	// Bits past the source that are clear are fine.
	sel.Remove(199)
	require.Equal(t, []int64{1, 64, 130}, s.gatherRows(sel, 150))
	s.free(mp)
	sel.Free()
	require.Zero(t, mp.CurrNB())
}

// The survivor batch is refilled, not recreated: across calls with changing
// selections and column sets every gathered column matches Union over the
// selected rows, columns not gathered are nil, the vectors stay the same,
// and once they have grown a call allocates nothing. A new pool returns
// the old vectors to theirs, and free returns the rest.
func TestGatherSelectedColumnsRefillsSurvivors(t *testing.T) {
	// mp holds the input, selections and expected columns; the survivors
	// come from their own pool, whose allocations the test counts.
	mp := mpool.MustNewZero()
	survivorMP := mpool.MustNewZero()
	const n = 500
	input := batch.NewWithSize(5)
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	input.Vecs[3] = vector.NewVec(types.T_int32.ToType(), mp) // left empty by the reader
	input.Vecs[4] = vector.NewVec(types.T_int32.ToType(), mp)
	for i := 0; i < n; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i*3), i%7 == 0, mp))
		s := fmt.Sprintf("v%d", i)
		if i%5 == 0 {
			s = strings.Repeat(s, 20)
		}
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(s), i%11 == 0, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[4], int32(-i), false, mp))
	}
	input.SetRowCount(n)

	var s selectionState
	gather := func(loaded []int, keep func(int) bool, pool *mpool.MPool) *batch.Batch {
		sel := new(bitmap.Bitmap)
		require.NoError(t, sel.InitWithSize(n, mp))
		defer sel.Free()
		var rows []int64
		for i := 0; i < n; i++ {
			if keep(i) {
				sel.Add(uint64(i))
				rows = append(rows, int64(i))
			}
		}
		out, err := s.gatherSelectedColumns(input, loaded, sel, pool)
		require.NoError(t, err)
		require.Equal(t, len(rows), out.RowCount())
		gathered := loaded
		if gathered == nil {
			gathered = []int{0, 1, 4}
		}
		for pos, vec := range out.Vecs {
			if !slices.Contains(gathered, pos) {
				require.Nil(t, vec, "column %d is not gathered", pos)
				continue
			}
			want := vector.NewVec(*input.Vecs[pos].GetType(), mp)
			require.NoError(t, want.Union(input.Vecs[pos], rows, mp))
			require.Equal(t, want.Length(), vec.Length())
			for r := 0; r < want.Length(); r++ {
				require.Equal(t, want.IsNull(uint64(r)), vec.IsNull(uint64(r)), "col %d row %d", pos, r)
				if !want.IsNull(uint64(r)) {
					require.Equal(t, want.GetRawBytesAt(r), vec.GetRawBytesAt(r), "col %d row %d", pos, r)
				}
			}
			want.Free(mp)
		}
		return out
	}

	// The widest selection first, so later ones fit what it allocated.
	first := gather(nil, func(int) bool { return true }, survivorMP)
	vecs := slices.Clone(first.Vecs)
	allocs := survivorMP.Stats().NumAlloc.Load()
	for _, c := range []struct {
		loaded []int
		keep   func(int) bool
	}{
		{nil, func(i int) bool { return i%3 != 0 }},
		{[]int{0, 1}, func(i int) bool { return i%10 == 4 }},
		{[]int{4}, func(i int) bool { return i > 250 }}, // one column: by mask
		{nil, func(i int) bool { return i == 17 }},
		{[]int{1, 4}, func(i int) bool { return i%2 == 0 }},
	} {
		out := gather(c.loaded, c.keep, survivorMP)
		for _, pos := range []int{0, 1, 4} {
			if out.Vecs[pos] != nil {
				require.Same(t, vecs[pos], out.Vecs[pos], "column %d is refilled in place", pos)
			}
		}
	}
	require.Equal(t, allocs, survivorMP.Stats().NumAlloc.Load(), "refills allocate nothing")

	// A gather from another pool returns the old vectors to theirs.
	other := mpool.MustNewZero()
	gather([]int{0}, func(i int) bool { return i < 100 }, other)
	require.Zero(t, survivorMP.CurrNB())
	require.NotZero(t, other.CurrNB())

	s.free(mp)
	require.Zero(t, other.CurrNB())
	input.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

// A gather that fails to grow the survivors, here at the statement
// account's limit, leaves them owned by the scan: the next, smaller gather
// refills them correctly, and free returns every byte to the account.
func TestGatherSelectedColumnsAfterAFailedGrowth(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(16 << 10)
	require.NoError(t, err)
	allocation, err := mp.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	const n = 8192
	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < n; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int64(-i), false, mp))
	}
	input.SetRowCount(n)
	selectFirst := func(rows int) *bitmap.Bitmap {
		sel := new(bitmap.Bitmap)
		require.NoError(t, sel.InitWithSize(n, mp))
		sel.AddRange(0, uint64(rows))
		return sel
	}

	var s selectionState
	// 8192 rows of two int64 columns need 128 KiB: past the account.
	all := selectFirst(n)
	_, err = s.gatherSelectedColumns(input, nil, all, allocation)
	require.Error(t, err)
	all.Free()

	few := selectFirst(100)
	out, err := s.gatherSelectedColumns(input, nil, few, allocation)
	require.NoError(t, err)
	few.Free()
	require.Equal(t, 100, out.RowCount())
	for pos, sign := range []int64{1, -1} {
		require.Equal(t, 100, out.Vecs[pos].Length())
		for r, v := range vector.MustFixedColNoTypeCheck[int64](out.Vecs[pos]) {
			require.Equal(t, sign*int64(r), v, "col %d row %d", pos, r)
		}
	}

	s.free(mp)
	require.Zero(t, account.Snapshot().Used)
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	input.Clean(mp)
	require.Zero(t, mp.CurrNB())
}
