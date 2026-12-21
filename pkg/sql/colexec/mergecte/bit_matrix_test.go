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

package mergecte

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// The pairs of two integer columns are kept once each, in the order they come
// in, NULL included: first in a bit matrix while dense, then in packed keys
// after the pairs get sparse, which may happen within a batch.
func TestMergeCTEDistinctBitMatrix(t *testing.T) {
	for _, oids := range [][2]types.T{
		{types.T_int64, types.T_int64},
		{types.T_int8, types.T_uint64},
		{types.T_bool, types.T_date},
		{types.T_int32, types.T_int16},
	} {
		t.Run(fmt.Sprint(oids), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
			rnd := rand.New(rand.NewSource(1))
			// The second execution must not remember the pairs of the first.
			for range 2 {
				require.NoError(t, arg.Prepare(proc))
				seen := make(map[string]bool)
				var want []string
				add := func(bat *batch.Batch) {
					added := false
					for i := range bat.RowCount() {
						if key := rowKey(bat.Vecs, i); !seen[key] {
							seen[key], added = true, true
							want = append(want, key)
						}
					}
					got, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
					require.NoError(t, err)
					require.Equal(t, added, got)
					bat.Clean(proc.Mp())
				}
				// Values of each column from 0 to below limit, 1 in nulls
				// of them NULL.
				random := func(rows int, limit [2]int64, nulls int) *batch.Batch {
					bat := batch.NewWithSize(2)
					for c, oid := range oids {
						bat.Vecs[c] = vector.NewVec(oid.ToType(), proc.Mp())
						for range rows {
							v := rnd.Int63n(limit[c])
							if v%2 == 1 {
								v = -v
							}
							appendInteger(t, bat.Vecs[c], v, nulls > 0 && rnd.Intn(nulls) == 0, proc.Mp())
						}
					}
					bat.SetRowCount(rows)
					return bat
				}
				matrix := func() *bitMatrix {
					keys, ok := arg.ctr.keys.(*bitMatrix)
					require.True(t, ok)
					return keys
				}
				dense := [2]int64{5, 300}
				for _, rows := range []int{3, 300, 8192, 8192} {
					add(random(rows, dense, 7))
				}
				require.True(t, matrix().packed == nil, "few sources over few targets stay a bit matrix")
				// Many sources with a target or two each.
				sparse := [2]int64{math.MaxInt32, math.MaxInt32}
				for range 20 {
					add(random(8192, sparse, 50))
				}
				if oids[0] == types.T_int64 {
					require.True(t, matrix().packed != nil, "the sparse pairs move to packed keys")
				}
				// The pairs before the move are still known.
				add(random(8192, dense, 7))

				var got []string
				for _, bat := range arg.ctr.bats {
					for i := range bat.RowCount() {
						got = append(got, rowKey(bat.Vecs, i))
					}
				}
				require.Equal(t, want, got)
				arg.Reset(proc, false, nil)
				require.Nil(t, arg.ctr.keys)
			}
			arg.Free(proc, false, nil)
			arg.Release()
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

// A matrix that would get sparse moves to packed keys before it allocates the
// row that makes it so, also in the middle of a batch, and the rows after the
// move are still told apart.
func TestMergeCTEBitMatrixMovesBeforeGrowing(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	require.NoError(t, arg.Prepare(proc))
	add := func(rows [][2]int64) int {
		bat := batch.NewWithSize(2)
		for c := range bat.Vecs {
			bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for _, row := range rows {
				appendInteger(t, bat.Vecs[c], row[c], false, proc.Mp())
			}
		}
		bat.SetRowCount(len(rows))
		defer bat.Clean(proc.Mp())
		count := func() (n int) {
			for _, b := range arg.ctr.bats {
				n += b.RowCount()
			}
			return n
		}
		before := count()
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		if keys := arg.ctr.keys.(*bitMatrix); keys.packed == nil {
			require.False(t, keys.sparse(0))
		}
		return count() - before
	}
	// Source 0 reaches 200,000 targets: a row of 3,125 words.
	const targets = 200_000
	var rows [][2]int64
	for v := range int64(targets) {
		rows = append(rows, [2]int64{0, v})
		if len(rows) == 8192 || v == targets-1 {
			require.Equal(t, len(rows), add(rows))
			rows = rows[:0]
		}
	}
	keys := arg.ctr.keys.(*bitMatrix)
	require.True(t, keys.packed == nil, "%d words %d pairs %d bytes", keys.words, keys.pairs, keys.size())
	// 1,000 more sources reach the last target each, twice: 1,000 rows of
	// 3,125 words for 1,000 pairs. The matrix moves on the way.
	rows = rows[:0]
	for range 2 {
		for s := range int64(1000) {
			rows = append(rows, [2]int64{s + 1, targets - 1})
		}
	}
	require.Equal(t, 1000, add(rows))
	require.True(t, keys.packed != nil)
	require.Zero(t, keys.words)
	require.Equal(t, 0, add([][2]int64{{0, 0}, {0, targets - 1}, {1000, targets - 1}}))
	require.Equal(t, 2, add([][2]int64{{0, targets}, {1001, 0}, {0, targets}}))
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// Many sources of one of a few targets each take a word of bits and two
// numbers per pair, more than packed keys: the pairs move there although no
// row grows past its first word.
func TestMergeCTEBitMatrixMovesWhenNumberingGrows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	require.NoError(t, arg.Prepare(proc))
	rnd := rand.New(rand.NewSource(1))
	seen := make(map[[2]int64]bool)
	for range 100 {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		want := 0
		for range 8192 {
			row := [2]int64{rnd.Int63(), rnd.Int63n(4)}
			if !seen[row] {
				seen[row] = true
				want++
			}
			appendInteger(t, bat.Vecs[0], row[0], false, proc.Mp())
			appendInteger(t, bat.Vecs[1], row[1], false, proc.Mp())
		}
		bat.SetRowCount(8192)
		before := len(arg.ctr.bats)
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		bat.Clean(proc.Mp())
		got := 0
		for _, b := range arg.ctr.bats[before:] {
			got += b.RowCount()
		}
		require.Equal(t, want, got)
		if keys := arg.ctr.keys.(*bitMatrix); keys.packed != nil {
			arg.Free(proc, false, nil)
			arg.Release()
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
			return
		}
	}
	t.Fatal("the pairs stayed in the bit matrix")
}

// With an allocation account, the bit matrix, its numbering and the packed
// keys it moves to are charged to it, and all of it is returned, also when an
// allocation fails on the way.
func TestMergeCTEBitMatrixAllocationAccount(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	// Room for the pairs to move to packed keys past bitMatrixFloor.
	proc.Base.Lim.Size = 256 << 20
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(64, 2048)
	require.NoError(t, err)
	op := NewArgument().WithNodeCnt(1).WithDistinct(true)
	defer op.Release()
	rnd := rand.New(rand.NewSource(1))
	input := func(sources, targets int64) *batch.Batch {
		bat := batch.NewWithSize(2)
		for c, limit := range []int64{sources, targets} {
			bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for range 8192 {
				appendInteger(t, bat.Vecs[c], rnd.Int63n(limit), false, proc.Mp())
			}
		}
		bat.SetRowCount(8192)
		return bat
	}
	// Limits from 32 KiB up fail at different allocations on the way.
	var limits []uint64
	for limit := uint64(1 << 15); limit < 1<<25; limit = limit * 5 / 4 {
		limits = append(limits, limit)
	}
	for _, limit := range append(limits, 1<<30) {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			account, err := registry.OpenWithController(limit, budget)
			require.NoError(t, err)
			require.NoError(t, op.SetAllocationAccount(account))
			defer func() {
				op.Reset(proc, false, nil)
				op.Free(proc, false, nil)
				require.NoError(t, op.ClearAllocationAccount(account))
				require.Zero(t, account.Snapshot().Used)
				require.Zero(t, budget.Used())
			}()
			require.NoError(t, op.Prepare(proc))
			// Dense, then sparse until the pairs move to packed keys.
			for n := range 40 {
				bat := input(50, 5000)
				if n >= 10 {
					bat.Clean(proc.Mp())
					bat = input(math.MaxInt32, math.MaxInt32)
				}
				_, err = op.ctr.addBatch(proc, op.OpAnalyzer, bat)
				bat.Clean(proc.Mp())
				op.ctr.bats = op.ctr.bats[:0]
				if err != nil {
					require.Less(t, limit, uint64(1<<30), "only a small account runs out: %v", err)
					return
				}
				require.Positive(t, account.Snapshot().Used)
			}
			require.Equal(t, uint64(1<<30), limit)
			require.True(t, op.ctr.keys.(*bitMatrix).packed != nil)
		})
	}
}

// sameGeneration returns the rows a recursive CTE of same generation gives
// merge cte, in order: all pairs of siblings, then in each step the pairs of
// children of the pairs found in the step before. The tree has one root and
// generations of width vertices, each with a random parent in the one before.
func sameGeneration(generations, width int) [][2]int64 {
	rnd := rand.New(rand.NewSource(1))
	id := func(generation, i int) int64 { return int64(generation*width+i)*0x9e3779b1 + 5 }
	// children[g][i]: the children in generation g+1 of vertex i of g.
	children := make([][][]int, generations)
	children[0] = [][]int{make([]int, width)}
	for i := range width {
		children[0][0][i] = i
	}
	for g := 1; g < generations; g++ {
		children[g] = make([][]int, width)
		for i := range width {
			parent := rnd.Intn(width)
			children[g][parent] = append(children[g][parent], i)
		}
	}
	type pair struct{ g, x, y int }
	var rows [][2]int64
	var found []pair
	for g := range children {
		for _, siblings := range children[g] {
			for _, x := range siblings {
				for _, y := range siblings {
					rows = append(rows, [2]int64{id(g+1, x), id(g+1, y)})
					found = append(found, pair{g + 1, x, y})
				}
			}
		}
	}
	for len(found) > 0 {
		var next []pair
		for _, p := range found {
			if p.g == generations {
				continue
			}
			for _, x := range children[p.g][p.x] {
				for _, y := range children[p.g][p.y] {
					rows = append(rows, [2]int64{id(p.g+1, x), id(p.g+1, y)})
					// Children of siblings are siblings, found already.
					if p.x != p.y {
						next = append(next, pair{p.g + 1, x, y})
					}
				}
			}
		}
		found = next
	}
	return rows
}

// Same generation over the rows above gives every pair of each generation.
func TestSameGenerationRows(t *testing.T) {
	rows := sameGeneration(3, 20)
	distinct := make(map[[2]int64]bool)
	for _, row := range rows {
		distinct[row] = true
	}
	require.Len(t, distinct, 3*20*20)
}
