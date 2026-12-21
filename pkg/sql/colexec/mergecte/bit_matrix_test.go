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
	"context"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// The pairs of two integer columns are kept once each, in the order they come
// in, NULL included: first in a bit matrix while dense, then in packed keys
// after the pairs get sparse, which may happen within a batch.
func TestMergeCTEDistinctBitMatrix(t *testing.T) {
	needExactHash(t)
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

// pairTester adds batches of BIGINT pairs to a merge cte and counts the rows
// it keeps.
type pairTester struct {
	t    *testing.T
	proc *process.Process
	arg  *MergeCTE
}

func newPairTester(t *testing.T) *pairTester {
	needExactHash(t)
	p := &pairTester{t: t, proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())}
	p.arg = NewArgument().WithNodeCnt(1).WithDistinct(true)
	require.NoError(t, p.arg.Prepare(p.proc))
	return p
}

// add returns the number of new rows, and checks that a matrix is never left
// sparse.
func (p *pairTester) add(rows [][2]int64) (int, error) {
	bat := batch.NewWithSize(2)
	for c := range bat.Vecs {
		bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), p.proc.Mp())
		for _, row := range rows {
			appendInteger(p.t, bat.Vecs[c], row[c], false, p.proc.Mp())
		}
	}
	bat.SetRowCount(len(rows))
	defer bat.Clean(p.proc.Mp())
	count := func() (n int) {
		for _, b := range p.arg.ctr.bats {
			n += b.RowCount()
		}
		return n
	}
	before := count()
	if _, err := p.arg.ctr.addBatch(p.proc, p.arg.OpAnalyzer, bat); err != nil {
		return 0, err
	}
	if keys := p.arg.ctr.keys.(*bitMatrix); keys.packed == nil {
		require.False(p.t, keys.sparse(0, 0, 0))
	}
	return count() - before, nil
}

func (p *pairTester) mustAdd(rows [][2]int64) int {
	n, err := p.add(rows)
	require.NoError(p.t, err)
	return n
}

func (p *pairTester) free() {
	p.arg.Free(p.proc, false, nil)
	p.arg.Release()
	p.proc.Free()
	require.Zero(p.t, p.proc.Mp().CurrNB())
}

// denseSources gives sources 0 to sources-1 all targets 0 to targets-1.
func (p *pairTester) denseSources(sources, targets int64) {
	var rows [][2]int64
	for v := range targets {
		for s := range sources {
			rows = append(rows, [2]int64{s, v})
		}
		if len(rows) >= 8192 || v == targets-1 {
			require.Equal(p.t, len(rows), p.mustAdd(rows))
			rows = rows[:0]
		}
	}
}

// farSources returns n sources from first with target each, twice.
func farSources(first, n, target int64) (rows [][2]int64) {
	for range 2 {
		for s := range n {
			rows = append(rows, [2]int64{first + s, target})
		}
	}
	return rows
}

// A matrix that would get sparse moves to packed keys before it allocates the
// row that makes it so, also in the middle of a batch, and the rows after the
// move are still told apart.
func TestMergeCTEBitMatrixMovesBeforeGrowing(t *testing.T) {
	p := newPairTester(t)
	defer p.free()
	// Sources 0 to 3 reach 100,000 targets each: rows of 1,563 words.
	const targets = 100_000
	p.denseSources(4, targets)
	keys := p.arg.ctr.keys.(*bitMatrix)
	require.True(t, keys.packed == nil, "%d words %d pairs %d bytes", keys.words, keys.pairs, keys.size())
	// 4,000 more sources reach the last target each, twice: 4,000 rows of
	// 1,563 words for 4,000 pairs, past the 32 MiB of packed keys. The matrix
	// moves on the way.
	require.Equal(t, 4000, p.mustAdd(farSources(4, 4000, targets-1)))
	require.True(t, keys.packed != nil)
	require.Zero(t, keys.words)
	require.Equal(t, 0, p.mustAdd([][2]int64{{0, 0}, {3, targets - 1}, {4003, targets - 1}}))
	require.Equal(t, 2, p.mustAdd([][2]int64{{0, targets}, {4004, 0}, {0, targets}}))
}

// countdownContext is cancelled from the nth call of Err.
type countdownContext struct {
	context.Context
	n int
}

func (c *countdownContext) Err() error {
	if c.n--; c.n <= 0 {
		return context.Canceled
	}
	return nil
}

// A query cancelled while the pairs move stops with its error and leaves
// nothing allocated.
func TestMergeCTEBitMatrixMoveCancelled(t *testing.T) {
	p := newPairTester(t)
	defer p.free()
	const targets = 100_000
	p.denseSources(4, targets)
	// The move replays about 400,000 pairs, 256 at a time: it is cancelled
	// after some of them.
	ctx := &countdownContext{Context: p.proc.Ctx, n: 100}
	p.proc.Ctx = ctx
	_, err := p.add(farSources(4, 4000, targets-1))
	require.ErrorIs(t, err, context.Canceled)
	require.LessOrEqual(t, ctx.n, 0)
}

// The values of a column must fit in one allocation: before a column could
// get more numbers, the pairs move to packed keys.
func TestMergeCTEBitMatrixMovesAtNumberLimit(t *testing.T) {
	p := newPairTester(t)
	defer p.free()
	p.denseSources(1, 1000)
	keys := p.arg.ctr.keys.(*bitMatrix)
	// A unit of rows may have as many new values as rows: 1,000 targets and
	// 200 rows fit, 1,002 targets and 256 rows do not.
	keys.maxNumbers = 1250
	require.Equal(t, 100, p.mustAdd(farSources(1, 100, 999)))
	require.Equal(t, 2, p.mustAdd([][2]int64{{0, 1000}, {0, 1001}, {0, 999}}))
	require.True(t, keys.packed == nil)
	require.Equal(t, 198, p.mustAdd(farSources(1, 198, 1500)))
	require.True(t, keys.packed != nil)
	require.Equal(t, 0, p.mustAdd([][2]int64{{0, 0}, {0, 1000}, {198, 1500}, {50, 999}}))
}

// Many sources of one of a few targets each take a word of bits and two
// numbers per pair, more than packed keys: the pairs move there although no
// row grows past its first word.
func TestMergeCTEBitMatrixMovesWhenNumberingGrows(t *testing.T) {
	needExactHash(t)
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
// keys it moves to are charged to it, and all of it is returned, also when the
// statement's memory runs out on the way.
func TestMergeCTEBitMatrixAllocationAccount(t *testing.T) {
	needExactHash(t)
	// A bit matrix however little memory is left.
	minRoom := bitMatrixMinRoom
	defer func() { bitMatrixMinRoom = minRoom }()
	bitMatrixMinRoom = 0
	rnd := rand.New(rand.NewSource(1))
	// One value in 50 is NULL, so that NULL pairs move to packed keys too.
	input := func(proc *process.Process, sources, targets int64) *batch.Batch {
		bat := batch.NewWithSize(2)
		for c, limit := range []int64{sources, targets} {
			bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for range 8192 {
				appendInteger(t, bat.Vecs[c], rnd.Int63n(limit), rnd.Intn(50) == 0, proc.Mp())
			}
		}
		bat.SetRowCount(8192)
		return bat
	}
	// The account allows a bit matrix. Statement memory from 32 KiB up runs
	// out at different allocations on the way.
	var limits []int64
	for limit := int64(1 << 15); limit < 1<<25; limit = limit * 5 / 4 {
		limits = append(limits, limit)
	}
	for _, limit := range append(limits, 256<<20) {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			proc.Base.Lim.Size = limit
			budget, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			registry, err := mpool.NewAllocationAccountRegistry(4, 2048)
			require.NoError(t, err)
			account, err := registry.OpenWithController(minRoom, budget)
			require.NoError(t, err)
			op := NewArgument().WithNodeCnt(1).WithDistinct(true)
			defer op.Release()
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
				bat := input(proc, 50, 5000)
				if n >= 10 {
					bat.Clean(proc.Mp())
					bat = input(proc, math.MaxInt32, math.MaxInt32)
				}
				_, err = op.ctr.addBatch(proc, op.OpAnalyzer, bat)
				bat.Clean(proc.Mp())
				op.ctr.bats = op.ctr.bats[:0]
				if err != nil {
					require.Less(t, limit, int64(256<<20), "only a small budget runs out: %v", err)
					require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
					return
				}
				_, matrix := op.ctr.keys.(*bitMatrix)
				require.True(t, matrix)
				require.Positive(t, account.Snapshot().Used)
			}
			require.Equal(t, int64(256<<20), limit)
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

// needExactHash skips a test of the bit matrix on a machine without it.
func needExactHash(t testing.TB) {
	if !hashtable.Int64BatchHashExact {
		t.Skip("no bit matrix without an exact integer hash")
	}
}

// Without an exact integer hash, two integer columns are packed keys, and
// their pairs are still kept once each.
func TestMergeCTEBitMatrixNeedsExactHash(t *testing.T) {
	exact := hashtable.Int64BatchHashExact
	defer func() { hashtable.Int64BatchHashExact = exact }()
	hashtable.Int64BatchHashExact = false
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	require.NoError(t, arg.Prepare(proc))
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	for _, row := range [][2]int64{{1, 2}, {2, 1}, {1, 2}, {1, 3}} {
		appendInteger(t, bat.Vecs[0], row[0], false, proc.Mp())
		appendInteger(t, bat.Vecs[1], row[1], false, proc.Mp())
	}
	bat.SetRowCount(4)
	_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
	require.NoError(t, err)
	bat.Clean(proc.Mp())
	_, packed := arg.ctr.keys.(*packedKeys)
	require.True(t, packed)
	require.Equal(t, 3, arg.ctr.bats[0].RowCount())
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// nullPair stands for NULL in the pairs of accountedPairs.
const nullPair = math.MinInt64

// accountedPairs adds the pairs rows gives from 0 to n to a merge cte whose
// account has the limit, in statement memory, with a bit matrix if allowed
// or with packed keys. It returns whether a bit matrix moved to packed keys,
// the number of rows kept, and the first error.
func accountedPairs(t *testing.T, limit uint64, statement int64, matrix bool, rows func(start int64) [][2]int64, n int64) (bool, int, error) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.Base.Lim.Size = statement
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(4, 2048)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, budget)
	require.NoError(t, err)
	op := NewArgument().WithNodeCnt(1).WithDistinct(true)
	defer op.Release()
	require.NoError(t, op.SetAllocationAccount(account))
	defer func() {
		op.Reset(proc, false, nil)
		op.Free(proc, false, nil)
		require.NoError(t, op.ClearAllocationAccount(account))
		require.Zero(t, account.Snapshot().Used)
	}()
	require.NoError(t, op.Prepare(proc))
	kept := 0
	if !matrix {
		keys, err := newPackedKeys(proc, &op.ctr)
		require.NoError(t, err)
		op.ctr.keys = keys
	}
	for start := int64(0); start < n; {
		batchRows := rows(start)
		batchRows = batchRows[:min(int64(len(batchRows)), n-start)]
		start += int64(len(batchRows))
		bat := batch.NewWithSize(2)
		for c := range bat.Vecs {
			bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for _, row := range batchRows {
				appendInteger(t, bat.Vecs[c], row[c], row[c] == nullPair, proc.Mp())
			}
		}
		bat.SetRowCount(len(batchRows))
		_, err = op.ctr.addBatch(proc, op.OpAnalyzer, bat)
		bat.Clean(proc.Mp())
		if err != nil {
			return false, kept, err
		}
		if matrix {
			_, isMatrix := op.ctr.keys.(*bitMatrix)
			require.Equal(t, limit >= bitMatrixMinRoom, isMatrix)
		}
		// Only the keys are kept: the rows are sent.
		for _, b := range op.ctr.bats {
			kept += b.RowCount()
		}
		op.ctr.bats = op.ctr.bats[:0]
		op.ctr.i = 0
	}
	keys, ok := op.ctr.keys.(*bitMatrix)
	return ok && keys.packed != nil, kept, nil
}

// An account with less room than bitMatrixMinRoom gets packed keys: pairs
// (i, i), a row each, fit in a 1 MiB account as packed keys do.
func TestMergeCTEBitMatrixNeedsLargeAccount(t *testing.T) {
	needExactHash(t)
	diagonal := func(start int64) (rows [][2]int64) {
		for i := start; i < start+512; i++ {
			rows = append(rows, [2]int64{i, i})
		}
		return rows
	}
	for _, limit := range []uint64{1 << 20, bitMatrixMinRoom} {
		_, kept, err := accountedPairs(t, limit, 256<<20, true, diagonal, 4096)
		require.NoError(t, err)
		require.Equal(t, 4096, kept)
	}
}

// usesBitMatrix reports whether a merge cte gets a bit matrix with statement
// memory, an account of the limit, and held bytes already in the account.
func usesBitMatrix(t *testing.T, statement int64, limit uint64, held int) bool {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.Base.Lim.Size = statement
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(4, 2048)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, budget)
	require.NoError(t, err)
	op := NewArgument().WithNodeCnt(1).WithDistinct(true)
	defer op.Release()
	require.NoError(t, op.SetAllocationAccount(account))
	mp, err := op.ctr.allocation.MP(proc)
	require.NoError(t, err)
	if held > 0 {
		other, err := mp.Alloc(held, true)
		require.NoError(t, err)
		defer mp.Free(other)
	}
	require.NoError(t, op.Prepare(proc))
	bat := batch.NewWithSize(2)
	for c := range bat.Vecs {
		bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		appendInteger(t, bat.Vecs[c], 1, false, proc.Mp())
	}
	bat.SetRowCount(1)
	_, err = op.ctr.addBatch(proc, op.OpAnalyzer, bat)
	require.NoError(t, err)
	bat.Clean(proc.Mp())
	_, matrix := op.ctr.keys.(*bitMatrix)
	op.Reset(proc, false, nil)
	op.Free(proc, false, nil)
	require.NoError(t, op.ClearAllocationAccount(account))
	return matrix
}

// The room counts what the statement already holds in the account, and the
// memory left to the statement.
func TestMergeCTEBitMatrixNeedsRoomLeft(t *testing.T) {
	needExactHash(t)
	require.True(t, usesBitMatrix(t, 256<<20, bitMatrixMinRoom, 0))
	require.False(t, usesBitMatrix(t, 256<<20, bitMatrixMinRoom, 1<<20))
	require.False(t, usesBitMatrix(t, 32<<20, bitMatrixMinRoom, 0))
}

// grow moves the pairs to packed keys before it allocates a block that makes
// the matrix too sparse, not after.
func TestMergeCTEBitMatrixGrowMovesFirst(t *testing.T) {
	p := newPairTester(t)
	defer p.free()
	p.denseSources(4, 100_000)
	keys := p.arg.ctr.keys.(*bitMatrix)
	require.True(t, keys.packed == nil)
	// The matrix takes about 5.5 MiB, packed keys for its pairs 32 MiB. A
	// block of 32 MiB for a row of source 3 would pass that. With the query
	// cancelled, the move stops before it allocates anything, and so before
	// the block.
	ctx, cancel := context.WithCancel(p.proc.Ctx)
	cancel()
	p.proc.Ctx = ctx
	bytes, allocations := p.proc.Mp().CurrNB(), p.proc.Mp().Stats().NumAlloc.Load()
	row, err := keys.grow(3, 1<<22)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, row)
	require.Equal(t, bytes, p.proc.Mp().CurrNB())
	require.Equal(t, allocations, p.proc.Mp().Stats().NumAlloc.Load())
}

// Four sources of 200,000 targets each, then sources of the last target, in an
// 80 MiB account: with the bit matrix, as with packed keys alone, the pairs
// fit, and the matrix moves to packed keys on the way.
func TestMergeCTEBitMatrixMoveFitsWherePackedFits(t *testing.T) {
	needExactHash(t)
	const targets = 200_000
	rows := func(start int64) (rows [][2]int64) {
		if start < 4*targets {
			for i := start; i < min(start+8192, 4*targets); i++ {
				rows = append(rows, [2]int64{i % 4, i / 4})
			}
			return rows
		}
		for i := start; i < start+8192; i++ {
			rows = append(rows, [2]int64{i, targets - 1})
		}
		return rows
	}
	const limit = 80 << 20
	for _, matrix := range []bool{false, true} {
		moved, _, err := accountedPairs(t, limit, 512<<20, matrix, rows, 4*targets+3*8192)
		require.NoError(t, err, "matrix %v", matrix)
		require.Equal(t, matrix, moved)
	}
}

// fiveSources gives the pairs of a review's input: five sources over many
// targets for dense batches, single rows for eight batches, NULL sources for
// twelve, then source 0 again, the targets going on from first. From row
// tail on, the pairs are tail(i).
func fiveSources(dense, first, tailRow int64, tail func(i int64) [2]int64) func(start int64) [][2]int64 {
	return func(start int64) (rows [][2]int64) {
		for i := start; i < start+8192; i++ {
			switch b := i / 8192; {
			case tailRow >= 0 && i >= tailRow:
				rows = append(rows, tail(i))
			case b < dense:
				rows = append(rows, [2]int64{i % 5, i / 5})
			case b < dense+8:
				rows = append(rows, [2]int64{i, 0})
			case b < dense+20:
				rows = append(rows, [2]int64{nullPair, i - (dense+8)*8192})
			default:
				rows = append(rows, [2]int64{0, i - first})
			}
		}
		return rows
	}
}

// Inputs of the reviews near the peak of packed keys alone, with NULL sources:
// 137 batches whose last row is the 434,175th target, with and without it, in
// 80 MiB; the same with a last pair that is new but of known values, in 76
// MiB; 173 batches and 96 or 97 rows of new sources of one target, in 80 MiB.
// They fit with the bit matrix as with packed keys alone, and keep every pair
// once.
func TestMergeCTEBitMatrixValuesGrowFitWherePackedFits(t *testing.T) {
	needExactHash(t)
	run := func(limit uint64, rows func(int64) [][2]int64, n int64) {
		for _, matrix := range []bool{false, true} {
			_, kept, err := accountedPairs(t, limit, int64(limit), matrix, rows, n)
			require.NoError(t, err, "%d rows, matrix %v", n, matrix)
			require.Equal(t, int(n), kept)
		}
	}
	const n = 137 * 8192
	for _, rows := range []int64{n - 1, n} {
		run(80<<20, fiveSources(80, 84*8192, -1, nil), rows)
	}
	run(76<<20, fiveSources(80, 84*8192, n-1, func(int64) [2]int64 { return [2]int64{1, 434174} }), n)
	for _, rows := range []int64{173*8192 + 96, 173*8192 + 97} {
		run(80<<20, fiveSources(125, 120*8192, 173*8192, func(i int64) [2]int64 { return [2]int64{i, 434175} }), rows)
	}
}

// The bit matrix is for small data: once the packed keys of its pairs would
// take more than a quarter of the memory left, it moves while the move fits.
// The inputs of the reviews, each with its neighbour, near the peak of packed
// keys alone: whatever fits with packed keys fits with the bit matrix, and
// both keep every pair once.
func TestMergeCTEBitMatrixLargeDataMoves(t *testing.T) {
	needExactHash(t)
	run := func(limit uint64, rows func(int64) [][2]int64, n int64) {
		for _, matrix := range []bool{false, true} {
			moved, kept, err := accountedPairs(t, limit, int64(limit), matrix, rows, n)
			require.NoError(t, err, "%d rows, matrix %v", n, matrix)
			require.Equal(t, int(n), kept)
			require.Equal(t, matrix, moved, "%d rows", n)
		}
	}
	// Control: the same dense pairs in 512 MiB are small data, and stay.
	moved, kept, err := accountedPairs(t, 512<<20, 512<<20, true, fiveSources(65, 0, -1, nil), 65*8192)
	require.NoError(t, err)
	require.Equal(t, 65*8192, kept)
	require.False(t, moved)
	for _, n := range []int64{173*8192 - 1, 173 * 8192} {
		run(78<<20, fiveSources(125, 120*8192, -1, nil), n)
	}
	fourSources := func(start int64) (rows [][2]int64) {
		for i := start; i < start+8192; i++ {
			if i < 96*8192 {
				rows = append(rows, [2]int64{i % 4, i / 4})
			} else {
				rows = append(rows, [2]int64{i, 196607})
			}
		}
		return rows
	}
	for _, n := range []int64{96*8192 + 198, 96*8192 + 199} {
		run(66<<20, fourSources, n)
	}
	// The packed table for the pairs doubles at the 524,289th pair, also when
	// the matrix does not grow.
	fiveThenFar := func(start int64) (rows [][2]int64) {
		for i := start; i < start+8192; i++ {
			if i < 65*8192 {
				rows = append(rows, [2]int64{i % 5, i / 5})
			} else {
				rows = append(rows, [2]int64{i, 106495})
			}
		}
		return rows
	}
	for _, n := range []int64{537068, 537069, 66 * 8192} {
		run(65<<20, fiveThenFar, n)
	}
	// The same with the table of the pairs with a NULL, in 77 MiB.
	for _, n := range []int64{173*8192 + 875, 173*8192 + 876, 174 * 8192} {
		run(77<<20, fiveSources(125, 120*8192, 173*8192, func(i int64) [2]int64 { return [2]int64{i, 434175} }), n)
	}
	// NULL pairs before the boundary of the plain table, in 66 MiB; and a unit
	// in which both tables grow.
	nullThenFive := func(nulls, far int64) func(int64) [][2]int64 {
		return func(start int64) (rows [][2]int64) {
			for i := start; i < start+8192; i++ {
				switch {
				case i < 524288:
					rows = append(rows, [2]int64{i % 5, i / 5})
				case i < 524288+nulls:
					rows = append(rows, [2]int64{nullPair, i - 524288})
				case i < 540672:
					x := i - nulls
					rows = append(rows, [2]int64{x % 5, x / 5})
				default:
					rows = append(rows, [2]int64{i, far})
				}
			}
			return rows
		}
	}
	for _, n := range []int64{545337, 545338} {
		run(66<<20, nullThenFive(8448, 106444), n)
		run(66<<20, nullThenFive(8193, 106495), n)
	}
	// 96 sources over few targets stay below the floor of 1 MiB, in 64.25 MiB.
	manySources := func(start int64) (rows [][2]int64) {
		for i := start; i < start+8192; i++ {
			if i < 65*8192 {
				rows = append(rows, [2]int64{i % 96, i / 96})
			} else {
				rows = append(rows, [2]int64{i, 5546})
			}
		}
		return rows
	}
	for _, n := range []int64{616527, 616528} {
		run(64<<20+256<<10, manySources, n)
	}
}

// sharedBudget adds the anchor pairs to a merge cte whose account and statement
// have the limit, then holds bytes in the same account, as other operators of
// the statement do, then adds each of then as a unit. It returns whether the
// pairs moved to packed keys, and the first error of the later units.
func sharedBudget(t *testing.T, limit uint64, anchor [][2]int64, held int, then ...[][2]int64) (bool, error) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.Base.Lim.Size = int64(limit)
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(4, 2048)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, budget)
	require.NoError(t, err)
	op := NewArgument().WithNodeCnt(1).WithDistinct(true)
	defer op.Release()
	require.NoError(t, op.SetAllocationAccount(account))
	require.NoError(t, op.Prepare(proc))
	add := func(rows [][2]int64) error {
		bat := batch.NewWithSize(2)
		for col := range bat.Vecs {
			bat.Vecs[col] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for _, row := range rows {
				appendInteger(t, bat.Vecs[col], row[col], row[col] == nullPair, proc.Mp())
			}
		}
		bat.SetRowCount(len(rows))
		defer bat.Clean(proc.Mp())
		_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
		op.ctr.bats = op.ctr.bats[:0]
		op.ctr.i = 0
		return err
	}
	for start := 0; start < len(anchor); start += 8192 {
		require.NoError(t, add(anchor[start:min(start+8192, len(anchor))]))
	}
	mp, err := op.ctr.allocation.MP(proc)
	require.NoError(t, err)
	other, err := mp.Alloc(held, true)
	require.NoError(t, err)
	for _, rows := range then {
		if err = add(rows); err != nil {
			break
		}
	}
	keys, _ := op.ctr.keys.(*bitMatrix)
	moved := keys != nil && keys.packed != nil
	mp.Free(other)
	op.Reset(proc, false, nil)
	op.Free(proc, false, nil)
	require.NoError(t, op.ClearAllocationAccount(account))
	require.Zero(t, account.Snapshot().Used)
	return moved, err
}

// The room left can shrink between two units as other operators of the
// statement allocate. No move is made then that no longer fits: the matrix
// still serves. One pair in 64 MiB, or 253,952 dense pairs in 80 MiB, then the
// account all but full: a unit of a known pair passes. 8,319 sources of four
// targets each in 64 MiB, then 62.9 MB held: a known pair and a new source
// pass, although the matrix is then sparse. A move that fits is still made:
// one pair with about 40 KiB left, besides what the matrix takes, moves. A
// pair with a NULL in the account all but full passes.
func TestMergeCTEBitMatrixMovesOnlyWhenTheMoveFits(t *testing.T) {
	needExactHash(t)
	dense := func(n int64) (rows [][2]int64) {
		for i := range n {
			rows = append(rows, [2]int64{i % 5, i / 5})
		}
		return rows
	}
	known := [][2]int64{{0, 0}}
	for _, held := range []int{67066676, 67066677, 67067904} {
		moved, err := sharedBudget(t, 64<<20, known, held, known)
		require.NoError(t, err, "held %d", held)
		require.False(t, moved, "held %d", held)
	}
	for _, held := range []int{66553012, 66553013, 66846720} {
		moved, err := sharedBudget(t, 80<<20, dense(31*8192), held, known)
		require.NoError(t, err, "held %d", held)
		require.False(t, moved, "held %d", held)
	}
	fourTargets := make([][2]int64, 0, 33276)
	for i := range int64(33276) {
		fourTargets = append(fourTargets, [2]int64{i / 4, i % 4})
	}
	for _, then := range [][2]int64{{0, 0}, {8319, 0}} {
		_, err := sharedBudget(t, 64<<20, fourTargets, 62900000, [][2]int64{then})
		require.NoError(t, err, "then %v", then)
	}
	moved, err := sharedBudget(t, 64<<20, known, 64<<20-80<<10, known)
	require.NoError(t, err)
	require.True(t, moved)
	// Two sources over 65,536 targets and 768 sources of the last one, then
	// 55 to 58 MiB held, then more sources of the last target, each a row of
	// 8 KiB: the matrix moves before its rows take the room its move needs.
	var twoSources [][2]int64
	for i := range int64(131072) {
		twoSources = append(twoSources, [2]int64{i % 2, i / 2})
	}
	far := func(first, n int64) (rows [][2]int64) {
		for s := first; s < first+n; s++ {
			rows = append(rows, [2]int64{s, 65535})
		}
		return rows
	}
	twoSources = append(twoSources, far(2, 768)...)
	for _, c := range []struct{ held, sources int64 }{{55 << 20, 1633}, {56 << 20, 1632}, {56 << 20, 1633}, {58 << 20, 1633}} {
		var then [][][2]int64
		for start := int64(0); start < c.sources; start += 256 {
			then = append(then, far(770+start, min(256, c.sources-start)))
		}
		_, err := sharedBudget(t, 80<<20, twoSources, int(c.held), then...)
		require.NoError(t, err, "held %d MiB, %d sources", c.held>>20, c.sources)
	}
	// Pairs with a NULL only: packed keys still make the table of the pairs
	// without one, which the move must count.
	for _, pair := range [][2]int64{{nullPair, 0}, {0, nullPair}, {nullPair, nullPair}} {
		for _, held := range []int{67038008, 67038009, 67040000} {
			_, err := sharedBudget(t, 64<<20, [][2]int64{pair}, held, [][2]int64{pair})
			require.NoError(t, err, "pair %v, held %d", pair, held)
		}
	}
}

// Eight sources over 8,192 targets, then sources of 40 high targets each, so
// that each takes a row of about 1 KiB, through 152 and 153 batches: they fit
// in 80 MiB of statement memory and account with the bit matrix as with packed
// keys alone, and keep every pair once.
func TestMergeCTEBitMatrixSimilarBlocksFitWherePackedFits(t *testing.T) {
	needExactHash(t)
	rows := func(start int64) (rows [][2]int64) {
		for i := start; i < start+8192; i++ {
			if i < 8*8192 {
				rows = append(rows, [2]int64{i / 8192, i % 8192})
				continue
			}
			x := i - 8*8192
			rows = append(rows, [2]int64{8 + x/40, 8190 - x%40})
		}
		return rows
	}
	for _, batches := range []int64{152, 153} {
		for _, matrix := range []bool{false, true} {
			_, kept, err := accountedPairs(t, 80<<20, 80<<20, matrix, rows, batches*8192)
			require.NoError(t, err, "%d batches, matrix %v", batches, matrix)
			require.Equal(t, int(batches*8192), kept)
		}
	}
}

// Many sources of four targets each, 130 batches of 8,192 pairs: they peak at
// 64 MiB with packed keys alone, and fit in a 66 MiB account with the bit
// matrix too, which moves early. Both keep every pair once.
func TestMergeCTEBitMatrixFourTargetsFitWherePackedFits(t *testing.T) {
	needExactHash(t)
	rows := func(start int64) (rows [][2]int64) {
		for i := start; i < start+8192; i++ {
			rows = append(rows, [2]int64{i / 4 * 0x9e3779b1, i % 4})
		}
		return rows
	}
	const pairs = 130 * 8192
	for _, matrix := range []bool{false, true} {
		moved, kept, err := accountedPairs(t, 66<<20, 512<<20, matrix, rows, pairs)
		require.NoError(t, err, "matrix %v", matrix)
		require.Equal(t, pairs, kept)
		require.Equal(t, matrix, moved)
	}
}

// reach returns the rows a recursive CTE of everyone reachable from sources
// gives merge cte, in order: the pairs (s, s), then in each step the pairs of
// each new pair's target with its out-neighbours, the first limit of them
// unless limit is 0. The graph has vertices with degree random out-edges each,
// and large ids, as person ids are.
func reach(sources, vertices, degree, limit int) [][2]int64 {
	rnd := rand.New(rand.NewSource(1))
	id := func(v int) int64 { return 33_000_000_000_000 + int64(v)*7919 }
	edges := make([][]int, vertices)
	for v := range edges {
		for range degree {
			edges[v] = append(edges[v], rnd.Intn(vertices))
		}
	}
	seen := make(map[[2]int]bool)
	var rows [][2]int64
	var found [][2]int
	for s := range sources {
		rows = append(rows, [2]int64{id(s), id(s)})
		seen[[2]int{s, s}] = true
		found = append(found, [2]int{s, s})
	}
	for len(found) > 0 && (limit == 0 || len(rows) < limit) {
		var next [][2]int
		for _, p := range found {
			for _, w := range edges[p[1]] {
				rows = append(rows, [2]int64{id(p[0]), id(w)})
				if !seen[[2]int{p[0], w}] {
					seen[[2]int{p[0], w}] = true
					next = append(next, [2]int{p[0], w})
				}
			}
		}
		found = next
	}
	return rows
}

// Reach from 100 sources over 20,000 vertices of 10 out-edges starts with
// about as many pairs as targets past the first MiB, then gets dense: the
// matrix keeps it, through its first 2,000,000 rows, and every pair once.
func TestMergeCTEBitMatrixKeepsReach(t *testing.T) {
	needExactHash(t)
	p := newPairTester(t)
	defer p.free()
	rows := reach(100, 20000, 10, 2_000_000)
	distinct := make(map[[2]int64]bool)
	kept := 0
	for start := 0; start < len(rows); start += 8192 {
		batch := rows[start:min(start+8192, len(rows))]
		for _, row := range batch {
			distinct[row] = true
		}
		kept += p.mustAdd(batch)
	}
	require.Equal(t, len(distinct), kept)
	require.True(t, p.arg.ctr.keys.(*bitMatrix).packed == nil, "reach stays a matrix")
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
