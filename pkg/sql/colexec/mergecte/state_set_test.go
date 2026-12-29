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
	"bytes"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// Split over workers, every kind of key keeps the same rows in the same order
// as one table: the first row of each key, whether the batch is inserted by
// the workers or, when small, by the operator alone, before and after the
// split, NULL apart.
func TestMergeCTEDistinctSplitKeys(t *testing.T) {
	for _, oids := range [][]types.T{
		{types.T_int64},
		{types.T_int32},
		{types.T_int64, types.T_int64},
		{types.T_int64, types.T_int8, types.T_int64},
		{types.T_int64, types.T_varchar},
		{types.T_varchar},
	} {
		for _, splitRows := range []int{1, 20_000} {
			t.Run(fmt.Sprint(oids, splitRows), func(t *testing.T) {
				testSplitKeys(t, oids, splitRows)
			})
		}
	}
}

func testSplitKeys(t *testing.T, oids []types.T, splitRows int) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	arg.ctr.dedupWorkers, arg.ctr.splitRows = 4, splitRows
	// Stop the workers of a split set when an assertion fails.
	defer func() {
		if t.Failed() {
			arg.Free(proc, false, nil)
		}
	}()
	rnd := rand.New(rand.NewSource(1))
	// The second execution must not remember the rows of the first.
	for range 2 {
		require.NoError(t, arg.Prepare(proc))
		usePackedPairs(t, arg, proc, oids)
		seen := make(map[string]bool)
		var want []string
		for _, rows := range []int{3, 5000, 8192, 300, parallelRows, parallelRows - 1, 8192, 8192, 2} {
			bat := batch.NewWithSize(len(oids))
			for c, oid := range oids {
				bat.Vecs[c] = vector.NewVec(oid.ToType(), proc.Mp())
				for range rows {
					// Enough keys for the set to split, few enough that
					// they repeat within and across batches, and some
					// NULLs.
					values := int64(3)
					if c == 0 {
						values = 3000
					}
					v, null := rnd.Int63n(values), rnd.Intn(50) == 0
					if oid == types.T_varchar {
						require.NoError(t, vector.AppendBytes(bat.Vecs[c], fmt.Appendf(nil, "v%d", v), null, proc.Mp()))
					} else {
						appendInteger(t, bat.Vecs[c], v*0x10001, null, proc.Mp())
					}
				}
			}
			bat.SetRowCount(rows)
			added := false
			for i := range rows {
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
		require.Equal(t, uint64(len(want)), keyCount(&arg.ctr))
		if _, tables := setTables(arg.ctr.keys); splitRows == 1 {
			require.Equal(t, 4, tables)
		}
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
}

// Pairs start as a bit matrix. Sparse ones move to packed keys, which then
// split over the workers and keep the first row of each pair, as one table.
func TestMergeCTEDistinctBitMatrixMovesThenSplits(t *testing.T) {
	needExactHash(t)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	arg.ctr.dedupWorkers, arg.ctr.splitRows = 4, 1
	stopWorkersOnFailure(t, arg)
	rnd := rand.New(rand.NewSource(1))
	for range 2 {
		require.NoError(t, arg.Prepare(proc))
		seen := make(map[[2]int64]bool)
		var want [][2]int64
		for range 12 {
			bat := batch.NewWithSize(2)
			for c := range bat.Vecs {
				bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			}
			for range 8192 {
				row := [2]int64{rnd.Int63n(1 << 20), rnd.Int63n(1 << 20)}
				appendInteger(t, bat.Vecs[0], row[0], false, proc.Mp())
				appendInteger(t, bat.Vecs[1], row[1], false, proc.Mp())
				if !seen[row] {
					seen[row] = true
					want = append(want, row)
				}
			}
			bat.SetRowCount(8192)
			_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
			require.NoError(t, err)
			bat.Clean(proc.Mp())
		}
		matrix, ok := arg.ctr.keys.(*bitMatrix)
		require.True(t, ok, "pairs start as a bit matrix")
		require.NotNil(t, matrix.packed, "sparse pairs move to packed keys")
		_, tables := setTables(arg.ctr.keys)
		require.Equal(t, 4, tables)
		require.Equal(t, uint64(len(want)), keyCount(&arg.ctr))
		var got [][2]int64
		for _, bat := range arg.ctr.bats {
			sources := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
			targets := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
			for i := range bat.RowCount() {
				got = append(got, [2]int64{sources[i], targets[i]})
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
}

// A split that cannot create its tables keeps the one table with all its keys,
// and the set goes on with it alone. Hashing that fails on several workers is
// done again alone, after the workers' scratch is released; a failure alone
// fails the batch. The set can still be freed.
func TestStateSetErrors(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	sc := scratch{mp: mp, allocation: &colexec.SetOperationAllocation{}}
	tables := 0
	newTable := func() (stateTable[uint64], error) {
		if tables++; tables == 3 {
			return nil, moerr.NewInternalErrorNoCtx("no table")
		}
		table := &hashtable.Int64HashMap{}
		if err := table.Init(mp); err != nil {
			return nil, err
		}
		return intTable{table}, nil
	}
	var inserted bitmap.Bitmap
	require.NoError(t, inserted.InitWithSize(8192, mp))
	// insert adds keys 0..n-1 and returns how many were new.
	insert := func(set *stateSet[uint64], n int, hash hashRows[uint64]) (int, error) {
		inserted.Clear()
		var err error
		wide := set.wide(n)
		if wide {
			wide = !set.settle(set.insertBatch(n, hash, nil, 0, &inserted))
		}
		if !wide {
			for i := 0; i < n && err == nil; i += 256 {
				states := make([]uint64, min(n-i, 256))
				if err = hash(0, i, i+len(states), states); err == nil {
					err = set.insertChunk(states, nil, i, &inserted)
				}
			}
		}
		return inserted.Count(), err
	}
	hash := func(_, from, to int, states []uint64) error {
		for i := from; i < to; i++ {
			states[i-from] = hashtable.Mix64(uint64(i))
		}
		return nil
	}

	set, err := newStateSet(newTable, sc, 4, 1000)
	require.NoError(t, err)
	defer func() {
		if t.Failed() {
			set.free()
		}
	}()
	// Enough keys on the one table to split it.
	news, err := insert(set, 4096, hash)
	require.NoError(t, err)
	require.Equal(t, 4096, news)
	// The split fails on its second table: the keys seen stay seen.
	news, err = insert(set, 8192, hash)
	require.NoError(t, err)
	require.Equal(t, 8192-4096, news)
	require.Len(t, set.tables, 1)
	require.Equal(t, 1, set.workers)
	require.Equal(t, uint64(8192), set.tables[0].cardinality())
	require.Nil(t, set.states)
	require.Nil(t, set.crew)
	set.free()

	tables = 10
	failed := false
	failOnce := func(w, from, to int, states []uint64) error {
		if w == 2 && !failed {
			failed = true
			return moerr.NewInternalErrorNoCtx("hash failed")
		}
		return hash(w, from, to, states)
	}
	// The first batch after the split fails: back to the one table, whole.
	set, err = newStateSet(newTable, sc, 4, 1000)
	require.NoError(t, err)
	_, err = insert(set, 4096, hash)
	require.NoError(t, err)
	news, err = insert(set, 8192, failOnce)
	require.NoError(t, err)
	require.Equal(t, 8192-4096, news)
	require.Len(t, set.tables, 1)
	require.Nil(t, set.unsplit)
	require.Nil(t, set.crew)
	require.Equal(t, uint64(8192), set.tables[0].cardinality())
	set.free()

	// A later batch fails before it changes a table: the set stays split,
	// frees the workers' buffers and inserts in chunks from then on.
	set, err = newStateSet(newTable, sc, 4, 1)
	require.NoError(t, err)
	released := 0
	set.onHashAlone = func() bool { released++; return true }
	_, err = insert(set, 4096, hash)
	require.NoError(t, err)
	news, err = insert(set, 6144, hash)
	require.NoError(t, err)
	require.Equal(t, 6144-4096, news)
	require.Len(t, set.tables, 4)
	require.Nil(t, set.unsplit)
	failed = false
	news, err = insert(set, 8192, failOnce)
	require.NoError(t, err)
	require.Equal(t, 8192-6144, news)
	require.Len(t, set.tables, 4)
	require.True(t, set.narrow)
	require.Equal(t, 1, released)
	require.Nil(t, set.states)
	require.Nil(t, set.crew)
	require.Equal(t, uint64(8192), set.tables[0].cardinality()+set.tables[1].cardinality()+
		set.tables[2].cardinality()+set.tables[3].cardinality())
	failing := func(w, from, to int, states []uint64) error {
		return moerr.NewInternalErrorNoCtx("hash failed")
	}
	_, err = insert(set, 8192, failing)
	require.ErrorContains(t, err, "hash failed")
	set.free()
	inserted.Free()
	require.Zero(t, mp.CurrNB())
}

// A batch of one key repeated grows no table: the rows are inserted in
// chunks, so a table makes room for the new keys of a chunk, not for all rows
// of the batch; and it is not split, however many rows come.
func TestMergeCTEDistinctRepeatedRowsKeepTableSmall(t *testing.T) {
	for _, oids := range [][]types.T{{types.T_int64}, {types.T_int64, types.T_int64}, {types.T_varchar}} {
		for _, splitRows := range []int{1 << 20, 1} {
			t.Run(fmt.Sprint(oids, splitRows), func(t *testing.T) {
				proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
				arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
				arg.ctr.dedupWorkers, arg.ctr.splitRows = 4, splitRows
				defer func() {
					if t.Failed() {
						arg.Free(proc, false, nil)
					}
				}()
				require.NoError(t, arg.Prepare(proc))
				bat := batch.NewWithSize(len(oids))
				for c, oid := range oids {
					bat.Vecs[c] = vector.NewVec(oid.ToType(), proc.Mp())
					for range 8192 {
						if oid == types.T_varchar {
							require.NoError(t, vector.AppendBytes(bat.Vecs[c], []byte("v"), false, proc.Mp()))
						} else {
							appendInteger(t, bat.Vecs[c], 7, false, proc.Mp())
						}
					}
				}
				bat.SetRowCount(8192)
				require.NoError(t, arg.ctr.initHashTable(proc, bat.Vecs))
				if _, ok := arg.ctr.keys.(*bitMatrix); ok {
					arg.ctr.keys.free()
					arg.ctr.keys = nil
					usePackedPairs(t, arg, proc, oids)
				}
				empty, _ := setTables(arg.ctr.keys)
				for range 2 {
					_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
					require.NoError(t, err)
				}
				require.Equal(t, 1, arg.ctr.bats[0].RowCount())
				tableSize, tables := setTables(arg.ctr.keys)
				require.Equal(t, int64(tables)*empty, tableSize)
				// One key never fills the cells of the tables a split
				// would make, so the set stays on one table.
				require.Equal(t, 1, tables)
				var hashing int64
				if keys, ok := arg.ctr.keys.(*rowKeys); ok {
					hashing = keys.hashers[0].Size()
				}
				require.Equal(t, tableSize+hashing, arg.ctr.keys.size())
				bat.Clean(proc.Mp())
				arg.Free(proc, false, nil)
				arg.Release()
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
		}
	}
}

// setTables returns the memory and the number of the tables of a key set.
func setTables(keys keySet) (int64, int) {
	if matrix, ok := keys.(*bitMatrix); ok && matrix.packed != nil {
		keys = matrix.packed
	}
	switch keys := keys.(type) {
	case *intKeys:
		return keys.set.tableSize(), len(keys.set.tables)
	case *packedKeys:
		return keys.set.tableSize(), len(keys.set.tables)
	case *rowKeys:
		return keys.set.tableSize(), len(keys.set.tables)
	}
	return 0, 0
}

// Hashing alone frees the other workers' hashers and drops them.
func TestRowKeysHashAloneFreesHashers(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	arg.ctr.dedupWorkers, arg.ctr.splitRows = 4, 1
	// Stop the workers of a split set when an assertion fails.
	defer func() {
		if t.Failed() {
			arg.Free(proc, false, nil)
		}
	}()
	require.NoError(t, arg.Prepare(proc))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	for i := range 8192 {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], fmt.Appendf(nil, "v%d", i%5000), false, proc.Mp()))
	}
	bat.SetRowCount(8192)
	// The first batch fills the one table, the second splits it.
	for range 2 {
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
	}
	keys := arg.ctr.keys.(*rowKeys)
	require.Len(t, keys.hashers, 4)
	// The memory reported counts the workers' hashing scratch.
	scratch := int64(0)
	for _, hasher := range keys.hashers {
		require.Positive(t, hasher.Size())
		scratch += hasher.Size()
	}
	require.Equal(t, keys.set.size()+scratch, keys.size())
	// A small batch frees the other workers' key scratch, not the hashers.
	small := batch.NewWithSize(1)
	small.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(small.Vecs[0], []byte("v1"), false, proc.Mp()))
	small.SetRowCount(1)
	sizes := make([]int64, len(keys.hashers))
	for i, hasher := range keys.hashers {
		sizes[i] = hasher.Size()
	}
	_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, small)
	require.NoError(t, err)
	small.Clean(proc.Mp())
	require.Len(t, keys.hashers, 4)
	for i, hasher := range keys.hashers[1:] {
		require.Less(t, hasher.Size(), sizes[1+i])
	}
	require.Zero(t, cap(keys.set.states))
	hashers := keys.hashers[:4]
	keys.set.alone()
	require.Len(t, keys.hashers, 1)
	require.Nil(t, hashers[1])
	// Then every batch is hashed alone, and still deduplicated.
	_, err = arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
	require.NoError(t, err)
	require.Len(t, keys.hashers, 1)
	require.Equal(t, uint64(5000), keyCount(&arg.ctr))
	bat.Clean(proc.Mp())
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// failingTable fails its insert number fail, counted down; a failed insert
// changes nothing.
type failingTable struct {
	stateTable[uint64]
	fail *atomic.Int64
}

func (t failingTable) insert(take []int64, states []uint64, values []uint64) error {
	if t.fail.Add(-1) == 0 {
		return moerr.NewInternalErrorNoCtx("table cannot grow")
	}
	return t.stateTable.insert(take, states, values)
}

// When a table fails in the middle of a batch on all workers, the rows of the
// keys that went into it are marked, and the batch goes in again in chunks,
// which marks the others: every new key once.
func TestStateSetPartialBatchRetries(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	sc := scratch{mp: mp, allocation: &colexec.SetOperationAllocation{}}
	var fails []*atomic.Int64
	newTable := func() (stateTable[uint64], error) {
		table := &hashtable.Int64HashMap{}
		if err := table.Init(mp); err != nil {
			return nil, err
		}
		fail := new(atomic.Int64)
		fails = append(fails, fail)
		return failingTable{intTable{table}, fail}, nil
	}
	set, err := newStateSet(newTable, sc, 4, 1)
	require.NoError(t, err)
	defer set.free()
	var inserted bitmap.Bitmap
	require.NoError(t, inserted.InitWithSize(8192, mp))
	defer inserted.Free()
	// Keys from..from+8191.
	hashFrom := func(from int) hashRows[uint64] {
		return func(_, lo, hi int, states []uint64) error {
			for i := lo; i < hi; i++ {
				states[i-lo] = hashtable.Mix64(uint64(from + i))
			}
			return nil
		}
	}
	// The first batch fills the one table, the second splits it.
	require.False(t, set.wide(8192))
	hash0 := hashFrom(0)
	for i := 0; i < 8192; i += 256 {
		var states [256]uint64
		require.NoError(t, hash0(0, i, i+256, states[:]))
		require.NoError(t, set.insertChunk(states[:], nil, i, &inserted))
	}
	require.Equal(t, 8192, inserted.Count())
	inserted.Clear()
	require.True(t, set.wide(8192))
	require.False(t, set.settle(set.insertBatch(8192, hash0, nil, 0, &inserted)))
	require.Zero(t, inserted.Count())

	// All keys new; the first split table takes two chunks, then fails.
	inserted.Clear()
	first := fails[1]
	first.Store(3)
	require.True(t, set.wide(8192))
	require.True(t, set.settle(set.insertBatch(8192, hashFrom(8192), nil, 0, &inserted)))
	require.True(t, set.narrow)
	var rowsOfFirst []int
	for i := range 8192 {
		state := hashtable.Mix64(uint64(8192 + i))
		if set.tableOf(stateWord(&state)) == 0 {
			rowsOfFirst = append(rowsOfFirst, i)
		}
	}
	for j, row := range rowsOfFirst {
		// A split table takes its rows a share of UnitLimit at a time.
		require.Equal(t, j < 2*hashmap.UnitLimit/4, inserted.Contains(uint64(row)), "row %d", row)
	}
	hash := hashFrom(8192)
	for i := 0; i < 8192; i += 256 {
		var states [256]uint64
		require.NoError(t, hash(0, i, i+256, states[:]))
		require.NoError(t, set.insertChunk(states[:], nil, i, &inserted))
	}
	require.Equal(t, 8192, inserted.Count())
	keys := uint64(0)
	for _, table := range set.tables {
		keys += table.cardinality()
	}
	require.Equal(t, uint64(2*8192), keys)
}

// Split tables take no more cells than one table of the same keys: here eight
// tables of half a million consecutive integers, at the edge of a growth of
// one table.
func TestMergeCTEDistinctSplitTablesFitOneTable(t *testing.T) {
	const keys = 1 << 19
	sizes := make(map[int]int64)
	for _, workers := range []int{1, 8} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		arg := NewArgument().WithNodeCnt(1).WithDistinct(true).WithWorkers(workers)
		stopWorkersOnFailure(t, arg)
		require.NoError(t, arg.Prepare(proc))
		for from := 0; from < keys; from += 8192 {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for i := range 8192 {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(from+i), false, proc.Mp()))
			}
			bat.SetRowCount(8192)
			_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
			require.NoError(t, err)
			bat.Clean(proc.Mp())
			// Only the cached batches matter here.
			arg.ctr.bats = arg.ctr.bats[:0]
		}
		size, tables := setTables(arg.ctr.keys)
		require.Equal(t, workers, tables)
		require.Equal(t, uint64(keys), keyCount(&arg.ctr))
		sizes[workers] = size
		arg.Free(proc, false, nil)
		arg.Release()
		proc.Free()
	}
	// Each table has a header and a list of its blocks besides its cells.
	require.LessOrEqual(t, sizes[8], sizes[1]+4096)
}

// One worker, as with max_dop = 1, never splits.
func TestMergeCTEDistinctOneWorkerNeverSplits(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true).WithWorkers(1)
	stopWorkersOnFailure(t, arg)
	require.NoError(t, arg.Prepare(proc))
	usePackedPairs(t, arg, proc, []types.T{types.T_int64, types.T_int64})
	for round := range 4 {
		bat := batch.NewWithSize(2)
		for c := range bat.Vecs {
			bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for i := range 8192 {
				require.NoError(t, vector.AppendFixed(bat.Vecs[c], int64(round*8192+i), false, proc.Mp()))
			}
		}
		bat.SetRowCount(8192)
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		bat.Clean(proc.Mp())
	}
	keys := arg.ctr.keys.(*packedKeys)
	require.Len(t, keys.set.tables, 1)
	require.Nil(t, keys.set.crew)
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// Split tables grow with the peak of one table: consecutive distinct integers,
// 18 batches, take no more of the operator's account on eight workers than on
// one, but for the buffers of a batch on all workers.
func TestMergeCTEDistinctSplitGrowthPeak(t *testing.T) {
	peaks := make(map[int]uint64)
	for _, workers := range []int{1, 8} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		proc.Base.Lim.Size = 1 << 30
		budget, err := proc.GetExecutionResourceBudget()
		require.NoError(t, err)
		registry, err := mpool.NewAllocationAccountRegistry(3, 2048)
		require.NoError(t, err)
		account, err := registry.OpenWithController(1<<26, budget)
		require.NoError(t, err)
		op := NewArgument().WithNodeCnt(1).WithDistinct(true).WithWorkers(workers)
		stopWorkersOnFailure(t, op)
		require.NoError(t, op.SetAllocationAccount(account))
		require.NoError(t, op.Prepare(proc))
		for from := 0; from < 18*8192; from += 8192 {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for i := range 8192 {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(from+i), false, proc.Mp()))
			}
			bat.SetRowCount(8192)
			_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
			require.NoError(t, err)
			bat.Clean(proc.Mp())
		}
		_, tables := setTables(op.ctr.keys)
		require.Equal(t, workers, tables)
		peaks[workers] = account.Snapshot().Peak
		op.Reset(proc, false, nil)
		op.Free(proc, false, nil)
		require.NoError(t, op.ClearAllocationAccount(account))
		require.Zero(t, account.Snapshot().Used)
		op.Release()
		proc.Free()
	}
	// The buffers of a batch on all workers: states, values, tables, rows
	// and sorted states of 8,192 rows.
	const batchBuffers = 8192 * (8 + 8 + 1 + 4 + 8)
	require.LessOrEqual(t, peaks[8], peaks[1]+2*batchBuffers, "peaks %v", peaks)
}

// After a batch of wide keys on all workers, a hasher but the first keeps
// little scratch, though the next batches are large too.
func TestRowKeysWideKeysLeaveLittleScratch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	arg.ctr.dedupWorkers, arg.ctr.splitRows = 4, 1
	stopWorkersOnFailure(t, arg)
	require.NoError(t, arg.Prepare(proc))
	wide := bytes.Repeat([]byte("w"), 64<<10)
	add := func(value func(i int) []byte) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		for i := range 8192 {
			require.NoError(t, vector.AppendBytes(bat.Vecs[0], value(i), false, proc.Mp()))
		}
		bat.SetRowCount(8192)
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		bat.Clean(proc.Mp())
	}
	short := func(i int) []byte { return fmt.Appendf(nil, "v%d", i%5000) }
	add(short)
	// Every share of the rows has a wide key.
	add(func(i int) []byte {
		if i%2048 == 0 {
			return wide
		}
		return short(i)
	})
	add(short)
	keys := arg.ctr.keys.(*rowKeys)
	require.Len(t, keys.hashers, 4)
	for _, hasher := range keys.hashers[1:] {
		require.LessOrEqual(t, hasher.Size(), int64(keptHasherScratch))
	}
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// On split tables, rows of one key repeated within a chunk ask a table for no
// more room than on all workers: the last batch, the same keys in either
// order, fits the budget that one table fits.
func TestMergeCTEDistinctSplitChunksOfRepeatedKeys(t *testing.T) {
	for _, order := range []func(i int) int64{
		func(i int) int64 { return int64(i % 8) },
		func(i int) int64 { return int64(i / 256) },
	} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		proc.Base.Lim.Size = 800_000
		budget, err := proc.GetExecutionResourceBudget()
		require.NoError(t, err)
		registry, err := mpool.NewAllocationAccountRegistry(3, 2048)
		require.NoError(t, err)
		account, err := registry.OpenWithController(1<<30, budget)
		require.NoError(t, err)
		op := NewArgument().WithNodeCnt(1).WithDistinct(true).WithWorkers(8)
		stopWorkersOnFailure(t, op)
		require.NoError(t, op.SetAllocationAccount(account))
		require.NoError(t, op.Prepare(proc))
		add := func(rows int, value func(i int) int64) {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for i := range rows {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], value(i), false, proc.Mp()))
			}
			bat.SetRowCount(rows)
			_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
			require.NoError(t, err)
			bat.Clean(proc.Mp())
			// The batches are sent.
			op.ctr.bats = op.ctr.bats[:0]
		}
		add(8192, func(i int) int64 { return int64(i % 4096) })
		add(4096, func(i int) int64 { return int64(i) })
		add(4096, func(i int) int64 { return int64(i) })
		add(8192, func(i int) int64 { return int64(4096 + i) })
		add(3584, func(i int) int64 { return int64(12288 + i) })
		_, tables := setTables(op.ctr.keys)
		require.Equal(t, 8, tables)
		add(2048, order)
		require.Equal(t, uint64(15872), keyCount(&op.ctr))
		op.Reset(proc, false, nil)
		op.Free(proc, false, nil)
		require.NoError(t, op.ClearAllocationAccount(account))
		op.Release()
		proc.Free()
	}
}

// A batch of one key it holds costs a set of one integer no allocation.
func TestMergeCTEDistinctIntegerKeyAllocations(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	stopWorkersOnFailure(t, arg)
	require.NoError(t, arg.Prepare(proc))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, proc.Mp()))
	bat.SetRowCount(1)
	_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
	require.NoError(t, err)
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat); err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs)
	bat.Clean(proc.Mp())
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// When caching the new rows or the recursion marker does not fit, the key set
// frees what it holds only to go faster and the operator tries again: the
// budgets one table fits, the split set fits too.
func TestMergeCTEDistinctCacheRetriesAfterRelease(t *testing.T) {
	for _, limit := range []int64{800_000, 829_000, 829_279, 829_280, 829_703, 831_000} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		proc.Base.Lim.Size = limit
		budget, err := proc.GetExecutionResourceBudget()
		require.NoError(t, err)
		registry, err := mpool.NewAllocationAccountRegistry(3, 2048)
		require.NoError(t, err)
		account, err := registry.OpenWithController(1<<30, budget)
		require.NoError(t, err)
		op := NewArgument().WithNodeCnt(1).WithDistinct(true).WithWorkers(8)
		stopWorkersOnFailure(t, op)
		require.NoError(t, op.SetAllocationAccount(account))
		require.NoError(t, op.Prepare(proc))
		add := func(rows int, value func(i int) int64, null func(i int) bool) {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for i := range rows {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], value(i), null(i), proc.Mp()))
			}
			bat.SetRowCount(rows)
			_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
			require.NoError(t, err, "limit %d", limit)
			bat.Clean(proc.Mp())
		}
		never := func(int) bool { return false }
		add(8192, func(i int) int64 { return int64(i % 4096) }, never)
		add(4096, func(i int) int64 { return int64(i) }, never)
		add(4096, func(i int) int64 { return int64(i) }, never)
		add(3584, func(i int) int64 { return int64(4096 + i) }, never)
		add(3584, func(i int) int64 { return int64(7680 + i) }, never)
		add(8192, func(i int) int64 { return int64(i % 4096) }, func(i int) bool { return i == 0 })
		require.Equal(t, uint64(11265), keyCount(&op.ctr))
		rows := 0
		for _, bat := range op.ctr.bats {
			rows += bat.RowCount()
		}
		require.Equal(t, 11265, rows)
		_, err = op.ctr.cacheRecursiveBatch(proc)
		require.NoError(t, err, "limit %d", limit)
		op.Reset(proc, false, nil)
		op.Free(proc, false, nil)
		require.NoError(t, op.ClearAllocationAccount(account))
		op.Release()
		proc.Free()
	}
}

// The operator reports the largest size of its keys as their memory: the
// buffers that small batches free and large batches make again count once.
// The rows it caches count the same with any number of workers.
func TestMergeCTEDistinctReportsPeakKeyMemory(t *testing.T) {
	proc := testutil.NewProc(t)
	var memory, peaks [2]int64
	for k, workers := range []int{1, 4} {
		op := NewArgument().WithNodeCnt(1).WithDistinct(true)
		op.ctr.dedupWorkers, op.ctr.splitRows = workers, 1
		stopWorkersOnFailure(t, op)
		require.NoError(t, op.Prepare(proc))
		op.OpAnalyzer.Reset()
		next := int64(0)
		for range 6 {
			for _, rows := range []int{8192, 100} {
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				for range rows {
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], next, false, proc.Mp()))
					next++
				}
				bat.SetRowCount(rows)
				_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
				require.NoError(t, err)
				bat.Clean(proc.Mp())
				peaks[k] = max(peaks[k], op.ctr.keys.size())
			}
		}
		_, tables := setTables(op.ctr.keys)
		require.Equal(t, workers, tables)
		memory[k] = op.OpAnalyzer.GetOpStats().MemorySize
		op.Reset(proc, false, nil)
		op.Free(proc, false, nil)
	}
	require.Equal(t, peaks[1]-peaks[0], memory[1]-memory[0], "memory %v, key peaks %v", memory, peaks)
}

// An append to the last cached batch that fails over the CTE quota empties its
// slot: the operator reports the quota and does not append again, though the
// key set freed memory.
func TestMergeCTEDistinctFailedAppendIsNotRetried(t *testing.T) {
	for _, quota := range []int64{98_311, 98_312, 114_687, 114_688} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return quota, nil })
		op := NewArgument().WithNodeCnt(1).WithDistinct(true)
		op.ctr.dedupWorkers, op.ctr.splitRows = 8, 1
		stopWorkersOnFailure(t, op)
		require.NoError(t, op.Prepare(proc))
		add := func(rows int, value func(i int) int64) error {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for i := range rows {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], value(i), false, proc.Mp()))
			}
			bat.SetRowCount(rows)
			defer bat.Clean(proc.Mp())
			_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
			return err
		}
		require.NoError(t, add(8192, func(i int) int64 { return int64(i) }))
		require.NoError(t, add(4096, func(i int) int64 { return int64(8192 + i) }))
		_, tables := setTables(op.ctr.keys)
		require.Equal(t, 8, tables)
		err := add(4096, func(i int) int64 { return int64(12288 - min(i, 1)*4096) })
		if quota < 114_688 {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded), "quota %d: %v", quota, err)
		} else {
			require.NoError(t, err, "quota %d", quota)
		}
		op.Reset(proc, false, nil)
		op.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB(), "quota %d", quota)
	}
}

// When the split tables fail a batch after its keys with a NULL went in, the
// batch goes in again one chunk at a time without them: the table of keys
// with a NULL keeps the size it has with one worker, and the budget that one
// worker fits is enough.
func TestMergeCTEDistinctNullKeysGoInOnce(t *testing.T) {
	for _, limit := range []uint64{1_572_864, 1_769_472, 1_835_008, 2_097_152} {
		var nullSizes [2]int64
		for k, workers := range []int{1, 4} {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			proc.Base.Lim.Size = 1 << 30
			budget, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			registry, err := mpool.NewAllocationAccountRegistry(3, 2048)
			require.NoError(t, err)
			account, err := registry.OpenWithController(limit, budget)
			require.NoError(t, err)
			op := NewArgument().WithNodeCnt(1).WithDistinct(true).WithWorkers(workers)
			stopWorkersOnFailure(t, op)
			require.NoError(t, op.SetAllocationAccount(account))
			require.NoError(t, op.Prepare(proc))
			type part struct {
				rows       int
				from, step int64
				null       bool
				second     int64
			}
			add := func(parts ...part) {
				bat := batch.NewWithSize(2)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				rows := 0
				for _, p := range parts {
					for i := range p.rows {
						require.NoError(t, vector.AppendFixed(bat.Vecs[0], p.from+int64(i)*p.step, false, proc.Mp()))
						require.NoError(t, vector.AppendFixed(bat.Vecs[1], p.second, p.null, proc.Mp()))
					}
					rows += p.rows
				}
				bat.SetRowCount(rows)
				_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
				require.NoError(t, err, "limit %d, workers %d", limit, workers)
				bat.Clean(proc.Mp())
			}
			add(part{rows: 5120, from: 0, step: 1, null: true}, part{rows: 3072, from: 5120, step: 1, second: 1})
			add(part{rows: 4096, from: 8192, step: 1, second: 1}, part{rows: 1024, from: 5120, second: 1},
				part{rows: 2817, from: 13312, step: 1, null: true}, part{rows: 255, from: 0, null: true})
			require.Equal(t, uint64(15105), keyCount(&op.ctr))
			keys := op.ctr.keys.(*packedKeys)
			require.Equal(t, uint64(7937), keys.nulls.cardinality())
			nullSizes[k] = keys.nulls.size()
			op.Reset(proc, false, nil)
			op.Free(proc, false, nil)
			require.NoError(t, op.ClearAllocationAccount(account))
			require.Zero(t, account.Snapshot().Used)
			op.Release()
			proc.Free()
		}
		require.Equal(t, nullSizes[0], nullSizes[1], "limit %d", limit)
	}
}

// budgetOperator prepares a distinct operator on workers, charged to an
// account of limit bytes, and returns a function that adds a batch to it.
func budgetOperator(t *testing.T, limit uint64, workers int, keys ...int32) (*MergeCTE, *process.Process, func(*batch.Batch) error) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.Base.Lim.Size = 1 << 30
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(3, 2048)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, budget)
	require.NoError(t, err)
	op := NewArgument().WithNodeCnt(1).WithDistinct(true).WithWorkers(workers).WithDedupKeys(keys)
	stopWorkersOnFailure(t, op)
	require.NoError(t, op.SetAllocationAccount(account))
	require.NoError(t, op.Prepare(proc))
	t.Cleanup(func() {
		op.Reset(proc, false, nil)
		op.Free(proc, false, nil)
		require.NoError(t, op.ClearAllocationAccount(account))
		require.Zero(t, account.Snapshot().Used)
		op.Release()
		proc.Free()
	})
	return op, proc, func(bat *batch.Batch) error {
		defer bat.Clean(proc.Mp())
		_, err := op.ctr.addBatch(proc, op.OpAnalyzer, bat)
		return err
	}
}

// When the batch that splits the table fails, the table of keys with a NULL
// has not changed: the one table grows within the budget it grows in with one
// worker, whether the batch adds the first key with a NULL or one more.
func TestMergeCTEDistinctFailedSplitLeavesNullKeys(t *testing.T) {
	for _, nullsBefore := range []int{0, 2048} {
		limit := uint64(1_589_248)
		if nullsBefore > 0 {
			limit = 1_785_856
		}
		for _, workers := range []int{1, 4} {
			op, proc, add := budgetOperator(t, limit, workers)
			pairs := func(rows int, value func(i int) (int64, int64, bool)) *batch.Batch {
				bat := batch.NewWithSize(2)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				for i := range rows {
					a, b, null := value(i)
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], a, false, proc.Mp()))
					require.NoError(t, vector.AppendFixed(bat.Vecs[1], b, null, proc.Mp()))
				}
				bat.SetRowCount(rows)
				return bat
			}
			require.NoError(t, add(pairs(4096, func(i int) (int64, int64, bool) {
				if i < nullsBefore {
					return int64(100_000 + i), 0, true
				}
				return 0, 1, false
			})))
			require.NoError(t, add(pairs(8192, func(i int) (int64, int64, bool) { return int64(i), 1, false })))
			require.NoError(t, add(pairs(4096, func(i int) (int64, int64, bool) {
				return int64(8192 + i), 1, i == 4095
			})), "%d keys with a NULL before, %d workers", nullsBefore, workers)
			require.Equal(t, uint64(12288+nullsBefore), keyCount(&op.ctr))
		}
	}
}

// When the batch that splits the table fails, the one table hashes the rows
// again without the scratch the batch grew for a long key.
func TestRowKeysFailedSplitFreesHasherScratch(t *testing.T) {
	for _, workers := range []int{1, 4} {
		op, proc, add := budgetOperator(t, 1_589_248, workers, 1)
		strs := func(rows int, value func(i int) string) *batch.Batch {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			for i := range rows {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(value(i)), false, proc.Mp()))
			}
			bat.SetRowCount(rows)
			return bat
		}
		require.NoError(t, add(strs(4096, func(int) string { return "0" })))
		require.NoError(t, add(strs(8192, func(i int) string { return fmt.Sprint(i) })))
		require.NoError(t, add(strs(4096, func(i int) string {
			if i == 1024 {
				return fmt.Sprintf("%016384d", 8192+i)
			}
			return fmt.Sprint(8192 + i)
		})), "%d workers", workers)
		require.Equal(t, uint64(12288), keyCount(&op.ctr))
	}
}
