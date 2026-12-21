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
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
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
	rnd := rand.New(rand.NewSource(1))
	// The second execution must not remember the rows of the first.
	for range 2 {
		require.NoError(t, arg.Prepare(proc))
		seen := make(map[string]bool)
		var want []string
		for _, rows := range []int{3, 5000, 8192, 300, parallelRows, parallelRows - 1, 8192, 8192, 2} {
			bat := batch.NewWithSize(len(oids))
			for c, oid := range oids {
				bat.Vecs[c] = vector.NewVec(oid.ToType(), proc.Mp())
				for range rows {
					// Few values, so that keys repeat within and across
					// batches, and some NULLs.
					v, null := rnd.Int63n(40), rnd.Intn(50) == 0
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

// A failure on a worker fails the batch, and the set can still be freed; so
// can a set whose split could not create its tables.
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
	hash := func(_, from, to int, states []uint64) error {
		for i := from; i < to; i++ {
			states[i] = mix64(uint64(i))
		}
		return nil
	}

	// The split fails: the one table goes on alone.
	set, err := newStateSet(newTable, sc, 4, 1)
	require.NoError(t, err)
	require.NoError(t, set.insert(8192, hash, nil, 0, &inserted))
	require.Len(t, set.tables, 1)
	require.Equal(t, 1, set.workers)
	require.Equal(t, 8192, inserted.Count())
	set.free()
	inserted.Clear()

	tables = 10
	set, err = newStateSet(newTable, sc, 4, 1)
	require.NoError(t, err)
	require.NoError(t, set.insert(8192, hash, nil, 0, &inserted))
	require.Len(t, set.tables, 4)
	require.Equal(t, 8192, inserted.Count())
	failing := func(w, from, to int, states []uint64) error {
		if w == 2 {
			return moerr.NewInternalErrorNoCtx("hash failed")
		}
		return hash(w, from, to, states)
	}
	require.ErrorContains(t, set.insert(8192, failing, nil, 0, &inserted), "hash failed")
	set.free()
	inserted.Free()
	require.Zero(t, mp.CurrNB())
}

// A batch of one key repeated grows no table: the rows are inserted in
// chunks, so a table makes room for the new keys of a chunk, not for all rows
// of the batch.
func TestMergeCTEDistinctRepeatedRowsKeepTableSmall(t *testing.T) {
	for _, oids := range [][]types.T{{types.T_int64}, {types.T_int64, types.T_int64}, {types.T_varchar}} {
		t.Run(fmt.Sprint(oids), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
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
			empty := arg.ctr.keys.size()
			_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
			require.NoError(t, err)
			require.Equal(t, 1, arg.ctr.bats[0].RowCount())
			require.Equal(t, empty, arg.ctr.keys.size())
			bat.Clean(proc.Mp())
			arg.Free(proc, false, nil)
			arg.Release()
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}
