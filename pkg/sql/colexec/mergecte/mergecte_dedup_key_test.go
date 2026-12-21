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
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// null marks a NULL in a path row.
const null = int64(-1)

// pathRow is (hops, dst, src): the key columns are the last two, in reverse
// order, so a test notices a key taken from the wrong position.
type pathRow [3]int64

var pathKeys = []int32{2, 1}

func makePathBatch(t *testing.T, proc *process.Process, rows ...pathRow) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(3)
	for col := range bat.Vecs {
		bat.Vecs[col] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		for _, row := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[col], row[col], row[col] == null, proc.Mp()))
		}
	}
	bat.SetRowCount(len(rows))
	return bat
}

func makePathMarker(t *testing.T, proc *process.Process) *batch.Batch {
	bat := makePathBatch(t, proc, pathRow{0, 0, 0})
	bat.SetLast()
	return bat
}

func readPathRows(bat *batch.Batch) []pathRow {
	rows := make([]pathRow, bat.RowCount())
	for i := range rows {
		for col, vec := range bat.Vecs {
			rows[i][col] = null
			if !vec.IsNull(uint64(i)) {
				rows[i][col] = vector.GetFixedAtWithTypeCheck[int64](vec, i)
			}
		}
	}
	return rows
}

// runPathRounds runs the operator to its end and returns the rows of each
// round, the anchor first.
func runPathRounds(t *testing.T, arg *MergeCTE, proc *process.Process) [][]pathRow {
	t.Helper()
	rounds := [][]pathRow{nil}
	for range 100 {
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		if result.Batch == nil {
			return rounds[:len(rounds)-1]
		}
		if result.Batch.Last() {
			rounds = append(rounds, nil)
			continue
		}
		last := len(rounds) - 1
		rounds[last] = append(rounds[last], readPathRows(result.Batch)...)
	}
	require.NoError(t, errors.New("the operator did not stop"))
	return nil
}

func TestMergeCTEDedupKeysKeepFirstRow(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	// Only two rounds add a key. A round that repeats keys with new hop counts
	// must not count as progress.
	setMergeCTEDepth(proc, 2)
	arg := &MergeCTE{NodeCnt: 2, Distinct: true, DedupKeys: pathKeys}
	t.Cleanup(func() {
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	want := [][]pathRow{
		{{0, 1, 1}, {0, null, 1}, {0, 1, null}, {0, 2, 2}},
		{{1, 2, 1}, {1, null, null}, {1, 3, 2}},
		{{2, 3, 1}},
		nil,
	}
	// The second pass runs on the caches the first one left behind.
	for range 2 {
		anchor := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			makePathBatch(t, proc, pathRow{0, 1, 1}, pathRow{0, null, 1}, pathRow{5, 1, 1}, pathRow{5, null, 1}),
			makePathBatch(t, proc, pathRow{0, 1, null}, pathRow{6, 1, 1}, pathRow{0, 2, 2}),
		})
		members := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			// Round 1, two members: repeats inside a batch, between the
			// members' batches, and of the anchor.
			makePathBatch(t, proc, pathRow{1, 2, 1}, pathRow{1, 1, 1}, pathRow{1, 2, 1}, pathRow{1, null, null}),
			makePathMarker(t, proc),
			makePathBatch(t, proc, pathRow{1, 2, 1}, pathRow{1, 3, 2}, pathRow{1, 1, null}, pathRow{9, null, null}),
			makePathMarker(t, proc),
			// Round 2 repeats round 1 with another hop count.
			makePathBatch(t, proc, pathRow{2, 2, 1}, pathRow{2, 3, 1}, pathRow{2, null, null}),
			makePathMarker(t, proc),
			makePathMarker(t, proc),
			// Round 3 finds no new key.
			makePathBatch(t, proc, pathRow{3, 2, 1}, pathRow{3, 3, 1}, pathRow{3, 2, 2}),
			makePathMarker(t, proc),
			makePathMarker(t, proc),
		})
		arg.AppendChild(anchor)
		arg.AppendChild(members)

		require.NoError(t, arg.Prepare(proc))
		require.Equal(t, want, runPathRounds(t, arg, proc))
		require.NotNil(t, arg.ctr.packed, "two integer keys are packed, not the whole row")
		for _, vec := range arg.ctr.keyVecs[:cap(arg.ctr.keyVecs)] {
			require.Nil(t, vec, "the operator must not keep its input")
		}

		arg.Reset(proc, false, nil)
		require.Nil(t, arg.ctr.hashTable)
		require.Nil(t, arg.ctr.packed)
		freeMergeCTEChildren(arg, proc, false)
	}
}

func TestMergeCTEDedupKeysRejectPositionOutsideRow(t *testing.T) {
	for _, keys := range [][]int32{{3}, {0, -1}} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		arg := NewArgument().WithNodeCnt(1).WithDistinct(true).WithDedupKeys(keys)
		require.NoError(t, arg.Prepare(proc))
		src := makePathBatch(t, proc, pathRow{0, 1, 1})
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, src)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
		src.Clean(proc.Mp())
		arg.Free(proc, true, err)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}

func TestMergeCTEDedupKeysAllocationFailureAndReuse(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(4, 2048)
	require.NoError(t, err)
	op := NewArgument().WithNodeCnt(1).WithDistinct(true).WithDedupKeys(pathKeys)
	defer op.Release()
	src := makePathBatch(t, proc, pathRow{0, 1, 1}, pathRow{1, 1, 1}, pathRow{2, 2, 1})
	defer src.Clean(proc.Mp())

	measure := func(limit uint64) (prepared, peak uint64, err error) {
		account, err := registry.OpenWithController(limit, budget)
		require.NoError(t, err)
		require.NoError(t, op.SetAllocationAccount(account))
		defer func() {
			op.Reset(proc, err != nil, err)
			require.NoError(t, op.ClearAllocationAccount(account))
			require.Zero(t, account.Snapshot().Used)
			require.Zero(t, budget.Used())
		}()
		if err = op.Prepare(proc); err != nil {
			return 0, 0, err
		}
		prepared = account.Snapshot().Used
		added, err := op.ctr.addBatch(proc, op.OpAnalyzer, src)
		if err != nil {
			return prepared, 0, err
		}
		require.True(t, added)
		require.Len(t, op.ctr.bats, 1)
		require.Equal(t, []pathRow{{0, 1, 1}, {2, 2, 1}}, readPathRows(op.ctr.bats[0]))
		return prepared, account.Snapshot().Used, nil
	}
	prepared, peak, err := measure(1 << 24)
	require.NoError(t, err)
	require.Greater(t, peak, prepared)
	_, _, err = measure(128)
	require.Error(t, err, "the hash table must not fit")
	_, _, err = measure(prepared)
	require.Error(t, err, "filtering must not fit")
	_, _, err = measure(1 << 24)
	require.NoError(t, err, "the operator must work again after a failure")
}
