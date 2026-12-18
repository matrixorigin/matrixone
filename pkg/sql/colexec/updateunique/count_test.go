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

package updateunique

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCountReplaceInserts(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := types.T_int32.ToType()
	mixed := vector.NewVec(typ)
	for _, key := range []int32{1, 0, 2} {
		require.NoError(t, vector.AppendFixed(mixed, key, key == 0, proc.Mp()))
	}
	all, err := vector.NewConstFixed(typ, int32(3), 2, proc.Mp())
	require.NoError(t, err)
	inputs := []*vector.Vector{mixed, all, vector.NewConstNull(typ, 4, proc.Mp())}
	batches := make([]*batch.Batch, len(inputs))
	for i, keys := range inputs {
		b := batch.NewWithSize(1)
		b.Vecs[0] = keys
		b.SetRowCount(keys.Length())
		batches[i] = b
	}
	child := colexec.NewMockOperator().WithBatchs(batches)
	defer child.Free(proc, false, nil)
	var totals []uint64
	op := &Count{Mode: CountNonNull, Publish: func(n uint64) { totals = append(totals, n) }}
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	for _, b := range batches {
		got, err := op.Call(proc)
		require.NoError(t, err)
		require.Same(t, b, got.Batch)
		require.Empty(t, totals)
	}
	_, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []uint64{4}, totals, "delete-only rows must not count as inserts")
}

func TestCountDistinctReplaceDeletes(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	registry, err := mpool.NewAllocationAccountRegistry(1, 1024)
	require.NoError(t, err)
	account, err := registry.Open(1 << 30)
	require.NoError(t, err)
	var totals []uint64
	op := &Count{Mode: CountDistinctRowIDs, Publish: func(n uint64) { totals = append(totals, n) }}
	require.ErrorIs(t, op.Prepare(proc), mpool.ErrAllocationAccountInvalid)
	require.NoError(t, op.SetAllocationAccount(account))
	child := colexec.NewMockOperator()
	defer child.Free(proc, false, nil)
	op.AppendChild(child)
	for _, start := range []uint32{1, 2} {
		b := batch.NewWithSize(1)
		b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
		for i := range 300 {
			id := start + uint32(i%2)
			require.NoError(t, vector.AppendFixed(b.Vecs[0], updateLedgerRow(id), i%3 == 0, proc.Mp()))
		}
		b.SetRowCount(300)
		child.WithBatchs([]*batch.Batch{b})
	}
	require.NoError(t, op.Prepare(proc))
	for range 2 {
		_, err = op.Call(proc)
		require.NoError(t, err)
		require.Empty(t, totals)
	}
	_, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []uint64{3}, totals)
	require.Positive(t, account.Snapshot().Used)
	op.Reset(proc, false, nil)
	op.Free(proc, false, nil)
	require.NoError(t, op.ClearAllocationAccount(account))
	require.Zero(t, account.Snapshot().Used)
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}

func TestCountPublishesOnceOnlyAfterSuccess(t *testing.T) {
	proc := testutil.NewProcess(t)
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
	for _, value := range []uint64{1, 2} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], value, false, proc.Mp()))
	}
	input.SetRowCount(2)
	child := &lateFailure{MockOperator: colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}), err: moerr.NewTxnNeedRetry(proc.Ctx)}
	defer child.Free(proc, false, nil)
	var totals []uint64
	op := &Count{Column: 0, Publish: func(value uint64) { totals = append(totals, value) }}
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	result, err := op.Call(proc)
	require.NoError(t, err)
	require.Same(t, input, result.Batch)
	require.Empty(t, totals)
	result, err = op.Call(proc)
	require.Nil(t, result.Batch)
	require.Same(t, child.err, err)
	require.Empty(t, totals, "a late error must not publish a partial count")

	op.Reset(proc, true, err)
	child.Reset(proc, true, err)
	input.Clean(proc.Mp())
	child.ResetBatchs()
	next := batch.NewWithSize(1)
	next.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
	require.NoError(t, vector.AppendFixed(next.Vecs[0], uint64(3), false, proc.Mp()))
	next.SetRowCount(1)
	child.WithBatchs([]*batch.Batch{next})
	child.err = nil
	require.NoError(t, op.Prepare(proc))
	_, err = op.Call(proc)
	require.NoError(t, err)
	_, err = op.Call(proc)
	require.NoError(t, err)
	_, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []uint64{3}, totals)
}

func TestCountOrderedRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, col := range []int{0, 1} {
		b := batch.NewWithSize(1)
		var err error
		b.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(2), 1, proc.Mp())
		require.NoError(t, err)
		b.SetRowCount(1)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b})
		defer child.Free(proc, false, nil)
		published := false
		observed := false
		op := &Count{Mode: CountRows, Column: col, Publish: func(uint64) { published = true }, Observe: func(v *vector.Vector) error {
			require.Same(t, b.Vecs[0], v)
			observed = true
			return moerr.NewTxnNeedRetry(proc.Ctx)
		}}
		op.AppendChild(child)
		require.NoError(t, op.Prepare(proc))
		_, err = op.Call(proc)
		require.Error(t, err)
		require.Equal(t, col == 0, observed)
		require.False(t, published)
	}
}

func TestIgnoreSelfReferencesAcrossBatches(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	registry, err := mpool.NewAllocationAccountRegistry(1, 1024)
	require.NoError(t, err)
	account, err := registry.Open(1 << 30)
	require.NoError(t, err)
	type input struct {
		id, parent, uk          string
		parentExists, duplicate bool
	}
	makeBatch := func(start int, rows []input) *batch.Batch {
		b := batch.NewWithSize(6)
		for i, typ := range []types.T{types.T_int64, types.T_bool, types.T_varchar, types.T_varchar, types.T_bool, types.T_varchar} {
			b.Vecs[i] = vector.NewVec(typ.ToType())
		}
		for i, r := range rows {
			require.NoError(t, vector.AppendFixed(b.Vecs[0], int64(start+i), false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(b.Vecs[1], r.parentExists, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(b.Vecs[2], []byte(r.parent), r.parent == "", proc.Mp()))
			require.NoError(t, vector.AppendBytes(b.Vecs[3], []byte(r.id), false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(b.Vecs[4], r.duplicate, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(b.Vecs[5], []byte(r.uk), r.uk == "", proc.Mp()))
		}
		b.SetRowCount(len(rows))
		return b
	}
	first := makeBatch(1, []input{
		{"1", "", "a", false, false},   // NULL parent
		{"2", "99", "b", false, false}, // orphan
		{"3", "2", "b", false, false},  // the orphan cannot supply a parent
		{"4", "1", "b", false, false},  // reuses its key
	})
	second := makeBatch(5, []input{
		{"5", "4", "b", false, false},   // duplicate from batch one
		{"6", "5", "c", false, false},   // no parent from the duplicate
		{"7", "4", "c", false, false},   // earlier accepted parent
		{"8", "8", "", false, false},    // current row
		{"9", "11", "", true, false},    // stored parent
		{"10", "", "d", false, true},    // stored duplicate
		{"11", "10", "d", false, false}, // missing parent
	})
	var eligible, kept []int64
	var totals []uint64
	s := &IgnoreSelfReferences{ForeignKeys: 1, Observe: func(n int64, duplicate bool) error {
		eligible = append(eligible, n)
		if !duplicate {
			kept = append(kept, n)
		}
		return nil
	}}
	op := &Count{Mode: CountRows, Self: s, Publish: func(n uint64) { totals = append(totals, n) }}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
	defer child.Free(proc, false, nil)
	op.AppendChild(child)
	require.ErrorIs(t, op.Prepare(proc), mpool.ErrAllocationAccountInvalid)
	require.NoError(t, op.SetAllocationAccount(account))
	require.NoError(t, op.Prepare(proc))
	for _, want := range [][]int64{{1, 4}, {7, 8, 9}} {
		got, err := op.Call(proc)
		require.NoError(t, err)
		require.Equal(t, want, vector.MustFixedColNoTypeCheck[int64](got.Batch.Vecs[0]))
		require.Empty(t, totals)
	}
	_, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []uint64{5}, totals)
	require.Equal(t, []int64{1, 4, 5, 7, 8, 9, 10}, eligible)
	require.Equal(t, []int64{1, 4, 7, 8, 9}, kept)
	require.EqualValues(t, 2, s.Duplicates)
	require.Positive(t, account.Snapshot().Used)
	op.Reset(proc, false, nil)
	require.Zero(t, s.Duplicates)
	require.Zero(t, account.Snapshot().Used)

	// A late error must neither publish partial counts nor leave a parent
	// or unique key visible to the retried execution.
	retry := moerr.NewTxnNeedRetry(proc.Ctx)
	observe := s.Observe
	s.Observe = func(n int64, duplicate bool) error {
		if n == 2 {
			return retry
		}
		return nil
	}
	child.WithBatchs([]*batch.Batch{makeBatch(1, []input{{"x", "", "a", false, false}, {"y", "x", "b", false, false}})})
	require.NoError(t, op.Prepare(proc))
	_, err = op.Call(proc)
	require.ErrorIs(t, err, retry)
	require.Equal(t, []uint64{5}, totals)
	op.Reset(proc, true, err)
	require.Zero(t, account.Snapshot().Used)
	s.Observe = observe
	child.WithBatchs([]*batch.Batch{makeBatch(1, []input{{"z", "x", "d", false, false}, {"y", "", "a", false, false}})})
	require.NoError(t, op.Prepare(proc))
	got, err := op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []int64{2}, vector.MustFixedColNoTypeCheck[int64](got.Batch.Vecs[0]))
	_, err = op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []uint64{5, 1}, totals)
	op.Free(proc, false, nil)
	require.NoError(t, op.ClearAllocationAccount(account))
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}
