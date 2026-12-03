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

package partition

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestBatchRankBoundaryAndRelease(t *testing.T) {
	p := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer func() { p.Free(); require.Zero(t, p.Mp().CurrNB()) }()
	budget := process.MustNewExecutionResourceBudget(mpool.MB, mpool.MB)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	require.NoError(t, p.SetExecutionResourceBudgetForTesting(g))

	// A NULL group can have multiple winners tied at its cutoff; the third
	// winner belongs to a different, non-NULL group. Output keeps input order.
	a := makeTopNBatch(t, p, []int32{1, 1, 2, 1}, []int64{5, 5, 1, 0}, []int64{11, 12, 13, 14}, []bool{true, true, false, true})
	b := makeTopNBatch(t, p, []int32{1, 1}, []int64{2, 2}, []int64{21, 22}, nil)
	c := makeTopNBatch(t, p, []int32{1, 1}, []int64{3, 2}, []int64{31, 32}, nil)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{a, b, c})
	defer child.Free(p, false, nil)
	op := newRankTopNArgument(1)
	op.PreReduce = true
	op.BatchRank = &BatchRankSpec{GroupCol: 0, OrderCol: 1, MaxBytes: mpool.MB}
	op.AppendChild(child)
	defer op.Free(p, false, nil)
	require.NoError(t, op.Prepare(p))
	r, err := op.Call(p)
	require.NoError(t, err)
	require.Equal(t, []int64{11, 12, 13}, vector.MustFixedColWithTypeCheck[int64](r.Batch.Vecs[2]))
	r, err = op.Call(p)
	require.NoError(t, err)
	require.Same(t, b, r.Batch)
	require.Zero(t, g.Used(), "a harmless peer-only batch cannot occupy query memory needed by its consumer")
	r, err = op.Call(p)
	require.NoError(t, err)
	require.Equal(t, 1, r.Batch.RowCount())
	ctx, cancel := context.WithCancel(p.Ctx)
	p.Ctx = ctx
	cancel()
	_, err = op.Call(p)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, g.Used())
	op.Reset(p, false, nil)
	require.Zero(t, g.Used())
}

func TestBatchRankBackoff(t *testing.T) {
	p := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	t.Cleanup(func() { p.Free(); require.Zero(t, p.Mp().CurrNB()) })
	budget := process.MustNewExecutionResourceBudget(mpool.MB, mpool.MB)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	require.NoError(t, p.SetExecutionResourceBudgetForTesting(g))
	var inputs []*batch.Batch
	for i := 0; i < 16; i++ {
		keys := []int32{2, 1}
		if i >= 10 {
			keys[1] = 2
		}
		inputs = append(inputs, makeTopNBatch(t, p, keys, []int64{1, 2}, []int64{10, 20}, nil))
	}
	child := colexec.NewMockOperator().WithBatchs(inputs)
	defer child.Free(p, false, nil)
	op := newRankTopNArgument(1)
	op.PreReduce = true
	op.BatchRank = &BatchRankSpec{GroupCol: 0, OrderCol: 1, MaxBytes: mpool.MB}
	op.AppendChild(child)
	defer op.Free(p, false, nil)
	require.NoError(t, op.Prepare(p))
	var trials, pruned int
	for i, in := range inputs {
		if i < 10 && op.partial.skip == 0 {
			trials++
		}
		r, err := op.Call(p)
		require.NoError(t, err)
		if i < 10 || r.Batch == in {
			require.Same(t, in, r.Batch)
			require.Zero(t, g.Used())
		} else {
			require.Equal(t, []int64{20}, vector.MustFixedColWithTypeCheck[int64](r.Batch.Vecs[2]))
			pruned++
		}
	}
	require.Equal(t, 3, trials, "ten unproductive batches must not pay for ten sorts")
	require.GreaterOrEqual(t, pruned, 2, "a useful retry immediately enables the following batch")
}
