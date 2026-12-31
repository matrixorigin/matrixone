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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestMatrixProbeWinners(t *testing.T) {
	arg, proc, bat := probeFixture(t, 3)
	k := arg.ctr.keys.(*bitMatrix)
	require.True(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
	// The first payload wins even when both workers report the miss.
	dst := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
	dst[0], dst[1400], dst[3000], dst[4095] = 1, 1, 1, 0
	add := func() {
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
	}
	add()
	require.True(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
	want := []pathRow{
		{0, 0, null}, {0, null, 0}, {0, null, null}, {0, 0, 0}, {1, 1, 1},
		{0, 1, 0}, {4095, 0, 1},
	}
	require.Equal(t, want, readPathRows(arg.ctr.bats[0]))
	add()
	require.Equal(t, int64(len(want)), k.pairs)
	// A NULL-bearing batch takes the serial path.
	require.NoError(t, bat.Vecs[1].TrySetNull(1))
	add()
	require.False(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
	after := readPathRows(arg.ctr.bats[0])
	require.Len(t, after, len(want)+1)
	require.Equal(t, want, after[:len(want)])
	require.Equal(t, pathRow{1, null, 1}, after[len(want)])
}

// Positions in both halves are relative to the batch passed to insert.
func TestMatrixProbeOffset(t *testing.T) {
	for _, workers := range []int{1, 2} {
		arg, proc, bat := probeFixture(t, workers)
		k := arg.ctr.keys.(*bitMatrix)
		vecs := bat.Vecs[1:]
		n := bat.RowCount() - 1
		require.Equal(t, workers > 1, k.canProbe(vecs, n))
		dst := vector.MustFixedColNoTypeCheck[int64](vecs[0])
		dst[1], dst[2049], dst[n] = 0, 0, 1
		var inserted bitmap.Bitmap
		require.NoError(t, inserted.InitWithSize(int64(bat.RowCount()), proc.Mp()))
		defer inserted.Free()
		require.NoError(t, k.insert(vecs, 1, n, &inserted))
		require.Equal(t, 2, inserted.Count())
		require.True(t, inserted.Contains(1))
		require.True(t, inserted.Contains(uint64(n)))
	}
}

func TestMatrixProbeFallback(t *testing.T) {
	t.Run("one worker and union all", func(t *testing.T) {
		arg, proc, bat := probeFixture(t, 1)
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.False(t, arg.ctr.keys.(*bitMatrix).canProbe(bat.Vecs[1:], bat.RowCount()))
		arg.Reset(proc, false, nil)
		all := NewArgument().WithNodeCnt(1).WithWorkers(4).WithDistinct(false)
		defer all.Release()
		defer all.Free(proc, false, nil)
		require.NoError(t, all.Prepare(proc))
		_, err = all.ctr.addBatch(proc, all.OpAnalyzer, bat)
		require.NoError(t, err)
		require.Nil(t, all.ctr.keys)
		require.Equal(t, readPathRows(bat), readPathRows(all.ctr.bats[0]))
	})
	t.Run("unknown numbers with NULL bits", func(t *testing.T) {
		arg, proc, bat := probeFixture(t, 2)
		k := arg.ctr.keys.(*bitMatrix)
		dst := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
		src := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[2])
		for _, i := range []int{0, 1400, 3000} {
			src[i] = 7
			dst[i+2] = 8
			src[i+4], dst[i+4] = 9, 9
		}
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.False(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		require.Equal(t, []pathRow{{0, 0, 7}, {2, 8, 0}, {4, 9, 9}}, readPathRows(arg.ctr.bats[0])[5:])
	})
	t.Run("miss list full", func(t *testing.T) {
		arg, proc, bat := probeFixture(t, 8)
		k := arg.ctr.keys.(*bitMatrix)
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.True(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		for i := range hashmap.UnitLimit + 1 {
			vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])[i] = int64(1 - i%2)
		}
		_, err = arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.False(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		require.Equal(t, int64(7), k.pairs)
		require.Equal(t, readPathRows(bat)[:2], readPathRows(arg.ctr.bats[0])[5:])
	})
	t.Run("move during insertion", func(t *testing.T) {
		arg, proc, bat := probeFixture(t, 3)
		k := arg.ctr.keys.(*bitMatrix)
		dst := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
		dst[0], dst[2500], dst[3000], dst[3001] = 1, 1, 1, 0
		// Known numbers must still respect the serial move threshold.
		k.maxNumbers = k.columns[1].table.GroupCount() + 2
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.NotNil(t, k.packed)
		require.False(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		require.Equal(t, []pathRow{{0, 1, 0}, {3001, 0, 1}}, readPathRows(arg.ctr.bats[0])[5:])
		added, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.False(t, added)
	})
	t.Run("local query arrives", func(t *testing.T) {
		arg, proc, bat := probeFixture(t, 4)
		k := arg.ctr.keys.(*bitMatrix)
		tracker := moruntime.NewQueryConcurrencyTracker()
		tracker.Acquire()
		defer tracker.Release()
		ctx, _ := moruntime.WithQueryConcurrencyMarker(proc.GetTopContext(), tracker)
		proc.ReplaceTopCtx(ctx)
		add := func() {
			_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
			require.NoError(t, err)
		}
		add()
		require.True(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		tracker.Acquire()
		vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])[0] = 3
		add()
		require.False(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		for i := 0; i <= defaultSplitRows; i += bat.RowCount() {
			add()
			require.False(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		}
		tracker.Release()
		add()
		require.True(t, k.canProbe(bat.Vecs[1:], bat.RowCount()))
		require.Equal(t, int64(6), k.pairs)
		require.Equal(t, pathRow{0, 3, 0}, readPathRows(arg.ctr.bats[0])[5])
	})
	t.Run("no room for temporary keys", func(t *testing.T) {
		arg, proc, bat := probeFixture(t, 2)
		k := arg.ctr.keys.(*bitMatrix)
		leaveProbeSlots(t, k, 0)
		budget, err := proc.GetExecutionResourceBudget()
		require.NoError(t, err)
		before := budget.Used()
		added, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.False(t, added)
		require.Equal(t, before, budget.Used())
	})
}

// Fail inside the helper before its first read. Serial insertion uses
// the original Insert method and must see the untouched batch.
type failedProbe struct {
	hashmap.Iterator
	cancel context.CancelFunc
	called bool
}

func (it *failedProbe) Find(int, int, []*vector.Vector) ([]uint64, []int64, error) {
	it.called = true
	if it.cancel != nil {
		it.cancel()
	}
	return nil, nil, mpool.ErrAllocationAccountInvalid
}

func TestMatrixProbeCleanup(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancel), func(t *testing.T) {
			arg, proc, bat := probeFixture(t, 2)
			k := arg.ctr.keys.(*bitMatrix)
			it := &failedProbe{Iterator: k.columns[1].iterator}
			if cancel {
				proc.Ctx, it.cancel = context.WithCancel(proc.Ctx)
				defer it.cancel()
			}
			k.columns[1].iterator = it
			vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])[0] = 1
			_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
			require.True(t, it.called)
			if cancel {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, int64(5), k.pairs)
			} else {
				require.NoError(t, err)
				require.Equal(t, []pathRow{{0, 1, 0}}, readPathRows(arg.ctr.bats[0])[5:])
			}
			arg.Reset(proc, false, nil)
			require.Nil(t, arg.ctr.keys)
		})
	}
}
