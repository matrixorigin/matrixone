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

package aggexec

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestDistinctFlushScratchIsBoundedByWork finalizes a one-group SUM/AVG
// (DISTINCT bigint) with only a few KiB of pool headroom left after the
// fill. The replay scratch must be sized to the group's work, not to a full
// 8192-row chunk, so finalization fits where the old scalar finalizer did.
func TestDistinctFlushScratchIsBoundedByWork(t *testing.T) {
	const headroom = 8 * 1024
	for _, id := range []int64{AggIdOfSum, AggIdOfAvg} {
		mp, err := mpool.NewMPool("distinct-flush-headroom", 8<<20, mpool.NoFixed)
		require.NoError(t, err)

		input := vector.NewVec(types.T_int64.ToType(), mp)
		for _, v := range []int64{3, 1, 3, 2, 1} {
			require.NoError(t, vector.AppendFixed(input, v, false, mp))
		}

		exec, err := MakeAgg(mp, id, true, types.T_int64.ToType())
		require.NoError(t, err)
		require.NoError(t, exec.GroupGrow(1))
		groups := make([]uint64, input.Length())
		for i := range groups {
			groups[i] = 1
		}
		require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{input}))
		input.Free(mp)

		filler, err := mp.Alloc(int(mp.Cap()-mp.CurrNB()-headroom), true)
		require.NoError(t, err)

		results, err := exec.Flush()
		require.NoError(t, err, "aggregate %d", id)
		require.Len(t, results, 1)
		require.Equal(t, 1, results[0].Length())
		require.False(t, results[0].IsNull(0))
		if id == AggIdOfSum {
			require.Equal(t, int64(6), vector.GetFixedAtNoTypeCheck[int64](results[0], 0))
		}
		results[0].Free(mp)
		exec.Free()
		mp.Free(filler)
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	}
}

func TestGrowExactSizesOneChunk(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	exec, err := MakeAgg(mp, AggIdOfSum, false, types.T_int64.ToType())
	require.NoError(t, err)
	defer exec.Free()
	g := exec.(*groupAggExec)

	require.ErrorIs(t, g.growExact(AggBatchSize+1), mpool.ErrAllocationAccountInvariant)
	require.NoError(t, g.growExact(0))
	require.Empty(t, g.state)

	require.NoError(t, g.growExact(3))
	require.Len(t, g.state, 1)
	require.Equal(t, int32(3), g.state[0].length)
	require.Equal(t, int32(3), g.state[0].capacity)
	require.ErrorIs(t, g.growExact(1), mpool.ErrAllocationAccountInvariant)
}
