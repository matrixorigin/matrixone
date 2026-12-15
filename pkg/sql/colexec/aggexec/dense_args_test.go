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
	"bytes"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestDenseMedianSingleGroup runs a single-group MEDIAN, whose arguments are
// dense, over more values than one segment holds, through BatchFill with
// preflights, a run with NULLs, the intermediate and spill codecs, and merges
// between dense and skiplist states; each must give the sorted reference.
func TestDenseMedianSingleGroup(t *testing.T) {
	mp := mpool.MustNewZero()
	_, _, allocation := newSizedTestAggregateAllocation(t, 1<<12, 1<<30)
	int64Type := types.T_int64.ToType()
	newExec := func(single bool) GroupAggFuncExec {
		newAgg := MakeGroupAgg
		if single {
			newAgg = MakeSingleGroupAgg
		}
		exec, err := newAgg(mp, AggIdOfMedian, false, allocation, nil, int64Type)
		require.NoError(t, err)
		require.NoError(t, exec.GroupGrow(1))
		return exec
	}
	const rows = MaxVectorLength + MaxVectorLength/2 + 17
	values := make([]int64, 0, rows)
	input := vector.NewVec(int64Type, mp)
	defer input.Free(mp)
	for i := range rows {
		v := int64((i*7919)%1000003) - 500000
		// Every 1000th row of the second half is NULL: those work units
		// take the row-at-a-time path.
		null := i > rows/2 && i%1000 == 0
		require.NoError(t, vector.AppendFixed(input, v, null, mp))
		if !null {
			values = append(values, v)
		}
	}
	fill := func(exec GroupAggFuncExec, from, to int) {
		groups := make([]uint64, hashmap.UnitLimit)
		for i := range groups {
			groups[i] = 1
		}
		for start := from; start < to; start += len(groups) {
			n := min(len(groups), to-start)
			require.NoError(t, exec.PreflightBatchFill(start, groups[:n], []*vector.Vector{input}))
			require.NoError(t, exec.BatchFill(start, groups[:n], []*vector.Vector{input}))
		}
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	n := len(sorted)
	want := float64(sorted[n/2-1]+sorted[n/2]) / 2
	if n%2 == 1 {
		want = float64(sorted[n/2])
	}
	check := func(exec GroupAggFuncExec) {
		t.Helper()
		result, err := exec.Flush()
		require.NoError(t, err)
		require.Len(t, result, 1)
		require.Equal(t, want, vector.MustFixedColNoTypeCheck[float64](result[0])[0])
		result[0].Free(result[0].MPool())
		exec.Free()
	}

	// One executor, dense in several segments.
	exec := newExec(true)
	require.True(t, exec.(*groupAggExec).state[0].dense)
	fill(exec, 0, rows)
	require.Greater(t, len(exec.(*groupAggExec).state[0].denseVals.segs), 1)
	check(exec)

	// Half in a dense executor, half in a skiplist one, merged both ways.
	for _, denseTarget := range []bool{true, false} {
		target, source := newExec(denseTarget), newExec(!denseTarget)
		fill(target, 0, rows/2)
		fill(source, rows/2, rows)
		require.NoError(t, target.PreflightBatchMerge(source, 0, []uint64{1}))
		require.NoError(t, target.BatchMerge(source, 0, []uint64{1}))
		source.Free()
		check(target)
	}

	// The intermediate and spill codecs, between dense and skiplist states.
	for _, denseSource := range []bool{true, false} {
		source := newExec(denseSource)
		fill(source, 0, rows)
		var whole, spill bytes.Buffer
		require.NoError(t, source.SaveIntermediateResultOfChunk(0, &whole))
		require.NoError(t, source.(SpillStateCodec).SaveSpillIntermediateRows(0, []int64{0}, &spill))
		source.Free()

		restored := newExec(!denseSource)
		require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(whole.Bytes()), mp))
		check(restored)

		spilled := newExec(!denseSource)
		require.NoError(t, spilled.(SpillStateCodec).UnmarshalSpillFromReader(bytes.NewReader(spill.Bytes()), mp))
		check(spilled)
	}
}

// TestDenseStateRejectsSecondGroup: a dense state holds one group.
func TestDenseStateRejectsSecondGroup(t *testing.T) {
	mp := mpool.MustNewZero()
	exec, err := MakeSingleGroupAgg(mp, AggIdOfMedian, false, nil, nil, types.T_int64.ToType())
	require.NoError(t, err)
	defer exec.Free()
	require.NoError(t, exec.GroupGrow(2))
	input := vector.NewVec(types.T_int64.ToType(), mp)
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixed(input, int64(1), false, mp))
	require.Error(t, exec.BatchFill(0, []uint64{2}, []*vector.Vector{input}))
}
