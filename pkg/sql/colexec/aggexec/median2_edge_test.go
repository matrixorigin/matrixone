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

package aggexec

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

var errMedianInjectedWrite = errors.New("injected median write failure")

type medianFailAfterWriter struct {
	remaining int
	short     bool
}

func (w *medianFailAfterWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.remaining <= 0 {
		if w.short {
			return 0, nil
		}
		return 0, errMedianInjectedWrite
	}
	n := min(len(p), w.remaining)
	w.remaining -= n
	if n != len(p) {
		if w.short {
			return n, nil
		}
		return n, errMedianInjectedWrite
	}
	return n, nil
}

func TestMedianIntermediateRejectsEveryTruncatedPrefix(t *testing.T) {
	t.Run("legacy", func(t *testing.T) {
		mp := mpool.MustNewZero()
		source, err := makeMedian(mp, AggIdOfMedian, true, types.T_int64.ToType())
		require.NoError(t, err)
		require.NoError(t, source.GroupGrow(2))
		input := buildFixedVec(t, mp, types.T_int64.ToType(), []int64{9, 1, 5, 8})
		require.NoError(t, source.BatchFill(0, []uint64{1, 1, 2, 2}, []*vector.Vector{input}))
		var encoded bytes.Buffer
		require.NoError(t, source.SaveIntermediateResult(2, [][]uint8{{1, 1}}, &encoded))

		for cut := 0; cut < encoded.Len(); cut++ {
			target, makeErr := makeMedian(mp, AggIdOfMedian, true, types.T_int64.ToType())
			require.NoError(t, makeErr)
			require.Error(t, target.UnmarshalFromReader(
				bytes.NewReader(encoded.Bytes()[:cut]), mp), "cut=%d", cut)
			target.Free()
		}

		input.Free(mp)
		source.Free()
		require.Zero(t, mp.CurrNB())
	})

	t.Run("accounted", func(t *testing.T) {
		mp := mpool.MustNewZero()
		registry, account, allocation := newTestAggregateAllocation(t)
		source, err := MakeAgg(mp, AggIdOfMedian, true, types.T_int64.ToType())
		require.NoError(t, err)
		sourceOwner := source.(AllocationAccountOwner)
		require.NoError(t, sourceOwner.SetAllocationAccount(allocation))
		SyncAggregatorsToChunkSize([]AggFuncExec{source}, AggBatchSize)
		require.NoError(t, source.GroupGrow(2))
		input := buildFixedVec(t, mp, types.T_int64.ToType(), []int64{9, 1, 5, 8})
		groups := []uint64{1, 1, 2, 2}
		require.NoError(t, source.(BatchCapacityPreflight).PreflightBatchFill(
			0, groups, []*vector.Vector{input}))
		require.NoError(t, source.BatchFill(0, groups, []*vector.Vector{input}))
		var encoded bytes.Buffer
		require.NoError(t, source.SaveIntermediateResult(2, [][]uint8{{1, 1}}, &encoded))
		baseline := account.Snapshot().Used

		for cut := 0; cut < encoded.Len(); cut++ {
			target, makeErr := MakeAgg(mp, AggIdOfMedian, true, types.T_int64.ToType())
			require.NoError(t, makeErr)
			owner := target.(AllocationAccountOwner)
			require.NoError(t, owner.SetAllocationAccount(allocation))
			SyncAggregatorsToChunkSize([]AggFuncExec{target}, AggBatchSize)
			require.Error(t, target.UnmarshalFromReader(
				bytes.NewReader(encoded.Bytes()[:cut]), mp), "cut=%d", cut)
			target.Free()
			require.NoError(t, owner.ClearAllocationAccount(allocation))
			require.Equal(t, baseline, account.Snapshot().Used, "cut=%d", cut)
		}

		input.Free(mp)
		source.Free()
		require.NoError(t, sourceOwner.ClearAllocationAccount(allocation))
		finishTestAggregateAllocation(t, registry, account)
		require.Zero(t, mp.CurrNB())
	})
}

func TestAccountedMedianIntermediateWriterFailuresAreAtomic(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, account, allocation := newTestAggregateAllocation(t)
	exec, err := MakeAgg(mp, AggIdOfMedian, false, types.T_int64.ToType())
	require.NoError(t, err)
	owner := exec.(AllocationAccountOwner)
	require.NoError(t, owner.SetAllocationAccount(allocation))
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
	require.NoError(t, exec.GroupGrow(1))
	input := buildFixedVec(t, mp, types.T_int64.ToType(), []int64{9, 1, 5})
	require.NoError(t, exec.(BatchCapacityPreflight).PreflightBatchFill(
		0, []uint64{1, 1, 1}, []*vector.Vector{input}))
	require.NoError(t, exec.BatchFill(0, []uint64{1, 1, 1}, []*vector.Vector{input}))
	var encoded bytes.Buffer
	require.NoError(t, exec.SaveIntermediateResult(1, [][]uint8{{1}}, &encoded))
	baseline := account.Snapshot().Used

	for cut := 0; cut < encoded.Len(); cut++ {
		err = exec.SaveIntermediateResult(1, [][]uint8{{1}}, &medianFailAfterWriter{remaining: cut})
		require.Error(t, err, "cut=%d", cut)
		require.Equal(t, baseline, account.Snapshot().Used, "cut=%d", cut)
	}
	shortWriteObserved := false
	for cut := 0; cut < encoded.Len(); cut++ {
		err = exec.SaveIntermediateResult(1, [][]uint8{{1}}, &medianFailAfterWriter{
			remaining: cut,
			short:     true,
		})
		if errors.Is(err, io.ErrShortWrite) {
			shortWriteObserved = true
		}
		require.Error(t, err, "cut=%d", cut)
		require.Equal(t, baseline, account.Snapshot().Used, "cut=%d", cut)
	}
	require.True(t, shortWriteObserved)

	input.Free(mp)
	exec.Free()
	require.NoError(t, owner.ClearAllocationAccount(allocation))
	finishTestAggregateAllocation(t, registry, account)
	require.Zero(t, mp.CurrNB())
}

// TestMedianIntermediateRejectsEveryTruncation: every proper prefix of an
// intermediate fails to unmarshal, into a grouped and a single-group target.
func TestMedianIntermediateRejectsEveryTruncation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	source, err := makeMedian(mp, AggIdOfMedian, false, types.T_int64.ToType())
	require.NoError(t, err)
	defer source.Free()
	require.NoError(t, source.GroupGrow(1))
	input := buildFixedVec(t, mp, types.T_int64.ToType(), []int64{1, 2})
	defer input.Free(mp)
	require.NoError(t, source.BulkFill(0, []*vector.Vector{input}))
	var encoded bytes.Buffer
	require.NoError(t, source.SaveIntermediateResult(1, [][]uint8{{1}}, &encoded))
	for _, single := range []bool{false, true} {
		for cut := 0; cut < encoded.Len(); cut++ {
			target, err := makeGroupAgg(mp, nil, AggIdOfMedian, false, single, nil, nil, types.T_int64.ToType())
			require.NoError(t, err)
			require.Error(t, target.UnmarshalFromReader(bytes.NewReader(encoded.Bytes()[:cut]), mp),
				"single=%t cut=%d", single, cut)
			target.Free()
		}
	}
}
