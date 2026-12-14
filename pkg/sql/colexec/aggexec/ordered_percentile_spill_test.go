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
	"context"
	"errors"
	"os"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// percentileSpillTest is an accounted ordered percentile executor whose
// values go to sorted runs (orderedRuns) at the smallest limit.
type percentileSpillTest[T types.FixedSizeTExceptStrType] struct {
	exec *groupAggExec
	runs *orderedRuns[T]
}

func newAccountedPercentileSpillTest[T types.FixedSizeTExceptStrType](
	t *testing.T, mp *mpool.MPool, typ types.Type, mode orderedPercentileMode, groups int,
) percentileSpillTest[T] {
	t.Helper()
	id := AggIdOfPercentileCont
	if mode == orderedPercentileDiscrete {
		id = AggIdOfPercentileDisc
	}
	agg, err := makeOrderedPercentileExec(mp, id, false, typ, mode)
	require.NoError(t, err)
	exec := agg.(*groupAggExec)
	// Test configuration-before-account as well as the production reverse order.
	ConfigureOrderedPercentileSpill(exec, 1, context.Background(),
		func() (*os.File, error) { return os.CreateTemp(t.TempDir(), "percentile-*") }, nil)
	registry, account, allocation := newTestAggregateAllocation(t)
	require.NoError(t, exec.SetAllocationAccount(allocation))
	require.NoError(t, exec.Configure(EncodeOrderedPercentileConfig([]byte("0.5"), false)))
	require.NoError(t, exec.GroupGrow(groups))
	runs := exec.def.Runtime.(*orderedRuns[T])
	t.Cleanup(func() {
		file := runs.data
		exec.Free()
		if file != nil {
			_, err := file.Stat()
			require.Error(t, err)
		}
		finishTestAggregateAllocation(t, registry, account)
	})
	return percentileSpillTest[T]{exec: exec, runs: runs}
}

func TestOrderedPercentileAccountedSpillBoundsAndTail(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	p := newAccountedPercentileSpillTest[int64](t, mp,
		types.T_int64.ToType(), orderedPercentileContinuous, 3)
	exec := p.exec
	values := make([]int64, 2049)
	groups := make([]uint64, len(values))
	for i := 0; i < 2048; i++ {
		values[i], groups[i] = int64(i), uint64(i%2+1)
	}
	groups[2048] = 3
	vec := buildFixedVec(t, mp, exec.argTypes[0], values)
	vec.SetNull(2048)
	defer vec.Free(mp)
	var spillRows, spillBytes int64
	p.runs.report = func(size, rows, _ int64) { spillBytes += size; spillRows += rows }
	for i := 0; i < 67; i++ {
		for offset := 0; offset < len(groups); offset += hashmap.UnitLimit {
			work := groups[offset:min(offset+hashmap.UnitLimit, len(groups))]
			require.NoError(t, exec.PreflightBatchFill(offset, work, []*vector.Vector{vec}))
			require.NoError(t, exec.BatchFill(offset, work, []*vector.Vector{vec}))
		}
		require.Less(t, exec.states.savedBytes(), orderedPercentileMinRunSize)
		// Fixed arena/count floor plus bounded batch/scratch, not all-history.
		require.Less(t, exec.allocation.account.Snapshot().Used, uint64(2<<20))
		for _, runs := range p.runs.groups {
			require.LessOrEqual(t, len(runs), orderedPercentileRunFanIn)
		}
	}
	require.Greater(t, spillRows, int64(100000))
	require.NoError(t, p.runs.drain(&exec.states))
	tail := buildFixedVec(t, mp, exec.argTypes[0], []int64{1024})
	defer tail.Free(mp)
	require.NoError(t, exec.Fill(0, 0, []*vector.Vector{tail}))
	require.Equal(t, uint32(1), exec.state[0].argCnt[0])
	result, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, 1024.0, vector.GetFixedAtNoTypeCheck[float64](result[0], 0))
	require.Equal(t, 1024.0, vector.GetFixedAtNoTypeCheck[float64](result[0], 1))
	require.True(t, result[0].IsNull(2))
	result[0].Free(result[0].MPool())
	// Flush moved the tail into a run too.
	require.Equal(t, int64(67*2048+1), spillRows)
	require.Equal(t, spillRows*8, spillBytes)
}

func TestOrderedPercentileAccountedFillDoesNotSpillArenaFloor(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	p := newAccountedPercentileSpillTest[int64](t, mp,
		types.T_int64.ToType(), orderedPercentileDiscrete, 1)
	vec := buildFixedVec(t, mp, p.exec.argTypes[0], []int64{9})
	defer vec.Free(mp)
	for i := 0; i < 10; i++ {
		require.NoError(t, p.exec.Fill(0, 0, []*vector.Vector{vec}))
	}
	require.False(t, p.runs.Spilled())
	require.Nil(t, p.runs.data)
	result, err := p.exec.Flush()
	require.NoError(t, err)
	require.Equal(t, int64(9), vector.GetFixedAtNoTypeCheck[int64](result[0], 0))
	result[0].Free(result[0].MPool())
}

// TestOrderedPercentileAccountedPartialMergeAndGuards: merged partial states
// spill; a spilled state is not a partial result.
func TestOrderedPercentileAccountedPartialMergeAndGuards(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	dst := newAccountedPercentileSpillTest[int64](t, mp,
		types.T_int64.ToType(), orderedPercentileContinuous, 1)
	src := newAccountedPercentileSpillTest[int64](t, mp,
		dst.exec.argTypes[0], orderedPercentileContinuous, 1)
	src.runs.limit = 0 // A transport producer never owns local runs.
	values := make([]int64, 2048)
	for i := range values {
		values[i] = int64(i)
	}
	vec := buildFixedVec(t, mp, dst.exec.argTypes[0], values)
	defer vec.Free(mp)
	require.NoError(t, src.exec.BulkFill(0, []*vector.Vector{vec}))
	var encoded bytes.Buffer
	require.NoError(t, src.exec.SaveIntermediateResultOfChunk(0, &encoded))
	require.NoError(t, src.exec.UnmarshalFromReader(bytes.NewReader(encoded.Bytes()), mp))
	for i := 0; i < 2; i++ {
		require.NoError(t, dst.exec.PreflightBatchMerge(src.exec, 0, []uint64{1}))
		require.NoError(t, dst.exec.BatchMerge(src.exec, 0, []uint64{1}))
	}
	require.True(t, dst.runs.Spilled())
	var out bytes.Buffer
	require.Error(t, dst.exec.SaveIntermediateResultOfChunk(0, &out))
	require.Error(t, dst.exec.SaveIntermediateResult(1, [][]uint8{{1}}, &out))
	require.Error(t, dst.exec.SaveSpillIntermediateRows(0, []int64{0}, &out))
	require.Zero(t, out.Len())
	require.Error(t, src.exec.BatchMerge(dst.exec, 0, []uint64{1}))
	result, err := dst.exec.Flush()
	require.NoError(t, err)
	require.Equal(t, 1023.5, vector.GetFixedAtNoTypeCheck[float64](result[0], 0))
	result[0].Free(result[0].MPool())
}

func TestOrderedPercentileAccountedSpillFailures(t *testing.T) {
	for _, failure := range []string{"create", "write", "second-group", "cancel"} {
		t.Run(failure, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
			p := newAccountedPercentileSpillTest[int64](t, mp,
				types.T_int64.ToType(), orderedPercentileContinuous, 2)
			exec := p.exec
			p.runs.limit = 0
			vec := buildFixedVec(t, mp, exec.argTypes[0], []int64{1, 3})
			defer vec.Free(mp)
			require.NoError(t, exec.BatchFill(0, []uint64{1, 2}, []*vector.Vector{vec}))
			create := p.runs.createFile
			injected := errors.New("injected spill failure")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch failure {
			case "create":
				p.runs.createFile = func() (*os.File, error) { return nil, injected }
			case "write":
				file, err := create()
				require.NoError(t, err)
				p.runs.data = file
				require.NoError(t, file.Close())
			case "second-group":
				p.runs.report = func(_, _, _ int64) { cancel() }
			case "cancel":
				cancel()
			}
			p.runs.ctx = ctx
			require.Error(t, p.runs.drain(&exec.states))
			require.False(t, p.runs.Spilled())
			require.Equal(t, []uint32{1, 1}, exec.state[0].argCnt[:2])
			p.runs.report = nil
			p.runs.ctx = context.Background()
			if failure == "write" {
				p.runs.data = nil
			}
			p.runs.createFile = create
			require.NoError(t, p.runs.drain(&exec.states))
			require.Equal(t, uint64(1), p.runs.rows(0))
			require.Equal(t, uint64(1), p.runs.rows(1))
			cancelled, stop := context.WithCancel(context.Background())
			stop()
			_, err := exec.FlushWithContext(cancelled)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
	// A spilled state flushes from its runs.
	mp := mpool.MustNewZero()
	p := newAccountedPercentileSpillTest[int64](t, mp,
		types.T_int64.ToType(), orderedPercentileContinuous, 2)
	p.runs.limit = 0
	vec := buildFixedVec(t, mp, p.exec.argTypes[0], []int64{1, 3})
	defer vec.Free(mp)
	require.NoError(t, p.exec.BatchFill(0, []uint64{1, 2}, []*vector.Vector{vec}))
	require.NoError(t, p.runs.drain(&p.exec.states))
	result, err := p.exec.Flush()
	require.NoError(t, err)
	require.Equal(t, []float64{1, 3}, vector.MustFixedColNoTypeCheck[float64](result[0]))
	result[0].Free(result[0].MPool())
}

func TestOrderedPercentileCompactionFailurePreservesRuns(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	p := newAccountedPercentileSpillTest[int64](t, mp,
		types.T_int64.ToType(), orderedPercentileContinuous, 1)
	for i := 0; i < orderedPercentileRunFanIn; i++ {
		require.NoError(t, p.runs.write(&p.exec.states, 0, []int64{int64(i)}))
	}
	// A higher-level run at the front used to be overwritten by runs[:0]
	// before a failed compaction could publish its replacement.
	p.runs.groups[0] = append([]orderedPercentileRun{{level: 1}}, p.runs.groups[0]...)
	before := append([]orderedPercentileRun(nil), p.runs.groups[0]...)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.runs.ctx = ctx
	require.Error(t, p.runs.compact(0))
	require.Equal(t, before, p.runs.groups[0])
}

func TestOrderedPercentileAccountedSpillAllocationFailure(t *testing.T) {
	for _, stage := range []string{"scratch", "reset"} {
		t.Run(stage, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
			p := newAccountedPercentileSpillTest[int64](t, mp,
				types.T_int64.ToType(), orderedPercentileContinuous, 1)
			exec := p.exec
			vec := buildFixedVec(t, mp, exec.argTypes[0], []int64{7})
			defer vec.Free(mp)
			require.NoError(t, exec.Fill(0, 0, []*vector.Vector{vec}))
			account := exec.allocation.account
			if stage == "scratch" {
				account.Seal()
			} else {
				p.runs.report = func(_, _, _ int64) { account.Seal() }
			}
			require.Error(t, p.runs.drain(&exec.states))
			if stage == "scratch" {
				require.False(t, p.runs.Spilled())
				require.Equal(t, uint32(1), exec.state[0].argCnt[0])
			} else {
				require.Equal(t, uint64(1), p.runs.rows(0))
				require.Zero(t, exec.GetNumGroups())
				require.Zero(t, account.Snapshot().Used)
			}
		})
	}
}

func TestOrderedPercentileAccountedDecimalSpillMatchesResident(t *testing.T) {
	for _, mode := range []orderedPercentileMode{orderedPercentileContinuous, orderedPercentileDiscrete} {
		for _, descending := range []bool{false, true} {
			for _, percentile := range []string{"0", "0.95", "1"} {
				t.Run(string(rune('0'+mode))+"/"+map[bool]string{false: "asc", true: "desc"}[descending]+"/"+percentile, func(t *testing.T) {
					mp := mpool.MustNewZero()
					t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
					typ := types.New(types.T_decimal128, 30, 3)
					values := make([]types.Decimal128, 2048)
					for i := range values {
						values[i] = types.Decimal128{B0_63: uint64(i * 12345)}
					}
					vec := buildFixedVec(t, mp, typ, values)
					defer vec.Free(mp)
					var got [2]types.Decimal128
					for i, spill := range []bool{false, true} {
						p := newAccountedPercentileSpillTest[types.Decimal128](t, mp, typ, mode, 1)
						if !spill {
							p.runs.limit = 0
						}
						require.NoError(t, p.exec.Configure(EncodeOrderedPercentileConfig([]byte(percentile), descending)))
						require.NoError(t, p.exec.BulkFill(0, []*vector.Vector{vec}))
						require.Equal(t, spill, p.runs.Spilled())
						result, err := p.exec.Flush()
						require.NoError(t, err)
						got[i] = vector.GetFixedAtNoTypeCheck[types.Decimal128](result[0], 0)
						result[0].Free(result[0].MPool())
					}
					require.Equal(t, got[0], got[1])
				})
			}
		}
	}
}

// TestOrderedPercentileEmptyChunksSaveNothing: the arena of an empty chunk
// is no saved argument, so empty groups never reach the spill limit.
func TestOrderedPercentileEmptyChunksSaveNothing(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	p := newAccountedPercentileSpillTest[int64](t, mp,
		types.T_int64.ToType(), orderedPercentileContinuous, 3*AggBatchSize)
	require.Len(t, p.exec.state, 3)
	require.Zero(t, p.exec.states.savedBytes())
	vec := buildFixedVec(t, mp, p.exec.argTypes[0], []int64{7})
	defer vec.Free(mp)
	require.NoError(t, p.exec.BatchFill(0, []uint64{1}, []*vector.Vector{vec}))
	require.Positive(t, p.exec.states.savedBytes())
	require.False(t, p.runs.Spilled())
}
