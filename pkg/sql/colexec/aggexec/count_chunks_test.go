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
	"math/rand"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// requireCountChunks checks every cached address, including those that
// countRows reuses without looking at the corresponding state vector.
func requireCountChunks(t *testing.T, exec *groupAggExec, filled bool) {
	t.Helper()
	if !filled || len(exec.state) <= 1 {
		require.Nil(t, exec.countChunks)
		return
	}
	require.Len(t, exec.countChunks, len(exec.state))
	for i := range exec.state {
		require.Truef(t, exec.countChunks[i] == countChunkAddr(&exec.state[i]), "chunk %d", i)
	}
}

func requireCounts(t *testing.T, exec *groupAggExec, want []int64) {
	t.Helper()
	require.Equal(t, len(want), exec.GetNumGroups())
	for i, n := range want {
		if got := chunkArr[int64](exec.state[i/AggBatchSize].vecs[0])[i%AggBatchSize]; got != n {
			t.Fatalf("group %d: got %d, want %d", i+1, got, n)
		}
	}
}

// TestCountManyChunksWhileGrowing fills a COUNT between steps that add
// groups, chunks or both, and checks every count against one made row by row.
func TestCountManyChunksWhileGrowing(t *testing.T) {
	for _, compact := range []bool{false, true} {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		exec := newCountStarExec(mp, AggIdOfCountStar, false, nil).(*groupAggExec)
		defer exec.Free()
		rng := rand.New(rand.NewSource(7))
		want := make([]int64, 0, 12*AggBatchSize)
		for step, more := range []int{
			5, AggBatchSize - 6, 1, 1, 3, 100, AggBatchSize, 1, 3*AggBatchSize - 109, 1, 5*AggBatchSize + 7, 40,
		} {
			if step == 0 && compact {
				// The first chunk starts small and moves when it grows.
				require.NoError(t, GrowWindowGroups(exec, more))
			} else {
				require.NoError(t, exec.GroupGrow(more))
			}
			want = append(want, make([]int64, more)...)
			for _, rows := range []int{0, 1, 2, 3, 4, 5, 15, 16, 17, 255, 256} {
				groups := make([]uint64, rows)
				for i := range groups {
					switch rng.Intn(8) {
					case 0: // unmatched
					case 1:
						groups[i] = uint64(len(want))
					case 2:
						groups[i] = groups[max(i-1, 0)]
					default:
						groups[i] = 1 + uint64(rng.Intn(len(want)))
					}
					if groups[i] != GroupNotMatched {
						want[groups[i]-1]++
					}
				}
				cached := slices.Clone(exec.countChunks)
				require.NoError(t, exec.BatchFill(0, groups, nil))
				if rows < countUnroll {
					// A short fill neither uses nor refreshes the addresses,
					// also right after the state grew.
					require.True(t, slices.Equal(cached, exec.countChunks))
				} else {
					requireCountChunks(t, exec, true)
				}
			}
			requireCounts(t, exec, want)
		}
	}
}

// TestCountManyChunksAfterReset reuses an executor after Flush, Free and a
// reload: no count may go to a chunk it no longer has.
func TestCountManyChunksAfterReset(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	exec := newCountStarExec(mp, AggIdOfCountStar, false, nil).(*groupAggExec)
	defer exec.Free()
	const n = 2*AggBatchSize + 1
	groups := []uint64{1, n, AggBatchSize + 1, 0, n, 2 * AggBatchSize, 7}
	want := make([]int64, n)
	fill := func() {
		t.Helper()
		require.NoError(t, exec.BatchFill(0, groups, nil))
		requireCountChunks(t, exec, true)
		for _, g := range groups {
			if g != GroupNotMatched {
				want[g-1]++
			}
		}
		requireCounts(t, exec, want)
	}
	require.NoError(t, exec.GroupGrow(n))
	fill()

	flags := make([][]uint8, len(exec.state))
	for i := range flags {
		flags[i] = bytes.Repeat([]byte{1}, int(exec.state[i].length))
	}
	var buf bytes.Buffer
	require.NoError(t, exec.SaveIntermediateResult(int64(n), flags, &buf))
	require.NoError(t, exec.UnmarshalFromReader(&buf, mp))
	requireCountChunks(t, exec, false)
	requireCounts(t, exec, want)
	require.NoError(t, exec.GroupGrow(1))
	want = append(want, 0)
	fill()

	// Spill restores an exact-size chunk. Start with a full one so
	// additional chunks can follow it.
	rows := make([]int64, AggBatchSize)
	for i := range rows {
		rows[i] = int64(i)
	}
	buf.Reset()
	require.NoError(t, exec.SaveSpillIntermediateRows(0, rows, &buf))
	require.NoError(t, exec.UnmarshalSpillFromReader(&buf, mp))
	requireCountChunks(t, exec, false)
	require.NoError(t, exec.GroupGrow(n-AggBatchSize))
	want = want[:n]
	clear(want[AggBatchSize:])
	fill()

	transferPartial(t, exec, 0, exec, mp)
	requireCountChunks(t, exec, false)
	require.NoError(t, exec.GroupGrow(n-AggBatchSize))
	clear(want[AggBatchSize:])
	fill()

	results, err := exec.Flush()
	require.NoError(t, err)
	defer freeVecs(results, mp)
	requireCountChunks(t, exec, false)
	i := 0
	for _, vec := range results {
		for _, got := range vector.MustFixedColNoTypeCheck[int64](vec) {
			require.Equal(t, want[i], got)
			i++
		}
	}
	require.Equal(t, n, i)

	exec.Free()
	requireCountChunks(t, exec, false)
	require.NoError(t, exec.GroupGrow(n))
	clear(want)
	fill()
	exec.Free()
	requireCountChunks(t, exec, false)
}

// TestCountManyChunksRejectsUnknownGroup: an id past the last group is a bug
// in the caller, not a row without a group.
func TestCountManyChunksRejectsUnknownGroup(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	exec, err := MakeAgg(mp, AggIdOfCountStar, false, types.T_int64.ToType())
	require.NoError(t, err)
	defer exec.Free()
	require.NoError(t, exec.GroupGrow(AggBatchSize+3))
	for rows := 1; rows <= countUnroll+1; rows++ {
		for at := range rows {
			groups := []uint64{1, 1, 1, 1, 1}[:rows]
			groups[at] = AggBatchSize + 4
			require.Panics(t, func() { _ = exec.BatchFill(0, groups, nil) })
			requireCountChunks(t, exec.(*groupAggExec), rows >= countUnroll)
		}
	}
}

// TestCountManyChunksRejectsShortChunk: a chunk before the last that is not
// full leaves group ids without a counter. No fill may write there, and one
// that uses the chunk addresses counts nothing at all.
func TestCountManyChunksRejectsShortChunk(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	exec := newCountStarExec(mp, AggIdOfCountStar, false, nil).(*groupAggExec)
	defer exec.Free()
	require.NoError(t, exec.growExact(1))
	require.NoError(t, exec.GroupGrow(1))
	require.Len(t, exec.state, 2)
	require.PanicsWithValue(t, "incomplete COUNT chunk before last chunk", func() {
		_ = exec.BatchFill(0, []uint64{1, 1, 1, 2}, nil)
	})
	for i := range exec.state {
		require.Zero(t, chunkArr[int64](exec.state[i].vecs[0])[0])
	}
	// A short fill counts row by row until it meets the id without a counter.
	require.Panics(t, func() { _ = exec.BatchFill(0, []uint64{1, 2}, nil) })
	require.Equal(t, int64(1), chunkArr[int64](exec.state[0].vecs[0])[0])
	require.Zero(t, chunkArr[int64](exec.state[1].vecs[0])[0])
}

// fillEveryChunk counts rows of the first and the last group of each chunk,
// of a group in between and of no group, through a fill that starts at offset,
// and adds the rows to want when they count.
func fillEveryChunk(t *testing.T, exec *groupAggExec, offset int, vecs []*vector.Vector, want []int64, counts bool) {
	t.Helper()
	var groups []uint64
	for first := 0; first < len(want); first += AggBatchSize {
		last := min(first+AggBatchSize, len(want))
		groups = append(groups, uint64(first+1), GroupNotMatched, uint64(last), uint64((first+last)/2+1), uint64(last))
	}
	require.NoError(t, exec.BatchFill(offset, groups, vecs))
	if counts {
		for _, g := range groups {
			if g != GroupNotMatched {
				want[g-1]++
			}
		}
	}
	requireCounts(t, exec, want)
}

// TestCountManyChunksFromStandby grows a COUNT into preallocated chunks
// between fills, starting without a chunk and with chunks already counted.
func TestCountManyChunksFromStandby(t *testing.T) {
	for _, tc := range []struct {
		name   string
		active int
	}{
		{"empty", 0},
		{"counted", AggBatchSize + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp, done := newCountTestPool(t)
			defer done()
			exec := newCountStarExec(mp, AggIdOfCountStar, false, nil).(*groupAggExec)
			defer exec.Free()
			want := make([]int64, tc.active, 6*AggBatchSize)
			if tc.active > 0 {
				require.NoError(t, exec.GroupGrow(tc.active))
				fillEveryChunk(t, exec, 0, nil, want, true)
				requireCountChunks(t, exec, true)
			}
			require.NoError(t, exec.PreAllocateGroups(4*AggBatchSize))
			standby := make([]*int64, len(exec.standby))
			for i := range standby {
				standby[i] = countChunkAddr(&exec.standby[i])
			}
			active := len(exec.state)
			for _, more := range []int{1, AggBatchSize, AggBatchSize - 1, AggBatchSize + 1} {
				require.NoError(t, exec.GroupGrow(more))
				want = append(want, make([]int64, more)...)
				fillEveryChunk(t, exec, 0, nil, want, true)
				requireCountChunks(t, exec, true)
				// The new chunks are the preallocated ones, in place.
				for i := active; i < len(exec.state); i++ {
					require.True(t, standby[i-active] == countChunkAddr(&exec.state[i]))
				}
			}
			require.Greater(t, len(exec.state), active+1)
		})
	}
}

// TestCountManyChunksOfColumns runs each kind of input that counts all its
// rows, and those that count none, over a state of several chunks.
func TestCountManyChunksOfColumns(t *testing.T) {
	typ := types.T_int64.ToType()
	const rows, offset = 32, 3
	column := func(mp *mpool.MPool) (*vector.Vector, error) {
		vec := vector.NewVec(typ, mp)
		return vec, vector.AppendFixedList(vec, make([]int64, rows), nil, mp)
	}
	constant := func(mp *mpool.MPool) (*vector.Vector, error) {
		return vector.NewConstFixed(typ, int64(7), rows, mp)
	}
	constNull := func(mp *mpool.MPool) (*vector.Vector, error) {
		return vector.NewConstNull(typ, rows, mp), nil
	}
	for _, tc := range []struct {
		name   string
		aggID  int64
		make   func(*mpool.MPool) (*vector.Vector, error)
		counts bool
	}{
		{"column", AggIdOfCountColumn, column, true},
		{"constant", AggIdOfCountColumn, constant, true},
		{"constant NULL", AggIdOfCountColumn, constNull, false},
		{"NULL rows of a constant NULL", AggIdOfCountNullRows, constNull, true},
		{"NULL rows of a column", AggIdOfCountNullRows, column, false},
		{"NULL rows of a constant", AggIdOfCountNullRows, constant, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp, done := newCountTestPool(t)
			defer done()
			vec, err := tc.make(mp)
			require.NoError(t, err)
			defer vec.Free(mp)
			exec := newCountColumnExec(mp, tc.aggID, false, []types.Type{typ}).(*groupAggExec)
			defer exec.Free()
			want := make([]int64, 0, 5*AggBatchSize)
			for _, more := range []int{2*AggBatchSize + 5, 9, 2 * AggBatchSize} {
				require.NoError(t, exec.GroupGrow(more))
				want = append(want, make([]int64, more)...)
				fillEveryChunk(t, exec, offset, []*vector.Vector{vec}, want, tc.counts)
				requireCountChunks(t, exec, tc.counts)
			}
		})
	}
}

// TestCountManyChunksAfterRefusedGrowth: an allocation refused partway leaves
// the chunks made before it in the state, and the next fill counts into them.
func TestCountManyChunksAfterRefusedGrowth(t *testing.T) {
	const chunks = 4
	run := func(limit uint64, check func(*groupAggExec, []int64)) uint64 {
		mp, done := newCountTestPool(t)
		defer done()
		registry, account, allocation := newSizedTestAggregateAllocation(t, 512, limit)
		exec := newCountStarExec(mp, AggIdOfCountStar, false, nil).(*groupAggExec)
		require.NoError(t, exec.SetAllocationAccount(allocation))
		defer func() {
			exec.Free()
			require.NoError(t, exec.ClearAllocationAccount(allocation))
			finishTestAggregateAllocation(t, registry, account)
		}()
		want := make([]int64, AggBatchSize+1)
		require.NoError(t, exec.GroupGrow(len(want)))
		fillEveryChunk(t, exec, 0, nil, want, true)
		requireCountChunks(t, exec, true)
		check(exec, want)
		return account.Snapshot().Used
	}

	// What four chunks charge is the limit under which a fifth is refused.
	limit := run(128<<20, func(exec *groupAggExec, want []int64) {
		require.NoError(t, exec.GroupGrow(chunks*AggBatchSize-len(want)))
		require.Len(t, exec.state, chunks)
	})
	run(limit, func(exec *groupAggExec, want []int64) {
		require.ErrorIs(t, exec.GroupGrow(chunks*AggBatchSize), mpool.ErrAllocationAccountCapacity)
		require.Len(t, exec.state, chunks)
		want = append(want, make([]int64, chunks*AggBatchSize-len(want))...)
		fillEveryChunk(t, exec, 0, nil, want, true)
		requireCountChunks(t, exec, true)
	})
}

// TestCountManyChunksAfterMovedLastChunk moves the last chunk between fills
// without adding a chunk: the next fill must count at its new address.
func TestCountManyChunksAfterMovedLastChunk(t *testing.T) {
	mp, done := newCountTestPool(t)
	defer done()
	exec := newCountStarExec(mp, AggIdOfCountStar, false, nil).(*groupAggExec)
	defer exec.Free()
	want := make([]int64, 2*AggBatchSize+1)
	require.NoError(t, exec.GroupGrow(len(want)))
	fillEveryChunk(t, exec, 0, nil, want, true)

	last := &exec.state[len(exec.state)-1]
	old := countChunkAddr(last)
	require.NoError(t, last.vecs[0].PreExtend(2*AggBatchSize, mp))
	require.False(t, old == countChunkAddr(last))
	// A short fill comes first and does not refresh the addresses.
	require.NoError(t, exec.BatchFill(0, []uint64{uint64(len(want))}, nil))
	want[len(want)-1]++
	fillEveryChunk(t, exec, 0, nil, want, true)
	requireCountChunks(t, exec, true)
}
