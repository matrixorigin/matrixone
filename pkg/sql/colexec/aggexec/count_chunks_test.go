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
		var want []int64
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
				require.NoError(t, exec.BatchFill(0, groups, nil))
				requireCountChunks(t, exec, true)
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
	for at := range 5 {
		groups := []uint64{1, 1, 1, 1, 1}
		groups[at] = AggBatchSize + 4
		require.Panics(t, func() { _ = exec.BatchFill(0, groups, nil) })
		requireCountChunks(t, exec.(*groupAggExec), true)
	}
}

func TestCountManyChunksRejectsShortChunk(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	exec := newCountStarExec(mp, AggIdOfCountStar, false, nil).(*groupAggExec)
	defer exec.Free()
	require.NoError(t, exec.growExact(1))
	require.NoError(t, exec.GroupGrow(1))
	require.Len(t, exec.state, 2)
	require.PanicsWithValue(t, "incomplete COUNT chunk before last chunk", func() {
		_ = exec.BatchFill(0, []uint64{1, 2}, nil)
	})
	for i := range exec.state {
		require.Zero(t, chunkArr[int64](exec.state[i].vecs[0])[0])
	}
}
