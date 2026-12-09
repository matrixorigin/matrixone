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

package disttae

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

// sharedBlocksTestShard returns n blocks numbered from first.
func sharedBlocksTestShard(id *types.Objectid, first, n int) objectio.BlockInfoSlice {
	var s objectio.BlockInfoSlice
	for i := first; i < first+n; i++ {
		s.AppendBlockInfo(&objectio.BlockInfo{BlockID: types.NewBlockidWithObjectID(id, uint16(i))})
	}
	return s
}

// Readers sharing a scan's blocks read each block exactly once between them,
// however their claims and steals interleave: with even shards, with every
// block in one shard (all others steal), and with empty shards.
func TestSharedBlocksClaimEachBlockOnce(t *testing.T) {
	id := types.NewObjectid()
	for _, sizes := range [][]int{
		{250, 250, 250, 250, 250, 250, 250, 250},
		{2000, 0, 0, 0, 0, 0, 0, 0},
		{0, 0, 1, 0, 3, 0, 0, 0},
		{0, 0, 0, 0, 0, 0, 0, 0},
		{1, 1999},
	} {
		shared := newSharedBlocks(len(sizes))
		shared.prefetchDisabled = true // no file service here
		sources := make([]*LocalDisttaeDataSource, len(sizes))
		total := 0
		for i, n := range sizes {
			sources[i] = &LocalDisttaeDataSource{rangeSlice: sharedBlocksTestShard(&id, total, n)}
			shared.attach(i, sources[i])
			total += n
		}
		claimed := make([][]uint16, len(sizes))
		var wg sync.WaitGroup
		for r, ls := range sources {
			wg.Go(func() {
				for {
					blk, ok := ls.claimSharedBlock(context.Background(), nil)
					if !ok {
						return
					}
					claimed[r] = append(claimed[r], blk.BlockID.Sequence())
				}
			})
		}
		wg.Wait()
		seen := make([]int, total)
		for _, c := range claimed {
			for _, seq := range c {
				seen[seq]++
			}
		}
		for i, c := range seen {
			require.Equal(t, 1, c, "sizes %v block %d", sizes, i)
		}
	}
}

// A reader reads its own shard in order, and steals only once it is empty,
// from the back of the fullest other shard.
func TestSharedBlocksStealFromTheBack(t *testing.T) {
	id := types.NewObjectid()
	shared := newSharedBlocks(3)
	shared.prefetchDisabled = true
	sources := []*LocalDisttaeDataSource{
		{rangeSlice: sharedBlocksTestShard(&id, 0, 2)},
		{rangeSlice: sharedBlocksTestShard(&id, 2, 3)},
		{rangeSlice: sharedBlocksTestShard(&id, 5, 8)},
	}
	for i, ls := range sources {
		shared.attach(i, ls)
	}
	var got []uint16
	for {
		blk, ok := sources[0].claimSharedBlock(context.Background(), nil)
		if !ok {
			break
		}
		got = append(got, blk.BlockID.Sequence())
		if len(got) == 3 {
			break
		}
	}
	// its own two, then the first of the back half (9..12) of reader 2's eight
	require.Equal(t, []uint16{0, 1, 9}, got)
	blk, ok := sources[2].claimSharedBlock(context.Background(), nil)
	require.True(t, ok)
	require.Equal(t, uint16(5), blk.BlockID.Sequence(), "the owner keeps its front")
}

// Only unordered scans with several readers over a block list share blocks.
func TestNewScanSharedBlocksEligibility(t *testing.T) {
	tbl := &txnTable{}
	rel := readutil.NewBlockListRelationData(1)
	require.NotNil(t, tbl.newScanSharedBlocks(rel, 4, false))
	require.Nil(t, tbl.newScanSharedBlocks(rel, 1, false), "one reader")
	require.Nil(t, tbl.newScanSharedBlocks(rel, 4, true), "ordered scan")
}

// A queue's prefetch windows, as for a scan of one source, open only when the
// prefetches are less than half a window ahead of the reads, start where the
// last one ended, and together cover the queue once, stolen blocks included.
func TestSharedBlocksPrefetchWindows(t *testing.T) {
	id := types.NewObjectid()
	const n = 3*readutil.BatchPrefetchSize + 5
	q := blockQueue{blocks: sharedBlocksTestShard(&id, 0, n), tail: n}
	covered := 0
	for {
		head := q.head
		_, ok, w := q.take(true)
		if !ok {
			break
		}
		if w.end == w.begin {
			// Nothing left to prefetch, or far enough ahead.
			require.True(t, q.prefetched == n || q.prefetched-head >= readutil.BatchPrefetchSize/2)
			continue
		}
		require.Equal(t, covered, w.begin)
		require.Equal(t, head, w.cursor)
		require.Equal(t, min(head+readutil.BatchPrefetchSize, n), w.end)
		require.Less(t, max(covered, head)-head, readutil.BatchPrefetchSize/2)
		covered = w.end
	}
	require.Equal(t, n, covered)

	// A steal resets the window to the stolen blocks.
	shared := newSharedBlocks(2)
	shared.queues[1] = blockQueue{blocks: sharedBlocksTestShard(&id, 0, 40), tail: 40}
	require.True(t, shared.steal(0))
	_, ok, w := shared.queues[0].take(true)
	require.True(t, ok)
	require.Equal(t, prefetchWindow{blocks: shared.queues[0].blocks, n: 20, cursor: 0, begin: 0, end: min(20, readutil.BatchPrefetchSize)}, w)
}
