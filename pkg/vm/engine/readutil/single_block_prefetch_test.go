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

package readutil

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestHasSinglePersistedBlock(t *testing.T) {
	blk1 := objectio.BlockInfo{BlockID: types.Blockid{1}}
	blk2 := objectio.BlockInfo{BlockID: types.Blockid{2}}

	require.False(t, HasSinglePersistedBlock(nil))
	require.False(t, HasSinglePersistedBlock((*BlockListRelData)(nil)))
	require.False(t, HasSinglePersistedBlock((*ObjListRelData)(nil)))
	require.False(t, HasSinglePersistedBlock(BuildEmptyRelData()))

	// BlockListRelData cases: 0, 1, 2 persisted blocks, leading mem block, and double placeholders.
	b0 := NewBlockListRelationData(0)
	require.Equal(t, 0, CountPersistedBlocksUpToTwo(b0))
	require.False(t, HasSinglePersistedBlock(b0))

	bMemOnly := NewBlockListRelationData(1)
	require.Equal(t, 0, CountPersistedBlocksUpToTwo(bMemOnly))
	require.False(t, HasSinglePersistedBlock(bMemOnly))

	bTwoMem := NewBlockListRelationData(2)
	require.Equal(t, 0, CountPersistedBlocksUpToTwo(bTwoMem))
	require.False(t, HasSinglePersistedBlock(bTwoMem), "two placeholder blocks have zero persisted blocks")

	b1 := NewBlockListRelationData(0)
	b1.AppendBlockInfo(&blk1)
	require.Equal(t, 1, CountPersistedBlocksUpToTwo(b1))
	require.True(t, HasSinglePersistedBlock(b1))

	bMemAnd1 := NewBlockListRelationData(1)
	bMemAnd1.AppendBlockInfo(&blk1)
	require.Equal(t, 1, CountPersistedBlocksUpToTwo(bMemAnd1))
	require.True(t, HasSinglePersistedBlock(bMemAnd1))

	b2 := NewBlockListRelationData(0)
	b2.AppendBlockInfo(&blk1)
	b2.AppendBlockInfo(&blk2)
	require.Equal(t, 2, CountPersistedBlocksUpToTwo(b2))
	require.False(t, HasSinglePersistedBlock(b2))

	bMemAnd2 := NewBlockListRelationData(1)
	bMemAnd2.AppendBlockInfo(&blk1)
	bMemAnd2.AppendBlockInfo(&blk2)
	require.Equal(t, 2, CountPersistedBlocksUpToTwo(bMemAnd2))
	require.False(t, HasSinglePersistedBlock(bMemAnd2))

	// ObjListRelData cases must not prematurely expand and must reject multi-CN scopes.
	makeStats := func(blks uint32) *objectio.ObjectStats {
		id := objectio.NewObjectid()
		st := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		require.NoError(t, objectio.SetObjectStatsBlkCnt(st, blks))
		require.NoError(t, objectio.SetObjectStatsRowCnt(st, blks*objectio.BlockMaxRows))
		return st
	}

	// Production getObjList initializes TotalBlocks=1 when NeedFirstEmpty is true.
	oMemOnly := &ObjListRelData{NeedFirstEmpty: true, TotalBlocks: 1}
	require.Equal(t, 0, CountPersistedBlocksUpToTwo(oMemOnly))
	require.False(t, HasSinglePersistedBlock(oMemOnly))
	require.False(t, oMemOnly.expanded)
	oMemOnly.expand()
	require.True(t, oMemOnly.expanded)
	require.Equal(t, 0, CountPersistedBlocksUpToTwo(oMemOnly))
	require.False(t, HasSinglePersistedBlock(oMemOnly))

	o1 := &ObjListRelData{NeedFirstEmpty: true, TotalBlocks: 1}
	o1.AppendObj(makeStats(1))
	require.Equal(t, uint32(2), o1.TotalBlocks)
	require.Equal(t, 1, CountPersistedBlocksUpToTwo(o1))
	require.True(t, HasSinglePersistedBlock(o1))
	require.False(t, o1.expanded)

	o1MultiCN := &ObjListRelData{NeedFirstEmpty: true, TotalBlocks: 1, Rsp: &engine.RangesShuffleParam{CNCNT: 2}}
	o1MultiCN.AppendObj(makeStats(1))
	require.Equal(t, uint32(2), o1MultiCN.TotalBlocks)
	require.Equal(t, 2, CountPersistedBlocksUpToTwo(o1MultiCN))
	require.False(t, HasSinglePersistedBlock(o1MultiCN))
	require.False(t, o1MultiCN.expanded)
	o1MultiCN.expand()
	require.True(t, o1MultiCN.expanded)
	require.Equal(t, 2, CountPersistedBlocksUpToTwo(o1MultiCN))
	require.False(t, HasSinglePersistedBlock(o1MultiCN), "expanded multi-CN objlist must still reject single-block contraction")

	o2 := &ObjListRelData{NeedFirstEmpty: true, TotalBlocks: 1}
	o2.AppendObj(makeStats(2))
	require.Equal(t, uint32(3), o2.TotalBlocks)
	require.Equal(t, 2, CountPersistedBlocksUpToTwo(o2))
	require.False(t, HasSinglePersistedBlock(o2))
	require.False(t, o2.expanded)

	oTwoObjs := &ObjListRelData{}
	oTwoObjs.AppendObj(makeStats(1))
	oTwoObjs.AppendObj(makeStats(1))
	require.False(t, HasSinglePersistedBlock(oTwoObjs))
	require.False(t, oTwoObjs.expanded)

	o1.expand()
	require.True(t, o1.expanded)
	require.Equal(t, 1, CountPersistedBlocksUpToTwo(o1))
	require.True(t, HasSinglePersistedBlock(o1))

	// Context scope helper checks.
	require.False(t, IsPartialScanScope(nil))
	require.False(t, IsPartialScanScope(context.Background()))
	partial := WithPartialScanScope(context.Background())
	require.True(t, IsPartialScanScope(partial))
	require.Same(t, partial, WithPartialScanScope(partial))
}

func TestRemoteDataSourceSingleBlockContraction(t *testing.T) {
	mem, err := fileservice.NewMemoryFS("mem", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	allData, _ := writeColumnObjects(t, mem, 1)
	require.GreaterOrEqual(t, allData.DataCnt(), 2)
	firstBlk := allData.GetBlockInfo(0)

	for _, tc := range []struct {
		name           string
		withMemBlk     bool
		setSingleBlock bool
		singleBlock    bool
		wantPrefetch   bool
	}{
		{name: "direct_construction_fails_closed_and_prefetches", setSingleBlock: false, wantPrefetch: true},
		{name: "confirmed_single_block_skips_prefetch", setSingleBlock: true, singleBlock: true, wantPrefetch: false},
		{name: "confirmed_single_block_with_mem_placeholder_skips", withMemBlk: true, setSingleBlock: true, singleBlock: true, wantPrefetch: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := &objectPrefetchRecordingFS{FileService: mem}
			emptyCnt := 0
			if tc.withMemBlk {
				emptyCnt = 1
			}
			single := NewBlockListRelationData(emptyCnt)
			single.AppendBlockInfo(&firstBlk)
			ctx := fileservice.WithFileServicePolicy(context.Background(), fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)
			ds := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, single)
			if tc.setSingleBlock {
				ds.SetSingleBlockScan(tc.singleBlock)
			}
			defer ds.Close()

			blk, state, err := ds.Next(ctx, nil, nil, []uint16{0}, 0, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.Persisted, state)
			require.NotNil(t, blk)

			_, state, err = ds.Next(ctx, nil, nil, []uint16{0}, 0, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.End, state)

			if !tc.wantPrefetch {
				// Assert before Close() so cancellation of queued async work cannot mask a regression.
				require.False(t, ds.prefetch.InitializedForTest(), "confirmed single-block scan must never initialize prefetch state")
				require.Empty(t, fs.requests())
				require.True(t, ds.BoundedColumnPrefetch(ctx))
				require.False(t, ds.BoundedColumnPrefetch(WithPartialScanScope(ctx)))
				return
			}
			require.False(t, ds.BoundedColumnPrefetch(ctx))
			require.True(t, ds.prefetch.InitializedForTest())
			require.Eventually(t, func() bool { return len(fs.requests()) == 2 }, 10*time.Second, time.Millisecond,
				"both ahead and reach column prefetches must fire when single-block contraction is off")
		})
	}
}

type policyRecordingFS struct {
	fileservice.FileService
	mu       sync.Mutex
	policies []fileservice.Policy
}

func (f *policyRecordingFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	f.mu.Lock()
	f.policies = append(f.policies, vector.Policy)
	f.mu.Unlock()
	return f.FileService.Read(ctx, vector)
}

func TestReaderSingleBlockBoundedPrefetchPreservesSparseBlockRead(t *testing.T) {
	ctx := context.Background()
	mem, err := fileservice.NewMemoryFS("mem", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	stats := writeSparseReadObject(t, mem, false)

	blk := objectio.BlockInfo{
		BlockID: *objectio.BuildObjectBlockid(stats.ObjectName(), 0),
	}
	blk.SetMetaLocation(objectio.BuildLocation(stats.ObjectName(), stats.Extent(), 0, 0))
	single := NewBlockListRelationData(0)
	single.AppendBlockInfo(&blk)

	readCtx := fileservice.WithFileServicePolicy(ctx, fileservice.SkipFullFilePreloads|fileservice.ColumnPrefetch)
	recFS := &policyRecordingFS{FileService: mem}
	ds := NewRemoteDataSource(readCtx, recFS, timestamp.Timestamp{}, single)
	ds.SetSingleBlockScan(true)
	defer ds.Close()

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	rd, err := NewReader(readCtx, mp, nil, recFS, sparseReadTableDef(1024), timestamp.Timestamp{}, nil, ds, engine.FilterHint{})
	require.NoError(t, err)
	defer rd.Close()

	out := batch.NewWithSize(2)
	out.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	out.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	defer out.Clean(mp)

	isEnd, err := rd.Read(readCtx, []string{"id", "payload"}, nil, mp, out)
	require.NoError(t, err)
	require.False(t, isEnd)
	require.Equal(t, sparseTestBlockRows, out.RowCount())

	recFS.mu.Lock()
	defer recFS.mu.Unlock()
	sawBoundedAndExact := false
	for _, p := range recFS.policies {
		if p.Any(fileservice.BoundedColumnPrefetch) && p.Any(fileservice.ExactRead) {
			sawBoundedAndExact = true
			break
		}
	}
	require.True(t, sawBoundedAndExact,
		"WithSparseBlockRead must remain outermost on statsCtx so ExactColumnsRead still applies alongside BoundedColumnPrefetch; got policies=%v", recFS.policies)
}
