// Copyright 2024 Matrix Origin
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

package logtailreplay

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/tidwall/btree"
)

func TestFilterBatchUsesLogicalPrimaryKeyIndex(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	newData := func(values []int32, timestamps []int64) *batch.Batch {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType()) // added FIRST
		bat.Vecs[1] = vector.NewVec(types.T_int32.ToType()) // logical primary key
		bat.Vecs[2] = vector.NewVec(types.T_TS.ToType())
		for i, ts := range timestamps {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], values[i], false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32(1), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], types.BuildTS(ts, 0), false, mp))
		}
		bat.SetRowCount(len(timestamps))
		return bat
	}
	newTombstone := func(timestamps []int64) *batch.Batch {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
		for _, ts := range timestamps {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(1), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(ts, 0), false, mp))
		}
		bat.SetRowCount(len(timestamps))
		return bat
	}

	t.Run("insert delete cancels with added-first layout", func(t *testing.T) {
		data := newData([]int32{7}, []int64{10})
		tombstone := newTombstone([]int64{20})
		require.NoError(t, filterBatch(data, tombstone, 1, false, false))
		require.Zero(t, data.RowCount())
		require.Zero(t, tombstone.RowCount())
		data.Clean(mp)
		tombstone.Clean(mp)
	})

	t.Run("update delete keeps only latest delete", func(t *testing.T) {
		data := newData([]int32{7, 8}, []int64{10, 20})
		// The first tombstone is the delete side of the preceding update. The
		// final tombstone is the delete being tested and must remain as the
		// latest net effect.
		tombstone := newTombstone([]int64{5, 30})
		require.NoError(t, filterBatch(data, tombstone, 1, false, false))
		require.Zero(t, data.RowCount())
		require.Equal(t, 1, tombstone.RowCount())
		data.Clean(mp)
		tombstone.Clean(mp)
	})

	t.Run("same-key reuse keeps the final insert", func(t *testing.T) {
		data := newData([]int32{10, 30}, []int64{10, 30})
		tombstone := newTombstone([]int64{20})
		require.NoError(t, filterBatch(data, tombstone, 1, true, true))
		require.Equal(t, []int32{30}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0]))
		require.Zero(t, tombstone.RowCount())
		data.Clean(mp)
		tombstone.Clean(mp)
	})
}

type peakTrackingFileService struct {
	fileservice.FileService
	current, readBytes, peak atomic.Int64
}

type peakTrackingAllocator struct {
	base    fileservice.CacheDataAllocator
	tracker *peakTrackingFileService
}

type peakTrackingAllocation struct {
	fscache.Data
	tracker *peakTrackingFileService
	size    int64
	refs    *atomic.Int64
}

func newPeakTrackingFileService(fs fileservice.FileService) *peakTrackingFileService {
	return &peakTrackingFileService{FileService: fs}
}

func (p *peakTrackingFileService) observePeak() {
	value := p.current.Load() + p.readBytes.Load()
	for old := p.peak.Load(); value > old && !p.peak.CompareAndSwap(old, value); old = p.peak.Load() {
	}
}

func (p *peakTrackingFileService) Read(ctx context.Context, vector *fileservice.IOVector) error {
	var compressedBytes int64
	for i := range vector.Entries {
		if vector.Entries[i].ReadCloserForRead == nil && vector.Entries[i].WriterForRead == nil {
			compressedBytes += vector.Entries[i].Size
		}
		constructor := vector.Entries[i].ToCacheData
		if constructor.Decode != nil {
			wrapped := constructor
			wrapped.Decode = func(
				ctx context.Context,
				reader io.Reader,
				data []byte,
				allocator fileservice.CacheDataAllocator,
			) (fscache.Data, error) {
				return constructor.Decode(ctx, reader, data, &peakTrackingAllocator{base: allocator, tracker: p})
			}
			vector.Entries[i].ToCacheData = wrapped
		}
	}
	p.readBytes.Add(compressedBytes)
	p.observePeak()
	err := p.FileService.Read(ctx, vector)
	p.readBytes.Add(-compressedBytes)
	p.observePeak()
	return err
}

func (a *peakTrackingAllocator) track(data fscache.Data, size int64) fscache.Data {
	refs := &atomic.Int64{}
	refs.Store(1)
	a.tracker.current.Add(size)
	a.tracker.observePeak()
	return &peakTrackingAllocation{Data: data, tracker: a.tracker, size: size, refs: refs}
}

func (a *peakTrackingAllocator) AllocateCacheData(ctx context.Context, size int) fscache.Data {
	return a.track(a.base.AllocateCacheData(ctx, size), int64(size))
}

func (a *peakTrackingAllocator) AllocateCacheDataWithHint(
	ctx context.Context, size int, hints malloc.Hints,
) fscache.Data {
	return a.track(a.base.AllocateCacheDataWithHint(ctx, size, hints), int64(size))
}

func (a *peakTrackingAllocator) CopyToCacheData(ctx context.Context, data []byte) fscache.Data {
	return a.track(a.base.CopyToCacheData(ctx, data), int64(len(data)))
}

func (d *peakTrackingAllocation) Slice(length int) fscache.Data {
	return &peakTrackingAllocation{
		Data: d.Data.Slice(length), tracker: d.tracker, size: d.size, refs: d.refs,
	}
}

func (d *peakTrackingAllocation) Retain() {
	d.Data.Retain()
	d.refs.Add(1)
}

func (d *peakTrackingAllocation) Release() {
	d.Data.Release()
	if d.refs.Add(-1) == 0 {
		d.tracker.current.Add(-d.size)
		d.tracker.observePeak()
	}
}

func TestPartitionStateRangeHandlerPropagatesContextPolicies(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state := NewPartitionState("", true, 42, false)
	filter := &engine.PKFilter{
		ReplaySpec: &engine.PKReplaySpec{Keys: [][]byte{{1}}},
	}

	ctx := engine.WithCollectChangesKeepTrailingDeletes(
		engine.WithPKFilter(context.Background(), filter),
	)
	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx,
		state,
		types.BuildTS(1, 0),
		types.BuildTS(2, 0),
		false,
		objectio.BlockMaxRows,
		0,
		mp,
		nil,
	)
	require.NoError(t, err)
	require.Same(t, filter, handle.pkFilter)
	require.True(t, handle.isRecoveryMode)
	require.Zero(t, handle.maxInMemoryRows)
	require.Zero(t, handle.maxInMemoryBytes)
	require.NoError(t, handle.Close())
}

func TestNewChangesHandlerUsesKeepTrailingDeletesPolicy(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state := NewPartitionState("", true, 42, false)
	state.start = types.TS{}
	ctx := engine.WithCollectChangesKeepTrailingDeletes(context.Background())

	handle, err := NewChangesHandler(
		ctx, state, types.TS{}, types.BuildTS(10, 0), true, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.NoError(t, err)
	require.True(t, handle.isRecoveryMode)
	require.NoError(t, handle.Close())
}

func TestObjectPrefetchWidthHonorsOptionalRangeBudget(t *testing.T) {
	require.Equal(t, LoadParallism, objectPrefetchWidth(0, 0))
	require.Equal(t, LoadParallism, objectPrefetchWidth(-1, -1))
	require.Equal(t, 1, objectPrefetchWidth(1, 0))
	require.Equal(t, 1, objectPrefetchWidth(0, 1))
}

func TestPersistedObjectPrefetchSlicesToProgressWithinBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	obj, fs := writeTestObjectWithCommitTS(t, mp, []types.TS{
		types.BuildTS(10, 0), types.BuildTS(11, 0), types.BuildTS(12, 0),
	})
	baseline := mp.CurrNB()
	scheduler := tasks.NewParallelJobScheduler(2)
	defer scheduler.Stop()
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	changes := &ChangeHandler{
		scheduler: scheduler, maxInMemoryBytes: 1, spillConfig: spillConfig,
	}
	base := &baseHandle{changesHandle: changes}

	cn := NewCNObjectHandle(false, []*objectio.ObjectEntry{obj}, fs, base, mp)
	cnRows, cnWindows := 0, 0
	for !cn.isEnd() {
		err := cn.prefetch(context.Background())
		require.NoError(t, err)
		for _, bat := range cn.cache {
			cnRows += bat.RowCount()
			cnWindows++
			bat.Clean(mp)
		}
		cn.cache, cn.blks, cn.TSs = nil, nil, nil
	}
	require.Equal(t, 3, cnRows)
	require.Equal(t, 3, cnWindows)

	aobj := NewAObjectHandle(context.Background(), base, false,
		types.BuildTS(1, 0), types.BuildTS(20, 0), []*objectio.ObjectEntry{obj}, fs, mp)
	aRows, aWindows := 0, 0
	for !aobj.isEnd() {
		err := aobj.prefetch(context.Background())
		require.NoError(t, err)
		for _, bat := range aobj.cache {
			aRows += bat.RowCount()
			aWindows++
			bat.Clean(mp)
		}
		aobj.cache, aobj.blks = nil, nil
	}
	require.Equal(t, 3, aRows)
	require.Equal(t, 3, aWindows)
	require.Equal(t, baseline, mp.CurrNB())
	spillTracker.requireReleased(t, true)
}

func TestPersistedObjectPrefetchHonorsRowLimitWithByteBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const maxRows = 8
	obj, fs := writeTestObjectWithCommitTS(t, mp, []types.TS{
		types.BuildTS(10, 0), types.BuildTS(11, 0),
		types.BuildTS(12, 0), types.BuildTS(13, 0),
		types.BuildTS(14, 0), types.BuildTS(15, 0),
		types.BuildTS(16, 0), types.BuildTS(17, 0),
	})
	baseline := mp.CurrNB()
	scheduler := tasks.NewParallelJobScheduler(2)
	defer scheduler.Stop()
	changes := &ChangeHandler{
		scheduler: scheduler, maxInMemoryRows: maxRows, maxInMemoryBytes: 64 << 20,
	}
	base := &baseHandle{changesHandle: changes}

	drain := func(
		prefetch func(context.Context) error,
		isEnd func() bool,
		cache *[]*batch.Batch,
		clearMetadata func(),
	) {
		readRows, windows := 0, 0
		for !isEnd() {
			require.NoError(t, prefetch(context.Background()))
			require.Len(t, *cache, 1, "a row-only limit must disable parallel block prefetch")
			for _, bat := range *cache {
				require.LessOrEqual(t, bat.RowCount(), maxRows/4)
				readRows += bat.RowCount()
				windows++
				bat.Clean(mp)
			}
			*cache = nil
			clearMetadata()
		}
		require.Equal(t, 8, readRows)
		require.Equal(t, 4, windows)
		require.Equal(t, baseline, mp.CurrNB())
	}

	cn := NewCNObjectHandle(false, []*objectio.ObjectEntry{obj}, fs, base, mp)
	drain(cn.prefetch, cn.isEnd, &cn.cache, func() {
		cn.prepared, cn.blks, cn.TSs = nil, nil, nil
	})

	aobj := NewAObjectHandle(context.Background(), base, false,
		types.BuildTS(1, 0), types.BuildTS(20, 0), []*objectio.ObjectEntry{obj}, fs, mp)
	drain(aobj.prefetch, aobj.isEnd, &aobj.cache, func() {
		aobj.specialLayouts, aobj.blks = nil, nil
	})
}

func TestPersistedObjectPrefetchSplitsAdjacentWideRows(t *testing.T) {
	for _, tc := range []struct {
		rows, wideBytes, maxBytes int
	}{
		{rows: 32, wideBytes: 600 << 10, maxBytes: 1 << 20},
		{rows: 32, wideBytes: 5 << 20, maxBytes: 8 << 20},
	} {
		t.Run(fmt.Sprintf("wide-%d", tc.wideBytes), func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			widths := make([]int, tc.rows)
			for i := range widths {
				widths[i] = 16
			}
			widths[0], widths[1] = tc.wideBytes, tc.wideBytes
			obj, fs := writeTestVaryingWidthObjectWithCommitTS(t, mp, widths)
			baseline := mp.CurrNB()
			scheduler := tasks.NewParallelJobScheduler(2)
			defer scheduler.Stop()
			spillConfig, tracker := newTestChangeRangeSpillConfig(t)
			changes := &ChangeHandler{scheduler: scheduler, maxInMemoryBytes: tc.maxBytes, spillConfig: spillConfig}
			base := &baseHandle{changesHandle: changes}

			for _, makeHandle := range []func() (func(context.Context) error, func() bool, *[]*batch.Batch){
				func() (func(context.Context) error, func() bool, *[]*batch.Batch) {
					h := NewCNObjectHandle(false, []*objectio.ObjectEntry{obj}, fs, base, mp)
					return h.prefetch, h.isEnd, &h.cache
				},
				func() (func(context.Context) error, func() bool, *[]*batch.Batch) {
					h := NewAObjectHandle(context.Background(), base, false,
						types.BuildTS(1, 0), types.BuildTS(200, 0), []*objectio.ObjectEntry{obj}, fs, mp)
					return h.prefetch, h.isEnd, &h.cache
				},
			} {
				prefetch, isEnd, cache := makeHandle()
				readRows, windows := 0, 0
				for !isEnd() {
					require.NoError(t, prefetch(context.Background()))
					for _, bat := range *cache {
						if bat.RowCount() > 1 {
							require.LessOrEqual(t, bat.Allocated(), tc.maxBytes)
						}
						readRows += bat.RowCount()
						windows++
						bat.Clean(mp)
					}
					*cache = nil
				}
				require.Equal(t, tc.rows, readRows)
				require.Greater(t, windows, 2)
				require.Equal(t, baseline, mp.CurrNB())
			}
			if len(tracker.diskReservations) > 0 {
				tracker.requireReleased(t, false)
			}
		})
	}
}

func TestOrderPersistedColumnSeqnumsUsesLogicalColumnOrder(t *testing.T) {
	// ADD COLUMN FIRST/AFTER allocates a new physical seqnum while inserting
	// the column at a different logical position. Persisted readers must use
	// the metadata's logical index, not the physical seqnum.
	columns := []persistedColumnSeqnum{
		{seqnum: 0, idx: 1},
		{seqnum: 1, idx: 2},
		{seqnum: 2, idx: 0},
	}
	require.Equal(t, []uint16{2, 0, 1}, orderPersistedColumnSeqnums(columns))

	// Sparse metadata from a dropped column must not create a hole.
	columns = []persistedColumnSeqnum{
		{seqnum: 0, idx: 1},
		{seqnum: 2, idx: 2},
		{seqnum: 4, idx: 0},
	}
	require.Equal(t, []uint16{4, 0, 2}, orderPersistedColumnSeqnums(columns))
}

func TestPartitionStateRangeRejectsRowOnlyLimitBeforeReadingLegacyWideObject(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const (
		rows         = 120
		payloadBytes = 32 << 10
	)
	obj, rawFS := writeTestWideObjectWithCommitTS(t, mp, rows, payloadBytes)
	metaLoc := obj.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(context.Background(), &metaLoc, false, rawFS)
	require.NoError(t, err)
	payloadExtent := meta.MustGetMeta(objectio.SchemaData).
		GetBlockMeta(0).ColumnMeta(0).Location()
	require.Equal(t, uint8(compress.Lz4), payloadExtent.Alg())
	require.Greater(t, payloadExtent.OriginSize(), uint32(1<<20))

	state := NewPartitionState("", true, 42, false)
	state.dataObjectsNameIndex.Set(*obj)
	fs := newPeakTrackingFileService(rawFS)
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows: 8,
	})
	baseline := mp.CurrNB()
	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, types.TS{}, types.BuildTS(200, 0), false,
		objectio.BlockMaxRows, 0, mp, fs,
	)
	require.Error(t, err)
	require.Nil(t, handle)
	require.Contains(t, err.Error(), "MaxInMemoryBytes")
	require.Zero(t, fs.peak.Load(), "row-only configuration must fail before object decoding")
	require.Zero(t, fs.current.Load())
	require.Equal(t, baseline, mp.CurrNB())
}

func TestPersistedLegacyWideObjectWindowsBoundAAndCNOutput(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const (
		rows         = 120
		payloadBytes = 32 << 10
		maxBytes     = 1 << 20
	)
	obj, rawFS := writeTestWideObjectWithCommitTS(t, mp, rows, payloadBytes)
	fs := newPeakTrackingFileService(rawFS)
	metaLoc := obj.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(context.Background(), &metaLoc, false, fs)
	require.NoError(t, err)
	payloadExtent := meta.MustGetMeta(objectio.SchemaData).
		GetBlockMeta(0).ColumnMeta(0).Location()
	require.Equal(t, uint8(compress.Lz4), payloadExtent.Alg())
	require.Greater(t, payloadExtent.OriginSize(), uint32(maxBytes))

	baseline := mp.CurrNB()
	scheduler := tasks.NewParallelJobScheduler(2)
	defer scheduler.Stop()
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	changes := &ChangeHandler{
		scheduler: scheduler, maxInMemoryBytes: maxBytes, spillConfig: spillConfig,
	}
	base := &baseHandle{changesHandle: changes}
	drain := func(prefetch func(context.Context) error, isEnd func() bool, cache *[]*batch.Batch) {
		readRows, peak := 0, 0
		for !isEnd() {
			require.NoError(t, prefetch(context.Background()))
			for _, bat := range *cache {
				readRows += bat.RowCount()
				peak = max(peak, bat.Allocated())
				bat.Clean(mp)
			}
			*cache = nil
		}
		require.Equal(t, rows, readRows)
		require.LessOrEqual(t, peak, maxBytes/2)
		require.Equal(t, baseline, mp.CurrNB())
	}

	cn := NewCNObjectHandle(false, []*objectio.ObjectEntry{obj}, fs, base, mp)
	drain(cn.prefetch, cn.isEnd, &cn.cache)
	cn.prepared, cn.blks, cn.TSs = nil, nil, nil
	aobj := NewAObjectHandle(context.Background(), base, false,
		types.BuildTS(1, 0), types.BuildTS(200, 0), []*objectio.ObjectEntry{obj}, fs, mp)
	drain(aobj.prefetch, aobj.isEnd, &aobj.cache)
	aobj.blks = nil
	require.Less(t, fs.peak.Load(), int64(2<<20))
	require.Zero(t, fs.current.Load())
	spillTracker.requireReleased(t, true)
}

func TestPersistedZeroRowWindowReleased(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	obj, fs := writeTestWideObjectWithCommitTS(t, mp, 32, 1024)
	scheduler := tasks.NewParallelJobScheduler(1)
	defer scheduler.Stop()
	changes := &ChangeHandler{scheduler: scheduler, maxInMemoryRows: 8}
	base := &baseHandle{changesHandle: changes}
	aobj := NewAObjectHandle(context.Background(), base, false,
		types.BuildTS(1000, 0), types.BuildTS(2000, 0), []*objectio.ObjectEntry{obj}, fs, mp)
	baseline := mp.CurrNB()
	require.NoError(t, aobj.getNextAObject(context.Background()))
	require.Nil(t, aobj.currentBatch)
	require.Zero(t, aobj.batchLength)
	require.Equal(t, baseline, mp.CurrNB())
	aobj.Close()
}

func TestEmptyStartPersistedLegacyWideRangeStaysBounded(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const (
		rows         = 120
		payloadBytes = 32 << 10
		maxBytes     = 1 << 20
	)
	obj, rawFS := writeTestWideObjectWithCommitTS(t, mp, rows, payloadBytes)
	fs := newPeakTrackingFileService(rawFS)
	metaLoc := obj.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(context.Background(), &metaLoc, false, fs)
	require.NoError(t, err)
	payloadExtent := meta.MustGetMeta(objectio.SchemaData).
		GetBlockMeta(0).ColumnMeta(0).Location()
	require.Equal(t, uint8(compress.Lz4), payloadExtent.Alg())
	require.Greater(t, payloadExtent.OriginSize(), uint32(maxBytes))

	state := NewPartitionState("", true, 42, false)
	state.UpdateDuration(types.TS{}, types.MaxTs())
	state.dataObjectsNameIndex.Set(*obj)
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows: objectio.BlockMaxRows, MaxInMemoryBytes: maxBytes,
	})
	ctx = engine.WithChangeRangeSpill(ctx, spillConfig)
	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, types.TS{}, types.BuildTS(200, 0), false,
		objectio.BlockMaxRows, 0, mp, fs,
	)
	require.NoError(t, err)

	readRows, peakOutput := 0, 0
	for {
		data, tombstone, _, nextErr := handle.Next(context.Background(), mp)
		require.NoError(t, nextErr)
		require.Nil(t, tombstone)
		if data == nil {
			break
		}
		readRows += data.RowCount()
		peakOutput = max(peakOutput, data.Allocated())
		data.Clean(mp)
	}
	require.Equal(t, rows, readRows)
	require.LessOrEqual(t, peakOutput, maxBytes)
	require.Less(t, fs.peak.Load(), int64(2<<20),
		"empty-start legacy reads must not decode the complete persisted column")
	require.NoError(t, handle.Close())
	require.Zero(t, fs.current.Load())
	require.Zero(t, mp.CurrNB())
	spillTracker.requireReleased(t, true)
}

func TestCNObjectHandleCleansSourceAfterCopy(t *testing.T) {
	sourceMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(sourceMP)
	outputMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(outputMP)

	source := batch.NewWithSize(1)
	source.Attrs = []string{"id"}
	source.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	for i := 0; i < 200_000; i++ {
		require.NoError(t, vector.AppendFixed(source.Vecs[0], int64(i), false, sourceMP))
	}
	source.SetRowCount(200_000)
	h := &CNObjectHandle{
		mp:    sourceMP,
		base:  &baseHandle{changesHandle: &ChangeHandler{}},
		cache: []*batch.Batch{source},
		TSs:   []types.TS{types.BuildTS(2, 1)},
	}

	var out *batch.Batch
	err := h.Next(context.Background(), &out, outputMP)
	require.NoError(t, err)
	require.Empty(t, h.cache)
	require.Zero(t, sourceMP.CurrNB(), "the dequeued CN source batch must always be released")
	require.Equal(t, 200_000, out.RowCount())
	if out != nil {
		out.Clean(outputMP)
	}
	require.Zero(t, outputMP.CurrNB())
}

func TestBoundedRangeSmallPollNeedsNoSpill(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state, src, start, end := newPartitionStateRangeRows(t, mp, 1, true)
	defer src.Clean(mp)
	for _, maxRows := range []int{0, 1} {
		t.Run(fmt.Sprintf("row-limit-%d", maxRows), func(t *testing.T) {
			// No spill service is configured, including for a row exactly at the limit.
			ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
				MaxInMemoryRows: maxRows, MaxInMemoryBytes: 64 << 20,
			})
			h, err := NewChangesHandlerWithPartitionStateRange(ctx, state, start, end, false, 1, 0, mp, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, h.Close()) }()
			data, tombstone, _, err := h.Next(ctx, mp)
			require.NoError(t, err)
			require.Nil(t, tombstone)
			require.Equal(t, []int64{0}, vector.MustFixedColWithTypeCheck[int64](data.Vecs[0]))
			data.Clean(mp)
			data, tombstone, _, err = h.Next(ctx, mp)
			require.NoError(t, err)
			require.Nil(t, data)
			require.Nil(t, tombstone)
		})
	}

}

func TestBoundedRangeUsesOriginalChangesUntilHistoryExpires(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{MaxInMemoryBytes: 64 << 20})
	spill, _ := newTestChangeRangeSpillConfig(t)
	ctx = engine.WithChangeRangeSpill(ctx, spill)
	// This later compaction output belongs to another object. Its surviving
	// row (key 0) was committed before the incremental window.
	unrelated, fs := writeTestObjectWithCommitTS(t, mp, []types.TS{ts(30)})
	defer fs.Close(ctx)
	unrelated.CreateTime = ts(160)
	state := NewPartitionState("", false, 42, false)
	state.UpdateDuration(types.TS{}, types.MaxTs())
	write := func(w *ioutil.BlockWriter, bat *batch.Batch, create int64) objectio.ObjectEntry {
		defer bat.Clean(mp)
		_, err := w.WriteBatch(bat)
		require.NoError(t, err)
		blocks, _, err := w.Sync(ctx)
		require.NoError(t, err)
		stats := w.GetObjectStats(objectio.WithCNCreated())
		require.NoError(t, objectio.SetObjectStatsBlkCnt(&stats, uint32(len(blocks))))
		return objectio.ObjectEntry{ObjectStats: stats, CreateTime: ts(create)}
	}
	data := batch.NewWithSize(1)
	data.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(data.Vecs[0], int32(7), false, mp))
	data.SetRowCount(1)
	insert := write(ioutil.ConstructWriter(0, []uint16{0}, -1, false, false, fs), data, 100)
	tomb := batch.NewWithSize(2)
	tomb.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	tomb.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	row := types.NewRowIDWithObjectIDBlkNumAndRowID(*insert.ObjectName().ObjectId(), 0, 0)
	require.NoError(t, vector.AppendFixed(tomb.Vecs[0], row, false, mp))
	require.NoError(t, vector.AppendFixed(tomb.Vecs[1], int32(7), false, mp))
	tomb.SetRowCount(1)
	del := write(ioutil.ConstructTombstoneWriter(objectio.HiddenColumnSelection_None, fs), tomb, 120)
	require.NoError(t, state.handleDataObjectEntry(ctx, fs, insert))
	require.NoError(t, state.handleTombstoneObjectEntry(ctx, fs, del))
	check := func(t *testing.T, from, to int64, wantInserts, wantDeletes []int32) {
		t.Helper()
		h, err := NewChangesHandlerWithPartitionStateRange(ctx, state, ts(from), ts(to), false, 10, 0, mp, fs)
		require.NoError(t, err)
		defer func() { require.NoError(t, h.Close()) }()
		var inserted, deleted []int32
		for {
			data, tomb, _, err := h.Next(ctx, mp)
			require.NoError(t, err)
			if data == nil && tomb == nil {
				break
			}
			if data != nil {
				inserted = append(inserted, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0])...)
				data.Clean(mp)
			}
			if tomb != nil {
				deleted = append(deleted, vector.MustFixedColWithTypeCheck[int32](tomb.Vecs[0])...)
				tomb.Clean(mp)
			}
		}
		require.Equal(t, wantInserts, inserted)
		require.Equal(t, wantDeletes, deleted)
	}
	check(t, 50, 110, []int32{7}, nil)
	check(t, 110, 125, nil, []int32{7})
	insert.DeleteTime = ts(150)
	require.NoError(t, state.handleDataObjectEntry(ctx, fs, insert))
	require.NoError(t, state.handleDataObjectEntry(ctx, fs, *unrelated))
	t.Run("retired source still contains the original changes", func(t *testing.T) {
		check(t, 50, 200, nil, nil)
		check(t, 110, 200, nil, []int32{7})
	})
	t.Run("missing original has no inferred successor", func(t *testing.T) {
		require.NoError(t, fs.Delete(ctx, insert.ObjectName().String()))
		h, err := NewChangesHandlerWithPartitionStateRange(ctx, state, ts(50), ts(200), false, 10, 0, mp, fs)
		if h != nil {
			defer h.Close()
		}
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
		require.Nil(t, h)
	})
	del.DeleteTime = ts(150)
	require.NoError(t, state.handleTombstoneObjectEntry(ctx, fs, del))
	state.truncate([2]uint64{1, 42}, ts(170))
	require.Equal(t, 0, state.tombstoneObjectsNameIndex.Len())
	t.Run("expired history cannot advance the watermark", func(t *testing.T) {
		for _, window := range [][2]int64{{110, 200}, {0, 140}} {
			h, err := NewChangesHandlerWithPartitionStateRange(ctx, state, ts(window[0]), ts(window[1]), false, 10, 0, mp, fs)
			if h != nil {
				defer h.Close()
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrStaleRead), "%v", err)
			require.Nil(t, h)
		}
	})
	check(t, 0, 200, []int32{0}, nil)
	require.Zero(t, mp.CurrNB())
}

func TestPartitionStateRangeSpillsSingleCommitLargerThanMemoryLimit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const rows = 20
	state, src, start, end := newPartitionStateRangeRows(t, mp, rows, true)
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows:  8,
		MaxInMemoryBytes: 64 << 20,
	})
	ctx = engine.WithChangeRangeSpill(ctx, spillConfig)

	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.NoError(t, err)
	require.Equal(t, 8, handle.maxInMemoryRows)
	require.True(t, handle.spillConfig.Enabled())
	require.Equal(t, rows, handle.netEffectData.Rows())
	require.IsType(t, &spilledBatchHandle{}, handle.netEffectData)

	readRows := 0
	for {
		data, tombstone, _, nextErr := handle.Next(context.Background(), mp)
		require.NoError(t, nextErr)
		require.Nil(t, tombstone)
		if data == nil {
			break
		}
		commitTSs := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[len(data.Vecs)-1])
		for _, commitTS := range commitTSs {
			require.Equal(t, end, commitTS)
		}
		readRows += data.RowCount()
		data.Clean(mp)
	}
	require.Equal(t, rows, readRows, "a commit larger than the memory threshold must remain resumable")
	require.NoError(t, handle.Close())
	src.Clean(mp)
	require.Zero(t, mp.CurrNB())
	spillTracker.requireReleased(t, true)
}

func TestPartitionStateRangeReleasesSpillOnDiskQuotaError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state, src, start, end := newPartitionStateRangeRows(t, mp, 20, true)
	defer src.Clean(mp)
	config, tracker := newTestChangeRangeSpillConfig(t)
	quotaErr := moerr.NewInternalErrorNoCtx("change range spill disk quota exhausted")
	config.ReserveDisk = func(size uint64) (engine.ChangeRangeGrowingSpillReservation, error) {
		reservation := &testChangeRangeSpillReservation{grown: size, growErr: quotaErr}
		tracker.diskReservations = append(tracker.diskReservations, reservation)
		return reservation, nil
	}
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows: 8, MaxInMemoryBytes: 64 << 20,
	})
	ctx = engine.WithChangeRangeSpill(ctx, config)
	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.Nil(t, handle)
	require.Equal(t, quotaErr, err)
	require.NotEmpty(t, tracker.diskReservations)
	require.Equal(t, len(tracker.diskReservations), len(tracker.fileReservations))
	for _, reservation := range tracker.diskReservations {
		require.True(t, reservation.released)
	}
	for _, reservation := range tracker.fileReservations {
		require.True(t, reservation.released)
	}

	// A failed attempt must not consume the fixed window or retain spill state.
	retryConfig, retryTracker := newTestChangeRangeSpillConfig(t)
	retryCtx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows: 8, MaxInMemoryBytes: 64 << 20,
	})
	retryCtx = engine.WithChangeRangeSpill(retryCtx, retryConfig)
	retry, err := NewChangesHandlerWithPartitionStateRange(
		retryCtx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.NoError(t, err)
	readRows := 0
	for {
		data, tombstone, _, nextErr := retry.Next(context.Background(), mp)
		require.NoError(t, nextErr)
		require.Nil(t, tombstone)
		if data == nil {
			break
		}
		readRows += data.RowCount()
		data.Clean(mp)
	}
	require.Equal(t, 20, readRows)
	require.NoError(t, retry.Close())
	retryTracker.requireReleased(t, true)
}

func TestPartitionStateRangeReleasesEarlierSpillOnLaterReservationError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state, src, start, end := newPartitionStateRangeRows(t, mp, 20, true)
	defer src.Clean(mp)
	// The constructor builds the tombstone base handle first. Make it own a
	// completed spill before the data base handle hits the injected failure.
	var tombstoneBlock types.Blockid
	tombstoneBlock[0] = 1
	for row := 0; row < 3; row++ {
		offset := uint32(row)
		rowID := types.NewRowid(&tombstoneBlock, offset)
		require.NoError(t, vector.AppendFixed(src.Vecs[0], rowID, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[1], start, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[2], int64(20+row), false, mp))
		state.rows.Set(&RowEntry{
			BlockID: tombstoneBlock, RowID: rowID, Offset: int64(20 + row),
			Time: start, ID: int64(20 + row), Batch: src, Deleted: true,
		})
	}
	src.SetRowCount(23)
	baseline := mp.CurrNB()
	reserveErr := moerr.NewInternalErrorNoCtx("later change range spill reservation failed")
	// Measure this input's reservations and fail each allocation in turn.
	total := 0
	for failAt := 0; failAt <= total; failAt++ {
		t.Run(fmt.Sprintf("reservation-%d", failAt), func(t *testing.T) {
			config, tracker := newTestChangeRangeSpillConfig(t)
			reserveFiles := config.ReserveFiles
			fileFactory := config.FileFactory
			var files []*os.File
			config.FileFactory = func(ctx context.Context, name string) (*os.File, error) {
				file, err := fileFactory(ctx, name)
				if file != nil {
					files = append(files, file)
				}
				return file, err
			}
			reservations := 0
			config.ReserveFiles = func(size uint64) (engine.ChangeRangeSpillReservation, error) {
				reservations++
				if reservations == failAt {
					return nil, reserveErr
				}
				return reserveFiles(size)
			}
			ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
				MaxInMemoryRows: 8, MaxInMemoryBytes: 64 << 20,
			})
			ctx = engine.WithChangeRangeSpill(ctx, config)
			handle, err := NewChangesHandlerWithPartitionStateRange(
				ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
			)
			if failAt == 0 {
				require.NoError(t, err)
				total = reservations
				require.Greater(t, total, 2)
				require.NotNil(t, handle)
				require.NoError(t, handle.Close())
			} else {
				require.Nil(t, handle)
				require.ErrorIs(t, err, reserveErr)
				require.Equal(t, failAt, reservations)
			}
			require.Len(t, files, len(tracker.fileReservations))
			for _, file := range files {
				_, err := file.Stat()
				require.ErrorIs(t, err, os.ErrClosed)
			}
			for _, reservation := range tracker.diskReservations {
				require.True(t, reservation.released)
			}
			for _, reservation := range tracker.fileReservations {
				require.True(t, reservation.released)
			}
			require.Equal(t, baseline, mp.CurrNB())
		})
	}
}

func TestPartitionStateRangeReleasesSpillOnCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state, src, start, end := newPartitionStateRangeRows(t, mp, 20, true)
	defer src.Clean(mp)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	config, tracker := newTestChangeRangeSpillConfig(t)
	config.ReserveDisk = func(size uint64) (engine.ChangeRangeGrowingSpillReservation, error) {
		reservation := &testChangeRangeSpillReservation{grown: size}
		tracker.diskReservations = append(tracker.diskReservations, reservation)
		cancel()
		return reservation, nil
	}
	ctx = engine.WithChangeRangeLimit(ctx, engine.ChangeRangeLimit{
		MaxInMemoryRows: 8, MaxInMemoryBytes: 64 << 20,
	})
	ctx = engine.WithChangeRangeSpill(ctx, config)
	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.Nil(t, handle)
	require.ErrorIs(t, err, context.Canceled)
	require.NotEmpty(t, tracker.diskReservations)
	require.Equal(t, len(tracker.diskReservations), len(tracker.fileReservations))
	for _, reservation := range tracker.diskReservations {
		require.True(t, reservation.released)
	}
	for _, reservation := range tracker.fileReservations {
		require.True(t, reservation.released)
	}
}

func TestAObjectHandleSkipsEmptyPrefetchTargets(t *testing.T) {
	handle := &AObjectHandle{objects: []*objectio.ObjectEntry{nil, {}}}
	obj, block, ok, err := handle.nextPrefetchTarget(context.Background(), nil)
	require.NoError(t, err)
	require.Nil(t, obj)
	require.Zero(t, block)
	require.False(t, ok)
	require.Equal(t, len(handle.objects), handle.objectOffsetCursor)
}

func TestPartitionStateRangeSpillReadHonorsByteLimit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const (
		rows       = 24
		payloadLen = 8 << 10
		maxBytes   = 32 << 10
	)
	state, src, start, end := newPartitionStateRangeWideRows(t, mp, rows, payloadLen)
	baseline := mp.CurrNB()
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows:  1 << 20,
		MaxInMemoryBytes: maxBytes,
	})
	ctx = engine.WithChangeRangeSpill(ctx, spillConfig)

	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.NoError(t, err)
	require.IsType(t, &spilledBatchHandle{}, handle.netEffectData)

	readRows, peakOutputBytes, peakExtraMPool := 0, 0, mp.CurrNB()-baseline
	for {
		data, tombstone, _, nextErr := handle.Next(context.Background(), mp)
		require.NoError(t, nextErr)
		require.Nil(t, tombstone)
		if data == nil {
			break
		}
		readRows += data.RowCount()
		peakOutputBytes = max(peakOutputBytes, data.Allocated())
		peakExtraMPool = max(peakExtraMPool, mp.CurrNB()-baseline)
		data.Clean(mp)
	}
	require.Equal(t, rows, readRows)
	require.Less(t, peakOutputBytes, maxBytes*2,
		"spill replay may exceed the byte limit by at most one wide row allocation")
	require.Less(t, peakExtraMPool, int64(maxBytes*8),
		"retained replay memory must stay proportional to the configured batch limit")
	require.NoError(t, handle.Close())
	src.Clean(mp)
	require.Zero(t, mp.CurrNB())
	spillTracker.requireReleased(t, true)
}

func TestPartitionStateRangeSpillPreservesCrossChunkNetEffect(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const rows = int(objectio.BlockMaxRows) + 1
	state, src, start, _ := newPartitionStateRangeRows(t, mp, rows, true)
	end := types.BuildTS(2, 2)
	rowID := vector.GetFixedAtNoTypeCheck[types.Rowid](src.Vecs[0], 1)
	state.rows.Set(&RowEntry{
		BlockID: rowID.CloneBlockID(), RowID: rowID, Time: end,
		ID: int64(rows + 1), Deleted: true, Batch: src, Offset: 1,
	})

	collectPKOne := func(ctx context.Context) (inserts, deletes int) {
		handle, err := NewChangesHandlerWithPartitionStateRange(
			ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, handle.Close()) }()
		for {
			data, tombstone, _, nextErr := handle.Next(context.Background(), mp)
			require.NoError(t, nextErr)
			if data == nil && tombstone == nil {
				break
			}
			if data != nil {
				for _, pk := range vector.MustFixedColWithTypeCheck[int64](data.Vecs[0]) {
					if pk == 1 {
						inserts++
					}
				}
				data.Clean(mp)
			}
			if tombstone != nil {
				for _, pk := range vector.MustFixedColWithTypeCheck[int64](tombstone.Vecs[0]) {
					if pk == 1 {
						deletes++
					}
				}
				tombstone.Clean(mp)
			}
		}
		return
	}

	wantInserts, wantDeletes := collectPKOne(context.Background())
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows: 4 * int(objectio.BlockMaxRows), MaxInMemoryBytes: 64 << 20,
	})
	ctx = engine.WithChangeRangeSpill(ctx, spillConfig)
	gotInserts, gotDeletes := collectPKOne(ctx)
	require.Equal(t, 0, wantInserts)
	require.Equal(t, 0, wantDeletes)
	require.Equal(t, wantInserts, gotInserts)
	require.Equal(t, wantDeletes, gotDeletes)
	src.Clean(mp)
	require.Zero(t, mp.CurrNB())
	spillTracker.requireReleased(t, true)
}

func TestNewBaseHandlerReleasesSpillWhenObjectResolutionFails(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state, src, start, end := newPartitionStateRangeRows(t, mp, 20, true)
	missing := makeTestObjectEntry(t, 1, true, false, end)
	state.dataObjectsNameIndex.Set(*missing)
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	changes := &ChangeHandler{
		start: start, end: end, mp: mp,
		fs:                       &stubStatFileFS{existing: map[string]struct{}{}},
		enableDeleteChainResolve: true,
		maxInMemoryRows:          8,
		maxInMemoryBytes:         64 << 20,
		spillConfig:              spillConfig,
	}

	handle, err := NewBaseHandler(
		state, changes, start, end, mp, false, changes.fs, context.Background(),
	)
	require.Nil(t, handle)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	spillTracker.requireReleased(t, true)
	src.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func TestSpilledBatchHandleNextHonorsOutputLimit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state, src, start, end := newPartitionStateRangeRows(t, mp, 12, true)
	spillConfig, spillTracker := newTestChangeRangeSpillConfig(t)
	ctx := engine.WithChangeRangeLimit(context.Background(), engine.ChangeRangeLimit{
		MaxInMemoryRows: 8, MaxInMemoryBytes: 64 << 20,
	})
	ctx = engine.WithChangeRangeSpill(ctx, spillConfig)
	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.NoError(t, err)
	spilled := handle.netEffectData.(*spilledBatchHandle)
	require.False(t, spilled.IsEmpty())
	require.Equal(t, 12, spilled.Rows())
	require.Equal(t, end, spilled.NextTS())

	readRows := 0
	var data *batch.Batch
	for {
		nextErr := spilled.Next(&data, mp)
		if moerr.IsMoErrCode(nextErr, moerr.OkExpectedEOF) {
			if data != nil {
				readRows += data.RowCount()
				data.Clean(mp)
			}
			break
		}
		if moerr.IsMoErrCode(nextErr, moerr.OkExpectedEOB) {
			readRows += data.RowCount()
			data.Clean(mp)
			data = nil
			continue
		}
		require.NoError(t, nextErr)
	}
	require.Equal(t, 12, readRows)
	require.NoError(t, handle.Close())
	src.Clean(mp)
	require.Zero(t, mp.CurrNB())
	spillTracker.requireReleased(t, true)
}

func TestChangeRangeSpillRejectsMissingResources(t *testing.T) {
	ctx := context.Background()
	_, err := newRangeSpillFile(ctx, engine.ChangeRangeSpillConfig{})
	require.EqualError(t, err, "internal error: change range spill is unavailable")

	config := engine.ChangeRangeSpillConfig{
		FileFactory: func(context.Context, string) (*os.File, error) { return nil, nil },
		ReserveDisk: func(uint64) (engine.ChangeRangeGrowingSpillReservation, error) {
			return &testChangeRangeSpillReservation{}, nil
		},
		ReserveFiles: func(uint64) (engine.ChangeRangeSpillReservation, error) { return nil, nil },
	}
	_, err = newRangeSpillFile(ctx, config)
	require.EqualError(t, err, "internal error: change range spill file reservation is nil")

	fileReservation := &testChangeRangeSpillReservation{}
	config.ReserveFiles = func(uint64) (engine.ChangeRangeSpillReservation, error) {
		return fileReservation, nil
	}
	config.ReserveDisk = func(uint64) (engine.ChangeRangeGrowingSpillReservation, error) {
		return nil, nil
	}
	_, err = newRangeSpillFile(ctx, config)
	require.EqualError(t, err, "internal error: change range spill disk reservation is nil")
	require.True(t, fileReservation.released)

	fileReservation = &testChangeRangeSpillReservation{}
	diskReservation := &testChangeRangeSpillReservation{}
	config.ReserveFiles = func(uint64) (engine.ChangeRangeSpillReservation, error) {
		return fileReservation, nil
	}
	config.ReserveDisk = func(uint64) (engine.ChangeRangeGrowingSpillReservation, error) {
		return diskReservation, nil
	}
	_, err = newRangeSpillFile(ctx, config)
	require.EqualError(t, err, "internal error: change range spill file is nil")
	require.True(t, fileReservation.released)
	require.True(t, diskReservation.released)

	_, err = newSpilledBatchHandle(nil, 0, 0, 0, nil)
	require.EqualError(t, err, "internal error: empty change range spill")
}

func TestRangeSpillMergeOrdersThreeRunsAcrossRecords(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	config, tracker := newTestChangeRangeSpillConfig(t)
	ctx := context.Background()

	for _, tc := range []struct {
		name, ordering string
		keys           [][]int64
		times          [][]int64
		wantKeys       []int64
	}{
		{"primary key", "pk", [][]int64{{1, 3}, {2, 4}, {1, 5}}, [][]int64{{2, 3}, {4, 6}, {5, 1}}, []int64{1, 1, 2, 3, 4, 5}},
		{"timestamp", "ts", [][]int64{{1, 3}, {2, 4}, {5, 1}}, [][]int64{{2, 3}, {4, 6}, {1, 5}}, []int64{5, 1, 3, 2, 1, 4}},
	} {
		for _, chunkRows := range []int{1, 8} {
			t.Run(fmt.Sprintf("%s/rows-%d", tc.name, chunkRows), func(t *testing.T) {
				input, err := newRangeSpillFile(ctx, config)
				require.NoError(t, err)
				defer input.Close()
				for run := range tc.keys {
					bat := batch.NewWithSize(2)
					bat.SetAttributes([]string{"pk", objectio.DefaultCommitTS_Attr})
					// Replay and persisted runs can differ in logical type metadata.
					keyType := types.T_int64.ToType()
					if chunkRows > 1 {
						keyType.Width = int32(run + 1)
					}
					bat.Vecs[0] = vector.NewVec(keyType)
					bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
					for row, key := range tc.keys[run] {
						require.NoError(t, vector.AppendFixed(bat.Vecs[0], key, false, mp))
						require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(tc.times[run][row], 0), false, mp))
					}
					bat.SetRowCount(len(tc.keys[run]))
					appendErr := input.Append(bat)
					bat.Clean(mp)
					require.NoError(t, appendErr)
				}
				runs := []rangeSpillRun{{0, 1}, {1, 2}, {2, 3}}
				var merged *rangeSpillFile
				if tc.ordering == "pk" {
					merged, _, err = mergeRangeSpillRunsByPrimaryKey(ctx, input, runs, config, 0, mp, chunkRows, 0)
				} else {
					merged, _, err = mergeRangeSpillRuns(ctx, input, runs, config, mp, chunkRows, 0)
				}
				require.NoError(t, err)
				defer merged.Close()
				var gotKeys, gotTimes []int64
				for record := range merged.records {
					bat, readErr := merged.Read(record, mp)
					require.NoError(t, readErr)
					for row, key := range vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]) {
						gotKeys = append(gotKeys, key)
						gotTimes = append(gotTimes, vector.GetFixedAtNoTypeCheck[types.TS](bat.Vecs[1], row).Physical())
					}
					bat.Clean(mp)
				}
				require.Equal(t, tc.wantKeys, gotKeys)
				if tc.ordering == "ts" {
					require.Equal(t, []int64{1, 2, 3, 4, 5, 6}, gotTimes)
				} else {
					require.Equal(t, []int64{2, 5, 4, 3, 6, 1}, gotTimes)
				}
			})
		}
	}
	require.Zero(t, mp.CurrNB())
	tracker.requireReleased(t, true)
}

type testChangeRangeSpillReservation struct {
	grown    uint64
	released bool
	growErr  error
}

type testChangeRangeSpillTracker struct {
	diskReservations []*testChangeRangeSpillReservation
	fileReservations []*testChangeRangeSpillReservation
}

func newTestChangeRangeSpillConfig(
	t *testing.T,
) (engine.ChangeRangeSpillConfig, *testChangeRangeSpillTracker) {
	t.Helper()
	spillDir := t.TempDir()
	tracker := &testChangeRangeSpillTracker{}
	return engine.ChangeRangeSpillConfig{
		FileFactory: func(_ context.Context, _ string) (*os.File, error) {
			file, err := os.CreateTemp(spillDir, "change-range-*")
			if err != nil {
				return nil, err
			}
			if err = os.Remove(file.Name()); err != nil {
				_ = file.Close()
				return nil, err
			}
			return file, nil
		},
		ReserveDisk: func(size uint64) (engine.ChangeRangeGrowingSpillReservation, error) {
			reservation := &testChangeRangeSpillReservation{grown: size}
			tracker.diskReservations = append(tracker.diskReservations, reservation)
			return reservation, nil
		},
		ReserveFiles: func(uint64) (engine.ChangeRangeSpillReservation, error) {
			reservation := &testChangeRangeSpillReservation{}
			tracker.fileReservations = append(tracker.fileReservations, reservation)
			return reservation, nil
		},
	}, tracker
}

func (tracker *testChangeRangeSpillTracker) requireReleased(t *testing.T, requireMultiple bool) {
	t.Helper()
	if requireMultiple {
		require.Greater(t, len(tracker.diskReservations), 1,
			"multi-run input must exercise merge spilling")
	}
	require.NotEmpty(t, tracker.diskReservations)
	require.Equal(t, len(tracker.diskReservations), len(tracker.fileReservations))
	for _, reservation := range tracker.diskReservations {
		require.True(t, reservation.released)
		require.Positive(t, reservation.grown)
	}
	for _, reservation := range tracker.fileReservations {
		require.True(t, reservation.released)
	}
}

func (r *testChangeRangeSpillReservation) Grow(size uint64) error {
	if r.growErr != nil {
		return r.growErr
	}
	r.grown += size
	return nil
}

func (r *testChangeRangeSpillReservation) Release() bool {
	if r.released {
		return false
	}
	r.released = true
	return true
}

func TestDataBranchVisibleStateRangeExceedingTableChangesCapIsUnbounded(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const previousGenericCap = int(objectio.BlockMaxRows) * 4
	state, src, start, end := newPartitionStateRangeRows(t, mp, previousGenericCap+1, false)
	ctx := engine.WithSnapshotReadPolicy(context.Background(), engine.SnapshotReadPolicyVisibleState)

	handle, err := NewChangesHandlerWithPartitionStateRange(
		ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.NoError(t, err)
	require.Zero(t, handle.maxInMemoryRows)
	require.Zero(t, handle.maxInMemoryBytes)
	require.Equal(t, previousGenericCap+1, handle.dataHandle.inMemoryHandle.Rows())
	require.NoError(t, handle.Close())
	src.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func TestNewChangesHandlerPreservesAllVersionsPolicy(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state := NewPartitionState("", true, 42, false)
	state.start = types.TS{}
	ctx := engine.WithCollectChangesPreserveAllVersions(context.Background())

	handle, err := NewChangesHandler(
		ctx,
		state,
		types.TS{},
		types.BuildTS(10, 0),
		false,
		objectio.BlockMaxRows,
		0,
		mp,
		nil,
	)
	require.NoError(t, err)
	require.True(t, handle.preserveAllVersions)
	require.NoError(t, handle.Close())

	bounded := engine.WithChangeRangeLimit(ctx, engine.ChangeRangeLimit{MaxInMemoryBytes: 1 << 20})
	handle, err = NewChangesHandlerWithPartitionStateRange(
		bounded, state, types.BuildTS(1, 0), types.BuildTS(10, 0), false, objectio.BlockMaxRows, 0, mp, nil,
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.Nil(t, handle)
	require.Zero(t, mp.CurrNB())
}

func TestChangeHandlerPreservesHistoryThroughNext(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	state, src, start, _ := newPartitionStateRangeRows(t, mp, 2, true)
	end := types.BuildTS(2, 2)
	rowID := vector.GetFixedAtNoTypeCheck[types.Rowid](src.Vecs[0], 1)
	state.rows.Set(&RowEntry{
		BlockID: rowID.CloneBlockID(), RowID: rowID, Time: end,
		ID: 3, Deleted: true, Batch: src, Offset: 1,
	})

	collectPKOne := func(ctx context.Context) (inserts, deletes int) {
		handle, err := NewChangesHandlerWithPartitionStateRange(
			ctx, state, start, end, false, objectio.BlockMaxRows, 0, mp, nil,
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, handle.Close()) }()
		for {
			data, tombstone, _, nextErr := handle.Next(context.Background(), mp)
			require.NoError(t, nextErr)
			if data == nil && tombstone == nil {
				break
			}
			if data != nil {
				for _, pk := range vector.MustFixedColWithTypeCheck[int64](data.Vecs[0]) {
					if pk == 1 {
						inserts++
					}
				}
				data.Clean(mp)
			}
			if tombstone != nil {
				for _, pk := range vector.MustFixedColWithTypeCheck[int64](tombstone.Vecs[0]) {
					if pk == 1 {
						deletes++
					}
				}
				tombstone.Clean(mp)
			}
		}
		return
	}

	inserts, deletes := collectPKOne(context.Background())
	require.Zero(t, inserts)
	require.Zero(t, deletes)
	inserts, deletes = collectPKOne(engine.WithCollectChangesPreserveAllVersions(context.Background()))
	require.Equal(t, 1, inserts)
	require.Equal(t, 1, deletes)
	src.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func newPartitionStateRangeRows(
	t *testing.T,
	mp *mpool.MPool,
	rows int,
	sameCommit bool,
) (*PartitionState, *batch.Batch, types.TS, types.TS) {
	t.Helper()
	state := NewPartitionState("", true, 42, false)
	state.UpdateDuration(types.TS{}, types.MaxTs())
	src := batch.NewWithSize(3)
	src.SetAttributes([]string{catalog.Row_ID, objectio.DefaultCommitTS_Attr, "pk"})
	src.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	src.Vecs[1] = vector.NewVec(types.T_TS.ToType())
	src.Vecs[2] = vector.NewVec(types.T_int64.ToType())
	blockID := types.Blockid{}
	for row := 0; row < rows; row++ {
		rowOffset := uint32(row)
		rowID := types.NewRowid(&blockID, rowOffset)
		ts := types.BuildTS(2, rowOffset)
		if sameCommit {
			ts = types.BuildTS(2, 1)
		}
		require.NoError(t, vector.AppendFixed(src.Vecs[0], rowID, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[1], ts, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[2], int64(row), false, mp))
		state.rows.Set(&RowEntry{
			BlockID: blockID,
			RowID:   rowID,
			Offset:  int64(rowOffset),
			Time:    ts,
			ID:      int64(rowOffset),
			Batch:   src,
		})
	}
	src.SetRowCount(rows)
	if sameCommit {
		return state, src, types.BuildTS(2, 1), types.BuildTS(2, 1)
	}
	return state, src, types.BuildTS(2, 0), types.BuildTS(2, uint32(rows-1))
}

func newPartitionStateRangeWideRows(
	t *testing.T,
	mp *mpool.MPool,
	rows, payloadLen int,
) (*PartitionState, *batch.Batch, types.TS, types.TS) {
	t.Helper()
	state := NewPartitionState("", true, 42, false)
	state.UpdateDuration(types.TS{}, types.MaxTs())
	src := batch.NewWithSize(4)
	src.SetAttributes([]string{catalog.Row_ID, objectio.DefaultCommitTS_Attr, "pk", "payload"})
	src.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	src.Vecs[1] = vector.NewVec(types.T_TS.ToType())
	src.Vecs[2] = vector.NewVec(types.T_int64.ToType())
	src.Vecs[3] = vector.NewVec(types.T_varchar.ToType())
	blockID := types.Blockid{}
	commitTS := types.BuildTS(2, 1)
	payload := []byte(strings.Repeat("x", payloadLen))
	for row := 0; row < rows; row++ {
		rowOffset := uint32(row)
		rowID := types.NewRowid(&blockID, rowOffset)
		require.NoError(t, vector.AppendFixed(src.Vecs[0], rowID, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[1], commitTS, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[2], int64(row), false, mp))
		require.NoError(t, vector.AppendBytes(src.Vecs[3], payload, false, mp))
		state.rows.Set(&RowEntry{
			BlockID: blockID, RowID: rowID, Offset: int64(rowOffset),
			Time: commitTS, ID: int64(rowOffset), Batch: src,
		})
	}
	src.SetRowCount(rows)
	return state, src, commitTS, commitTS
}

func TestBatchHandleNext_ReturnsEOBOnSchemaMismatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	src := batch.NewWithSize(1)
	src.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixed(src.Vecs[0], int64(42), false, mp))
	src.SetAttributes([]string{"value"})
	src.SetRowCount(1)

	dst := batch.NewWithSize(1)
	dst.Vecs[0] = vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(dst.Vecs[0], types.BuildTS(1, 0), false, mp))
	dst.SetAttributes([]string{"value"})
	dst.SetRowCount(1)
	defer dst.Clean(mp)

	handle := NewRowHandle(src, mp, &baseHandle{changesHandle: &ChangeHandler{}}, context.Background(), false)
	defer handle.Close()

	err := handle.Next(&dst, mp)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	require.Equal(t, 0, handle.rowOffsetCursor)
}

func TestAObjectHandleNext_ReturnsEOBOnSchemaMismatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	current := batch.NewWithSize(1)
	current.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixed(current.Vecs[0], int64(7), false, mp))
	current.SetAttributes([]string{"value"})
	current.SetRowCount(1)

	dst := batch.NewWithSize(1)
	dst.Vecs[0] = vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(dst.Vecs[0], types.BuildTS(2, 0), false, mp))
	dst.SetAttributes([]string{"value"})
	dst.SetRowCount(1)
	defer dst.Clean(mp)

	handle := &AObjectHandle{
		currentBatch: current,
		batchLength:  1,
		mp:           mp,
		p:            &baseHandle{changesHandle: &ChangeHandler{}},
	}
	defer current.Clean(mp)

	err := handle.Next(context.Background(), &dst, mp)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	require.Equal(t, 0, handle.rowOffsetCursor)
	require.NotNil(t, handle.currentBatch)
}

func TestCNObjectHandleNextRetainsSourceOnSchemaBoundary(t *testing.T) {
	sourceMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(sourceMP)
	outputMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(outputMP)
	source := batch.NewWithSize(1)
	source.Attrs = []string{"value"}
	source.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixed(source.Vecs[0], int64(42), false, sourceMP))
	source.SetRowCount(1)
	h := &CNObjectHandle{
		mp: sourceMP, base: &baseHandle{changesHandle: &ChangeHandler{}},
		cache: []*batch.Batch{source}, prepared: []bool{false},
		TSs: []types.TS{types.BuildTS(2, 1)},
	}
	dst := batch.NewWithSize(1)
	dst.Attrs = []string{"other"}
	dst.Vecs[0] = vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(dst.Vecs[0], types.BuildTS(1, 0), false, outputMP))
	dst.SetRowCount(1)
	err := h.Next(context.Background(), &dst, outputMP)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	require.Len(t, h.cache, 1)
	require.True(t, h.prepared[0])
	require.Equal(t, 1, h.cache[0].RowCount())
	dst.Clean(outputMP)
	dst = nil
	require.NoError(t, h.Next(context.Background(), &dst, outputMP))
	require.Equal(t, 1, dst.RowCount())
	require.Equal(t, int64(42), vector.GetFixedAtNoTypeCheck[int64](dst.Vecs[0], 0))
	require.Empty(t, h.cache)
	require.Empty(t, h.prepared)
	require.Zero(t, sourceMP.CurrNB())
	dst.Clean(outputMP)
	require.Zero(t, outputMP.CurrNB())
}

func TestCNObjectHandleCloseReleasesRetainedSchemaBoundarySource(t *testing.T) {
	sourceMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(sourceMP)
	outputMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(outputMP)

	source := batch.NewWithSize(1)
	source.Attrs = []string{"value"}
	source.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	source.Vecs[0].SetOffHeap(true)
	for row := 0; row < 4096; row++ {
		require.NoError(t, vector.AppendFixed(source.Vecs[0], int64(row), false, sourceMP))
	}
	require.NotZero(t, sourceMP.CurrNB())
	source.SetRowCount(4096)
	base := &baseHandle{changesHandle: &ChangeHandler{}}
	handle := &CNObjectHandle{
		mp: sourceMP, base: base,
		cache: []*batch.Batch{source}, prepared: []bool{false},
		TSs: []types.TS{types.BuildTS(2, 1)},
	}
	base.cnObjectHandle = handle

	dst := batch.NewWithSize(1)
	dst.Attrs = []string{"other"}
	dst.Vecs[0] = vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(dst.Vecs[0], types.BuildTS(1, 0), false, outputMP))
	dst.SetRowCount(1)
	err := handle.Next(context.Background(), &dst, outputMP)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	require.NotZero(t, sourceMP.CurrNB())
	require.Len(t, handle.cache, 1)

	base.Close()
	require.Zero(t, sourceMP.CurrNB())
	require.Empty(t, handle.cache)
	require.Empty(t, handle.prepared)
	base.Close()
	dst.Clean(outputMP)
	require.Zero(t, outputMP.CurrNB())
}

func TestAObjectHandleCloseReleasesOwnedBatches(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	newOwnedBatch := func(value int64) *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		bat.Vecs[0].SetOffHeap(true)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, mp))
		bat.SetRowCount(1)
		return bat
	}
	base := &baseHandle{changesHandle: &ChangeHandler{}}
	handle := &AObjectHandle{
		mp: mp, currentBatch: newOwnedBatch(1),
		cache: []*batch.Batch{newOwnedBatch(2)}, batchLength: 1, rowOffsetCursor: 1,
	}
	base.aobjHandle = handle
	require.NotZero(t, mp.CurrNB())

	base.Close()
	require.Zero(t, mp.CurrNB())
	require.Nil(t, handle.currentBatch)
	require.Empty(t, handle.cache)
	require.Zero(t, handle.batchLength)
	require.Zero(t, handle.rowOffsetCursor)
	base.Close()
}

func TestUpdateCNTombstoneBatch_IsIdempotent(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	bat := batch.NewWithSize(3)
	rowid := vector.NewVec(types.T_Rowid.ToType())
	require.NoError(t, vector.AppendFixed(rowid, types.Rowid{}, false, mp))
	bat.Vecs[0] = rowid

	pk := vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixed(pk, int64(1), false, mp))
	bat.Vecs[1] = pk

	commitTS := vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(commitTS, types.BuildTS(10, 0), false, mp))
	bat.Vecs[2] = commitTS
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	require.NoError(t, updateCNTombstoneBatch(bat, types.BuildTS(20, 0), nil, false, mp))
	require.NoError(t, updateCNTombstoneBatch(bat, types.BuildTS(30, 0), nil, false, mp))

	require.Equal(t, 2, len(bat.Vecs))
	require.Equal(t, types.T_int64, bat.Vecs[0].GetType().Oid)
	require.Equal(t, types.T_TS, bat.Vecs[1].GetType().Oid)
}

func TestUpdateCNDataBatch_RemoveTSVector(t *testing.T) {
	mp := mpool.MustNewZero()

	// Create a batch with multiple vectors including T_TS type
	bat := batch.NewWithSize(3)

	// Create an int64 vector (non-TS)
	vec1 := vector.NewVec(types.T_int64.ToType())
	vector.AppendFixed(vec1, int64(1), false, mp)
	vector.AppendFixed(vec1, int64(2), false, mp)
	bat.Vecs[0] = vec1

	// Create a T_TS vector (should be removed)
	tsVec1 := vector.NewVec(types.T_TS.ToType())
	vector.AppendFixed(tsVec1, types.BuildTS(1, 0), false, mp)
	vector.AppendFixed(tsVec1, types.BuildTS(2, 0), false, mp)
	bat.Vecs[1] = tsVec1

	// Create another int64 vector (non-TS)
	vec2 := vector.NewVec(types.T_int64.ToType())
	vector.AppendFixed(vec2, int64(3), false, mp)
	vector.AppendFixed(vec2, int64(4), false, mp)
	bat.Vecs[2] = vec2

	bat.SetRowCount(2)

	// Verify initial state: should have 3 vectors
	require.Equal(t, 3, len(bat.Vecs))
	require.Equal(t, types.T_int64, bat.Vecs[0].GetType().Oid)
	require.Equal(t, types.T_TS, bat.Vecs[1].GetType().Oid)
	require.Equal(t, types.T_int64, bat.Vecs[2].GetType().Oid)

	// Call updateCNDataBatch
	newCommitTS := types.BuildTS(100, 0)
	require.NoError(t, updateCNDataBatch(bat, newCommitTS, nil, false, mp))

	// Verify T_TS vector is removed and new commitTS vector is added at the end
	require.Equal(t, 3, len(bat.Vecs))
	require.Equal(t, types.T_int64, bat.Vecs[0].GetType().Oid)
	require.Equal(t, types.T_int64, bat.Vecs[1].GetType().Oid)
	require.Equal(t, types.T_TS, bat.Vecs[2].GetType().Oid)

	// Verify the new commitTS vector has the correct value
	require.True(t, bat.Vecs[2].IsConst())
	tsVal := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[2])[0]
	require.Equal(t, newCommitTS, tsVal)

	bat.Clean(mp)
}

func TestUpdateCNDataBatch_NoTSVector(t *testing.T) {
	mp := mpool.MustNewZero()

	// Create a batch without T_TS vectors
	bat := batch.NewWithSize(2)

	vec1 := vector.NewVec(types.T_int64.ToType())
	vector.AppendFixed(vec1, int64(1), false, mp)
	vector.AppendFixed(vec1, int64(2), false, mp)
	bat.Vecs[0] = vec1

	vec2 := vector.NewVec(types.T_int64.ToType())
	vector.AppendFixed(vec2, int64(3), false, mp)
	vector.AppendFixed(vec2, int64(4), false, mp)
	bat.Vecs[1] = vec2

	bat.SetRowCount(2)

	// Verify initial state: should have 2 vectors
	require.Equal(t, 2, len(bat.Vecs))

	// Call updateCNDataBatch
	newCommitTS := types.BuildTS(100, 0)
	require.NoError(t, updateCNDataBatch(bat, newCommitTS, nil, false, mp))

	// Verify commitTS vector is added at the end
	require.Equal(t, 3, len(bat.Vecs))
	require.Equal(t, types.T_int64, bat.Vecs[0].GetType().Oid)
	require.Equal(t, types.T_int64, bat.Vecs[1].GetType().Oid)
	require.Equal(t, types.T_TS, bat.Vecs[2].GetType().Oid)

	bat.Clean(mp)
}

func TestAppendFromEntryDecimal256(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	typ := types.New(types.T_decimal256, 39, 4)
	src := vector.NewVec(typ)
	dst := vector.NewVec(typ)
	defer src.Free(mp)
	defer dst.Free(mp)

	val, err := types.ParseDecimal256("12345678901234567890123456789012345.6789", typ.Width, typ.Scale)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(src, val, false, mp))
	require.NoError(t, vector.AppendFixed(src, types.Decimal256{}, true, mp))

	appendFromEntry(src, dst, 0, mp)
	appendFromEntry(src, dst, 1, mp)

	require.Equal(t, 2, dst.Length())
	require.Equal(t, val, vector.GetFixedAtNoTypeCheck[types.Decimal256](dst, 0))
	require.False(t, dst.GetNulls().Contains(0))
	require.True(t, dst.GetNulls().Contains(1))
}

func TestAppendFromEntryYear(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	typ := types.T_year.ToType()
	src := vector.NewVec(typ)
	dst := vector.NewVec(typ)
	defer src.Free(mp)
	defer dst.Free(mp)

	val := types.MoYear(2024)
	require.NoError(t, vector.AppendFixed(src, val, false, mp))
	require.NoError(t, vector.AppendFixed(src, types.MoYear(0), true, mp))

	appendFromEntry(src, dst, 0, mp)
	appendFromEntry(src, dst, 1, mp)

	require.Equal(t, 2, dst.Length())
	require.Equal(t, val, vector.GetFixedAtNoTypeCheck[types.MoYear](dst, 0))
	require.False(t, dst.GetNulls().Contains(0))
	require.True(t, dst.GetNulls().Contains(1))
}

func TestAppendFromEntryGeometry(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	for _, typ := range []types.Type{types.T_geometry.ToType(), types.T_geometry32.ToType()} {
		src := vector.NewVec(typ)
		dst := vector.NewVec(typ)
		require.NoError(t, vector.AppendBytes(src, []byte{1, 2, 3}, false, mp))
		require.NoError(t, vector.AppendBytes(src, nil, true, mp))

		appendFromEntry(src, dst, 0, mp)
		appendFromEntry(src, dst, 1, mp)

		require.Equal(t, []byte{1, 2, 3}, dst.GetBytesAt(0))
		require.True(t, dst.GetNulls().Contains(1))
		src.Free(mp)
		dst.Free(mp)
	}
}

func TestUpdateDataBatch_PreservesTrailingColumnsWithoutRowid(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	bat := batch.NewWithSize(4)
	bat.SetAttributes([]string{"id", "created_at", "updated_at", objectio.DefaultCommitTS_Attr})

	idVec := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(idVec, []byte("row-1"), false, mp))
	bat.Vecs[0] = idVec

	createdAt := vector.NewVec(types.New(types.T_datetime, 0, 6))
	createdAtVal, err := types.ParseDatetime("2026-03-12 19:18:00.123456", 6)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(createdAt, createdAtVal, false, mp))
	bat.Vecs[1] = createdAt

	updatedAt := vector.NewVec(types.New(types.T_datetime, 0, 6))
	updatedAtVal, err := types.ParseDatetime("2026-03-12 19:19:00.654321", 6)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(updatedAt, updatedAtVal, false, mp))
	bat.Vecs[2] = updatedAt

	commitTS := vector.NewVec(types.T_TS.ToType())
	tsVal := types.BuildTS(100, 0)
	require.NoError(t, vector.AppendFixed(commitTS, tsVal, false, mp))
	bat.Vecs[3] = commitTS
	bat.SetRowCount(1)

	require.NoError(t, updateDataBatch(bat, types.BuildTS(50, 0), types.BuildTS(150, 0), nil, nil, nil, false, mp))

	require.Equal(t, 4, len(bat.Vecs))
	require.Equal(t, []string{"id", "created_at", "updated_at", objectio.DefaultCommitTS_Attr}, bat.Attrs)
	require.Equal(t, types.T_varchar, bat.Vecs[0].GetType().Oid)
	require.Equal(t, types.T_datetime, bat.Vecs[1].GetType().Oid)
	require.Equal(t, types.T_datetime, bat.Vecs[2].GetType().Oid)
	require.Equal(t, types.T_TS, bat.Vecs[3].GetType().Oid)
	require.Equal(t, updatedAtVal, vector.MustFixedColNoTypeCheck[types.Datetime](bat.Vecs[2])[0])

	bat.Clean(mp)
}

func TestUpdateDataBatch_RetainsSynthesizedRowID(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	bat := batch.NewWithSize(3)
	bat.SetAttributes([]string{"a", "b", objectio.DefaultCommitTS_Attr})

	aVec := vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(aVec, int32(4), false, mp))
	require.NoError(t, vector.AppendFixed(aVec, int32(5), false, mp))
	bat.Vecs[0] = aVec

	bVec := vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(bVec, int32(40), false, mp))
	require.NoError(t, vector.AppendFixed(bVec, int32(50), false, mp))
	bat.Vecs[1] = bVec

	tsVec := vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(100, 0), false, mp))
	require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(200, 0), false, mp))
	bat.Vecs[2] = tsVec
	bat.SetRowCount(2)

	blk := types.Blockid{}
	require.NoError(t, updateDataBatch(bat, types.BuildTS(50, 0), types.BuildTS(150, 0), &blk, nil, nil, true, mp))

	require.Equal(t, 4, len(bat.Vecs))
	require.Equal(t, catalog.Row_ID, bat.Attrs[0])
	require.Equal(t, types.T_Rowid, bat.Vecs[0].GetType().Oid)
	require.Equal(t, 1, bat.Vecs[0].Length())

	rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](bat.Vecs[0])
	require.Equal(t, types.NewRowid(&blk, 0), rowIDs[0])

	bat.Clean(mp)
}

func TestUpdatePersistedDataBatch_RetainsLeadingRowID(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	bat := batch.NewWithSize(5)
	bat.SetAttributes([]string{"a", "b", catalog.Row_ID, objectio.DefaultCommitTS_Attr, objectio.DefaultAbort_Attr})
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[3] = vector.NewVec(types.T_TS.ToType())
	bat.Vecs[4] = vector.NewVec(types.T_bool.ToType())
	blk := objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	for i, aborted := range []bool{false, true, false} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(i+1), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32((i+1)*10), false, mp))
		require.NoError(t, vector.AppendFixed(
			bat.Vecs[2], types.NewRowid(blk, uint32(i)), false, mp))
		require.NoError(t, vector.AppendFixed(
			bat.Vecs[3], types.BuildTS(int64(100+i), 0), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], aborted, false, mp))
	}
	bat.SetRowCount(3)

	layout := objectio.SpecialColumnLayout{
		PhysicalAddr: 3,
		CommitTS:     4,
		Abort:        5,
	}
	require.NoError(t, updatePersistedDataBatch(
		bat, types.BuildTS(50, 0), types.BuildTS(150, 0), blk, layout,
		[]uint16{0, 2, 3, 4, 5}, true, mp))

	require.Equal(t, []string{
		catalog.Row_ID, "a", "b", objectio.DefaultCommitTS_Attr,
	}, bat.Attrs)
	require.Equal(t, []types.T{
		types.T_Rowid, types.T_int32, types.T_int32, types.T_TS,
	}, []types.T{
		bat.Vecs[0].GetType().Oid,
		bat.Vecs[1].GetType().Oid,
		bat.Vecs[2].GetType().Oid,
		bat.Vecs[3].GetType().Oid,
	})
	require.Equal(t, 2, bat.RowCount())
	rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](bat.Vecs[0])
	require.Equal(t, uint32(0), rowIDs[0].GetRowOffset())
	require.Equal(t, uint32(2), rowIDs[1].GetRowOffset())
	require.Equal(t, []int32{1, 3}, vector.MustFixedColNoTypeCheck[int32](bat.Vecs[1]))

	bat.Clean(mp)
}

func TestUpdatePersistedDataBatchFiltersWindowAndSynthesizesRowID(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	start, end := types.BuildTS(100, 0), types.BuildTS(200, 0)
	block := objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	for _, retainRowID := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain-rowid-%t", retainRowID), func(t *testing.T) {
			bat := batch.NewWithSize(3)
			bat.SetAttributes([]string{"id", objectio.DefaultCommitTS_Attr, objectio.DefaultAbort_Attr})
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
			bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
			bat.Vecs[2] = vector.NewVec(types.T_bool.ToType())
			defer bat.Clean(mp)
			for i, ts := range []types.TS{types.BuildTS(99, 0), start, end, types.BuildTS(201, 0)} {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], ts, false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[2], i == 2, false, mp))
			}
			bat.SetRowCount(4)
			layout := objectio.SpecialColumnLayout{
				PhysicalAddr: objectio.InvalidSpecialColumnPosition,
				CommitTS:     1, Abort: 2,
			}
			require.NoError(t, updatePersistedDataBatch(bat, start, end, block, layout, nil, retainRowID, mp))
			require.Equal(t, 1, bat.RowCount())
			keyIndex := 0
			if retainRowID {
				require.Equal(t, catalog.Row_ID, bat.Attrs[0])
				require.Equal(t, types.NewRowid(block, 1), vector.GetFixedAtNoTypeCheck[types.Rowid](bat.Vecs[0], 0))
				keyIndex = 1
			}
			require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[keyIndex], 0))
			require.Equal(t, start, vector.GetFixedAtNoTypeCheck[types.TS](bat.Vecs[keyIndex+1], 0))
		})
	}
	require.Zero(t, mp.CurrNB())
}

func TestUpdatePersistedTombstoneBatchFiltersAndKeepsRequestedColumns(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	start, end := types.BuildTS(100, 0), types.BuildTS(200, 0)
	block := objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	for _, retainRowID := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain-rowid-%t", retainRowID), func(t *testing.T) {
			bat := batch.NewWithSize(4)
			bat.SetAttributes([]string{catalog.Row_ID, objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr, objectio.DefaultAbort_Attr})
			bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType())
			bat.Vecs[2] = vector.NewVec(types.T_TS.ToType())
			bat.Vecs[3] = vector.NewVec(types.T_bool.ToType())
			defer bat.Clean(mp)
			for i, ts := range []types.TS{types.BuildTS(99, 0), start, end, types.BuildTS(201, 0)} {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.NewRowid(block, uint32(i)), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(i), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[2], ts, false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[3], i == 2, false, mp))
			}
			bat.SetRowCount(4)
			layout := objectio.SpecialColumnLayout{CommitTS: 2, Abort: 3}
			require.NoError(t, updatePersistedTombstoneBatch(bat, start, end, nil, false, layout, nil, retainRowID, mp))
			require.Equal(t, 1, bat.RowCount())
			keyIndex := 0
			if retainRowID {
				require.Equal(t, types.NewRowid(block, 1), vector.GetFixedAtNoTypeCheck[types.Rowid](bat.Vecs[0], 0))
				keyIndex = 1
			}
			require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[keyIndex], 0))
			require.Equal(t, start, vector.GetFixedAtNoTypeCheck[types.TS](bat.Vecs[keyIndex+1], 0))
		})
	}
	require.Zero(t, mp.CurrNB())
}

func TestAObjectHandleShouldReadBlock_UsesCachedPlan(t *testing.T) {
	obj := makeTestObjectEntry(t, 2, false, false, types.BuildTS(10, 0))
	handle := &AObjectHandle{
		start: types.BuildTS(5, 0),
		end:   types.BuildTS(15, 0),
		p: &baseHandle{changesHandle: &ChangeHandler{
			enableCommitTSBlockPrune: true,
		}},
		blockPlans: map[string]*aobjBlockPlan{
			obj.ObjectShortName().ShortString(): {
				initialized:      true,
				evaluable:        true,
				shouldReadByBlks: []bool{false, true},
			},
		},
	}

	ok, err := handle.shouldReadBlock(context.Background(), obj, 0)
	require.NoError(t, err)
	require.False(t, ok)

	ok, err = handle.shouldReadBlock(context.Background(), obj, 1)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestAObjectHandleShouldReadBlock_NonEvaluablePlanFallback(t *testing.T) {
	obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(10, 0))
	key := obj.ObjectShortName().ShortString()

	t.Run("non strict keeps block readable", func(t *testing.T) {
		handle := &AObjectHandle{
			p: &baseHandle{changesHandle: &ChangeHandler{
				enableCommitTSBlockPrune: true,
			}},
			blockPlans: map[string]*aobjBlockPlan{
				key: {
					initialized:      true,
					evaluable:        false,
					shouldReadByBlks: []bool{true},
				},
			},
		}

		ok, err := handle.shouldReadBlock(context.Background(), obj, 0)
		require.NoError(t, err)
		require.True(t, ok)
	})

	for _, policy := range []engine.SnapshotReadPolicy{
		engine.SnapshotReadPolicyCheckpointReplay,
		engine.SnapshotReadPolicyVisibleState,
	} {
		ctx := engine.WithSnapshotReadPolicy(t.Context(), policy)
		parent := &baseHandle{changesHandle: &ChangeHandler{
			enableCommitTSBlockPrune: true, strictCommitTSBlockPrune: true,
		}}
		handle := NewAObjectHandle(ctx, parent, false, types.TS{}, types.TS{}, nil, nil, nil)
		handle.blockPlans[key] = &aobjBlockPlan{initialized: true}
		ok, err := handle.shouldReadBlock(t.Context(), obj, 0)
		require.False(t, ok)
		if policy == engine.SnapshotReadPolicyCheckpointReplay {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
		} else {
			require.True(t, IsCommitTSBlockNotEvaluable(err), "%v", err)
		}
	}
}

func TestAObjectHandleShouldReadBlock_ShortCircuits(t *testing.T) {
	t.Run("nil object", func(t *testing.T) {
		handle := &AObjectHandle{
			p: &baseHandle{changesHandle: &ChangeHandler{enableCommitTSBlockPrune: true}},
		}
		ok, err := handle.shouldReadBlock(context.Background(), nil, 0)
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("prune disabled", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(10, 0))
		handle := &AObjectHandle{
			p: &baseHandle{changesHandle: &ChangeHandler{enableCommitTSBlockPrune: false}},
		}
		ok, err := handle.shouldReadBlock(context.Background(), obj, 0)
		require.NoError(t, err)
		require.True(t, ok)
	})

	t.Run("appendable and cn-created bypass block plan", func(t *testing.T) {
		appendable := makeTestObjectEntry(t, 1, true, false, types.BuildTS(10, 0))
		handle := &AObjectHandle{
			p: &baseHandle{changesHandle: &ChangeHandler{enableCommitTSBlockPrune: true}},
		}
		ok, err := handle.shouldReadBlock(context.Background(), appendable, 0)
		require.NoError(t, err)
		require.True(t, ok)

		cnCreated := makeTestObjectEntry(t, 1, false, true, types.BuildTS(10, 0))
		ok, err = handle.shouldReadBlock(context.Background(), cnCreated, 0)
		require.NoError(t, err)
		require.True(t, ok)
	})

	t.Run("block index out of range", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 2, false, false, types.BuildTS(10, 0))
		handle := &AObjectHandle{
			p: &baseHandle{changesHandle: &ChangeHandler{enableCommitTSBlockPrune: true}},
			blockPlans: map[string]*aobjBlockPlan{
				obj.ObjectShortName().ShortString(): {
					initialized:      true,
					evaluable:        true,
					shouldReadByBlks: []bool{true},
				},
			},
		}
		ok, err := handle.shouldReadBlock(context.Background(), obj, 1)
		require.NoError(t, err)
		require.False(t, ok)
	})
}

func TestAObjectHandleNextPrefetchTarget_SkipsPrunedBlocks(t *testing.T) {
	obj := makeTestObjectEntry(t, 3, false, false, types.BuildTS(10, 0))
	handle := &AObjectHandle{
		objects: []*objectio.ObjectEntry{obj},
		p: &baseHandle{changesHandle: &ChangeHandler{
			enableCommitTSBlockPrune: true,
		}},
		blockPlans: map[string]*aobjBlockPlan{
			obj.ObjectShortName().ShortString(): {
				initialized:      true,
				evaluable:        true,
				shouldReadByBlks: []bool{false, false, true},
			},
		},
	}

	gotObj, blk, ok, err := handle.nextPrefetchTarget(context.Background(), nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, obj, gotObj)
	require.Equal(t, uint16(2), blk)
	require.Equal(t, 1, handle.objectOffsetCursor)
	require.Equal(t, 0, handle.blkOffsetCursor)
}

func TestAObjectHandleGetNextAObject_UsesCachedBatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	makeDataBatch := func(value int64, ts types.TS) *batch.Batch {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
		bat.Attrs = []string{"value", objectio.DefaultCommitTS_Attr}
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], ts, false, mp))
		bat.SetRowCount(1)
		return bat
	}

	outOfRangeBat := makeDataBatch(1, types.BuildTS(2, 0))
	defer outOfRangeBat.Clean(mp)
	inRangeBat := makeDataBatch(2, types.BuildTS(10, 0))
	defer inRangeBat.Clean(mp)

	handle := &AObjectHandle{
		start: types.BuildTS(5, 0),
		end:   types.BuildTS(15, 0),
		mp:    mp,
		cache: []*batch.Batch{outOfRangeBat, inRangeBat},
		p:     &baseHandle{changesHandle: &ChangeHandler{}},
	}

	err := handle.getNextAObject(context.Background())
	require.NoError(t, err)
	require.Same(t, inRangeBat, handle.currentBatch)
	require.Equal(t, 1, handle.batchLength)
	require.Len(t, handle.cache, 0)
}

func TestBaseHandleFillInSkipTSFromObjects(t *testing.T) {
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)
	inRange := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
	inRange.DeleteTime = types.BuildTS(12, 0)
	outOfRange := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
	outOfRange.DeleteTime = types.BuildTS(30, 0)
	missingDeleteTS := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))

	handle := &baseHandle{skipTS: make(map[types.TS]struct{})}
	handle.fillInSkipTSFromObjects(start, end, []*objectio.ObjectEntry{inRange, outOfRange, missingDeleteTS})

	require.Contains(t, handle.skipTS, inRange.DeleteTime)
	require.NotContains(t, handle.skipTS, outOfRange.DeleteTime)
	require.Len(t, handle.skipTS, 1)
}

func TestBaseHandleGetObjectEntries_ClassifiesAndSorts(t *testing.T) {
	tree := btree.NewBTreeGOptions(objectio.ObjectEntry.ObjectNameIndexLess, btree.Options{Degree: 8})

	appendable := makeTestObjectEntry(t, 1, true, false, types.BuildTS(6, 0))
	appendableDeletedBeforeStart := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))
	appendableDeletedBeforeStart.DeleteTime = types.BuildTS(4, 0)
	cnCreated := makeTestObjectEntry(t, 1, false, true, types.BuildTS(8, 0))
	cnCreatedBeforeStart := makeTestObjectEntry(t, 1, false, true, types.BuildTS(2, 0))
	tnLate := makeTestObjectEntry(t, 1, false, false, types.BuildTS(30, 0))
	tnCreate4 := makeTestObjectEntry(t, 1, false, false, types.BuildTS(4, 0))
	tnCreate9 := makeTestObjectEntry(t, 1, false, false, types.BuildTS(9, 0))

	for _, obj := range []objectio.ObjectEntry{
		*tnLate,
		*appendableDeletedBeforeStart,
		*cnCreatedBeforeStart,
		*tnCreate9,
		*appendable,
		*tnCreate4,
		*cnCreated,
	} {
		tree.Set(obj)
	}

	handle := &baseHandle{}
	aobj, cnObj, tnByCreateTS, tnKeys := handle.getObjectEntries(
		tree.Iter(),
		types.BuildTS(5, 0),
		types.BuildTS(20, 0),
		false,
	)

	require.Len(t, aobj, 1)
	require.Equal(t, appendable.ObjectShortName().ShortString(), aobj[0].ObjectShortName().ShortString())
	require.Len(t, cnObj, 1)
	require.Equal(t, cnCreated.ObjectShortName().ShortString(), cnObj[0].ObjectShortName().ShortString())
	require.Equal(t, []types.TS{types.BuildTS(4, 0), types.BuildTS(9, 0)}, tnKeys)
	require.Len(t, tnByCreateTS[types.BuildTS(4, 0)], 1)
	require.Len(t, tnByCreateTS[types.BuildTS(9, 0)], 1)
}

func TestBaseHandleNextTS_SelectsEarliestHandle(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	makeBatchHandle := func(ts types.TS) *BatchHandle {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], ts, false, mp))
		bat.SetRowCount(1)
		return &BatchHandle{batches: bat, batchLength: 1}
	}

	makeAObjectHandle := func(ts types.TS) *AObjectHandle {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], ts, false, mp))
		bat.SetRowCount(1)
		return &AObjectHandle{currentBatch: bat, batchLength: 1}
	}

	p := &baseHandle{
		inMemoryHandle: makeBatchHandle(types.BuildTS(8, 0)),
		aobjHandle:     makeAObjectHandle(types.BuildTS(10, 0)),
		cnObjectHandle: &CNObjectHandle{objects: []*objectio.ObjectEntry{{CreateTime: types.BuildTS(12, 0)}}},
	}

	ts, kind := p.nextTS()
	require.Equal(t, types.BuildTS(8, 0), ts)
	require.Equal(t, NextChangeHandle_InMemory, kind)

	inMemory := p.inMemoryHandle.(*BatchHandle)
	inMemory.rowOffsetCursor = 1
	ts, kind = p.nextTS()
	require.Equal(t, types.BuildTS(10, 0), ts)
	require.Equal(t, NextChangeHandle_AObj, kind)

	p.aobjHandle.rowOffsetCursor = 1
	p.aobjHandle.batchLength = 1
	ts, kind = p.nextTS()
	require.Equal(t, types.BuildTS(12, 0), ts)
	require.Equal(t, NextChangeHandle_CNObj, kind)

	p.aobjHandle.currentBatch.Clean(mp)
	inMemory.batches.Clean(mp)
}

func makeTestObjectEntry(
	t *testing.T,
	blkCnt int,
	appendable bool,
	cnCreated bool,
	createTS types.TS,
) *objectio.ObjectEntry {
	t.Helper()

	oid := types.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&oid, appendable, false, cnCreated)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, uint32(blkCnt)))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, uint32(blkCnt)))

	return &objectio.ObjectEntry{
		ObjectStats: *stats,
		CreateTime:  createTS,
	}
}

func TestBatchesShareAppendSchema(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	t.Run("both nil", func(t *testing.T) {
		require.True(t, batchesShareAppendSchema(nil, nil))
	})
	t.Run("one nil", func(t *testing.T) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		require.True(t, batchesShareAppendSchema(bat, nil))
		require.True(t, batchesShareAppendSchema(nil, bat))
	})
	t.Run("different vec count", func(t *testing.T) {
		a := batch.NewWithSize(1)
		a.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		b := batch.NewWithSize(2)
		b.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		b.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		require.False(t, batchesShareAppendSchema(a, b))
	})
	t.Run("same schema", func(t *testing.T) {
		a := batch.NewWithSize(2)
		a.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		a.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		b := batch.NewWithSize(2)
		b.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		b.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		require.True(t, batchesShareAppendSchema(a, b))
	})
	t.Run("different types", func(t *testing.T) {
		a := batch.NewWithSize(1)
		a.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		b := batch.NewWithSize(1)
		b.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
		require.False(t, batchesShareAppendSchema(a, b))
	})
	t.Run("nil vec match", func(t *testing.T) {
		a := batch.NewWithSize(2)
		a.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		a.Vecs[1] = nil
		b := batch.NewWithSize(2)
		b.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		b.Vecs[1] = nil
		require.True(t, batchesShareAppendSchema(a, b))
	})
	t.Run("nil vs non-nil vec", func(t *testing.T) {
		a := batch.NewWithSize(1)
		a.Vecs[0] = nil
		b := batch.NewWithSize(1)
		b.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		require.False(t, batchesShareAppendSchema(a, b))
	})
}

func TestBlockCommitTSOverlapsRange(t *testing.T) {
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)

	t.Run("no meta columns", func(t *testing.T) {
		blk := objectio.BuildBlockMeta(0)
		overlap, evaluable, reason, _ := blockCommitTSOverlapsRange(blk, start, end)
		require.False(t, overlap)
		require.False(t, evaluable)
		require.Equal(t, "no_meta_columns", reason)
	})

	t.Run("tail column not TS type", func(t *testing.T) {
		blk := objectio.BuildBlockMeta(1)
		hdr := objectio.BuildBlockHeader()
		hdr.SetMetaColumnCount(1)
		blk.SetBlockMetaHeader(hdr)
		overlap, evaluable, reason, _ := blockCommitTSOverlapsRange(blk, start, end)
		require.False(t, overlap)
		require.False(t, evaluable)
		require.Equal(t, "tail_column_not_ts", reason)
	})
}

func TestCalcPruneRate(t *testing.T) {
	require.Equal(t, 0.0, calcPruneRate(0, 0))
	require.Equal(t, 0.0, calcPruneRate(0, -1))
	require.Equal(t, 0.5, calcPruneRate(5, 10))
	require.Equal(t, 1.0, calcPruneRate(10, 10))
}

func TestLookupDeleteChainSuccessor(t *testing.T) {
	ts5 := types.BuildTS(5, 0)
	ts10 := types.BuildTS(10, 0)
	ts15 := types.BuildTS(15, 0)
	ts20 := types.BuildTS(20, 0)

	obj10 := makeTestObjectEntry(t, 1, false, false, ts10)
	obj15 := makeTestObjectEntry(t, 1, false, false, ts15)

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		ts10: {obj10},
		ts15: {obj15},
	}
	tnKeys := []types.TS{ts10, ts15}

	t.Run("exact match", func(t *testing.T) {
		next, ts, exact := lookupDeleteChainSuccessor(ts10, tnByCreateTS, tnKeys)
		require.Len(t, next, 1)
		require.Equal(t, ts10, ts)
		require.True(t, exact)
	})
	t.Run("fuzzy match", func(t *testing.T) {
		next, ts, exact := lookupDeleteChainSuccessor(types.BuildTS(12, 0), tnByCreateTS, tnKeys)
		require.Len(t, next, 1)
		require.Equal(t, ts15, ts)
		require.False(t, exact)
	})
	t.Run("no match past last key", func(t *testing.T) {
		next, _, exact := lookupDeleteChainSuccessor(ts20, tnByCreateTS, tnKeys)
		require.Nil(t, next)
		require.False(t, exact)
	})
	t.Run("empty keys", func(t *testing.T) {
		next, _, exact := lookupDeleteChainSuccessor(ts5, nil, nil)
		require.Nil(t, next)
		require.False(t, exact)
	})
	t.Run("match before first key", func(t *testing.T) {
		next, ts, exact := lookupDeleteChainSuccessor(ts5, tnByCreateTS, tnKeys)
		require.Len(t, next, 1)
		require.Equal(t, ts10, ts)
		require.False(t, exact)
	})
}

func TestClassifyResolvedObjects(t *testing.T) {
	t.Run("empty input", func(t *testing.T) {
		aobjs, cnObjs := classifyResolvedObjects()
		require.Empty(t, aobjs)
		require.Empty(t, cnObjs)
	})

	t.Run("classifies and deduplicates", func(t *testing.T) {
		cn1 := makeTestObjectEntry(t, 1, false, true, types.BuildTS(10, 0))
		cn2 := makeTestObjectEntry(t, 1, false, true, types.BuildTS(5, 0))
		tn1 := makeTestObjectEntry(t, 1, false, false, types.BuildTS(8, 0))
		tn2 := makeTestObjectEntry(t, 1, false, false, types.BuildTS(3, 0))

		aobjs, cnObjs := classifyResolvedObjects(
			[]*objectio.ObjectEntry{cn1, tn1},
			[]*objectio.ObjectEntry{cn2, tn2},
		)
		require.Len(t, cnObjs, 2)
		require.Len(t, aobjs, 2)
		// sorted by create time
		require.True(t, aobjs[0].CreateTime.LT(&aobjs[1].CreateTime))
		require.True(t, cnObjs[0].CreateTime.LT(&cnObjs[1].CreateTime))
	})

	t.Run("skips nil entries", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(1, 0))
		aobjs, cnObjs := classifyResolvedObjects([]*objectio.ObjectEntry{nil, obj, nil})
		require.Len(t, aobjs, 1)
		require.Empty(t, cnObjs)
	})

	t.Run("deduplicates same object", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, true, types.BuildTS(5, 0))
		aobjs, cnObjs := classifyResolvedObjects(
			[]*objectio.ObjectEntry{obj},
			[]*objectio.ObjectEntry{obj},
		)
		require.Len(t, cnObjs, 1)
		require.Empty(t, aobjs)
	})
}

func TestLogRangeReplaySelection_DoesNotPanic(t *testing.T) {
	// logRangeReplaySelection is a logging-only function.
	// This test ensures it does not panic on various inputs including nils.
	start := types.BuildTS(1, 0)
	end := types.BuildTS(10, 0)
	obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(3, 0))
	logRangeReplaySelection(start, end, nil, nil, nil, nil)
	logRangeReplaySelection(start, end, []*objectio.ObjectEntry{obj}, nil, nil, nil)
	logRangeReplaySelection(start, end, nil, nil, []*objectio.ObjectEntry{nil, obj}, nil)
}

func TestResolveVisibleObjectsByDeleteChain_EmptyInputs(t *testing.T) {
	base := &baseHandle{
		changesHandle: &ChangeHandler{enableDeleteChainResolve: true},
	}
	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		nil,
		nil,
		nil,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Empty(t, resolved)
}

func TestResolveVisibleObjectsByDeleteChain_VisibleObjectExists(t *testing.T) {
	obj := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		obj.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{obj},
		nil,
		nil,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
}

func TestResolveVisibleObjectsByDeleteChain_MissingNoDeleteTime(t *testing.T) {
	obj := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	_, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{obj},
		nil,
		nil,
		false,
		"data",
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
}

func TestResolveVisibleObjectsByDeleteChain_FollowsChain(t *testing.T) {
	missing := makeTestObjectEntry(t, 1, true, false, types.BuildTS(3, 0))
	missing.DeleteTime = types.BuildTS(5, 0)
	successor := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		successor.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		successor.CreateTime: {successor},
	}
	tnKeys := []types.TS{successor.CreateTime}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{missing},
		tnByCreateTS,
		tnKeys,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
	require.Equal(t, successor.ObjectShortName().ShortString(), resolved[0].ObjectShortName().ShortString())
}

func TestResolveVisibleObjectsByDeleteChain_NonAppendableDeletedBeforeEnd(t *testing.T) {
	// A non-appendable object that is deleted before end should follow chain
	deleted := makeTestObjectEntry(t, 1, false, false, types.BuildTS(3, 0))
	deleted.DeleteTime = types.BuildTS(7, 0)
	replacement := makeTestObjectEntry(t, 1, false, false, types.BuildTS(7, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		replacement.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		replacement.CreateTime: {replacement},
	}
	tnKeys := []types.TS{replacement.CreateTime}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{deleted},
		tnByCreateTS,
		tnKeys,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
}

func TestResolveVisibleObjectsByDeleteChain_AppendableDeletedBeforeEnd(t *testing.T) {
	// An appendable object that is deleted before end should also follow chain
	// so replay keeps only the terminal successor visible at range end.
	deleted := makeTestObjectEntry(t, 1, true, false, types.BuildTS(3, 0))
	deleted.DeleteTime = types.BuildTS(7, 0)
	successor := makeTestObjectEntry(t, 1, false, false, types.BuildTS(7, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		deleted.ObjectName().String():   {},
		successor.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		successor.CreateTime: {successor},
	}
	tnKeys := []types.TS{successor.CreateTime}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{deleted},
		tnByCreateTS,
		tnKeys,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
	require.Equal(t, successor.ObjectShortName().ShortString(), resolved[0].ObjectShortName().ShortString())
}

func TestPartitionStateRangeRetiredAppendableWithoutSuccessor(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs := testutil.NewSharedFS()
	start, end := types.BuildTS(100, 0), types.BuildTS(120, 0)
	writer := ioutil.ConstructWriter(0, []uint16{
		0, objectio.SEQNUM_ROWID, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT,
	}, -1, false, false, fs)
	writer.SetAppendable()
	src := batch.NewWithSchema(false, nil, []types.Type{
		types.T_int32.ToType(), types.T_Rowid.ToType(), types.T_TS.ToType(), types.T_bool.ToType(),
	})
	defer src.Clean(mp)
	del := batch.NewWithSchema(false, nil, []types.Type{
		types.T_Rowid.ToType(), types.T_TS.ToType(), types.T_int32.ToType(),
	})
	defer del.Clean(mp)
	state := NewPartitionState("", true, 42, false)
	state.UpdateDuration(types.TS{}, types.MaxTs())
	deleteTS := end.Prev()
	for i, commit := range []types.TS{start.Prev(), start, start.Next()} {
		row := types.NewRowIDWithObjectIDBlkNumAndRowID(*writer.GetName().ObjectId(), 0, uint32(i))
		aborted := i == 2
		require.NoError(t, vector.AppendFixed(src.Vecs[0], int32(i), false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[1], row, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[2], commit, false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[3], aborted, false, mp))
		if !aborted {
			require.NoError(t, vector.AppendFixed(del.Vecs[0], row, false, mp))
			require.NoError(t, vector.AppendFixed(del.Vecs[1], deleteTS, false, mp))
			require.NoError(t, vector.AppendFixed(del.Vecs[2], int32(i), false, mp))
			state.rows.Set(&RowEntry{BlockID: row.CloneBlockID(), RowID: row, Time: deleteTS,
				ID: int64(i + 1), Deleted: true, Batch: del, Offset: int64(i)})
		}
	}
	src.SetRowCount(3)
	del.SetRowCount(2)
	_, err := writer.WriteBatch(src)
	require.NoError(t, err)
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	obj := objectio.ObjectEntry{ObjectStats: writer.GetObjectStats(objectio.WithAppendable()),
		CreateTime: start.Prev(), DeleteTime: end}
	state.dataObjectsNameIndex.Set(obj)

	// The flush retired the object with no surviving rows. Only key 0
	// existed before the window, so only its deletion should be emitted.
	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"bounded", engine.WithChangeRangeLimit(t.Context(), engine.ChangeRangeLimit{MaxInMemoryBytes: 1 << 20})},
		{"unbounded", t.Context()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := NewChangesHandlerWithPartitionStateRange(tc.ctx, state, start, end,
				false, objectio.BlockMaxRows, 0, mp, fs)
			require.NoError(t, err)
			defer h.Close()
			data, tomb, _, err := h.Next(tc.ctx, mp)
			require.NoError(t, err)
			require.Nil(t, data)
			require.NotNil(t, tomb)
			defer tomb.Clean(mp)
			require.Equal(t, []int32{0}, vector.MustFixedColWithTypeCheck[int32](tomb.Vecs[0]))
			require.Equal(t, []types.TS{deleteTS}, vector.MustFixedColWithTypeCheck[types.TS](tomb.Vecs[1]))
			data, tomb, _, err = h.Next(tc.ctx, mp)
			require.NoError(t, err)
			require.Nil(t, data)
			require.Nil(t, tomb)
		})
	}
	require.NoError(t, fs.Delete(t.Context(), obj.ObjectName().String()))
	h, err := NewChangesHandlerWithPartitionStateRange(t.Context(), state, start, end,
		false, objectio.BlockMaxRows, 0, mp, fs)
	require.Nil(t, h)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
}

func TestResolveVisibleObjectsByDeleteChain_OrphanSweep(t *testing.T) {
	// Orphan TN object whose appendable predecessor was GC'd
	orphan := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		orphan.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		orphan.CreateTime: {orphan},
	}
	tnKeys := []types.TS{orphan.CreateTime}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		nil, // no visible objects -> orphan sweep should find the TN object
		tnByCreateTS,
		tnKeys,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
	require.Equal(t, orphan.ObjectShortName().ShortString(), resolved[0].ObjectShortName().ShortString())
}

func TestResolveVisibleObjectsByDeleteChain_OrphanDeletedBeforeEnd(t *testing.T) {
	// Orphan TN object that is already deleted before end should be skipped
	orphan := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
	orphan.DeleteTime = types.BuildTS(8, 0)

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		orphan.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		orphan.CreateTime: {orphan},
	}
	tnKeys := []types.TS{orphan.CreateTime}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		nil,
		tnByCreateTS,
		tnKeys,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Empty(t, resolved)
}

func TestResolveVisibleObjectsByDeleteChain_NonAppendableNoSuccessor(t *testing.T) {
	// Non-appendable object deleted before end, but no successor in TN map -> error
	deleted := makeTestObjectEntry(t, 1, false, false, types.BuildTS(3, 0))
	deleted.DeleteTime = types.BuildTS(7, 0)

	stubFS := &stubStatFileFS{existing: map[string]struct{}{}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	_, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{deleted},
		nil, nil, // empty TN map → no successor
		false,
		"data",
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
}

func TestResolveVisibleObjectsByDeleteChain_FuzzyHop(t *testing.T) {
	// Non-appendable deleted before end with fuzzy (non-exact) successor match
	deleted := makeTestObjectEntry(t, 1, false, false, types.BuildTS(3, 0))
	deleted.DeleteTime = types.BuildTS(7, 0)
	// Successor created at ts=9, but delete-time is 7 -> fuzzy match
	successor := makeTestObjectEntry(t, 1, false, false, types.BuildTS(9, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		successor.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		successor.CreateTime: {successor},
	}
	tnKeys := []types.TS{successor.CreateTime}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{deleted},
		tnByCreateTS,
		tnKeys,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
}

func TestResolveVisibleObjectsByDeleteChain_MissingWithDeleteTimeNoReplacement(t *testing.T) {
	// Missing file with delete-time but no replacement in TN map
	missing := makeTestObjectEntry(t, 1, true, false, types.BuildTS(3, 0))
	missing.DeleteTime = types.BuildTS(7, 0)

	stubFS := &stubStatFileFS{existing: map[string]struct{}{}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	_, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{missing},
		nil, nil, // no TN entries
		false,
		"data",
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
}

func TestResolveVisibleObjectsByDeleteChain_MissingWithDeleteTimeFuzzyReplacement(t *testing.T) {
	// Missing file with delete-time, replaced by fuzzy-matched TN object
	missing := makeTestObjectEntry(t, 1, true, false, types.BuildTS(2, 0))
	missing.DeleteTime = types.BuildTS(5, 0)
	// Successor at ts=8, but delete-time is 5 -> fuzzy
	replacement := makeTestObjectEntry(t, 1, false, false, types.BuildTS(8, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		replacement.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	tnByCreateTS := map[types.TS][]*objectio.ObjectEntry{
		replacement.CreateTime: {replacement},
	}
	tnKeys := []types.TS{replacement.CreateTime}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{missing},
		tnByCreateTS,
		tnKeys,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
}

func TestResolveVisibleObjectsByDeleteChain_ObjectFileExistsError(t *testing.T) {
	// objectFileExists returns a non-FileNotFound error
	obj := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))

	stubFS := &stubStatFileFS{otherErr: moerr.NewInternalErrorNoCtx("disk error")}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	_, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{obj},
		nil, nil,
		false,
		"data",
	)
	require.Error(t, err)
}

func TestResolveVisibleObjectsByDeleteChain_SkipVisitedObjects(t *testing.T) {
	// Same object appears twice in visible list - should be deduped
	obj := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))

	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		obj.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{obj, obj},
		nil, nil,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
}

func TestResolveVisibleObjectsByDeleteChain_NilInQueue(t *testing.T) {
	// nil entries in visible list should be skipped
	obj := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))
	stubFS := &stubStatFileFS{existing: map[string]struct{}{
		obj.ObjectName().String(): {},
	}}
	base := &baseHandle{
		changesHandle: &ChangeHandler{
			enableDeleteChainResolve: true,
			fs:                       stubFS,
		},
	}

	resolved, err := base.resolveVisibleObjectsByDeleteChain(
		context.Background(),
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{nil, obj, nil},
		nil, nil,
		false,
		"data",
	)
	require.NoError(t, err)
	require.Len(t, resolved, 1)
}

func TestObjectFileExists(t *testing.T) {
	t.Run("nil object", func(t *testing.T) {
		base := &baseHandle{changesHandle: &ChangeHandler{}}
		exists, err := base.objectFileExists(context.Background(), nil)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("file exists", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		stubFS := &stubStatFileFS{existing: map[string]struct{}{
			obj.ObjectName().String(): {},
		}}
		base := &baseHandle{changesHandle: &ChangeHandler{fs: stubFS}}
		exists, err := base.objectFileExists(context.Background(), obj)
		require.NoError(t, err)
		require.True(t, exists)
	})

	t.Run("file not found", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		stubFS := &stubStatFileFS{existing: map[string]struct{}{}}
		base := &baseHandle{changesHandle: &ChangeHandler{fs: stubFS}}
		exists, err := base.objectFileExists(context.Background(), obj)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("other error", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		stubFS := &stubStatFileFS{otherErr: moerr.NewInternalErrorNoCtx("disk error")}
		base := &baseHandle{changesHandle: &ChangeHandler{fs: stubFS}}
		exists, err := base.objectFileExists(context.Background(), obj)
		require.Error(t, err)
		require.False(t, exists)
	})
}

func TestClassifyCheckpointObject(t *testing.T) {
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)

	t.Run("range_appendable_in_range", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRange)
		require.Equal(t, checkpointObjectKindRowCommitTS, kind)
	})

	t.Run("range_appendable_after_end", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, true, false, types.BuildTS(25, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRange)
		require.Equal(t, checkpointObjectKindIgnore, kind)
	})

	t.Run("range_appendable_deleted_before_start", func(t *testing.T) {
		entry := makeTestObjectEntry(t, 1, true, false, types.BuildTS(1, 0))
		entry.DeleteTime = types.BuildTS(5, 0)
		kind := classifyCheckpointObject(*entry, false, start, end, checkpointObjectSelectionRange)
		require.Equal(t, checkpointObjectKindIgnore, kind)
	})

	t.Run("range_cn_in_range", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, false, true, types.BuildTS(15, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRange)
		require.Equal(t, checkpointObjectKindConstantCommitTS, kind)
	})

	t.Run("range_cn_before_start", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, false, true, types.BuildTS(5, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRange)
		require.Equal(t, checkpointObjectKindIgnore, kind)
	})

	t.Run("range_tn_in_range", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(15, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRange)
		require.Equal(t, checkpointObjectKindRowCommitTS, kind)
	})

	t.Run("range_tn_before_start", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRange)
		require.Equal(t, checkpointObjectKindIgnore, kind)
	})

	t.Run("recovery_appendable_ge_start", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, true, false, types.BuildTS(15, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRecovery)
		require.Equal(t, checkpointObjectKindRowCommitTS, kind)
	})

	t.Run("recovery_appendable_before_start", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRecovery)
		require.Equal(t, checkpointObjectKindIgnore, kind)
	})

	t.Run("recovery_cn_ge_start", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, false, true, types.BuildTS(10, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRecovery)
		require.Equal(t, checkpointObjectKindConstantCommitTS, kind)
	})

	t.Run("recovery_non_appendable_before_start", func(t *testing.T) {
		obj := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		kind := classifyCheckpointObject(obj, false, start, end, checkpointObjectSelectionRecovery)
		require.Equal(t, checkpointObjectKindIgnore, kind)
	})
}

func TestCheckpointObjectMapToSlice(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		result := checkpointObjectMapToSlice(map[string]*objectio.ObjectEntry{}, true)
		require.Empty(t, result)
	})

	t.Run("sorted", func(t *testing.T) {
		a := makeTestObjectEntry(t, 1, false, false, types.BuildTS(10, 0))
		b := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		entries := map[string]*objectio.ObjectEntry{
			"a": a,
			"b": b,
		}
		result := checkpointObjectMapToSlice(entries, true)
		require.Len(t, result, 2)
		require.True(t, result[0].CreateTime.LT(&result[1].CreateTime))
	})

	t.Run("unsorted", func(t *testing.T) {
		a := makeTestObjectEntry(t, 1, false, false, types.BuildTS(10, 0))
		entries := map[string]*objectio.ObjectEntry{"a": a}
		result := checkpointObjectMapToSlice(entries, false)
		require.Len(t, result, 1)
	})
}

func TestBaseHandleClose(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	t.Run("nil handle", func(t *testing.T) {
		var p *baseHandle
		p.Close() // should not panic
	})

	t.Run("non nil with inMemoryHandle", func(t *testing.T) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_TS.ToType())
		p := &baseHandle{
			inMemoryHandle: &BatchHandle{batches: bat},
		}
		p.Close() // should not panic
	})
}

func TestBaseHandleLess(t *testing.T) {
	p := &baseHandle{}

	t.Run("a empty", func(t *testing.T) {
		require.False(t, p.less(types.TS{}, types.BuildTS(5, 0)))
	})
	t.Run("b empty", func(t *testing.T) {
		require.True(t, p.less(types.BuildTS(5, 0), types.TS{}))
	})
	t.Run("a < b", func(t *testing.T) {
		require.True(t, p.less(types.BuildTS(3, 0), types.BuildTS(5, 0)))
	})
	t.Run("a > b", func(t *testing.T) {
		require.False(t, p.less(types.BuildTS(8, 0), types.BuildTS(5, 0)))
	})
	t.Run("a == b", func(t *testing.T) {
		require.True(t, p.less(types.BuildTS(5, 0), types.BuildTS(5, 0)))
	})
}

func TestCheckTS(t *testing.T) {
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)
	require.True(t, checkTS(start, end, types.BuildTS(10, 0)))
	require.True(t, checkTS(start, end, types.BuildTS(15, 0)))
	require.True(t, checkTS(start, end, types.BuildTS(20, 0)))
	require.False(t, checkTS(start, end, types.BuildTS(9, 0)))
	require.False(t, checkTS(start, end, types.BuildTS(21, 0)))
}

func TestShouldReadBlock_BuildPlanError(t *testing.T) {
	// When buildBlockPlan fails (e.g. file not found), shouldReadBlock should
	// propagate the error. This covers the plan creation and error paths.
	ch := &ChangeHandler{
		enableCommitTSBlockPrune: true,
	}
	p := &baseHandle{changesHandle: ch}
	stubFS := &stubErrorFS{}
	h := &AObjectHandle{
		p:          p,
		objects:    nil,
		blockPlans: make(map[string]*aobjBlockPlan),
		start:      types.BuildTS(10, 0),
		end:        types.BuildTS(20, 0),
		fs:         stubFS,
	}

	obj := makeTestObjectEntry(t, 2, false, false, types.BuildTS(5, 0))
	ok, err := h.shouldReadBlock(context.Background(), obj, 0)
	require.Error(t, err)
	require.False(t, ok)
	// The plan should have been created in the map
	_, exists := h.blockPlans[obj.ObjectShortName().ShortString()]
	require.True(t, exists)
}

// stubErrorFS returns errors for all read operations.
type stubErrorFS struct {
	fileservice.FileService
}

func (s *stubErrorFS) Name() string { return "stub" }
func (s *stubErrorFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	return moerr.NewFileNotFoundNoCtx(vector.FilePath)
}
func (s *stubErrorFS) ReadCache(ctx context.Context, vector *fileservice.IOVector) error {
	return nil
}
func (s *stubErrorFS) StatFile(ctx context.Context, name string) (*fileservice.DirEntry, error) {
	return nil, moerr.NewFileNotFoundNoCtx(name)
}
func (s *stubErrorFS) PrefetchFile(ctx context.Context, filePath string) error {
	return nil
}

// stubStatFileFS is a minimal fileservice stub for objectFileExists tests.
type stubStatFileFS struct {
	existing map[string]struct{}
	otherErr error
	fileservice.FileService
}

func (s *stubStatFileFS) StatFile(ctx context.Context, name string) (*fileservice.DirEntry, error) {
	if s.otherErr != nil {
		return nil, s.otherErr
	}
	if _, ok := s.existing[name]; ok {
		return &fileservice.DirEntry{}, nil
	}
	return nil, moerr.NewFileNotFoundNoCtx(name)
}

func TestFillInSkipTSFromObjects(t *testing.T) {
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)

	t.Run("empty groups", func(t *testing.T) {
		p := &baseHandle{skipTS: make(map[types.TS]struct{})}
		p.fillInSkipTSFromObjects(start, end)
		require.Empty(t, p.skipTS)
	})

	t.Run("collects delete times in range", func(t *testing.T) {
		p := &baseHandle{skipTS: make(map[types.TS]struct{})}
		inRange := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		inRange.DeleteTime = types.BuildTS(15, 0)
		outOfRange := makeTestObjectEntry(t, 1, false, false, types.BuildTS(3, 0))
		outOfRange.DeleteTime = types.BuildTS(25, 0)
		noDelete := makeTestObjectEntry(t, 1, false, false, types.BuildTS(8, 0))

		p.fillInSkipTSFromObjects(start, end, []*objectio.ObjectEntry{inRange, outOfRange, noDelete, nil})
		require.Len(t, p.skipTS, 1)
		_, ok := p.skipTS[types.BuildTS(15, 0)]
		require.True(t, ok)
	})
}

func TestFillInSkipTS(t *testing.T) {
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)

	tree := btree.NewBTreeGOptions[objectio.ObjectEntry](func(a, b objectio.ObjectEntry) bool {
		return a.ObjectShortName().ShortString() < b.ObjectShortName().ShortString()
	}, btree.Options{NoLocks: true})

	e1 := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
	e1.DeleteTime = types.BuildTS(15, 0)
	tree.Set(e1)

	e2 := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(3, 0))
	e2.DeleteTime = types.BuildTS(25, 0)
	tree.Set(e2)

	e3 := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(8, 0))
	tree.Set(e3)

	p := &baseHandle{skipTS: make(map[types.TS]struct{})}
	iter := tree.Iter()
	p.fillInSkipTS(iter, start, end)
	iter.Release()

	require.Len(t, p.skipTS, 1)
	_, ok := p.skipTS[types.BuildTS(15, 0)]
	require.True(t, ok)
}

func TestNewBaseHandlerWithObjEntries(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	stubFS := &stubStatFileFS{existing: map[string]struct{}{}}
	ch := &ChangeHandler{
		scheduler: tasks.NewParallelJobScheduler(1),
		fs:        stubFS,
		mp:        mp,
		start:     types.BuildTS(1, 0),
		end:       types.BuildTS(10, 0),
	}
	defer ch.scheduler.Stop()

	obj := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))
	cnObj := makeTestObjectEntry(t, 1, false, true, types.BuildTS(7, 0))

	p, err := NewBaseHandlerWithObjEntries(
		context.Background(),
		ch,
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		[]*objectio.ObjectEntry{obj},
		[]*objectio.ObjectEntry{cnObj},
		false,
		mp,
		stubFS,
	)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.False(t, p.aobjHandle.IsEmpty())
	require.False(t, p.cnObjectHandle.IsEmpty())
}

func TestBaseHandleIsEmptyAndIsSmall(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	stubFS := &stubStatFileFS{existing: map[string]struct{}{}}
	ch := &ChangeHandler{
		scheduler: tasks.NewParallelJobScheduler(1),
		fs:        stubFS,
		mp:        mp,
	}
	defer ch.scheduler.Stop()

	p, err := NewBaseHandlerWithObjEntries(
		context.Background(),
		ch,
		types.BuildTS(1, 0),
		types.BuildTS(10, 0),
		nil, nil,
		false,
		mp,
		stubFS,
	)
	require.NoError(t, err)
	require.True(t, p.IsEmpty())
	require.True(t, p.IsSmall())
}

func TestGetObjectEntries(t *testing.T) {
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)

	tree := btree.NewBTreeGOptions[objectio.ObjectEntry](func(a, b objectio.ObjectEntry) bool {
		return a.ObjectShortName().ShortString() < b.ObjectShortName().ShortString()
	}, btree.Options{NoLocks: true})

	// appendable in range
	a1 := *makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))
	tree.Set(a1)

	// appendable after end (excluded)
	a2 := *makeTestObjectEntry(t, 1, true, false, types.BuildTS(25, 0))
	tree.Set(a2)

	// appendable deleted before start (excluded)
	a3 := *makeTestObjectEntry(t, 1, true, false, types.BuildTS(3, 0))
	a3.DeleteTime = types.BuildTS(8, 0)
	tree.Set(a3)

	// CN object in range
	cn1 := *makeTestObjectEntry(t, 1, false, true, types.BuildTS(15, 0))
	tree.Set(cn1)

	// CN object before start (excluded)
	cn2 := *makeTestObjectEntry(t, 1, false, true, types.BuildTS(5, 0))
	tree.Set(cn2)

	// TN non-appendable in range
	tn1 := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(15, 0))
	tree.Set(tn1)

	// TN non-appendable after end (excluded)
	tn2 := *makeTestObjectEntry(t, 1, false, false, types.BuildTS(25, 0))
	tree.Set(tn2)

	p := &baseHandle{changesHandle: &ChangeHandler{}}
	iter := tree.Iter()
	aobj, cnObj, tnByCreateTS, tnKeys := p.getObjectEntries(iter, start, end, false)
	iter.Release()

	require.Len(t, aobj, 1)
	require.Len(t, cnObj, 1)
	require.Len(t, tnByCreateTS, 1)
	require.Len(t, tnKeys, 1)
}

func TestShouldReadBlock(t *testing.T) {
	ch := &ChangeHandler{
		enableCommitTSBlockPrune: true,
		strictCommitTSBlockPrune: false,
	}
	p := &baseHandle{changesHandle: ch}
	h := &AObjectHandle{
		p:          p,
		blockPlans: make(map[string]*aobjBlockPlan),
		start:      types.BuildTS(10, 0),
		end:        types.BuildTS(20, 0),
	}

	t.Run("nil object", func(t *testing.T) {
		ok, err := h.shouldReadBlock(context.Background(), nil, 0)
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("prune disabled", func(t *testing.T) {
		ch.enableCommitTSBlockPrune = false
		obj := makeTestObjectEntry(t, 2, false, false, types.BuildTS(5, 0))
		ok, err := h.shouldReadBlock(context.Background(), obj, 0)
		require.NoError(t, err)
		require.True(t, ok)
		ch.enableCommitTSBlockPrune = true
	})

	t.Run("appendable object always read", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, true, false, types.BuildTS(5, 0))
		ok, err := h.shouldReadBlock(context.Background(), obj, 0)
		require.NoError(t, err)
		require.True(t, ok)
	})

	t.Run("cn object always read", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, true, types.BuildTS(5, 0))
		ok, err := h.shouldReadBlock(context.Background(), obj, 0)
		require.NoError(t, err)
		require.True(t, ok)
	})

	t.Run("pre-populated plan evaluable block overlap", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 2, false, false, types.BuildTS(5, 0))
		key := obj.ObjectShortName().ShortString()
		h.blockPlans[key] = &aobjBlockPlan{
			initialized:      true,
			evaluable:        true,
			shouldReadByBlks: []bool{true, false},
			totalBlocks:      2,
			evaluableBlocks:  2,
		}
		ok, err := h.shouldReadBlock(context.Background(), obj, 0)
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = h.shouldReadBlock(context.Background(), obj, 1)
		require.NoError(t, err)
		require.False(t, ok)
		delete(h.blockPlans, key)
	})

	t.Run("pre-populated plan non-evaluable non-strict returns true", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		key := obj.ObjectShortName().ShortString()
		h.blockPlans[key] = &aobjBlockPlan{
			initialized: true,
			evaluable:   false,
		}
		ch.strictCommitTSBlockPrune = false
		ok, err := h.shouldReadBlock(context.Background(), obj, 0)
		require.NoError(t, err)
		require.True(t, ok)
		delete(h.blockPlans, key)
	})

	t.Run("pre-populated plan non-evaluable strict returns error", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		key := obj.ObjectShortName().ShortString()
		h.blockPlans[key] = &aobjBlockPlan{
			initialized:         true,
			evaluable:           false,
			nonEvaluableReasons: map[string]int{"test": 1},
		}
		ch.strictCommitTSBlockPrune = true
		ok, err := h.shouldReadBlock(context.Background(), obj, 0)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
		require.False(t, ok)
		delete(h.blockPlans, key)
		ch.strictCommitTSBlockPrune = false
	})

	t.Run("block index out of range returns false", func(t *testing.T) {
		obj := makeTestObjectEntry(t, 1, false, false, types.BuildTS(5, 0))
		key := obj.ObjectShortName().ShortString()
		h.blockPlans[key] = &aobjBlockPlan{
			initialized:      true,
			evaluable:        true,
			shouldReadByBlks: []bool{true},
		}
		ok, err := h.shouldReadBlock(context.Background(), obj, 5) // out of range
		require.NoError(t, err)
		require.False(t, ok)
		delete(h.blockPlans, key)
	})
}

func TestNextPrefetchTarget(t *testing.T) {
	ch := &ChangeHandler{
		enableCommitTSBlockPrune: true,
		strictCommitTSBlockPrune: false,
	}
	p := &baseHandle{changesHandle: ch}
	obj := makeTestObjectEntry(t, 2, false, false, types.BuildTS(5, 0))
	key := obj.ObjectShortName().ShortString()
	h := &AObjectHandle{
		p:       p,
		objects: []*objectio.ObjectEntry{obj},
		blockPlans: map[string]*aobjBlockPlan{
			key: {
				initialized:      true,
				evaluable:        true,
				shouldReadByBlks: []bool{false, true}, // skip block 0, read block 1
				totalBlocks:      2,
				evaluableBlocks:  2,
			},
		},
		start: types.BuildTS(10, 0),
		end:   types.BuildTS(20, 0),
	}

	// First call should skip block 0, return block 1
	retObj, blk, ok, err := h.nextPrefetchTarget(context.Background(), nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint16(1), blk)
	require.Equal(t, obj, retObj)

	// Second call should return no more targets
	_, _, ok, err = h.nextPrefetchTarget(context.Background(), nil)
	require.NoError(t, err)
	require.False(t, ok)
}

// writeTestObjectWithCommitTS creates an in-memory object file with a commit-TS
// column and returns its ObjectEntry plus the FileService that holds it.
func writeTestObjectWithCommitTS(
	t *testing.T,
	mp *mpool.MPool,
	tsValues []types.TS,
) (*objectio.ObjectEntry, fileservice.FileService) {
	t.Helper()
	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName,
		fileservice.DisabledCacheConfig,
		nil,
	)
	require.NoError(t, err)

	writer := ioutil.ConstructWriter(
		0,
		[]uint16{0, objectio.SEQNUM_ROWID, objectio.SEQNUM_COMMITTS},
		-1, false, false, fs,
	)

	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_TS.ToType())

	var blk types.Blockid
	for i, ts := range tsValues {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(i), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1],
			types.NewRowid(&blk, uint32(i+1)), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], ts, false, mp))
	}
	bat.SetRowCount(len(tsValues))

	_, err = writer.WriteBatch(bat)
	require.NoError(t, err)
	blocks, _, err := writer.Sync(context.Background())
	require.NoError(t, err)
	require.True(t, len(blocks) > 0)

	stats := writer.Stats()
	require.NoError(t, objectio.SetObjectStatsBlkCnt(&stats, uint32(len(blocks))))

	entry := &objectio.ObjectEntry{
		ObjectStats: stats,
		CreateTime:  types.BuildTS(50, 0),
	}
	return entry, fs
}

func TestBlockCommitTSOverlapsRange_WithRealZonemap(t *testing.T) {
	mp := mpool.MustNewZero()
	// Commit-TS range: [100, 200]
	obj, fs := writeTestObjectWithCommitTS(t, mp, []types.TS{
		types.BuildTS(100, 0),
		types.BuildTS(150, 0),
		types.BuildTS(200, 0),
	})

	ctx := context.Background()
	metaLoc := obj.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &metaLoc, false, fs)
	require.NoError(t, err)
	dataMeta := meta.MustGetMeta(objectio.SchemaData)
	blk := dataMeta.GetBlockMeta(0)

	// Range that overlaps [100, 200]
	overlap, evaluable, _, _ := blockCommitTSOverlapsRange(
		blk, types.BuildTS(50, 0), types.BuildTS(120, 0),
	)
	require.True(t, evaluable, "block with TS zonemap should be evaluable")
	require.True(t, overlap, "range [50,120] overlaps commit-TS [100,200]")

	// Range completely after → no overlap
	overlap, evaluable, _, _ = blockCommitTSOverlapsRange(
		blk, types.BuildTS(300, 0), types.BuildTS(400, 0),
	)
	require.True(t, evaluable)
	require.False(t, overlap, "range [300,400] does not overlap commit-TS [100,200]")

	// Range completely before → no overlap
	overlap, evaluable, _, _ = blockCommitTSOverlapsRange(
		blk, types.BuildTS(1, 0), types.BuildTS(50, 0),
	)
	require.True(t, evaluable)
	require.False(t, overlap, "range [1,50] does not overlap commit-TS [100,200]")
}

func TestBuildBlockPlan_SuccessPath(t *testing.T) {
	mp := mpool.MustNewZero()
	// Object with commit-TS in [100, 200]
	obj, fs := writeTestObjectWithCommitTS(t, mp, []types.TS{
		types.BuildTS(100, 0),
		types.BuildTS(150, 0),
		types.BuildTS(200, 0),
	})

	sched := tasks.NewParallelJobScheduler(2)
	defer sched.Stop()

	ch := &ChangeHandler{
		enableCommitTSBlockPrune: true,
		strictCommitTSBlockPrune: false,
		scheduler:                sched,
	}
	h := &AObjectHandle{
		p:          &baseHandle{changesHandle: ch},
		fs:         fs,
		start:      types.BuildTS(50, 0),
		end:        types.BuildTS(120, 0),
		blockPlans: make(map[string]*aobjBlockPlan),
	}

	ctx := context.Background()
	plan := &aobjBlockPlan{}
	err := h.buildBlockPlan(ctx, obj, plan)
	require.NoError(t, err)
	require.True(t, plan.initialized)
	require.True(t, plan.evaluable, "should be evaluable with valid TS zonemap")
	require.Equal(t, 1, plan.totalBlocks)
	require.Equal(t, 1, plan.evaluableBlocks)
	require.Equal(t, 1, plan.overlapBlocks)
	require.Equal(t, 0, plan.prunedBlocks)
}

func TestBuildBlockPlan_PrunesBlock(t *testing.T) {
	mp := mpool.MustNewZero()
	// Object with commit-TS in [100, 200]
	obj, fs := writeTestObjectWithCommitTS(t, mp, []types.TS{
		types.BuildTS(100, 0),
		types.BuildTS(150, 0),
		types.BuildTS(200, 0),
	})

	sched := tasks.NewParallelJobScheduler(2)
	defer sched.Stop()

	ch := &ChangeHandler{
		enableCommitTSBlockPrune: true,
		strictCommitTSBlockPrune: false,
		scheduler:                sched,
	}
	// Range [300,400] does NOT overlap [100,200] → block should be pruned
	h := &AObjectHandle{
		p:          &baseHandle{changesHandle: ch},
		fs:         fs,
		start:      types.BuildTS(300, 0),
		end:        types.BuildTS(400, 0),
		blockPlans: make(map[string]*aobjBlockPlan),
	}

	ctx := context.Background()
	plan := &aobjBlockPlan{}
	err := h.buildBlockPlan(ctx, obj, plan)
	require.NoError(t, err)
	require.True(t, plan.evaluable)
	require.Equal(t, 1, plan.prunedBlocks, "block should be pruned — range doesn't overlap")
	require.Equal(t, 0, plan.overlapBlocks)
}

func TestShouldReadBlock_WithBuildBlockPlan(t *testing.T) {
	mp := mpool.MustNewZero()
	// Object with commit-TS in [100, 200]
	obj, fs := writeTestObjectWithCommitTS(t, mp, []types.TS{
		types.BuildTS(100, 0),
		types.BuildTS(150, 0),
		types.BuildTS(200, 0),
	})

	sched := tasks.NewParallelJobScheduler(2)
	defer sched.Stop()

	ch := &ChangeHandler{
		enableCommitTSBlockPrune: true,
		strictCommitTSBlockPrune: false,
		scheduler:                sched,
	}

	// Overlapping range: shouldReadBlock → true
	h := &AObjectHandle{
		p:          &baseHandle{changesHandle: ch},
		fs:         fs,
		start:      types.BuildTS(50, 0),
		end:        types.BuildTS(120, 0),
		blockPlans: make(map[string]*aobjBlockPlan),
	}
	read, err := h.shouldReadBlock(context.Background(), obj, 0)
	require.NoError(t, err)
	require.True(t, read, "block overlaps range → should read")

	// Non-overlapping range: shouldReadBlock → false
	h2 := &AObjectHandle{
		p:          &baseHandle{changesHandle: ch},
		fs:         fs,
		start:      types.BuildTS(300, 0),
		end:        types.BuildTS(400, 0),
		blockPlans: make(map[string]*aobjBlockPlan),
	}
	read, err = h2.shouldReadBlock(context.Background(), obj, 0)
	require.NoError(t, err)
	require.False(t, read, "block doesn't overlap range → should NOT read")
}

func TestUpdateCNTombstoneBatch_NilGuard(t *testing.T) {
	mp := mpool.MustNewZero()

	t.Run("nil batch", func(t *testing.T) {
		err := updateCNTombstoneBatch(nil, types.BuildTS(1, 0), nil, false, mp)
		require.Error(t, err)
	})

	t.Run("missing pk vector", func(t *testing.T) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.BuildTS(1, 0), false, mp))
		err := updateCNTombstoneBatch(bat, types.BuildTS(2, 0), nil, false, mp)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing pk vector")
	})
}

func TestUpdateCNDataBatch_NilGuard(t *testing.T) {
	mp := mpool.MustNewZero()

	t.Run("nil batch", func(t *testing.T) {
		err := updateCNDataBatch(nil, types.BuildTS(1, 0), nil, false, mp)
		require.Error(t, err)
	})

	t.Run("only ts column - no vectors after strip", func(t *testing.T) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.BuildTS(1, 0), false, mp))
		err := updateCNDataBatch(bat, types.BuildTS(2, 0), nil, false, mp)
		require.Error(t, err)
		require.Contains(t, err.Error(), "no vectors after stripping commit-ts")
	})
}

// TestCDCSchema_NoRowIDWhenRetainRowIDFalse locks the CDC-facing batch shapes:
// the disttae.NewChangesHandler path leaves retainRowID=false, and every batch
// mutator must produce output that contains no T_Rowid column. Regressions here
// would silently break CDC sinks that index columns by position.
func TestCDCSchema_NoRowIDWhenRetainRowIDFalse(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	assertNoRowID := func(t *testing.T, bat *batch.Batch) {
		t.Helper()
		for i, vec := range bat.Vecs {
			require.NotEqual(t, types.T_Rowid, vec.GetType().Oid,
				"CDC batch must not contain T_Rowid vec at idx=%d attrs=%v", i, bat.Attrs)
		}
		for _, attr := range bat.Attrs {
			require.NotEqual(t, catalog.Row_ID, attr,
				"CDC batch must not contain Row_ID attr; attrs=%v", bat.Attrs)
		}
	}

	t.Run("updateTombstoneBatch drops input rowid vec", func(t *testing.T) {
		bat := batch.NewWithSize(3)
		// Simulate a tombstone batch that happens to carry a rowid column.
		ridVec := vector.NewVec(types.T_Rowid.ToType())
		blk := types.Blockid{}
		require.NoError(t, vector.AppendFixed(ridVec, types.NewRowid(&blk, 0), false, mp))
		pkVec := vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixed(pkVec, int64(7), false, mp))
		tsVec := vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(100, 0), false, mp))
		bat.Vecs[0] = ridVec
		bat.Vecs[1] = pkVec
		bat.Vecs[2] = tsVec
		bat.SetRowCount(1)

		require.NoError(t, updateTombstoneBatch(
			bat, types.BuildTS(50, 0), types.BuildTS(150, 0), nil, false, nil, nil, nil, false, mp))

		require.Equal(t, []string{
			objectio.TombstoneAttr_PK_Attr,
			objectio.DefaultCommitTS_Attr,
		}, bat.Attrs)
		require.Equal(t, 2, len(bat.Vecs))
		assertNoRowID(t, bat)
		bat.Clean(mp)
	})

	t.Run("persisted tombstone drops and filters abort vec", func(t *testing.T) {
		bat := batch.NewWithSize(4)
		bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_TS.ToType())
		bat.Vecs[3] = vector.NewVec(types.T_bool.ToType())
		var blk types.Blockid
		for i, aborted := range []bool{false, true} {
			require.NoError(t, vector.AppendFixed(
				bat.Vecs[0], types.NewRowid(&blk, uint32(i)), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(i+1), false, mp))
			require.NoError(t, vector.AppendFixed(
				bat.Vecs[2], types.BuildTS(int64(100+i), 0), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[3], aborted, false, mp))
		}
		bat.SetRowCount(2)
		layout := objectio.SpecialColumnLayout{
			PhysicalAddr: objectio.InvalidSpecialColumnPosition,
			CommitTS:     2,
			Abort:        3,
		}
		require.NoError(t, updateTombstoneBatch(
			bat,
			types.BuildTS(50, 0),
			types.BuildTS(150, 0),
			nil,
			false,
			nil,
			&layout,
			nil,
			false,
			mp,
		))
		require.Len(t, bat.Vecs, 2)
		require.Equal(t, types.T_int64, bat.Vecs[0].GetType().Oid)
		require.Equal(t, types.T_TS, bat.Vecs[1].GetType().Oid)
		require.Equal(t, 1, bat.RowCount())
		require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0))
		bat.Clean(mp)
	})

	t.Run("updateDataBatch drops input rowid vec", func(t *testing.T) {
		bat := batch.NewWithSize(4)
		bat.SetAttributes([]string{catalog.Row_ID, "a", "b", objectio.DefaultCommitTS_Attr})
		ridVec := vector.NewVec(types.T_Rowid.ToType())
		blk := types.Blockid{}
		require.NoError(t, vector.AppendFixed(ridVec, types.NewRowid(&blk, 0), false, mp))
		aVec := vector.NewVec(types.T_int32.ToType())
		require.NoError(t, vector.AppendFixed(aVec, int32(1), false, mp))
		bVec := vector.NewVec(types.T_int32.ToType())
		require.NoError(t, vector.AppendFixed(bVec, int32(10), false, mp))
		tsVec := vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(100, 0), false, mp))
		bat.Vecs[0] = ridVec
		bat.Vecs[1] = aVec
		bat.Vecs[2] = bVec
		bat.Vecs[3] = tsVec
		bat.SetRowCount(1)

		require.NoError(t, updateDataBatch(
			bat, types.BuildTS(50, 0), types.BuildTS(150, 0), nil, nil, nil, false, mp))

		assertNoRowID(t, bat)
		// Trailing column must remain commit_ts.
		require.Equal(t, types.T_TS, bat.Vecs[len(bat.Vecs)-1].GetType().Oid)
		require.Equal(t, objectio.DefaultCommitTS_Attr, bat.Attrs[len(bat.Attrs)-1])
		bat.Clean(mp)
	})

	t.Run("fillInDeleteBatch produces 2-col layout", func(t *testing.T) {
		// RowEntry.Batch layout expected by fillInDeleteBatch: [Rowid, TS, pk]
		src := batch.NewWithSize(3)
		ridVec := vector.NewVec(types.T_Rowid.ToType())
		blk := types.Blockid{}
		require.NoError(t, vector.AppendFixed(ridVec, types.NewRowid(&blk, 0), false, mp))
		tsSrc := vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(tsSrc, types.BuildTS(100, 0), false, mp))
		pkVec := vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixed(pkVec, int64(42), false, mp))
		src.Vecs[0] = ridVec
		src.Vecs[1] = tsSrc
		src.Vecs[2] = pkVec
		src.SetRowCount(1)

		entry := &RowEntry{Batch: src, Offset: 0, Time: types.BuildTS(100, 0)}
		var out *batch.Batch
		fillInDeleteBatch(&out, entry, false, mp)
		require.NotNil(t, out)
		require.Equal(t, []string{
			objectio.TombstoneAttr_PK_Attr,
			objectio.DefaultCommitTS_Attr,
		}, out.Attrs)
		require.Equal(t, 2, len(out.Vecs))
		assertNoRowID(t, out)
		out.Clean(mp)
		src.Clean(mp)
	})

	t.Run("fillInInsertBatch omits rowid column", func(t *testing.T) {
		// RowEntry.Batch layout: [Rowid, TS, pk, val]; src.Attrs[2:] = [pk, val]
		src := batch.NewWithSize(4)
		src.SetAttributes([]string{catalog.Row_ID, objectio.DefaultCommitTS_Attr, "pk", "val"})
		ridVec := vector.NewVec(types.T_Rowid.ToType())
		blk := types.Blockid{}
		require.NoError(t, vector.AppendFixed(ridVec, types.NewRowid(&blk, 0), false, mp))
		tsSrc := vector.NewVec(types.T_TS.ToType())
		require.NoError(t, vector.AppendFixed(tsSrc, types.BuildTS(100, 0), false, mp))
		pkVec := vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixed(pkVec, int64(7), false, mp))
		valVec := vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixed(valVec, int64(70), false, mp))
		src.Vecs[0] = ridVec
		src.Vecs[1] = tsSrc
		src.Vecs[2] = pkVec
		src.Vecs[3] = valVec
		src.SetRowCount(1)

		entry := &RowEntry{Batch: src, Offset: 0, Time: types.BuildTS(100, 0)}
		var out *batch.Batch
		fillInInsertBatch(&out, entry, false, nil, mp)
		require.NotNil(t, out)
		require.Equal(t, []string{"pk", "val", objectio.DefaultCommitTS_Attr}, out.Attrs)
		require.Equal(t, 3, len(out.Vecs))
		assertNoRowID(t, out)
		// Trailing column must be commit_ts.
		require.Equal(t, types.T_TS, out.Vecs[len(out.Vecs)-1].GetType().Oid)
		out.Clean(mp)
		src.Clean(mp)
	})

	t.Run("fillInInsertBatch normalizes physical seqnums to logical order", func(t *testing.T) {
		src := batch.NewWithSize(5)
		src.SetAttributes([]string{catalog.Row_ID, objectio.DefaultCommitTS_Attr, "id", "payload", "added"})
		for i, typ := range []types.T{types.T_Rowid, types.T_TS, types.T_int32, types.T_int32, types.T_int32} {
			src.Vecs[i] = vector.NewVec(typ.ToType())
		}
		blk := types.Blockid{}
		require.NoError(t, vector.AppendFixed(src.Vecs[0], types.NewRowid(&blk, 0), false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[1], types.BuildTS(100, 0), false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[2], int32(1), false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[3], int32(99), false, mp))
		require.NoError(t, vector.AppendFixed(src.Vecs[4], int32(7), false, mp))
		src.SetRowCount(1)
		entry := &RowEntry{Batch: src, Offset: 0, Time: types.BuildTS(100, 0)}
		var out *batch.Batch
		fillInInsertBatch(&out, entry, false, []uint16{2, 0, 1}, mp)
		require.Equal(t, []string{"added", "id", "payload", objectio.DefaultCommitTS_Attr}, out.Attrs)
		require.Equal(t, int32(7), vector.GetFixedAtNoTypeCheck[int32](out.Vecs[0], 0))
		require.Equal(t, int32(1), vector.GetFixedAtNoTypeCheck[int32](out.Vecs[1], 0))
		require.Equal(t, int32(99), vector.GetFixedAtNoTypeCheck[int32](out.Vecs[2], 0))
		out.Clean(mp)
		src.Clean(mp)
	})
}

func writeTestWideObjectWithCommitTS(
	t *testing.T,
	mp *mpool.MPool,
	rows, payloadBytes int,
) (*objectio.ObjectEntry, fileservice.FileService) {
	t.Helper()
	widths := make([]int, rows)
	for i := range widths {
		widths[i] = payloadBytes
	}
	return writeTestVaryingWidthObjectWithCommitTS(t, mp, widths)
}

func writeTestVaryingWidthObjectWithCommitTS(
	t *testing.T,
	mp *mpool.MPool,
	widths []int,
) (*objectio.ObjectEntry, fileservice.FileService) {
	t.Helper()
	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	writer := ioutil.ConstructWriter(
		0, []uint16{0, objectio.SEQNUM_ROWID, objectio.SEQNUM_COMMITTS},
		-1, false, false, fs,
	)
	// This helper covers both chunked and legacy reader windows. Production
	// direct writers are fail-closed; tests that need the new format opt in.
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_TS.ToType())
	var blk types.Blockid
	for i, width := range widths {
		payload := []byte(strings.Repeat("w", width))
		rowKey := uint64(i)
		copy(payload, types.EncodeUint64(&rowKey))
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], payload, false, mp))
		require.NoError(t, vector.AppendFixed(
			bat.Vecs[1], types.NewRowid(&blk, uint32(i+1)), false, mp,
		))
		require.NoError(t, vector.AppendFixed(
			bat.Vecs[2], types.BuildTS(100, uint32(i)), false, mp,
		))
	}
	bat.SetRowCount(len(widths))
	_, err = writer.WriteBatch(bat)
	require.NoError(t, err)
	blocks, _, err := writer.Sync(context.Background())
	require.NoError(t, err)
	bat.Clean(mp)
	stats := writer.Stats()
	require.NoError(t, objectio.SetObjectStatsBlkCnt(&stats, uint32(len(blocks))))
	return &objectio.ObjectEntry{ObjectStats: stats, CreateTime: types.BuildTS(150, 0)}, fs
}

func TestRangeWindowRestoresOnlyMissingColumnTags(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	enum := types.T_enum.ToType()
	enum.SetEnumEncoding(types.EnumEncodingFramed)
	enum.SetEnumCollation(types.EnumCollationUTF8Bin)
	set := types.T_uint64.ToType()
	set.SetEnumCollation(types.EnumCollationGeneralCI)
	text := types.New(types.T_varchar, 24, 0)
	text.Charset = types.CharsetUTF8
	tags := rangeColumnTags([]uint16{9, 4, 6}, []types.Type{enum, set, text})
	require.Empty(t, rangeColumnTags([]uint16{9}, nil))
	require.Empty(t, rangeColumnTags([]uint16{9}, []types.Type{types.T_uint64.ToType()}))

	// Sparse seqnums and a different physical order must not mislabel columns.
	b := batch.NewWithSize(4)
	defer b.Clean(mp)
	b.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
	b.Vecs[1] = vector.NewVec(types.New(types.T_varchar, 24, 0))
	b.Vecs[2] = vector.NewVec(types.T_enum.ToType())
	b.Vecs[3] = vector.NewVec(types.T_enum.ToType())
	w := persistedBlockWindow{batch: b, seqnums: []uint16{4, 6, 9, 12}}
	w.restoreColumnTypes(tags)
	require.Equal(t, set, *b.Vecs[0].GetType())
	require.Equal(t, text, *b.Vecs[1].GetType())
	require.Equal(t, enum, *b.Vecs[2].GetType())
	require.Equal(t, types.T_enum.ToType(), *b.Vecs[3].GetType())

	for _, other := range []types.Type{
		types.New(types.T_varchar, 16, 0), types.New(types.T_varchar, 24, 1),
		types.New(types.T_char, 24, 0), {Oid: types.T_varchar, Size: text.Size, Width: 24, Charset: types.CharsetUTF8MB4Bin},
	} {
		b.Vecs[1].SetType(other)
		w.restoreColumnTypes(tags)
		require.Equal(t, other, *b.Vecs[1].GetType())
	}
	enum.SetEnumCollation(types.EnumCollationGeneralCI)
	b.Vecs[2].SetType(enum)
	w.restoreColumnTypes(tags)
	require.Equal(t, enum, *b.Vecs[2].GetType())
}

func TestRangeInterleavedEnumRowsStayInOneSpillBatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	logical := types.T_enum.ToType()
	logical.SetEnumEncoding(types.EnumEncodingFramed)
	logical.SetEnumCollation(types.EnumCollationUTF8Bin)
	tags := rangeColumnTags([]uint16{3}, []types.Type{logical})
	object, replay := batch.NewWithSize(1), batch.NewWithSize(1)
	defer object.Clean(mp)
	defer replay.Clean(mp)
	object.Vecs[0] = vector.NewVec(types.T_enum.ToType())
	replay.Vecs[0] = vector.NewVec(logical)
	require.NoError(t, vector.AppendFixed(object.Vecs[0], types.Enum(1), false, mp))
	require.NoError(t, vector.AppendFixed(replay.Vecs[0], types.Enum(2), false, mp))
	object.SetRowCount(1)
	replay.SetRowCount(1)
	w := persistedBlockWindow{batch: object, seqnums: []uint16{3}}
	w.restoreColumnTypes(tags)
	var out *batch.Batch
	defer func() {
		if out != nil {
			out.Clean(mp)
		}
	}()
	for i := 0; i < 64; i++ {
		src := object
		if i%2 == 1 {
			src = replay
		}
		require.NoError(t, appendMergedSpillRow(&out, src, 0, mp, func() error {
			t.Fatal("unexpected spill at a physical/logical type boundary")
			return nil
		}))
	}
	require.Equal(t, 64, out.RowCount())
	for i, v := range vector.MustFixedColWithTypeCheck[types.Enum](out.Vecs[0]) {
		require.Equal(t, types.Enum(1+i%2), v)
	}
}
