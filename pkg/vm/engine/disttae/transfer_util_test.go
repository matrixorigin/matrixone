// Copyright 2021-2024 Matrix Origin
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

package disttae

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/stretchr/testify/require"
)

func TestDeletedObjectFilterUsesExactTransferWindow(t *testing.T) {
	emptyFilter := newDeletedObjectFilter(nil)
	require.False(t, emptyFilter(objectio.MockObjectName().ObjectId()))

	deletedName := objectio.MockObjectName()
	var deletedStats objectio.ObjectStats
	require.NoError(t, objectio.SetObjectStatsObjectName(&deletedStats, deletedName))

	filter := newDeletedObjectFilter([]objectio.ObjectStats{deletedStats})
	require.True(t, filter(deletedName.ObjectId()))

	// A live appendable object has no entry in PartitionState's persisted-object
	// index. It must not be mistaken for an object deleted in this window.
	liveAppendableName := objectio.MockObjectName()
	require.False(t, filter(liveAppendableName.ObjectId()))

	// Nor should an object deleted before a previous transfer window be moved
	// again merely because its tombstone shares a file with an affected object.
	previouslyDeletedName := objectio.MockObjectName()
	require.False(t, filter(previouslyDeletedName.ObjectId()))
}

func TestTransferBatchLimit(t *testing.T) {
	tests := []struct {
		name      string
		rowCount  int
		byteSize  int
		checkSize bool
		want      bool
	}{
		{name: "empty", byteSize: transferBatchSizeLimit, checkSize: true},
		{
			name:     "below both limits",
			rowCount: transferBatchRowLimit - 1,
			byteSize: transferBatchSizeLimit - 1,
		},
		{
			name:     "above row limit",
			rowCount: transferBatchRowLimit + 1,
			want:     true,
		},
		{
			name:     "row limit",
			rowCount: transferBatchRowLimit,
			want:     true,
		},
		{
			name:      "size limit when checked",
			rowCount:  1,
			byteSize:  transferBatchSizeLimit,
			checkSize: true,
			want:      true,
		},
		{
			name:     "size check deferred",
			rowCount: 1,
			byteSize: transferBatchSizeLimit,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, transferBatchLimitReached(
				test.rowCount, test.byteSize, test.checkSize))
		})
	}
	t.Run("wide input and reset", func(t *testing.T) {
		mp := mpool.MustNewZero()
		func() {
			staged := batch.NewWithTypes([]types.Type{
				types.T_Rowid.ToType(), types.T_varchar.ToType(), types.T_int32.ToType(), types.T_int32.ToType(),
			}, mp)
			defer staged.Clean(mp)
			key := make([]byte, types.MaxVarcharLen)
			rowid := types.NewRowIDWithObjectIDBlkNumAndRowID(objectio.NewObjectid(), 0, 0)
			lastSize := 0
			for !transferBatchLimitReached(staged.RowCount(), staged.Size(), true) {
				lastSize = staged.Size()
				require.NoError(t, vector.AppendFixed(staged.Vecs[0], rowid, false, mp))
				require.NoError(t, vector.AppendBytes(staged.Vecs[1], key, false, mp))
				for _, v := range staged.Vecs[2:] {
					require.NoError(t, vector.AppendFixed(v, int32(0), false, mp))
				}
				staged.SetRowCount(staged.Vecs[0].Length())
			}
			require.Less(t, lastSize, transferBatchSizeLimit)
			require.GreaterOrEqual(t, staged.Size(), transferBatchSizeLimit)
			require.Less(t, staged.RowCount(), int(transferBatchRowLimit))
			require.LessOrEqual(t, staged.Size()-lastSize, len(key)+types.RowidSize+types.VarlenaSize+8)
			for _, v := range staged.Vecs {
				v.Reset(*v.GetType())
			}
			staged.SetRowCount(0)
			require.Zero(t, staged.Size(), "retained capacity cannot trigger another flush")
			require.False(t, transferBatchLimitReached(staged.RowCount(), staged.Size(), true))
			require.NoError(t, vector.AppendBytes(staged.Vecs[1], []byte("inline"), false, mp))
			require.Less(t, staged.Size(), transferBatchSizeLimit)
		}()
		require.Zero(t, mp.CurrNB())
	})

}

func TestTransferFlowBatchesAcrossObjectBlocks(t *testing.T) {
	mp := mpool.MustNewZero()
	ctx := context.Background()
	objectID := objectio.NewObjectid()
	rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(objectID, 0, 0)
	rowCount := int(objectio.BlockMaxRows)

	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(
		input.Vecs[0], makeRepeated(rowID, rowCount), nil, mp))
	require.NoError(t, vector.AppendFixedList(
		input.Vecs[1], makeRepeated(int64(1), rowCount), nil, mp))
	input.SetRowCount(rowCount)
	defer input.Clean(mp)

	staged := batch.NewWithSize(2)
	staged.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	staged.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	flow := &TransferFlow{
		isObjectDeletedFn: func(*objectio.ObjectId) bool { return true },
		staged:            staged,
		mp:                mp,
	}
	flow.transferred.objDetails = make(map[string]int)
	defer flow.staged.Clean(mp)

	// The former one-block policy invoked RowID lookup after the first call.
	// Keeping both blocks staged proves the expensive lookup setup is amortized
	// without changing which rows are selected for transfer.
	require.NoError(t, flow.processOneBatch(ctx, input))
	require.Equal(t, rowCount, flow.staged.RowCount())
	require.NoError(t, flow.processOneBatch(ctx, input))
	require.Equal(t, rowCount*2, flow.staged.RowCount())
	require.Equal(t, rowCount*2, flow.transferred.rowCnt)
}

// transferTestReader appends batches of rows rows, of keys counting up, to the
// batch it is given, then ends or fails.
type transferTestReader struct {
	engine.Reader
	objectID      objectio.ObjectId
	batches, rows int
	err           error

	reads int
	seen  map[*batch.Batch]int
}

func (r *transferTestReader) Read(
	_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, bat *batch.Batch,
) (bool, error) {
	r.seen[bat]++
	if bat.RowCount() != 0 || bat.Vecs[0].Length() != 0 {
		return false, moerr.NewInternalErrorNoCtx("the reader got a batch that is not empty")
	}
	if r.reads == r.batches {
		return r.err == nil, r.err
	}
	for i := range r.rows {
		rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(r.objectID, 0, uint32(i))
		if err := vector.AppendFixed(bat.Vecs[0], rowID, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[1], int64(r.reads*r.rows+i), false, mp); err != nil {
			return false, err
		}
	}
	bat.SetRowCount(r.rows)
	r.reads++
	return false, nil
}

// The source is read into one buffer, which goes back to the list however the
// read ends.
func TestTransferFlowReusesReadBuffer(t *testing.T) {
	for _, readErr := range []error{nil, moerr.NewInternalErrorNoCtx("read failed")} {
		mp := mpool.MustNewZero()
		reader := &transferTestReader{
			objectID: objectio.NewObjectid(), batches: 50, rows: 100,
			err: readErr, seen: make(map[*batch.Batch]int),
		}
		flow := &TransferFlow{
			attrTypes:         []types.Type{types.T_Rowid.ToType(), types.T_int64.ToType()},
			buffer:            batch.NewFreeListWithLimit(mpool.MB * 8),
			sourcer:           reader,
			isObjectDeletedFn: func(*objectio.ObjectId) bool { return true },
			mp:                mp,
		}
		flow.transferred.objDetails = make(map[string]int)

		require.ErrorIs(t, flow.processSource(context.Background()), readErr)
		require.Len(t, reader.seen, 1, "one buffer for every read")
		require.Equal(t, 1, flow.buffer.Len(), "and it is put back")

		// every row of every read is staged once, in order
		require.Equal(t, reader.batches*reader.rows, flow.staged.RowCount())
		keys := vector.MustFixedColWithTypeCheck[int64](flow.staged.Vecs[1])
		for i, key := range keys {
			require.Equal(t, int64(i), key)
		}
		flow.staged.Clean(mp)
		flow.buffer.Close(mp)
		require.Zero(t, mp.CurrNB())
	}
}

func makeRepeated[T any](value T, count int) []T {
	values := make([]T, count)
	for i := range values {
		values[i] = value
	}
	return values
}

func TestTransferFlowStagesOnlyObjectsDeletedInWindow(t *testing.T) {
	mp := mpool.MustNewZero()
	ctx := context.Background()
	state := logtailreplay.NewPartitionState("", false, 42, false)
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)

	// Reproduce the root ownership boundary: CN intentionally does not add a
	// live appendable object's create event to the persisted-object index.
	liveAppendableID := objectio.NewObjectid()
	liveAppendableStats := objectio.NewObjectStatsWithObjectID(
		&liveAppendableID, true, false, false)
	require.NoError(t, objectio.SetObjectStatsSize(liveAppendableStats, 1))
	// Feed a live logtail object-list event, not the checkpoint callback.
	liveBatch := batch.NewWithSize(10)
	defer liveBatch.Clean(mp)
	var err error
	for i := range liveBatch.Vecs {
		liveBatch.Vecs[i], err = vector.NewConstFixed(types.T_TS.ToType(), types.BuildTS(5, 0), 1, mp)
		require.NoError(t, err)
	}
	liveBatch.Vecs[2].Free(mp)
	liveBatch.Vecs[2], err = vector.NewConstBytes(types.T_binary.ToType(), liveAppendableStats.Marshal(), 1, mp)
	require.NoError(t, err)
	liveBatch.Vecs[6].Free(mp)
	liveBatch.Vecs[6], err = vector.NewConstFixed(types.T_TS.ToType(), types.TS{}, 1, mp)
	require.NoError(t, err)
	liveBatch.SetRowCount(1)
	liveEncoded, err := liveBatch.MarshalBinary()
	require.NoError(t, err)
	state.HandleDataObjectList(ctx, &api.Entry{Bat: api.NewEncodedBatch(liveEncoded)}, nil, mp)
	_, exists := state.GetObject(*liveAppendableStats.ObjectShortName())
	require.False(t, exists)

	// A persisted source object visible at start is deleted during the window,
	// and a replacement object is created by the same merge.
	deletedID := objectio.NewObjectid()
	deletedStats := objectio.NewObjectStatsWithObjectID(
		&deletedID, false, false, false)
	require.NoError(t, objectio.SetObjectStatsSize(deletedStats, 1))
	require.NoError(t, state.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
		ObjectStats: *deletedStats,
		CreateTime:  types.BuildTS(5, 0),
		DeleteTime:  types.BuildTS(15, 0),
	}, false))

	replacementID := objectio.NewObjectid()
	replacementStats := objectio.NewObjectStatsWithObjectID(
		&replacementID, false, false, false)
	require.NoError(t, objectio.SetObjectStatsSize(replacementStats, 1))
	require.NoError(t, state.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
		ObjectStats: *replacementStats,
		CreateTime:  types.BuildTS(15, 0),
	}, false))

	newDataObjects, deletedObjects := state.CollectObjectsBetween(start, end)
	require.Len(t, newDataObjects, 1)
	require.Equal(t, replacementID, *newDataObjects[0].ObjectName().ObjectId())
	require.Len(t, deletedObjects, 1)
	require.Equal(t, deletedID, *deletedObjects[0].ObjectName().ObjectId())

	liveAppendableName := liveAppendableStats.ObjectName()
	deletedName := deletedStats.ObjectName()

	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	defer input.Clean(mp)

	liveRowID := types.NewRowIDWithObjectIDBlkNumAndRowID(
		*liveAppendableName.ObjectId(), 0, 0,
	)
	deletedRowID := types.NewRowIDWithObjectIDBlkNumAndRowID(
		*deletedName.ObjectId(), 0, 0,
	)
	require.NoError(t, vector.AppendFixed(input.Vecs[0], liveRowID, false, mp))
	require.NoError(t, vector.AppendFixed(input.Vecs[1], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(input.Vecs[0], deletedRowID, false, mp))
	require.NoError(t, vector.AppendFixed(input.Vecs[1], int64(2), false, mp))
	input.SetRowCount(2)

	staged := batch.NewWithSize(2)
	staged.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	staged.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	flow := &TransferFlow{
		isObjectDeletedFn: newDeletedObjectFilter(deletedObjects),
		staged:            staged,
		mp:                mp,
	}
	flow.transferred.objDetails = make(map[string]int)
	defer flow.staged.Clean(mp)

	require.NoError(t, flow.processOneBatch(ctx, input))
	require.Equal(t, 1, flow.staged.RowCount())
	require.Equal(t, deletedRowID,
		vector.MustFixedColWithTypeCheck[types.Rowid](flow.staged.Vecs[0])[0])
	require.Equal(t, int64(2),
		vector.MustFixedColWithTypeCheck[int64](flow.staged.Vecs[1])[0])
	require.Equal(t, 1, flow.transferred.rowCnt)
	require.Equal(t, map[string]int{deletedName.ObjectId().ShortStringEx(): 1},
		flow.transferred.objDetails)
}

func BenchmarkDeletedObjectFilter(b *testing.B) {
	for _, objectCount := range []int{1, 16, 256, 4096} {
		deletedObjects := make([]objectio.ObjectStats, objectCount)
		for i := range deletedObjects {
			require.NoError(b, objectio.SetObjectStatsObjectName(
				&deletedObjects[i], objectio.MockObjectName()))
		}

		b.Run(fmt.Sprintf("build/%d", objectCount), func(b *testing.B) {
			b.ReportAllocs()
			var filter func(*objectio.ObjectId) bool
			for i := 0; i < b.N; i++ {
				filter = newDeletedObjectFilter(deletedObjects)
			}
			runtime.KeepAlive(filter)
		})

		filter := newDeletedObjectFilter(deletedObjects)
		objectID := deletedObjects[objectCount-1].ObjectName().ObjectId()
		b.Run(fmt.Sprintf("lookup/%d", objectCount), func(b *testing.B) {
			b.ReportAllocs()
			var deleted bool
			for i := 0; i < b.N; i++ {
				deleted = filter(objectID)
			}
			runtime.KeepAlive(deleted)
		})
	}
}

func TestTransferTombstoneBlocks(t *testing.T) {
	ctx := context.Background()
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()) }()
	seg := objectio.NewSegmentid()
	id := func(n uint16) *objectio.ObjectId {
		return objectio.NewObjectidWithSegmentIDAndNum(seg, n)
	}
	deleted := func(nums ...uint16) []objectio.ObjectStats {
		stats := make([]objectio.ObjectStats, 0, len(nums))
		for _, n := range nums {
			stats = append(stats, *objectio.NewObjectStatsWithObjectID(id(n), false, true, false))
		}
		return stats
	}
	// Blocks 1 and 2 share an object. Block 1 also contains two different
	// objects. Cross the 255/256 boundary to exercise numeric ObjectID ordering.
	w, err := ioutil.NewBlockWriterNew(fs, objectio.MockObjectName(), 0, []uint16{0, 1}, true)
	require.NoError(t, err)
	w.SetPrimaryKey(0)
	b := batch.NewWithSize(2)
	b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	b.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	defer b.Clean(mp)
	rows := make([]types.Rowid, objectio.BlockMaxRows)
	keys := make([]int64, len(rows))
	for block, pair := range [][2]uint16{{1, 1}, {255, 256}, {256, 256}, {300, 300}} {
		b.CleanOnlyData()
		for i := range rows {
			file := pair[i/(len(rows)/2)]
			rows[i] = types.NewRowIDWithObjectIDBlkNumAndRowID(*id(file), uint16(block), uint32(i))
			keys[i] = int64(block*len(rows) + i)
		}
		require.NoError(t, vector.AppendFixedList(b.Vecs[0], rows, nil, mp))
		require.NoError(t, vector.AppendFixedList(b.Vecs[1], keys, nil, mp))
		b.SetRowCount(len(rows))
		_, err = w.WriteBatch(b)
		require.NoError(t, err)
	}
	_, _, err = w.Sync(ctx)
	require.NoError(t, err)
	stats := w.GetObjectStats()
	require.EqualValues(t, 4, stats.BlkCnt())
	for _, tc := range []struct {
		name string
		ids  []uint16
		want []uint16
	}{
		{"outside object", []uint16{400}, nil},
		{"gap inside object", []uint16{2}, nil},
		{"lower endpoint", []uint16{255}, []uint16{1}},
		{"spans blocks", []uint16{256}, []uint16{1, 2}},
		{"shared block once", []uint16{256, 255}, []uint16{1, 2}},
		{"sparse", []uint16{300, 1}, []uint16{0, 3}},
		{"dense", []uint16{300, 256, 1, 255}, []uint16{0, 1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, n, err := transferTombstoneBlocks(ctx, fs, deleted(tc.ids...), []objectio.ObjectStats{stats})
			require.NoError(t, err)
			require.Equal(t, min(1, len(tc.want)), n)
			require.Equal(t, len(tc.want), blocks.Len())
			for i, j := range tc.want {
				require.Equal(t, stats.ConstructBlockInfo(j), *blocks.Get(i))
			}
		})
	}
	// A missing object summary cannot prove that its blocks are disjoint.
	unknown := stats
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&unknown, make(objectio.ZoneMap, len(stats.SortKeyZoneMap()))))
	blocks, n, err := transferTombstoneBlocks(ctx, fs, deleted(1), []objectio.ObjectStats{unknown})
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, 1, blocks.Len())
	require.Equal(t, stats.ConstructBlockInfo(0), *blocks.Get(0))

	// Never return a partial plan if a later object cannot be read.
	missing := stats
	require.NoError(t, objectio.SetObjectStatsObjectName(&missing, objectio.MockObjectName()))
	blocks, n, err = transferTombstoneBlocks(ctx, fs, deleted(1), []objectio.ObjectStats{stats, missing})
	require.Error(t, err)
	require.Zero(t, n)
	require.Empty(t, blocks)
}
