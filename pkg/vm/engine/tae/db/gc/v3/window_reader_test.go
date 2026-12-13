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

package gc

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/stretchr/testify/require"
)

type windowDataRead struct {
	entries int
	policy  fileservice.Policy
}

type windowReaderTrackingFS struct {
	fileservice.FileService
	reads   []windowDataRead
	failure error
}

func (f *windowReaderTrackingFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	// Object metadata is read with one entry; the data read has one entry per column.
	if len(v.Entries) > 1 {
		f.reads = append(f.reads, windowDataRead{len(v.Entries), v.Policy})
		if f.failure != nil {
			return f.failure
		}
	}
	return f.FileService.Read(ctx, v)
}

func makeWindowReaderFixture(t *testing.T, blockCount int) (*GCWindow, fileservice.FileService, *mpool.MPool, []objectio.ObjectStats) {
	t.Helper()
	ctx := t.Context()
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	fs, err := fileservice.NewMemoryFS("window-reader", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	writer := ioutil.ConstructWriter(ObjectTableVersion, ObjectTableSeqnums, -1, false, false, fs)
	expected := make([]objectio.ObjectStats, blockCount)
	for i := range expected {
		id := types.NewObjectid()
		expected[i] = *objectio.NewObjectStatsWithObjectID(&id, false, true, true)
		bat := NewObjectTableBatch()
		t.Cleanup(func() { bat.Clean(mp) })
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], expected[i][:], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(int64(10+i), 0), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], types.BuildTS(int64(20+i), 0), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[3], uint64(100+i), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], uint64(200+i), false, mp))
		bat.SetRowCount(1)
		_, err = writer.WriteBatch(bat)
		require.NoError(t, err)
	}
	blocks, _, err := writer.Sync(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, blockCount)
	for _, block := range blocks {
		require.False(t, block.BlockHeader().Appendable())
	}
	stats := writer.GetObjectStats()
	require.Equal(t, uint32(blockCount), stats.BlkCnt())
	window := NewGCWindow(mp, fs)
	t.Cleanup(window.Close)
	window.files = []objectio.ObjectStats{stats}
	return window, fs, mp, expected
}

func requireWindowReaderRow(t *testing.T, bat *batch.Batch, expected objectio.ObjectStats, i int) {
	t.Helper()
	require.Equal(t, 1, bat.RowCount())
	require.Len(t, bat.Vecs, 5)
	require.Equal(t, expected[:], bat.Vecs[0].GetBytesAt(0))
	require.Equal(t, types.BuildTS(int64(10+i), 0), vector.GetFixedAtNoTypeCheck[types.TS](bat.Vecs[1], 0))
	require.Equal(t, types.BuildTS(int64(20+i), 0), vector.GetFixedAtNoTypeCheck[types.TS](bat.Vecs[2], 0))
	require.Equal(t, uint64(100+i), vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[3], 0))
	require.Equal(t, uint64(200+i), vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[4], 0))
}

func requireWindowDataReads(t *testing.T, fs *windowReaderTrackingFS, entries ...int) {
	t.Helper()
	require.Len(t, fs.reads, len(entries))
	wantPolicy := fileservice.Policy(fileservice.SkipAllCache | fileservice.MemoryCacheNoEvict)
	for i, count := range entries {
		require.Equal(t, count, fs.reads[i].entries)
		require.Equal(t, wantPolicy, fs.reads[i].policy&wantPolicy)
	}
}

func TestGCWindowFilesReaderGroupedBlocks(t *testing.T) {
	ctx := t.Context()
	window, fs, mp, expected := makeWindowReaderFixture(t, 2)
	tracking := &windowReaderTrackingFS{FileService: fs}

	// Opening a fresh reader must fetch the source again, not retain a writable batch.
	for pass := 0; pass < 2; pass++ {
		func() {
			reader := window.MakeFilesReader(ctx, tracking)
			defer reader.Close()
			first, second := NewObjectTableBatch(), NewObjectTableBatch()
			defer first.Clean(mp)
			defer second.Clean(mp)
			done, err := reader.Read(ctx, ObjectTableAttrs, nil, mp, first)
			require.NoError(t, err)
			require.False(t, done)
			requireWindowReaderRow(t, first, expected[0], 0)
			done, err = reader.Read(ctx, ObjectTableAttrs, nil, mp, second)
			require.NoError(t, err)
			require.False(t, done)
			requireWindowReaderRow(t, second, expected[1], 1)
			require.NoError(t, vector.SetFixedAtNoTypeCheck(first.Vecs[3], 0, uint64(999)))
			_, err = first.AppendWithCopy(ctx, mp, second)
			require.NoError(t, err)
			require.Equal(t, 2, first.RowCount())
			requireWindowReaderRow(t, second, expected[1], 1)
			done, err = reader.Read(ctx, ObjectTableAttrs, nil, mp, first)
			require.NoError(t, err)
			require.True(t, done)
		}()
	}
	requireWindowDataReads(t, tracking, 10, 10)
}

func TestGCWindowFilesReaderGroupLimit(t *testing.T) {
	ctx := t.Context()
	window, fs, mp, expected := makeWindowReaderFixture(t, 5)
	tracking := &windowReaderTrackingFS{FileService: fs}
	reader := window.MakeFilesReader(ctx, tracking)
	defer reader.Close()
	out := NewObjectTableBatch()
	defer out.Clean(mp)
	for i := range expected {
		done, err := reader.Read(ctx, ObjectTableAttrs, nil, mp, out)
		require.NoError(t, err)
		require.False(t, done)
		requireWindowReaderRow(t, out, expected[i], i)
	}
	done, err := reader.Read(ctx, ObjectTableAttrs, nil, mp, out)
	require.NoError(t, err)
	require.True(t, done)
	requireWindowDataReads(t, tracking, 20, 5)
}

func TestGCWindowReadGroupByteLimits(t *testing.T) {
	ctx := t.Context()
	window, fs, _, _ := makeWindowReaderFixture(t, 2)
	loc := window.files[0].ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	require.NoError(t, err)
	data := meta.MustDataMeta()
	farOffset := data.GetBlockMeta(1).ColumnMeta(1).Location().Offset() + 8*mpool.MB + 1
	group, err := windowReadGroup(ctx, data, 0, make([]uint16, 0, 4))
	require.NoError(t, err)
	require.Equal(t, []uint16{0, 1}, group)

	for _, tc := range []struct {
		name   string
		mutate func(objectio.Extent)
	}{
		{"physical span", func(e objectio.Extent) { e.SetOffset(farOffset) }},
		{"decoded size", func(e objectio.Extent) { e.SetOriginSize(8*mpool.MB + 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cloned := slices.Clone(data)
			tc.mutate(cloned.GetBlockMeta(1).ColumnMeta(0).Location())
			group, err := windowReadGroup(ctx, cloned, 0, make([]uint16, 0, 4))
			require.NoError(t, err)
			require.Equal(t, []uint16{0}, group)
			group, err = windowReadGroup(ctx, cloned, 1, make([]uint16, 0, 4))
			require.NoError(t, err)
			require.Equal(t, []uint16{1}, group)
		})
	}
}

func TestGCWindowFilesReaderErrorAndEarlyClose(t *testing.T) {
	ctx := t.Context()
	window, fs, mp, expected := makeWindowReaderFixture(t, 2)
	t.Run("data read error", func(t *testing.T) {
		failure := errors.New("injected grouped data read failure")
		tracking := &windowReaderTrackingFS{FileService: fs, failure: failure}
		reader := window.MakeFilesReader(ctx, tracking)
		defer reader.Close()
		out := NewObjectTableBatch()
		defer out.Clean(mp)
		_, err := reader.Read(ctx, ObjectTableAttrs, nil, mp, out)
		require.ErrorIs(t, err, failure)
		require.Zero(t, out.RowCount())
		requireWindowDataReads(t, tracking, 10)
	})
	t.Run("early close", func(t *testing.T) {
		tracking := &windowReaderTrackingFS{FileService: fs}
		reader := window.MakeFilesReader(ctx, tracking)
		defer reader.Close()
		out := NewObjectTableBatch()
		defer out.Clean(mp)
		done, err := reader.Read(ctx, ObjectTableAttrs, nil, mp, out)
		require.NoError(t, err)
		require.False(t, done)
		requireWindowReaderRow(t, out, expected[0], 0)
		require.NoError(t, reader.Close())
		require.Empty(t, reader.(*windowReader).pending)
		requireWindowDataReads(t, tracking, 10)
	})
	t.Run("cancel with pending block", func(t *testing.T) {
		tracking := &windowReaderTrackingFS{FileService: fs}
		reader := window.MakeFilesReader(ctx, tracking)
		defer reader.Close()
		out := NewObjectTableBatch()
		defer out.Clean(mp)
		done, err := reader.Read(ctx, ObjectTableAttrs, nil, mp, out)
		require.NoError(t, err)
		require.False(t, done)
		requireWindowReaderRow(t, out, expected[0], 0)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = reader.Read(cancelled, ObjectTableAttrs, nil, mp, out)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, out.RowCount())
		requireWindowDataReads(t, tracking, 10)
	})
}
