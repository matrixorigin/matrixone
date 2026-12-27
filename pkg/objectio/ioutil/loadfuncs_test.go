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

package ioutil

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

type releaseTrackingFS struct {
	fileservice.FileService
	tracked     atomic.Int32
	outstanding atomic.Int32
}

type failLegacyReloadFS struct {
	*releaseTrackingFS
	failed                   atomic.Bool
	firstLeaseReleasedOnFail atomic.Bool
}

func (f *failLegacyReloadFS) Read(
	ctx context.Context,
	ioVector *fileservice.IOVector,
) error {
	// The first legacy read loads rowid while commitTS and abort are synthesized.
	// The compatibility reload then has two physical entries: rowid + commitTS.
	if len(ioVector.Entries) == 2 && f.failed.CompareAndSwap(false, true) {
		f.firstLeaseReleasedOnFail.Store(f.outstanding.Load() == 0)
		return fmt.Errorf("injected legacy commit-ts reload failure")
	}
	return f.releaseTrackingFS.Read(ctx, ioVector)
}

func (f *releaseTrackingFS) Read(
	ctx context.Context,
	ioVector *fileservice.IOVector,
) error {
	if err := f.FileService.Read(ctx, ioVector); err != nil {
		return err
	}
	for i := range ioVector.Entries {
		data := ioVector.Entries[i].CachedData
		if data == nil {
			continue
		}
		f.tracked.Add(1)
		f.outstanding.Add(1)
		ioVector.Entries[i].CachedData = &releaseTrackingData{
			Data:        data,
			outstanding: &f.outstanding,
		}
	}
	return nil
}

type releaseTrackingData struct {
	fscache.Data
	outstanding *atomic.Int32
}

func TestLoadColumnsDataIntoAndTopNRejectsInvalidContract(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	destination := vector.NewVec(types.T_int64.ToType(), mp)
	defer destination.Free(mp)
	top := &objectio.IndexReaderTopOp{}
	selector := func(*bitmap.Bitmap) error { return nil }

	call := func(
		columns []uint16,
		typs []types.Type,
		destinations []*vector.Vector,
		topColumn uint16,
		deferredColumns []uint16,
		deferredTypes []types.Type,
		deferredDestinations []*vector.Vector,
		selectTopRows func(*bitmap.Bitmap) error,
		orderByLimit *objectio.IndexReaderTopOp,
		pool *mpool.MPool,
	) error {
		_, _, _, err := LoadColumnsDataIntoAndTopN(
			ctx, columns, typs, nil, objectio.Location{}, destinations, nil,
			topColumn, types.T_array_float32.ToType(), deferredColumns, deferredTypes,
			deferredDestinations, selectTopRows, orderByLimit, pool, fileservice.Policy(0),
		)
		return err
	}

	t.Run("mismatched filter metadata", func(t *testing.T) {
		err := call([]uint16{0}, nil, []*vector.Vector{destination}, 1, nil, nil, nil, selector, top, mp)
		require.ErrorContains(t, err, "filter column count")
	})
	t.Run("mismatched deferred metadata", func(t *testing.T) {
		err := call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 1, []uint16{2}, nil, nil, selector, top, mp)
		require.ErrorContains(t, err, "deferred object column count")
	})
	t.Run("empty filter columns", func(t *testing.T) {
		err := call(nil, nil, nil, 1, nil, nil, nil, selector, top, mp)
		require.ErrorContains(t, err, "no object filter columns")
	})
	t.Run("nil selector and topn", func(t *testing.T) {
		err := call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 1, nil, nil, nil, nil, top, mp)
		require.ErrorContains(t, err, "nil fused object topn input")
		err = call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 1, nil, nil, nil, selector, nil, mp)
		require.ErrorContains(t, err, "nil fused object topn input")
	})
	t.Run("nil mpool", func(t *testing.T) {
		err := call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 1, nil, nil, nil, selector, top, nil)
		require.ErrorContains(t, err, "nil mpool")
	})
	t.Run("invalid column ownership", func(t *testing.T) {
		err := call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{nil}, 1, nil, nil, nil, selector, top, mp)
		require.ErrorContains(t, err, "nil destination")
		err = call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 0, nil, nil, nil, selector, top, mp)
		require.ErrorContains(t, err, "also a filter column")
		err = call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 1, []uint16{2}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{nil}, selector, top, mp)
		require.ErrorContains(t, err, "nil destination for deferred")
		err = call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 1, []uint16{1}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, selector, top, mp)
		require.ErrorContains(t, err, "also a deferred column")
		err = call([]uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, 1, []uint16{0}, []types.Type{types.T_int64.ToType()}, []*vector.Vector{destination}, selector, top, mp)
		require.ErrorContains(t, err, "also a filter column")
	})
}

func TestAppendableVisibilityFiltersAbortFromMaterializeAndSearch(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
	input.Vecs[2] = vector.NewVec(types.T_bool.ToType(), mp)
	defer input.Clean(mp)
	for _, row := range []struct {
		key     string
		commit  types.TS
		aborted bool
	}{
		{key: "live", commit: types.BuildTS(5, 0)},
		{key: "aborted", commit: types.BuildTS(6, 0), aborted: true},
		{key: "future", commit: types.BuildTS(20, 0)},
	} {
		require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte(row.key), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], row.commit, false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[2], row.aborted, false, mp))
	}
	input.SetRowCount(3)

	writer := ConstructWriter(
		0,
		[]uint16{0, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
		-1,
		false,
		false,
		fs,
	)
	writer.SetAppendable()
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats(objectio.WithAppendable())
	location := stats.ObjectLocation()
	snapshot := types.BuildTS(10, 0)

	destination := vector.NewVec(types.T_varchar.ToType(), mp)
	defer destination.Free(mp)
	deleteMask, _, err := LoadColumnsDataInto(
		ctx,
		[]uint16{0},
		[]types.Type{types.T_varchar.ToType()},
		fs,
		location,
		[]*vector.Vector{destination},
		nil,
		&snapshot,
		mp,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	defer deleteMask.Release()
	require.True(t, deleteMask.Contains(1), "aborted row must be hidden from full scans")
	require.True(t, deleteMask.Contains(2), "future row must be hidden from full scans")
	require.False(t, deleteMask.Contains(0))

	search := objectio.NewReadFilterSearch(
		types.T_varchar,
		[][]byte{[]byte("live"), []byte("aborted"), []byte("future")},
	)
	var found bitmap.Bitmap
	defer found.Free()
	_, err = LoadColumnDataBySearch(
		ctx,
		0,
		types.T_varchar.ToType(),
		fs,
		location,
		search,
		false,
		&snapshot,
		&found,
		mp,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, bitmapRows(&found), "cached search must return only live visible rows")
}

func TestReadDeletesSupportsLegacyTombstoneWithoutAbortColumn(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	input.Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
	defer input.Clean(mp)
	blockID := types.Blockid{}
	for offset := uint32(1); offset <= 2; offset++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], types.NewRowid(&blockID, offset), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int32(offset), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[2], types.BuildTS(1, 0), false, mp))
	}
	input.SetRowCount(2)

	writer := ConstructTombstoneWriter(objectio.HiddenColumnSelection_CommitTS, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	blocks, _, err := writer.Sync(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)

	location := objectio.BuildLocation(
		writer.GetName(),
		blocks[0].GetExtent(),
		uint32(input.RowCount()),
		blocks[0].GetID(),
	)
	cacheBat := batch.NewWithVectors(3)
	_, release, err := ReadDeletes(ctx, location, fs, false, cacheBat, nil)
	require.NoError(t, err)
	defer release()
	require.Equal(t, 2, cacheBat.RowCount())
	require.Equal(t, 2, cacheBat.Vecs[0].Length())
	require.Equal(t, 2, cacheBat.Vecs[1].Length())
	require.Equal(t, 2, cacheBat.Vecs[2].Length())
	require.True(t, cacheBat.Vecs[2].IsConstNull())
	abortColumn, err := ValidateTombstoneAbortColumn(2, cacheBat.Vecs[2])
	require.NoError(t, err)
	require.False(t, abortColumn.IsPresent())
}

func TestLegacyBackupTombstoneUsesTrailingCommitTS(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	blockID := *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)
	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
	input.Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
	defer input.Clean(mp)

	for _, row := range []struct {
		offset   uint32
		pk       types.TS
		commitTS types.TS
	}{
		{offset: 1, pk: types.BuildTS(100, 0), commitTS: types.BuildTS(5, 0)},
		{offset: 2, pk: types.BuildTS(100, 0), commitTS: types.BuildTS(20, 0)},
	} {
		require.NoError(t, vector.AppendFixed(
			input.Vecs[0], types.NewRowid(&blockID, row.offset), false, mp,
		))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], row.pk, false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[2], row.commitTS, false, mp))
	}
	input.SetRowCount(2)

	// v4.1 Backup used the generic writer. It persisted the three columns as
	// dense user seqnums [0, 1, 2], even though the trailing TS is commitTS.
	name := objectio.BuildObjectName(objectio.NewSegmentid(), 0)
	writer, err := NewBlockWriter(fs, name.String())
	require.NoError(t, err)
	_, err = writer.WriteBatch(input)
	require.NoError(t, err)
	blocks, _, err := writer.Sync(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	require.False(t, blocks[0].BlockHeader().Appendable())
	require.Equal(t, uint16(3), blocks[0].GetMetaColumnCount())
	require.Equal(t, uint16(2), blocks[0].GetMaxSeqnum())
	require.Equal(t, uint8(types.T_TS), blocks[0].ColumnMeta(2).DataType())

	location := objectio.BuildLocation(
		name,
		blocks[0].GetExtent(),
		uint32(input.RowCount()),
		blocks[0].GetID(),
	)
	snapshot := types.BuildTS(10, 0)
	trackingFS := &releaseTrackingFS{FileService: fs}

	t.Run("timestamp primary key remains distinct", func(t *testing.T) {
		cacheBat := batch.NewWithVectors(4)
		pkType := types.T_TS.ToType()
		_, release, err := ReadDeletes(ctx, location, trackingFS, false, cacheBat, &pkType)
		require.NoError(t, err)
		primaryKeys := vector.MustFixedColWithTypeCheck[types.TS](cacheBat.Vecs[1])
		commitTSs := vector.MustFixedColWithTypeCheck[types.TS](cacheBat.Vecs[2])
		require.Equal(t, []types.TS{types.BuildTS(100, 0), types.BuildTS(100, 0)}, primaryKeys)
		require.Equal(t, []types.TS{types.BuildTS(5, 0), types.BuildTS(20, 0)}, commitTSs)
		release()
		require.Zero(t, trackingFS.outstanding.Load())
	})

	t.Run("point lookup", func(t *testing.T) {
		row := types.NewRowid(&blockID, 1)
		deleted, err := IsRowDeletedByLocation(ctx, &snapshot, &row, location, trackingFS, false)
		require.NoError(t, err)
		require.True(t, deleted)
		require.Zero(t, trackingFS.outstanding.Load())
	})

	t.Run("block mask", func(t *testing.T) {
		mask, err := FillBlockDeleteMask(ctx, &snapshot, &blockID, location, trackingFS, false)
		require.NoError(t, err)
		defer mask.Release()
		require.True(t, mask.Contains(1))
		require.False(t, mask.Contains(2))
		require.Zero(t, trackingFS.outstanding.Load())
	})

	t.Run("reload failure releases first lease", func(t *testing.T) {
		failingFS := &failLegacyReloadFS{
			releaseTrackingFS: &releaseTrackingFS{FileService: fs},
		}
		cacheBat := batch.NewWithVectors(3)
		_, release, err := ReadDeletes(ctx, location, failingFS, false, cacheBat, nil)
		require.ErrorContains(t, err, "injected legacy commit-ts reload failure")
		require.Nil(t, release)
		require.True(t, failingFS.failed.Load())
		require.True(t, failingFS.firstLeaseReleasedOnFail.Load())
		require.Zero(t, failingFS.outstanding.Load())
	})
	require.Positive(t, trackingFS.tracked.Load())
}

func TestReadDeletesBroadcastsPersistedConstantCommitTS(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	blockID := *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)
	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	for offset := uint32(1); offset <= 2; offset++ {
		require.NoError(t, vector.AppendFixed(
			input.Vecs[0], types.NewRowid(&blockID, offset), false, mp,
		))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int32(offset), false, mp))
	}
	commitTS := types.BuildTS(5, 0)
	var err error
	input.Vecs[2], err = vector.NewConstFixed(types.T_TS.ToType(), commitTS, 2, mp)
	require.NoError(t, err)
	input.SetRowCount(2)
	defer input.Clean(mp)

	name := objectio.BuildObjectName(objectio.NewSegmentid(), 0)
	writer, err := objectio.NewObjectWriter(
		name, fs, 0, objectio.TombstoneSeqnums_DN_Created, nil,
	)
	require.NoError(t, err)
	_, err = writer.Write(input)
	require.NoError(t, err)
	blocks, err := writer.WriteEnd(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)

	location := objectio.BuildLocation(
		name, blocks[0].GetExtent(), uint32(input.RowCount()), blocks[0].GetID(),
	)
	cacheBat := batch.NewWithVectors(3)
	_, release, err := ReadDeletes(ctx, location, fs, false, cacheBat, nil)
	require.NoError(t, err)
	require.True(t, cacheBat.Vecs[1].IsConst())
	validated, err := ValidateTombstoneCommitTSColumn(2, cacheBat.Vecs[1])
	require.NoError(t, err)
	require.Equal(t, commitTS, validated.At(0))
	require.Equal(t, commitTS, validated.At(1))
	release()

	row := types.NewRowid(&blockID, 2)
	deleted, err := IsRowDeletedByLocation(ctx, &commitTS, &row, location, fs, false)
	require.NoError(t, err)
	require.True(t, deleted)
	mask, err := FillBlockDeleteMask(ctx, &commitTS, &blockID, location, fs, false)
	require.NoError(t, err)
	defer mask.Release()
	require.True(t, mask.Contains(1))
	require.True(t, mask.Contains(2))
}

func TestTimestampPrimaryKeyWithoutCommitTSIsRejected(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	blockID := *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)
	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
	defer input.Clean(mp)
	require.NoError(t, vector.AppendFixed(
		input.Vecs[0], types.NewRowid(&blockID, 1), false, mp,
	))
	require.NoError(t, vector.AppendFixed(input.Vecs[1], types.BuildTS(5, 0), false, mp))
	input.SetRowCount(1)

	name := objectio.BuildObjectName(objectio.NewSegmentid(), 0)
	writer, err := NewBlockWriter(fs, name.String())
	require.NoError(t, err)
	_, err = writer.WriteBatch(input)
	require.NoError(t, err)
	blocks, _, err := writer.Sync(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	require.Equal(t, uint16(2), blocks[0].GetMetaColumnCount())
	require.Equal(t, uint16(1), blocks[0].GetMaxSeqnum())

	location := objectio.BuildLocation(
		name,
		blocks[0].GetExtent(),
		uint32(input.RowCount()),
		blocks[0].GetID(),
	)
	snapshot := types.BuildTS(10, 0)
	row := types.NewRowid(&blockID, 1)

	t.Run("non-CN point lookup", func(t *testing.T) {
		_, err := IsRowDeletedByLocation(ctx, &snapshot, &row, location, fs, false)
		require.ErrorContains(t, err, "commit-ts column is unavailable")
	})

	t.Run("non-CN block mask", func(t *testing.T) {
		_, err := FillBlockDeleteMask(ctx, &snapshot, &blockID, location, fs, false)
		require.ErrorContains(t, err, "commit-ts column is unavailable")
	})

	t.Run("CN-created path", func(t *testing.T) {
		deleted, err := IsRowDeletedByLocation(ctx, &snapshot, &row, location, fs, true)
		require.NoError(t, err)
		require.True(t, deleted)
	})
}

func TestReadDeletesRejectsMalformedAbortColumn(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
	input.Vecs[2] = vector.NewVec(types.T_bool.ToType(), mp)
	defer input.Clean(mp)
	blockID := types.Blockid{}
	for offset := uint32(1); offset <= 3; offset++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], types.NewRowid(&blockID, offset), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], types.BuildTS(1, 0), false, mp))
	}
	require.NoError(t, vector.AppendFixed(input.Vecs[2], false, false, mp))
	input.SetRowCount(3)

	writer := ConstructWriter(
		0,
		[]uint16{0, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
		-1,
		false,
		false,
		fs,
	)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	blocks, _, err := writer.Sync(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)

	location := objectio.BuildLocation(
		writer.GetName(),
		blocks[0].GetExtent(),
		uint32(input.RowCount()),
		blocks[0].GetID(),
	)
	cacheBat := batch.NewWithVectors(3)
	_, release, err := ReadDeletes(ctx, location, fs, false, cacheBat, nil)
	require.Error(t, err)
	require.Nil(t, release)
}

func (d *releaseTrackingData) Slice(length int) fscache.Data {
	d.Data = d.Data.Slice(length)
	return d
}

func (d *releaseTrackingData) Retain() {
	d.Data.Retain()
	d.outstanding.Add(1)
}

func (d *releaseTrackingData) Release() {
	d.Data.Release()
	d.outstanding.Add(-1)
}

func TestLoadColumnsDataIntoSelectedRowsUsesHotSealedCache(t *testing.T) {
	const rowCount = 8192
	ctx := context.Background()
	cacheCapacity := toml.ByteSize(64 << 20)
	fs, err := fileservice.NewLocalFS2(
		ctx,
		defines.SharedFileServiceName,
		t.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &cacheCapacity},
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		fs.Close(ctx)
	})

	typs := []types.Type{
		types.T_int32.ToType(),
		types.T_int32.ToType(),
		types.New(types.T_char, 120, 0),
		types.New(types.T_char, 60, 0),
	}
	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(len(typs))
	for i := range typs {
		input.Vecs[i] = vector.NewVec(typs[i], writeMP)
	}
	for i := 0; i < rowCount; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(i+1), false, writeMP))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int32((i*7919)%rowCount), false, writeMP))
		require.NoError(t, vector.AppendBytes(
			input.Vecs[2],
			[]byte(fmt.Sprintf("%08d", i)+strings.Repeat("c", 111)),
			false,
			writeMP,
		))
		require.NoError(t, vector.AppendBytes(
			input.Vecs[3],
			[]byte(fmt.Sprintf("%08d", i)+strings.Repeat("p", 51)),
			false,
			writeMP,
		))
	}
	input.SetRowCount(rowCount)

	writer := ConstructWriter(0, []uint16{0, 1, 2, 3}, -1, false, false, fs)
	_, err = writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	location := stats.ObjectLocation()
	input.Clean(writeMP)
	require.Zero(t, writeMP.CurrNB())
	mpool.DeleteMPool(writeMP)

	newDestinations := func(mp *mpool.MPool) []*vector.Vector {
		ret := make([]*vector.Vector, len(typs))
		for i := range typs {
			ret[i] = vector.NewVec(typs[i], mp)
		}
		return ret
	}
	freeDestinations := func(vectors []*vector.Vector, mp *mpool.MPool) {
		for _, vec := range vectors {
			vec.Free(mp)
		}
	}

	// Populate the memory cache deterministically before measuring the bounded
	// selected-row materialization path.
	warmMP := mpool.MustNewZero()
	warm := newDestinations(warmMP)
	deleteMask, _, err := LoadColumnsDataInto(
		ctx,
		[]uint16{0, 1, 2, 3},
		typs,
		fs,
		location,
		warm,
		rowsMask(t, []int64{0}),
		nil,
		warmMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	deleteMask.Release()
	freeDestinations(warm, warmMP)
	require.Zero(t, warmMP.CurrNB())
	mpool.DeleteMPool(warmMP)

	queryMP, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(queryMP)
	sels := []int64{0, 7, 511, 1024, 2047, 4096, 6143, 7001, 8000, 8191}
	selected := newDestinations(queryMP)
	deleteMask, fromCache, err := LoadColumnsDataInto(
		ctx,
		[]uint16{0, 1, 2, 3},
		typs,
		fs,
		location,
		selected,
		rowsMask(t, sels),
		nil,
		queryMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	deleteMask.Release()
	require.True(t, fromCache)
	require.Equal(t, len(sels), selected[0].Length())
	ids := vector.MustFixedColWithTypeCheck[int32](selected[0])
	keys := vector.MustFixedColWithTypeCheck[int32](selected[1])
	for i, sel := range sels {
		require.Equal(t, int32(sel+1), ids[i])
		require.Equal(t, int32((sel*7919)%rowCount), keys[i])
		require.Equal(t, fmt.Sprintf("%08d", sel)+strings.Repeat("c", 111), selected[2].GetStringAt(i))
		require.Equal(t, fmt.Sprintf("%08d", sel)+strings.Repeat("p", 51), selected[3].GetStringAt(i))
	}

	target := []byte(fmt.Sprintf("%08d", rowCount-1) + strings.Repeat("c", 111))
	search := objectio.NewReadFilterSearch(typs[2].Oid, [][]byte{target})
	beforeSearch := queryMP.CurrNB()
	// The result bitmap lives in its own pool so queryMP still measures only
	// what the search itself allocates.
	var found bitmap.Bitmap
	defer found.Free()
	require.NoError(t, found.InitWithSize(rowCount, testRowsMP))
	fromCache, err = LoadColumnDataBySearch(
		ctx,
		2,
		typs[2],
		fs,
		location,
		search,
		false,
		nil,
		&found,
		queryMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	require.True(t, fromCache)
	require.Equal(t, []int64{rowCount - 1}, bitmapRows(&found))
	require.Equal(t, beforeSearch, queryMP.CurrNB(), "scoped search must not duplicate the full varchar column")

	selected[2].GetBytesAt(0)[0] = 'X'
	again := newDestinations(queryMP)
	deleteMask, fromCache, err = LoadColumnsDataInto(
		ctx,
		[]uint16{0, 1, 2, 3},
		typs,
		fs,
		location,
		again,
		rowsMask(t, sels[:1]),
		nil,
		queryMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	deleteMask.Release()
	require.True(t, fromCache)
	require.Equal(t, fmt.Sprintf("%08d", sels[0])+strings.Repeat("c", 111), again[2].GetStringAt(0))

	// Complete materialization has its own private area. Reusing the producing
	// Vector and COW in an independent view must not affect a later cache read.
	fullMP := mpool.MustNewZero()
	full := vector.NewVec(typs[3], fullMP)
	readonlyCopies := make([]*vector.Vector, 0, 4)
	readonlyCopies = append(readonlyCopies, full)
	defer func() {
		freeDestinations(readonlyCopies, fullMP)
		require.Zero(t, fullMP.CurrNB())
		mpool.DeleteMPool(fullMP)
	}()
	fromCache, err = LoadColumnsDataIntoReadonly(
		ctx, []uint16{3}, typs[3:], fs, location, []*vector.Vector{full}, fullMP, 0,
	)
	require.NoError(t, err)
	require.True(t, fromCache)
	require.False(t, full.IsReadOnly(), "complete materialization is owned")
	require.Equal(t, rowCount, full.Length())
	retained, err := full.Dup(fullMP)
	require.NoError(t, err)
	readonlyCopies = append(readonlyCopies, retained)
	full.CleanOnlyData()
	_, err = LoadColumnsDataIntoReadonly(
		ctx, []uint16{3}, typs[3:], fs, location, []*vector.Vector{full}, fullMP, 0,
	)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%08d", rowCount-1)+strings.Repeat("p", 51), retained.GetStringAt(rowCount-1))
	if retained.IsReadOnly() {
		owned, dupErr := retained.Dup(fullMP)
		require.NoError(t, dupErr)
		retained = owned
	}
	retained.GetBytesAt(0)[0] = 'X'
	require.Equal(t, "00000000"+strings.Repeat("p", 51), full.GetStringAt(0))
	_, err = LoadColumnsDataIntoReadonly(
		ctx, []uint16{3}, typs[3:], fs, location, []*vector.Vector{full}, fullMP, 0,
	)
	require.Error(t, err, "a published destination cannot be appended through the readonly API")
	require.Equal(t, rowCount, full.Length())
	retained.Free(fullMP)
	full.Free(fullMP)

	readonlyPrefix := []*vector.Vector{
		vector.NewVec(typs[3], fullMP),
		vector.NewVec(types.T_int64.ToType(), fullMP),
	}
	readonlyCopies = append(readonlyCopies, readonlyPrefix...)
	_, err = LoadColumnsDataIntoReadonly(
		ctx, []uint16{3, 1}, []types.Type{typs[3], typs[1]}, fs, location, readonlyPrefix, fullMP, 0,
	)
	require.Error(t, err, "a later column's materialization error leaves an owned prefix")
	require.False(t, readonlyPrefix[0].IsReadOnly())
	require.Equal(t, "00000000"+strings.Repeat("p", 51), readonlyPrefix[0].GetStringAt(0))
	freeDestinations(readonlyPrefix, fullMP)
	require.Zero(t, fullMP.CurrNB())

	trackingFS := &releaseTrackingFS{FileService: fs}
	partial := []*vector.Vector{
		vector.NewVec(typs[2], queryMP),
		vector.NewVec(types.T_int64.ToType(), queryMP),
	}
	_, _, err = LoadColumnsDataInto(
		ctx,
		[]uint16{2, 3},
		typs[2:],
		trackingFS,
		location,
		partial,
		rowsMask(t, sels[:1]),
		nil,
		queryMP,
		fileservice.Policy(0),
	)
	require.Error(t, err)
	require.Positive(t, trackingFS.tracked.Load())
	require.Zero(t, trackingFS.outstanding.Load(), "all cache leases must be released after a later column fails")
	require.Equal(t, 1, partial[0].Length())

	freeDestinations(selected, queryMP)
	freeDestinations(again, queryMP)
	freeDestinations(partial, queryMP)
	require.Zero(t, queryMP.CurrNB())
}

func TestLoadColumns2NeedCopyReleasesSourceCachedData(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()

	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_TS.ToType(), mp)
	require.NoError(t, vector.AppendFixed(
		bat.Vecs[0],
		types.BuildTS(42, 0),
		false,
		mp,
	))
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	writer := ConstructWriter(0, []uint16{0}, -1, false, false, fs)
	_, err := writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)

	trackingFS := &releaseTrackingFS{FileService: fs}
	pool := vector.NewVectorPool(
		t.Name(),
		1,
		vector.WithMPool(mp),
	)
	defer pool.Destory()
	stats := writer.GetObjectStats()

	vectors, release, err := LoadColumns2(
		ctx,
		[]uint16{0},
		[]types.Type{types.T_TS.ToType()},
		trackingFS,
		stats.ObjectLocation(),
		fileservice.Policy(0),
		true,
		pool,
	)
	require.NoError(t, err)
	require.Nil(t, release)
	require.Positive(t, trackingFS.tracked.Load())
	require.Zero(t, trackingFS.outstanding.Load())
	require.Len(t, vectors, 1)
	require.Equal(t, types.BuildTS(42, 0), vectors[0].GetValue(0))
	vector.ReleaseVector(vectors[0])
}

func TestObjectReadersRejectEmptyLocation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	destination := vector.NewVec(types.T_int64.ToType(), mp)
	defer destination.Free(mp)

	readers := []struct {
		name string
		read func(objectio.Location) error
	}{
		{
			name: "cache vectors",
			read: func(location objectio.Location) error {
				_, _, _, err := LoadColumnsData(
					context.Background(), nil, nil, nil, location, nil, nil, 0,
				)
				return err
			},
		},
		{
			name: "scoped vectors",
			read: func(location objectio.Location) error {
				_, _, err := LoadColumnsDataInto(
					context.Background(),
					[]uint16{0},
					[]types.Type{types.T_int64.ToType()},
					nil,
					location,
					[]*vector.Vector{destination},
					nil,
					nil,
					mp,
					0,
				)
				return err
			},
		},
		{
			name: "TN vectors",
			read: func(location objectio.Location) error {
				_, _, err := LoadColumns2(
					context.Background(), nil, nil, nil, location, 0, false, nil,
				)
				return err
			},
		},
		{
			name: "whole block",
			read: func(location objectio.Location) error {
				_, _, err := LoadOneBlock(
					context.Background(), nil, location, objectio.SchemaData,
				)
				return err
			},
		},
		{
			name: "legacy object reader",
			read: func(location objectio.Location) error {
				_, err := NewObjectReader(nil, location)
				return err
			},
		},
	}

	for _, test := range []struct {
		name     string
		location objectio.Location
	}{
		{name: "missing encoding"},
		{
			name: "truncated encoding",
			location: append(
				objectio.Location{1}, make(objectio.Location, objectio.LocationLen-2)...,
			),
		},
		{name: "zero object name", location: make(objectio.Location, objectio.LocationLen)},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, reader := range readers {
				t.Run(reader.name, func(t *testing.T) {
					err := reader.read(test.location)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
				})
			}
		})
	}
	require.Zero(t, destination.Length())
	require.Zero(t, mp.CurrNB())
}

func TestLoadBlockWithSpecialLayoutSparseAndNonMonotonic(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	tests := []struct {
		name              string
		seqnums           []uint16
		sortKeyPos        int
		wantSortKeySeqnum uint16
		wantCommitIdx     uint16
		wantAbortIdx      uint16
	}{
		{
			name:              "sparse dropped columns with commitTS and abort",
			seqnums:           []uint16{0, 3, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
			sortKeyPos:        1,
			wantSortKeySeqnum: 3,
			wantCommitIdx:     2,
			wantAbortIdx:      3,
		},
		{
			name:              "non-monotonic composite pk evolved layout",
			seqnums:           []uint16{0, 1, 3, 2, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
			sortKeyPos:        3,
			wantSortKeySeqnum: 2,
			wantCommitIdx:     4,
			wantAbortIdx:      5,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs := testutil.NewSharedFS()
			writer := ConstructWriter(0, tc.seqnums, tc.sortKeyPos, true, false, fs)
			writer.SetAppendable()

			userColCount := len(tc.seqnums) - 2
			for blk := range 2 {
				bat := batch.NewWithSize(len(tc.seqnums))
				for c := range userColCount {
					bat.Vecs[c] = vector.NewVec(types.T_int64.ToType(), mp)
					require.NoError(t, vector.AppendFixedList(
						bat.Vecs[c],
						[]int64{int64(blk*100 + c*10 + 1), int64(blk*100 + c*10 + 2)},
						nil,
						mp,
					))
				}
				bat.Vecs[userColCount] = vector.NewVec(types.T_TS.ToType(), mp)
				require.NoError(t, vector.AppendFixedList(
					bat.Vecs[userColCount],
					[]types.TS{types.BuildTS(int64(blk+10), 0), types.BuildTS(int64(blk+20), 0)},
					nil,
					mp,
				))
				bat.Vecs[userColCount+1] = vector.NewVec(types.T_bool.ToType(), mp)
				require.NoError(t, vector.AppendFixedList(
					bat.Vecs[userColCount+1],
					[]bool{false, true},
					nil,
					mp,
				))
				bat.SetRowCount(2)
				_, err := writer.WriteBatch(bat)
				bat.Clean(mp)
				require.NoError(t, err)
			}
			_, _, err := writer.Sync(ctx)
			require.NoError(t, err)
			stats := writer.GetObjectStats(objectio.WithAppendable())

			// Single-block loader must load all present columns and remap special positions to batch indices.
			loc0 := stats.BlockLocation(0, objectio.BlockMaxRows)
			loaded, sortKey, layout, err := LoadOneBlockWithSpecialLayout(ctx, fs, loc0, objectio.SchemaData)
			require.NoError(t, err)
			defer loaded.Clean(mp)
			require.Equal(t, tc.wantSortKeySeqnum, sortKey)
			require.Equal(t, tc.wantCommitIdx, layout.CommitTS)
			require.Equal(t, tc.wantAbortIdx, layout.Abort)
			require.Len(t, loaded.Vecs, len(tc.seqnums))
			require.Equal(t, []int64{1, 2}, vector.MustFixedColWithTypeCheck[int64](loaded.Vecs[0]))
			require.Equal(t, []types.TS{types.BuildTS(10, 0), types.BuildTS(20, 0)},
				vector.MustFixedColWithTypeCheck[types.TS](loaded.Vecs[layout.CommitTS]))
			require.Equal(t, []bool{false, true},
				vector.MustFixedColWithTypeCheck[bool](loaded.Vecs[layout.Abort]))

			// Multi-block coalesced loader must load both blocks with matching remapped layouts.
			batches, layouts, err := LoadBlocksWithSpecialLayouts(ctx, fs, loc0, []uint16{0, 1}, mp)
			require.NoError(t, err)
			require.Len(t, batches, 2)
			require.Len(t, layouts, 2)
			for i, b := range batches {
				require.Equal(t, tc.wantCommitIdx, layouts[i].CommitTS)
				require.Equal(t, tc.wantAbortIdx, layouts[i].Abort)
				require.Len(t, b.Vecs, len(tc.seqnums))
				require.Equal(t, []int64{int64(i*100 + 1), int64(i*100 + 2)},
					vector.MustFixedColWithTypeCheck[int64](b.Vecs[0]))
				require.Equal(t, []bool{false, true},
					vector.MustFixedColWithTypeCheck[bool](b.Vecs[layouts[i].Abort]))
				b.Clean(mp)
			}

			// Empty block list is handled cleanly without panic.
			emptyBatches, emptyLayouts, err := LoadBlocksWithSpecialLayouts(ctx, fs, loc0, nil, mp)
			require.NoError(t, err)
			require.Nil(t, emptyBatches)
			require.Nil(t, emptyLayouts)
		})
	}
	require.Zero(t, mp.CurrNB())
}

func makeVarlenBlock(t testing.TB, rows, width int, dict bool) (fileservice.FileService, objectio.Location) {
	t.Helper()
	ctx := context.Background()
	cacheCapacity := toml.ByteSize(32 << 20)
	fs, err := fileservice.NewLocalFS2(ctx, defines.SharedFileServiceName, t.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &cacheCapacity}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(2)
	defer bat.Clean(mp)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	value := []byte(strings.Repeat("v", width))
	for i := range rows {
		// Distinct values keep this test on the plain column path.
		if !dict && i != 0 {
			copy(value, fmt.Sprintf("%08d", i))
		}
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], value, i == 1, mp))
	}
	bat.SetRowCount(rows)
	writer := ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	if dict {
		writer.SetDictColumns()
	}
	_, err = writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	return fs, stats.ObjectLocation()
}

type inspectColumnsFS struct {
	fileservice.FileService
	inspect func(*fileservice.IOEntry)
}

func (fs inspectColumnsFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := fs.FileService.Read(ctx, v); err != nil {
		return err
	}
	if len(v.Entries) == 2 {
		fs.inspect(&v.Entries[1])
	}
	return nil
}

func TestLoadColumns2Isolation(t *testing.T) {
	fs, loc := makeVarlenBlock(t, 64, 128, false)
	cols := []uint16{0, 1}
	typs := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	pool := vector.NewVectorPool(t.Name(), 4, vector.WithMPool(mp))
	defer pool.Close()
	for _, tc := range []struct {
		name    string
		policy  fileservice.Policy
		private bool
	}{
		{"cached", 0, false},
		{"skip-reads", fileservice.SkipCacheReads, false},
		{"skip-writes", fileservice.SkipCacheWrites, false},
		{"uncached", fileservice.SkipAllCache | fileservice.SkipFullFilePreloads, true},
	} {
		for _, owned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/owned=%t", tc.name, owned), func(t *testing.T) {
				var backing []byte
				var hit bool
				check := inspectColumnsFS{fs, func(entry *fileservice.IOEntry) {
					hit = entry.WasFromCache()
					require.Equal(t, tc.private, entry.ToCacheData.Format == "")
					if tc.private {
						backing = entry.CachedData.Bytes()
					}
				}}
				for read := range 2 {
					vecs, release, err := LoadColumns2(t.Context(), cols, typs, check, loc, tc.policy, owned, pool)
					require.NoError(t, err)
					require.Equal(t, owned, release == nil)
					if tc.policy == 0 && read == 1 {
						require.True(t, hit, "the isolation check must read from the warmed cache")
					}
					require.Equal(t, int64(17), vecs[0].GetValue(17))
					v := vecs[1]
					require.True(t, v.IsNull(1))
					require.Equal(t, strings.Repeat("v", 128), v.GetStringAt(0))
					if tc.private && !owned {
						var view vector.Vector
						require.NoError(t, view.UnmarshalBinary(backing[objectio.IOEntryHeaderSize:]))
						require.Same(t, &view.GetArea()[0], &v.GetArea()[0])
					}
					// Even a caller changing the byte slice must not corrupt a
					// later read. Only the owned clone has a writable bitmap.
					v.GetBytesAt(0)[0] = 'X'
					if owned {
						v.GetNulls().Del(1)
					} else {
						require.True(t, v.GetNulls().IsReadOnly())
					}
					for _, col := range vecs {
						vector.ReleaseVector(col)
					}
					if release != nil {
						release()
					}
					backing = nil
				}
			})
		}
	}
}

func TestLoadColumns2DictOwnership(t *testing.T) {
	fs, loc := makeVarlenBlock(t, 8192, 128, true)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	pool := vector.NewVectorPool(t.Name(), 4, vector.WithMPool(mp))
	for _, policy := range []fileservice.Policy{0, fileservice.SkipAllCache} {
		for _, owned := range []bool{false, true} {
			vecs, release, err := LoadColumns2(t.Context(), []uint16{1},
				[]types.Type{types.T_varchar.ToType()}, fs, loc, policy, owned, pool)
			require.NoError(t, err)
			v := vecs[0]
			require.Equal(t, !owned, v.IsDict())
			require.True(t, v.IsNull(1))
			require.NoError(t, v.Flatten())
			require.Equal(t, strings.Repeat("v", 128), v.GetStringAt(2))
			if owned {
				require.Nil(t, release)
				vector.ReleaseVector(v)
			} else {
				require.NotNil(t, release)
				release()
			}
		}
	}
	pool.Close()
	require.Zero(t, mp.CurrNB())
}

func TestLoadColumns2RejectsCorruptTransientColumn(t *testing.T) {
	fs, loc := makeVarlenBlock(t, 64, 128, false)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, owned := range []bool{false, true} {
		for _, badVersion := range []bool{false, true} {
			t.Run(fmt.Sprintf("owned=%t/badVersion=%t", owned, badVersion), func(t *testing.T) {
				tracked := &releaseTrackingFS{FileService: fs}
				corrupt := inspectColumnsFS{tracked, func(entry *fileservice.IOEntry) {
					raw := entry.CachedData.Bytes()
					if badVersion {
						objectio.DecodeIOEntryHeader(raw).Version = 0xffff
						return
					}
					var view vector.Vector
					require.NoError(t, view.UnmarshalBinary(raw[objectio.IOEntryHeaderSize:]))
					bad := uint32(len(raw) + 1)
					copy(view.GetData()[4:8], types.EncodeUint32(&bad))
				}}
				pool := vector.NewVectorPool(t.Name(), 4, vector.WithMPool(mp))
				cols, release, err := LoadColumns2(t.Context(), []uint16{0, 1},
					[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
					corrupt, loc, fileservice.SkipAllCache, owned, pool)
				require.Error(t, err)
				require.Nil(t, cols)
				require.Nil(t, release)
				require.Zero(t, tracked.outstanding.Load())
				pool.Close()
				require.Zero(t, mp.CurrNB())
			})
		}
	}
}

func BenchmarkLoadColumns2Varlen(b *testing.B) {
	ctx := context.Background()
	for _, width := range []int{8, 128} {
		fs, loc := makeVarlenBlock(b, 8192, width, false)
		for _, tc := range []struct {
			name   string
			policy fileservice.Policy
			owned  bool
		}{
			{"uncached", fileservice.SkipAllCache, false},
			{"cached-copy", 0, true},
			{"cached", 0, false},
		} {
			b.Run(fmt.Sprintf("%s/width=%d", tc.name, width), func(b *testing.B) {
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				pool := vector.NewVectorPool(b.Name(), 4, vector.WithMPool(mp))
				defer pool.Close()
				cols, typs := []uint16{1}, []types.Type{types.T_varchar.ToType()}
				b.ReportAllocs()
				for b.Loop() {
					vecs, release, err := LoadColumns2(ctx, cols, typs, fs, loc, tc.policy, tc.owned, pool)
					if err != nil {
						b.Fatal(err)
					}
					if vecs[0].Length() != 8192 {
						b.Fatal("wrong row count")
					}
					vector.ReleaseVector(vecs[0])
					if release != nil {
						release()
					}
				}
			})
		}
	}
}
