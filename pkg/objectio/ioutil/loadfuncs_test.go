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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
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
	// The first legacy read loads rowid while commitTS is synthesized. The
	// compatibility reload then has two physical entries: rowid + commitTS.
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

func TestValidateTombstoneCommitTSColumn(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	valid := vector.NewVec(types.T_TS.ToType())
	for i := int64(1); i <= 3; i++ {
		require.NoError(t, vector.AppendFixed(valid, types.BuildTS(i, 0), false, mp))
	}
	column, err := ValidateTombstoneCommitTSColumn(3, valid)
	require.NoError(t, err)
	require.Equal(t, types.BuildTS(1, 0), column.At(0))
	require.Equal(t, types.BuildTS(3, 0), column.At(2))
	valid.Free(mp)

	missing := vector.NewConstNull(types.T_TS.ToType(), 3, mp)
	_, err = ValidateTombstoneCommitTSColumn(3, missing)
	require.ErrorContains(t, err, "unavailable")
	missing.Free(mp)

	partial := vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(partial, types.BuildTS(1, 0), false, mp))
	_, err = ValidateTombstoneCommitTSColumn(3, partial)
	require.ErrorContains(t, err, "1 rows, expected 3")
	partial.Free(mp)

	shortBacking := vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(shortBacking, types.BuildTS(1, 0), false, mp))
	shortBacking.SetLength(3)
	_, err = ValidateTombstoneCommitTSColumn(3, shortBacking)
	require.ErrorContains(t, err, "backing bytes")
	shortBacking.Free(mp)

	nullCommitTS := vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(nullCommitTS, types.BuildTS(1, 0), true, mp))
	_, err = ValidateTombstoneCommitTSColumn(1, nullCommitTS)
	require.ErrorContains(t, err, "contains null rows")
	nullCommitTS.Free(mp)

	wrongType := vector.NewVec(types.T_int64.ToType())
	_, err = ValidateTombstoneCommitTSColumn(0, wrongType)
	require.ErrorContains(t, err, "expected TS")
	wrongType.Free(mp)

	constant, err := vector.NewConstFixed(types.T_TS.ToType(), types.BuildTS(1, 0), 3, mp)
	require.NoError(t, err)
	column, err = ValidateTombstoneCommitTSColumn(3, constant)
	require.NoError(t, err)
	require.Equal(t, types.BuildTS(1, 0), column.At(0))
	require.Equal(t, types.BuildTS(1, 0), column.At(2))
	constant.Free(mp)
}

func TestLegacyBackupTombstoneUsesTrailingCommitTS(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	blockID := *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)
	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	input.Vecs[1] = vector.NewVec(types.T_TS.ToType())
	input.Vecs[2] = vector.NewVec(types.T_TS.ToType())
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

	// The old Backup path used the generic writer. It persisted commitTS as
	// dense user seqnum 2 instead of hidden SEQNUM_COMMITTS.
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
		cacheVectors := containers.NewVectors(3)
		pkType := types.T_TS.ToType()
		_, release, err := ReadDeletes(ctx, location, trackingFS, false, cacheVectors, &pkType)
		require.NoError(t, err)
		primaryKeys := vector.MustFixedColWithTypeCheck[types.TS](&cacheVectors[1])
		commitTSs := vector.MustFixedColWithTypeCheck[types.TS](&cacheVectors[2])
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
		cacheVectors := containers.NewVectors(2)
		_, release, err := ReadDeletes(ctx, location, failingFS, false, cacheVectors, nil)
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
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	input.Vecs[1] = vector.NewVec(types.T_int32.ToType())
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
	cacheVectors := containers.NewVectors(2)
	_, release, err := ReadDeletes(ctx, location, fs, false, cacheVectors, nil)
	require.NoError(t, err)
	require.True(t, cacheVectors[1].IsConst())
	validated, err := ValidateTombstoneCommitTSColumn(2, &cacheVectors[1])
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
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	input.Vecs[1] = vector.NewVec(types.T_TS.ToType())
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
	trackingFS := &releaseTrackingFS{FileService: fs}

	t.Run("non-CN point lookup", func(t *testing.T) {
		_, err := IsRowDeletedByLocation(ctx, &snapshot, &row, location, trackingFS, false)
		require.ErrorContains(t, err, "commit-ts column is unavailable")
		require.Zero(t, trackingFS.outstanding.Load())
	})

	t.Run("non-CN block mask", func(t *testing.T) {
		_, err := FillBlockDeleteMask(ctx, &snapshot, &blockID, location, trackingFS, false)
		require.ErrorContains(t, err, "commit-ts column is unavailable")
		require.Zero(t, trackingFS.outstanding.Load())
	})

	t.Run("CN-created path", func(t *testing.T) {
		deleted, err := IsRowDeletedByLocation(ctx, &snapshot, &row, location, fs, true)
		require.NoError(t, err)
		require.True(t, deleted)
	})
}

func TestEvalDeleteMaskRejectsMissingCommitTS(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var blockID types.Blockid
	rowIDs := vector.NewVec(types.T_Rowid.ToType())
	require.NoError(t, vector.AppendFixed(rowIDs, types.NewRowid(&blockID, 1), false, mp))
	defer rowIDs.Free(mp)
	missingCommitTS := vector.NewConstNull(types.T_TS.ToType(), 1, mp)
	defer missingCommitTS.Free(mp)

	rows, err := EvalDeleteMaskFromDNCreatedTombstones(
		rowIDs, missingCommitTS, objectio.BlockObject{}, &types.TS{}, &blockID,
	)
	require.ErrorContains(t, err, "commit-ts column is unavailable")
	require.False(t, rows.IsValid())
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

func TestPointCharSharesDecodeWithoutAliasing(t *testing.T) {
	ctx := context.Background()
	capacity := toml.ByteSize(1 << 20)
	fs, err := fileservice.NewS3FS(ctx,
		fileservice.ObjectStorageArguments{Name: "point-char", Endpoint: "disk", Bucket: t.TempDir()},
		fileservice.CacheConfig{MemoryCapacity: &capacity}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
	typs := []types.Type{types.T_int32.ToType(), types.New(types.T_char, 120, 0)}
	input := batch.NewWithSize(2)
	defer input.Clean(mp)
	input.Vecs[0], input.Vecs[1] = vector.NewVec(typs[0]), vector.NewVec(typs[1])
	for i := 0; i < 512; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(i), false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(fmt.Sprintf("%0120d", i)), false, mp))
	}
	input.SetRowCount(512)
	id := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&id)
	writer, err := objectio.NewObjectWriter(name, fs, 0, []uint16{0, 1}, nil)
	require.NoError(t, err)
	_, err = writer.Write(input)
	require.NoError(t, err)
	blocks, err := writer.WriteEnd(ctx)
	require.NoError(t, err)
	loc := objectio.BuildLocation(name, blocks[0].GetExtent(), 512, 0)
	fs.FlushCache(ctx)
	// Hold the first reader open while pressure prevents normal admission.
	fileservice.SetMemoryCachePressureTargetPercentByOwner(t.Name(), 1, time.Now().Add(time.Minute))
	defer fileservice.ClearMemoryCachePressureTargetByOwner(t.Name())
	cols := []uint16{0, 1}
	policy := fileservice.Policy(fileservice.SkipFullFilePreloads)
	first, _, err := readColumnsData(ctx, cols, typs, fs, loc, nil, mp, policy, objectio.ShareScopedDecodedColumn)
	require.NoError(t, err)
	defer first.Release()
	require.False(t, first.Entries[0].ShareDecoded)
	require.True(t, first.Entries[1].ShareDecoded)
	require.Greater(t, first.Entries[1].CachedDataSize, int64(capacity)/100)
	// Without the scoped option the same read must decode the payload again.
	controlCtx, control := perfcounter.WithScanReadStats(ctx)
	ordinary, _, err := readColumnsData(controlCtx, cols, typs, fs, loc, nil, mp, policy)
	require.NoError(t, err)
	ordinary.Release()
	require.GreaterOrEqual(t, int64(control.Load(perfcounter.DecompressedBytes)), first.Entries[1].CachedDataSize)
	dst := []*vector.Vector{vector.NewVec(typs[0]), vector.NewVec(typs[1])}
	defer dst[0].Free(mp)
	defer dst[1].Free(mp)
	readCtx, stats := perfcounter.WithScanReadStats(ctx)
	mask, _, err := LoadColumnsDataInto(readCtx, cols, typs, fs, loc, dst, []int64{37}, nil, mp, policy)
	require.NoError(t, err)
	mask.Release()
	require.Less(t, int64(stats.Load(perfcounter.DecompressedBytes)), first.Entries[1].CachedDataSize)
	require.Equal(t, int32(37), vector.MustFixedColWithTypeCheck[int32](dst[0])[0])
	require.Equal(t, fmt.Sprintf("%0120d", 37), string(dst[1].GetBytesAt(0)))
	dst[1].GetBytesAt(0)[0] = 'X'
	check := vector.NewVec(typs[1])
	defer check.Free(mp)
	require.NoError(t, objectio.CopyCachedVectorRows(check, first.Entries[1].CachedData, []int64{37}, mp))
	require.Equal(t, fmt.Sprintf("%0120d", 37), string(check.GetBytesAt(0)))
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
	fs.SetAsyncUpdate(false)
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
		input.Vecs[i] = vector.NewVec(typs[i])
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

	newDestinations := func() []*vector.Vector {
		ret := make([]*vector.Vector, len(typs))
		for i := range typs {
			ret[i] = vector.NewOffHeapVecWithType(typs[i])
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
	warm := newDestinations()
	warmCtx, coldReads := perfcounter.WithScanReadStats(ctx)
	deleteMask, _, err := LoadColumnsDataInto(
		warmCtx,
		[]uint16{0, 1, 2, 3},
		typs,
		fs,
		location,
		warm,
		[]int64{0},
		nil,
		warmMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	deleteMask.Release()
	freeDestinations(warm, warmMP)
	require.Zero(t, warmMP.CurrNB())
	mpool.DeleteMPool(warmMP)
	require.Positive(t, coldReads.Load(perfcounter.DecompressNS))
	require.Positive(t, coldReads.Load(perfcounter.DecompressedBytes))
	require.Positive(t, coldReads.Load(perfcounter.MaterializeNS))

	queryMP, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(queryMP)
	sels := []int64{0, 7, 511, 1024, 2047, 4096, 6143, 7001, 8000, 8191}
	selected := newDestinations()
	hotCtx, hotReads := perfcounter.WithScanReadStats(ctx)
	deleteMask, fromCache, err := LoadColumnsDataInto(
		hotCtx,
		[]uint16{0, 1, 2, 3},
		typs,
		fs,
		location,
		selected,
		sels,
		nil,
		queryMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	deleteMask.Release()
	require.True(t, fromCache)
	require.Positive(t, hotReads.Load(perfcounter.MemoryCacheReadNS))
	require.Positive(t, hotReads.Load(perfcounter.MaterializeNS))
	require.Zero(t, hotReads.Load(perfcounter.DecompressedBytes))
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
	found, fromCache, err := LoadColumnDataBySearch(
		ctx,
		2,
		typs[2],
		fs,
		location,
		search,
		false,
		nil,
		queryMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	require.True(t, fromCache)
	require.Equal(t, []int64{rowCount - 1}, found)
	require.Equal(t, beforeSearch, queryMP.CurrNB(), "scoped search must not duplicate the full varchar column")

	selected[2].GetBytesAt(0)[0] = 'X'
	again := newDestinations()
	deleteMask, fromCache, err = LoadColumnsDataInto(
		ctx,
		[]uint16{0, 1, 2, 3},
		typs,
		fs,
		location,
		again,
		sels[:1],
		nil,
		queryMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	deleteMask.Release()
	require.True(t, fromCache)
	require.Equal(t, fmt.Sprintf("%08d", sels[0])+strings.Repeat("c", 111), again[2].GetStringAt(0))

	trackingFS := &releaseTrackingFS{FileService: fs}
	partial := []*vector.Vector{
		vector.NewOffHeapVecWithType(typs[2]),
		vector.NewOffHeapVecWithType(types.T_int64.ToType()),
	}
	_, _, err = LoadColumnsDataInto(
		ctx,
		[]uint16{2, 3},
		typs[2:],
		trackingFS,
		location,
		partial,
		sels[:1],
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
	bat.Vecs[0] = vector.NewVec(types.T_TS.ToType())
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
	pool := containers.NewVectorPool(
		t.Name(),
		1,
		containers.WithMPool(mp),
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
	require.Equal(t, types.BuildTS(42, 0), vectors[0].Get(0))
	vectors[0].Close()
}

func TestObjectReadersRejectEmptyLocation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	destination := vector.NewVec(types.T_int64.ToType())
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

func makeVarlenBlock(t testing.TB, rows, width int) (fileservice.FileService, objectio.Location) {
	t.Helper()
	ctx := context.Background()
	cacheCapacity := toml.ByteSize(32 << 20)
	fs, err := fileservice.NewLocalFS2(ctx, defines.SharedFileServiceName, t.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &cacheCapacity}, nil)
	require.NoError(t, err)
	fs.SetAsyncUpdate(false)
	t.Cleanup(func() { fs.Close(ctx) })
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(2)
	defer bat.Clean(mp)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
	value := []byte(strings.Repeat("v", width))
	for i := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], value, i == 1, mp))
	}
	bat.SetRowCount(rows)
	writer := ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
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
	fs, loc := makeVarlenBlock(t, 64, 128)
	cols := []uint16{0, 1}
	typs := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	pool := containers.NewVectorPool(t.Name(), 4, containers.WithMPool(mp))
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
					require.Equal(t, int64(17), vecs[0].Get(17))
					v := vecs[1].GetDownstreamVector()
					require.True(t, v.IsNull(1))
					require.Equal(t, strings.Repeat("v", 128), v.GetStringAt(0))
					if tc.private && !owned {
						var view vector.Vector
						require.NoError(t, objectio.MustVectorTo(&view, backing))
						require.Same(t, &view.GetArea()[0], &v.GetArea()[0])
					}
					// Mutate both views after checking the original wire format.
					// The next read must still see the original payload and nulls.
					v.GetBytesAt(0)[0] = 'X'
					v.GetNulls().Del(1)
					for _, col := range vecs {
						col.Close()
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

func TestLoadColumns2RejectsCorruptTransientColumn(t *testing.T) {
	fs, loc := makeVarlenBlock(t, 64, 128)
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
					require.NoError(t, objectio.MustVectorTo(&view, raw))
					bad := uint32(len(raw) + 1)
					copy(view.GetData()[4:8], types.EncodeUint32(&bad))
				}}
				pool := containers.NewVectorPool(t.Name(), 4, containers.WithMPool(mp))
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
		fs, loc := makeVarlenBlock(b, 8192, width)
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
				pool := containers.NewVectorPool(b.Name(), 4, containers.WithMPool(mp))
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
					vecs[0].Close()
					if release != nil {
						release()
					}
				}
			})
		}
	}
}
