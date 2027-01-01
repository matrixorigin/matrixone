// Copyright 2021 Matrix Origin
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

package logtail

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/stretchr/testify/require"
)

type failingReadFileService struct {
	fileservice.FileService
	failPath  string
	failAfter int
	reads     int
}

type persistThenErrorBackupFileService struct {
	fileservice.FileService
	persisted string
	writes    int
	failOn    int
}

func TestVisitGCBackupFilesRejectsUnsupportedCheckpointVersion(t *testing.T) {
	visited := 0
	err := VisitGCBackupFiles(
		context.Background(), nil, objectio.Location{}, CheckpointVersion12,
		GCCheckpointOnly, func(objectio.Location) { visited++ },
	)
	require.ErrorContains(t, err, "unsupported GC backup checkpoint version")
	require.Zero(t, visited)
}

func (fs *persistThenErrorBackupFileService) Write(
	ctx context.Context,
	vector fileservice.IOVector,
) error {
	if err := fs.FileService.Write(ctx, vector); err != nil {
		return err
	}
	fs.writes++
	fs.persisted = vector.FilePath
	if fs.failOn > 0 && fs.writes != fs.failOn {
		return nil
	}
	return errors.New("injected post-persist write failure")
}

func TestBackupDataSinkerCleanupAfterWriteError(t *testing.T) {
	ctx := context.Background()
	baseFS, err := fileservice.NewMemoryFS(
		"shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	fs := &persistThenErrorBackupFileService{FileService: baseFS}
	mp := mpool.MustNewZero()
	sinker := ckputil.NewDataSinker(
		mp, fs, ioutil.WithMemorySizeThreshold(1))
	defer func() {
		require.NoError(t, sinker.Close())
		mpool.DeleteMPool(mp)
	}()

	data := ckputil.NewObjectListBatch(mp)
	defer data.Clean(mp)
	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(stats, objectio.MockObjectName()))
	require.NoError(t, objectio.SetObjectStatsSize(stats, 1))
	require.NoError(t, vector.AppendFixed(data.Vecs[0], uint32(0), false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[1], uint64(1), false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[2], uint64(1), false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[3], ckputil.ObjectType_Data, false, mp))
	require.NoError(t, vector.AppendBytes(data.Vecs[4], stats[:], false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[5], types.TS{}, false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[6], types.TS{}, false, mp))
	require.NoError(t, vector.AppendBytes(data.Vecs[7], nil, true, mp))
	data.SetRowCount(1)

	require.ErrorContains(t, sinker.Write(ctx, data), "injected post-persist write failure")
	require.NotEmpty(t, fs.persisted)
	_, err = baseFS.StatFile(ctx, fs.persisted)
	require.NoError(t, err)

	require.NoError(t, deletePersistedCheckpointObjects(ctx, sinker))
	_, err = baseFS.StatFile(ctx, fs.persisted)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
}

func (fs *failingReadFileService) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if fs.failAfter > 0 {
		fs.reads++
		if fs.reads > fs.failAfter {
			return errors.New("late checkpoint data read failure")
		}
	}
	if vector.FilePath == fs.failPath {
		return errors.New("checkpoint data read failure")
	}
	return fs.FileService.Read(ctx, vector)
}

func TestBackupShrinksReadOnlyTombstones(t *testing.T) {
	source := newBackupTombstoneTestBatch(t, types.T_int64, nil)
	defer source.Clean(engine.DebugAllocator)
	var target, other types.Blockid
	other[0] = 1
	remaining := types.NewRowid(&other, 2)
	require.NoError(t, vector.SetFixedAtWithTypeCheck(source.Vecs[0], 2, remaining))

	loaded, err := source.Window(0, source.RowCount())
	require.NoError(t, err)
	defer loaded.Clean(engine.DebugAllocator)
	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
	tombstone := &objData{stats: stats, appendable: true, data: []*batch.Batch{loaded}}
	scan := func(visit func(*objData) (bool, error)) error {
		_, err := visit(tombstone)
		return err
	}

	for _, shrink := range []bool{false, true} {
		mask := objectio.GetNoReuseBitmap()
		err := GetTombstonesByBlockId(&target, &mask, scan, shrink)
		rows := mask.ToI64Array(nil)
		mask.Release()
		require.NoError(t, err)
		require.Equal(t, []int64{0, 1}, rows)
		if !shrink {
			require.True(t, loaded.Vecs[0].IsReadOnly())
			require.Equal(t, 3, loaded.RowCount())
		}
	}
	require.Equal(t, 1, loaded.RowCount())
	require.Equal(t, remaining, vector.GetFixedAtWithTypeCheck[types.Rowid](loaded.Vecs[0], 0))
	require.Equal(t, int64(3), vector.GetFixedAtWithTypeCheck[int64](loaded.Vecs[1], 0))
	require.Equal(t, types.NewRowid(&target, 0), vector.GetFixedAtWithTypeCheck[types.Rowid](source.Vecs[0], 0))
	require.Equal(t, int64(1), vector.GetFixedAtWithTypeCheck[int64](source.Vecs[1], 0))
}

func TestCanonicalizeBackupTombstone(t *testing.T) {
	for _, test := range []struct {
		name       string
		layout     objectio.SpecialColumnLayout
		pkType     types.T
		newBatch   func() *batch.Batch
		resultRows int
		cutoff     types.TS
	}{
		{
			name:       "commit timestamp only",
			layout:     backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, objectio.InvalidSpecialColumnPosition),
			pkType:     types.T_int64,
			resultRows: 2,
			cutoff:     types.BuildTS(15, 0),
			newBatch: func() *batch.Batch {
				return newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_TS})
			},
		},
		{
			name:       "commit timestamp and abort with timestamp pk",
			layout:     backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, 3),
			pkType:     types.T_TS,
			resultRows: 1,
			cutoff:     types.BuildTS(15, 0),
			newBatch: func() *batch.Batch {
				return newBackupTombstoneTestBatch(t, types.T_TS, []types.T{types.T_TS, types.T_bool})
			},
		},
		{
			name:       "physical address before commit timestamp",
			layout:     backupTombstoneLayout(3, 2, 4),
			pkType:     types.T_int64,
			resultRows: 1,
			cutoff:     types.BuildTS(15, 0),
			newBatch: func() *batch.Batch {
				return newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_Rowid, types.T_TS, types.T_bool})
			},
		},
		{
			name:       "physical address after commit timestamp",
			layout:     backupTombstoneLayout(2, 3, 4),
			pkType:     types.T_int64,
			resultRows: 1,
			cutoff:     types.BuildTS(15, 0),
			newBatch: func() *batch.Batch {
				return newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_TS, types.T_Rowid, types.T_bool})
			},
		},
		{
			name:       "all rows filtered",
			layout:     backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, 3),
			pkType:     types.T_int64,
			resultRows: 0,
			cutoff:     types.BuildTS(5, 0),
			newBatch: func() *batch.Batch {
				return newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_TS, types.T_bool})
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := test.newBatch()
			defer input.Clean(engine.DebugAllocator)
			visible := newVisibleRows(t)
			require.NoError(t, visibleAppendableRows(
				context.Background(), input, test.layout, &test.cutoff, visible))
			require.NoError(t, input.ShrinkByMask(visible, false, 0, engine.DebugAllocator))
			result, err := canonicalizeBackupTombstone(context.Background(), input, test.layout)
			require.NoError(t, err)
			defer result.Clean(engine.DebugAllocator)

			require.Len(t, result.Vecs, len(objectio.TombstoneSeqnums_DN_Created))
			require.Equal(t, test.resultRows, result.RowCount())
			require.Equal(t, types.T_Rowid, result.Vecs[objectio.TombstoneAttr_Rowid_Idx].GetType().Oid)
			require.Equal(t, test.pkType, result.Vecs[objectio.TombstoneAttr_PK_Idx].GetType().Oid)
			require.Equal(t, types.T_TS, result.Vecs[objectio.TombstoneAttr_NA_CommitTs_Idx].GetType().Oid)
			if test.resultRows > 0 {
				require.Equal(t, types.BuildTS(10, 0), vector.GetFixedAtWithTypeCheck[types.TS](
					result.Vecs[objectio.TombstoneAttr_NA_CommitTs_Idx], 0))
			}
		})
	}
}

func TestVisibleAppendableRowsBroadcastsConstantCommitTS(t *testing.T) {
	input := newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_TS})
	input.Vecs[2].Free(engine.DebugAllocator)
	commitTS := types.BuildTS(10, 0)
	var err error
	input.Vecs[2], err = vector.NewConstFixed(
		types.T_TS.ToType(), commitTS, input.RowCount(), engine.DebugAllocator)
	require.NoError(t, err)
	defer input.Clean(engine.DebugAllocator)

	visible := newVisibleRows(t)
	require.NoError(t, visibleAppendableRows(
		context.Background(),
		input,
		backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, objectio.InvalidSpecialColumnPosition),
		ptrTo(types.BuildTS(15, 0)),
		visible,
	))
	require.Equal(t, []uint64{0, 1, 2}, visible.ToArray())

	require.NoError(t, input.ShrinkByMask(visible, false, 0, engine.DebugAllocator))
	result, err := canonicalizeBackupTombstone(
		context.Background(),
		input,
		backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, objectio.InvalidSpecialColumnPosition),
	)
	require.NoError(t, err)
	defer result.Clean(engine.DebugAllocator)
	require.Equal(t, 3, result.RowCount())
	for row := range result.RowCount() {
		require.Equal(t, commitTS, vector.GetFixedAtNoTypeCheck[types.TS](
			result.Vecs[objectio.TombstoneAttr_NA_CommitTs_Idx], row))
	}
}

func TestBackupTombstoneValidationRejectsMalformedColumns(t *testing.T) {
	tests := []struct {
		name   string
		layout objectio.SpecialColumnLayout
		mutate func(*batch.Batch)
	}{
		{
			name:   "missing commit timestamp metadata",
			layout: backupTombstoneLayout(objectio.InvalidSpecialColumnPosition, objectio.InvalidSpecialColumnPosition, objectio.InvalidSpecialColumnPosition),
		},
		{
			name:   "short commit timestamp vector",
			layout: backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, 3),
			mutate: func(bat *batch.Batch) {
				bat.Vecs[2].SetLength(2)
			},
		},
		{
			name:   "wrong commit timestamp type",
			layout: backupTombstoneLayout(3, objectio.InvalidSpecialColumnPosition, 2),
		},
		{
			name:   "short abort vector",
			layout: backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, 3),
			mutate: func(bat *batch.Batch) {
				bat.Vecs[3].SetLength(2)
			},
		},
		{
			name:   "null commit timestamp",
			layout: backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, 3),
			mutate: func(bat *batch.Batch) {
				bat.Vecs[2].GetNulls().Add(1)
			},
		},
		{
			name:   "null abort flag",
			layout: backupTombstoneLayout(2, objectio.InvalidSpecialColumnPosition, 3),
			mutate: func(bat *batch.Batch) {
				bat.Vecs[3].GetNulls().Add(1)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_TS, types.T_bool})
			defer input.Clean(engine.DebugAllocator)
			if test.mutate != nil {
				test.mutate(input)
			}

			require.Error(t, visibleAppendableRows(context.Background(), input, test.layout, nil, newVisibleRows(t)))
		})
	}
}

func TestBackupTombstoneWriterPreservesHiddenCommitTS(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()

	input := newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_Rowid, types.T_TS, types.T_bool})
	defer input.Clean(engine.DebugAllocator)
	layout := backupTombstoneLayout(3, 2, 4)
	visible := newVisibleRows(t)
	require.NoError(t, visibleAppendableRows(ctx, input, layout, ptrTo(types.BuildTS(15, 0)), visible))
	require.Equal(t, []uint64{0}, visible.ToArray())
	require.NoError(t, input.ShrinkByMask(visible, false, 0, engine.DebugAllocator))

	output, err := canonicalizeBackupTombstone(ctx, input, layout)
	require.NoError(t, err)
	defer output.Clean(engine.DebugAllocator)

	objectID := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&objectID)
	writer, err := ioutil.NewBlockWriterNew(
		fs,
		name,
		0,
		objectio.TombstoneSeqnums_DN_Created,
		true,
	)
	require.NoError(t, err)
	_, err = writer.WriteBatch(output)
	require.NoError(t, err)
	blocks, extent, err := writer.Sync(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)

	location := objectio.BuildLocation(name, extent, blocks[0].GetRows(), blocks[0].GetID())
	meta, err := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
	require.NoError(t, err)
	blockMeta := meta.MustDataMeta().GetBlockMeta(uint32(location.ID()))
	require.Equal(t, uint16(1), blockMeta.GetMaxSeqnum())
	require.Equal(t, uint16(3), blockMeta.GetMetaColumnCount())
	writtenLayout := objectio.ResolveSpecialColumnLayout(blockMeta)
	require.Equal(t, uint16(2), writtenLayout.CommitTS)
	require.Equal(t, uint16(objectio.InvalidSpecialColumnPosition), writtenLayout.Abort)
	stats := writer.GetObjectStats()
	require.False(t, stats.GetAppendable())
	require.False(t, stats.GetCNCreated())

	rowID := vector.GetFixedAtWithTypeCheck[types.Rowid](output.Vecs[0], 0)
	deleted, err := ioutil.IsRowDeletedByLocation(
		ctx,
		ptrTo(types.BuildTS(15, 0)),
		&rowID,
		location,
		fs,
		false,
	)
	require.NoError(t, err)
	require.True(t, deleted)
}

func TestRewriteCheckpointCanonicalizesBackupTombstone(t *testing.T) {
	ctx := context.Background()
	srcFS := testutil.NewSharedFS()
	dstFS := testutil.NewSharedFS()

	sourceBatch := newBackupTombstoneTestBatch(
		t,
		types.T_int64,
		[]types.T{types.T_Rowid, types.T_TS, types.T_bool},
	)
	defer sourceBatch.Clean(engine.DebugAllocator)
	objectID := objectio.NewObjectid()
	sourceName := objectio.BuildObjectNameWithObjectID(&objectID)
	sourceWriter, err := ioutil.NewBlockWriterNew(
		srcFS,
		sourceName,
		0,
		[]uint16{0, 1, 2, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
		true,
	)
	require.NoError(t, err)
	sourceWriter.SetAppendable()
	_, err = sourceWriter.WriteBatch(sourceBatch)
	require.NoError(t, err)
	_, _, err = sourceWriter.Sync(ctx)
	require.NoError(t, err)
	sourceStats := sourceWriter.GetObjectStats(objectio.WithAppendable())

	cata := catalog.MockCatalog(nil)
	defer cata.Close()
	db, err := cata.CreateDBEntry("backup_test", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)
	createTS := types.BuildTS(5, 0)
	backupTS := types.BuildTS(15, 0)
	dropTS := types.BuildTS(30, 0)
	sourceEntry, err := table.CreateCommittedObject(
		createTS,
		&objectio.CreateObjOpt{Stats: &sourceStats, IsTombstone: true},
		nil,
	)
	require.NoError(t, err)
	catalog.MockDroppedObjectEntry2List(sourceEntry, dropTS)

	collector := NewBaseCollector_V2(backupTS, dropTS, 0, srcFS)
	defer collector.Close()
	require.NoError(t, collector.Collect(cata))
	checkpointData := collector.OrphanData()
	defer checkpointData.Close()
	checkpointLocation, _, err := checkpointData.Sync(ctx, srcFS)
	require.NoError(t, err)

	lastReader, err := GetCheckpointReader(
		ctx,
		"backup-test",
		srcFS,
		checkpointLocation,
		CheckpointCurrentVersion,
	)
	require.NoError(t, err)
	failingLastReader := &CKPReader{
		mp:            engine.CheckpointAllocator,
		ckpDataReader: &scriptedCKPDataReader{failAt: 0},
	}
	_, _, _, err = ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		srcFS,
		dstFS,
		checkpointLocation,
		failingLastReader,
		CheckpointCurrentVersion,
		backupTS,
	)
	require.ErrorContains(t, err, "checkpoint reader failure")
	failingSourceFS := &failingReadFileService{
		FileService: srcFS,
		failPath:    lastReader.GetLocations()[0].Name().UnsafeString(),
	}
	_, _, _, err = ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		failingSourceFS,
		dstFS,
		checkpointLocation,
		lastReader,
		CheckpointCurrentVersion,
		backupTS,
	)
	require.ErrorContains(t, err, "checkpoint data read failure")
	lateSourceFS := &failingReadFileService{FileService: srcFS, failAfter: 6}
	_, _, _, lateErr := ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		lateSourceFS,
		testutil.NewSharedFS(),
		checkpointLocation,
		lastReader,
		CheckpointCurrentVersion,
		backupTS,
	)
	require.ErrorContains(t, lateErr, "late checkpoint data read failure")
	failingDstBase, err := fileservice.NewMemoryFS(
		"shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	failingDstFS := &persistThenErrorBackupFileService{FileService: failingDstBase, failOn: 2}
	_, _, _, err = ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		srcFS,
		failingDstFS,
		checkpointLocation,
		lastReader,
		CheckpointCurrentVersion,
		backupTS,
	)
	require.ErrorContains(t, err, "injected post-persist write failure")
	require.NotEmpty(t, failingDstFS.persisted)
	_, statErr := failingDstBase.StatFile(ctx, failingDstFS.persisted)
	require.True(t, moerr.IsMoErrCode(statErr, moerr.ErrFileNotFound), statErr)
	secondWriteDstBase, err := fileservice.NewMemoryFS(
		"shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	secondWriteDstFS := &persistThenErrorBackupFileService{FileService: secondWriteDstBase, failOn: 3}
	_, _, _, err = ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		srcFS,
		secondWriteDstFS,
		checkpointLocation,
		lastReader,
		CheckpointCurrentVersion,
		backupTS,
	)
	require.ErrorContains(t, err, "injected post-persist write failure")
	require.NotEmpty(t, secondWriteDstFS.persisted)
	softDeletes := make(map[string]bool)
	baseTS := types.TS{}
	_, _, err = LoadCheckpointEntriesFromKey(
		ctx,
		"backup-test",
		failingSourceFS,
		checkpointLocation,
		CheckpointCurrentVersion,
		&softDeletes,
		&baseTS,
	)
	require.ErrorContains(t, err, "checkpoint data read failure")
	rewrittenLocation, _, _, err := ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		srcFS,
		dstFS,
		checkpointLocation,
		lastReader,
		CheckpointCurrentVersion,
		backupTS,
	)
	require.NoError(t, err)

	rewrittenReader, err := GetCheckpointReader(
		ctx,
		"backup-test",
		dstFS,
		rewrittenLocation,
		CheckpointCurrentVersion,
	)
	require.NoError(t, err)
	var rewrittenStats objectio.ObjectStats
	err = rewrittenReader.ForEachRow(
		ctx,
		func(
			_ uint32,
			_, _ uint64,
			objectType int8,
			stats objectio.ObjectStats,
			_ types.TS,
			deleteTS types.TS,
			_ types.Rowid,
		) error {
			if objectType == ckputil.ObjectType_Tombstone &&
				deleteTS.IsEmpty() &&
				stats.ObjectName().String() != sourceName.String() {
				rewrittenStats = stats
			}
			return nil
		},
	)
	require.NoError(t, err)
	require.False(t, rewrittenStats.IsZero())
	require.False(t, rewrittenStats.GetAppendable())
	require.False(t, rewrittenStats.GetCNCreated())
	require.True(t, rewrittenStats.GetSorted())
	require.Equal(t, uint32(1), rewrittenStats.Rows())

	rewrittenObjectLocation := rewrittenStats.ObjectLocation()
	rewrittenMeta, err := objectio.FastLoadObjectMeta(ctx, &rewrittenObjectLocation, false, dstFS)
	require.NoError(t, err)
	rewrittenBlockMeta := rewrittenMeta.MustDataMeta().GetBlockMeta(uint32(rewrittenObjectLocation.ID()))
	require.Equal(t, uint16(1), rewrittenBlockMeta.GetMaxSeqnum())
	require.Equal(t, uint16(3), rewrittenBlockMeta.GetMetaColumnCount())
	rewrittenLayout := objectio.ResolveSpecialColumnLayout(rewrittenBlockMeta)
	require.Equal(t, uint16(2), rewrittenLayout.CommitTS)
	require.Equal(t, uint16(objectio.InvalidSpecialColumnPosition), rewrittenLayout.PhysicalAddr)
	require.Equal(t, uint16(objectio.InvalidSpecialColumnPosition), rewrittenLayout.Abort)

	var targetBlock types.Blockid
	for row, expected := range []bool{true, false, false} {
		rowID := types.NewRowid(&targetBlock, uint32(row))
		deleted, err := ioutil.IsRowDeletedByLocation(
			ctx,
			&backupTS,
			&rowID,
			rewrittenObjectLocation,
			dstFS,
			false,
		)
		require.NoError(t, err)
		require.Equal(t, expected, deleted)
	}
}

func newBackupTombstoneTestBatch(t *testing.T, pkType types.T, trailingTypes []types.T) *batch.Batch {
	t.Helper()

	bat := batch.NewWithSize(len(objectio.TombstoneSeqnums_CN_Created) + len(trailingTypes))
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	bat.Vecs[1] = vector.NewVec(pkType.ToType(), engine.DebugAllocator)
	for pos, typ := range trailingTypes {
		bat.Vecs[len(objectio.TombstoneSeqnums_CN_Created)+pos] = vector.NewVec(typ.ToType(), engine.DebugAllocator)
	}

	var deletedBlock, physicalBlock types.Blockid
	for row := range 3 {
		require.NoError(t, vector.AppendFixed(
			bat.Vecs[0], types.NewRowid(&deletedBlock, uint32(row)), false, engine.DebugAllocator))
		switch pkType {
		case types.T_int64:
			require.NoError(t, vector.AppendFixed(
				bat.Vecs[1], int64(row+1), false, engine.DebugAllocator))
		case types.T_TS:
			require.NoError(t, vector.AppendFixed(
				bat.Vecs[1], types.BuildTS(int64(row+1), 0), false, engine.DebugAllocator))
		default:
			t.Fatalf("unsupported test primary-key type %s", pkType.String())
		}
		for trailingPos, typ := range trailingTypes {
			vec := bat.Vecs[len(objectio.TombstoneSeqnums_CN_Created)+trailingPos]
			switch typ {
			case types.T_Rowid:
				require.NoError(t, vector.AppendFixed(
					vec, types.NewRowid(&physicalBlock, uint32(row)), false, engine.DebugAllocator))
			case types.T_TS:
				commitTS := types.BuildTS(10, 0)
				if row == 2 {
					commitTS = types.BuildTS(20, 0)
				}
				require.NoError(t, vector.AppendFixed(vec, commitTS, false, engine.DebugAllocator))
			case types.T_bool:
				require.NoError(t, vector.AppendFixed(vec, row == 1, false, engine.DebugAllocator))
			default:
				t.Fatalf("unsupported test column type %s", typ.String())
			}
		}
	}
	bat.SetRowCount(3)
	return bat
}

func backupTombstoneLayout(commit, physical, abort uint16) objectio.SpecialColumnLayout {
	return objectio.SpecialColumnLayout{
		PhysicalAddr: physical,
		CommitTS:     commit,
		Abort:        abort,
	}
}

func ptrTo[T any](value T) *T {
	return &value
}

func newVisibleRows(t *testing.T) *bitmap.Bitmap {
	visible := new(bitmap.Bitmap)
	visible.Init(engine.DebugAllocator)
	t.Cleanup(visible.Free)
	return visible
}

func TestRemoveRowRange(t *testing.T) {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), engine.DebugAllocator)
	defer bat.Clean(engine.DebugAllocator)
	for i := range 70 {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i), false, engine.DebugAllocator))
	}
	bat.SetRowCount(70)
	// The range crosses a word boundary.
	require.NoError(t, removeRowRange(bat, 60, 66))
	require.Equal(t, 64, bat.RowCount())
	values := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
	require.Equal(t, int64(59), values[59])
	require.Equal(t, int64(66), values[60])
	require.Equal(t, int64(69), values[63])
}

func TestRewriteCheckpointPreservesSparseAndNonMonotonicDataObjects(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name              string
		sourceSeqnums     []uint16
		userSeqnums       []uint16
		sortKeyPos        int
		wantSortKeySeqnum uint16
		wantMaxSeqnum     uint16
		// Per-column rows before filtering (4 rows: row 1 aborted, row 3 > backupTS).
		// Surviving rows are row 0 (PK=30) and row 2 (PK=20), sorted to PK=[20, 30].
		colRows   [][]int64
		wantBySeq map[uint16][]int64
		wantPKMin int64
		wantPKMax int64
	}{
		{
			name:              "sparse dropped column",
			sourceSeqnums:     []uint16{0, 3, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
			userSeqnums:       []uint16{0, 3},
			sortKeyPos:        1,
			wantSortKeySeqnum: 3,
			wantMaxSeqnum:     3,
			colRows: [][]int64{
				{100, 101, 200, 300}, // seq 0
				{30, 10, 20, 40},     // seq 3 (PK, unsorted)
			},
			wantBySeq: map[uint16][]int64{
				0: {200, 100},
				3: {20, 30},
			},
			wantPKMin: 20,
			wantPKMax: 30,
		},
		{
			name:              "non-monotonic composite pk evolved layout",
			sourceSeqnums:     []uint16{0, 1, 3, 2, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
			userSeqnums:       []uint16{0, 1, 3, 2},
			sortKeyPos:        3,
			wantSortKeySeqnum: 2,
			wantMaxSeqnum:     3,
			colRows: [][]int64{
				{100, 101, 200, 300},     // seq 0
				{1000, 1001, 2000, 3000}, // seq 1
				{9000, 8000, 7000, 6000}, // seq 3 (added col at idx 2)
				{30, 10, 20, 40},         // seq 2 (composite PK at idx 3, unsorted)
			},
			wantBySeq: map[uint16][]int64{
				0: {200, 100},
				1: {2000, 1000},
				3: {7000, 9000},
				2: {20, 30},
			},
			wantPKMin: 20,
			wantPKMax: 30,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srcFS := testutil.NewSharedFS()
			dstFS := testutil.NewSharedFS()

			sourceBatch := batch.NewWithSize(len(tc.sourceSeqnums))
			for i, vals := range tc.colRows {
				vec := vector.NewVec(types.T_int64.ToType(), engine.DebugAllocator)
				require.NoError(t, vector.AppendFixedList(vec, vals, nil, engine.DebugAllocator))
				sourceBatch.Vecs[i] = vec
			}
			commitVec := vector.NewVec(types.T_TS.ToType(), engine.DebugAllocator)
			require.NoError(t, vector.AppendFixedList(commitVec, []types.TS{
				types.BuildTS(10, 0),
				types.BuildTS(10, 0),
				types.BuildTS(12, 0),
				types.BuildTS(25, 0), // beyond backupTS=15
			}, nil, engine.DebugAllocator))
			abortVec := vector.NewVec(types.T_bool.ToType(), engine.DebugAllocator)
			require.NoError(t, vector.AppendFixedList(abortVec, []bool{false, true, false, false}, nil, engine.DebugAllocator))
			sourceBatch.Vecs[len(tc.colRows)] = commitVec
			sourceBatch.Vecs[len(tc.colRows)+1] = abortVec
			sourceBatch.SetRowCount(4)
			defer sourceBatch.Clean(engine.DebugAllocator)

			objectID := objectio.NewObjectid()
			sourceName := objectio.BuildObjectNameWithObjectID(&objectID)
			const sourceSchemaVersion = 17
			sourceWriter, err := ioutil.NewBlockWriterNew(srcFS, sourceName, sourceSchemaVersion, tc.sourceSeqnums, false)
			require.NoError(t, err)
			sourceWriter.SetAppendable()
			sourceWriter.SetPrimaryKey(uint16(tc.sortKeyPos))
			_, err = sourceWriter.WriteBatch(sourceBatch)
			require.NoError(t, err)
			_, _, err = sourceWriter.Sync(ctx)
			require.NoError(t, err)
			sourceStats := sourceWriter.GetObjectStats(objectio.WithAppendable())

			cata := catalog.MockCatalog(nil)
			defer cata.Close()
			db, err := cata.CreateDBEntry("backup_sparse_test", "", "", nil)
			require.NoError(t, err)
			table, err := db.CreateTableEntry(catalog.MockSchema(len(tc.userSeqnums), 0), nil, nil)
			require.NoError(t, err)
			createTS := types.BuildTS(5, 0)
			backupTS := types.BuildTS(15, 0)
			dropTS := types.BuildTS(30, 0)
			sourceEntry, err := table.CreateCommittedObject(
				createTS,
				&objectio.CreateObjOpt{Stats: &sourceStats, IsTombstone: false},
				nil,
			)
			require.NoError(t, err)
			catalog.MockDroppedObjectEntry2List(sourceEntry, dropTS)

			collector := NewBaseCollector_V2(backupTS, dropTS, 0, srcFS)
			defer collector.Close()
			require.NoError(t, collector.Collect(cata))
			checkpointData := collector.OrphanData()
			defer checkpointData.Close()
			checkpointLocation, _, err := checkpointData.Sync(ctx, srcFS)
			require.NoError(t, err)

			lastReader, err := GetCheckpointReader(ctx, "backup-test", srcFS, checkpointLocation, CheckpointCurrentVersion)
			require.NoError(t, err)

			rewrittenLocation, _, _, err := ReWriteCheckpointAndBlockFromKey(
				ctx,
				"backup-test",
				srcFS,
				dstFS,
				checkpointLocation,
				lastReader,
				CheckpointCurrentVersion,
				backupTS,
			)
			require.NoError(t, err)

			rewrittenReader, err := GetCheckpointReader(ctx, "backup-test", dstFS, rewrittenLocation, CheckpointCurrentVersion)
			require.NoError(t, err)
			var rewrittenStats objectio.ObjectStats
			err = rewrittenReader.ForEachRow(
				ctx,
				func(
					_ uint32,
					_, _ uint64,
					objectType int8,
					stats objectio.ObjectStats,
					_ types.TS,
					deleteTS types.TS,
					_ types.Rowid,
				) error {
					if objectType == ckputil.ObjectType_Data &&
						deleteTS.IsEmpty() &&
						stats.ObjectName().String() != sourceName.String() {
						rewrittenStats = stats
					}
					return nil
				},
			)
			require.NoError(t, err)
			require.False(t, rewrittenStats.IsZero())
			require.False(t, rewrittenStats.GetAppendable())
			require.True(t, rewrittenStats.GetSorted())
			require.Equal(t, uint32(2), rewrittenStats.Rows())

			zm := rewrittenStats.SortKeyZoneMap()
			require.True(t, zm.IsInited())
			require.Equal(t, tc.wantPKMin, types.DecodeInt64(zm.GetMinBuf()))
			require.Equal(t, tc.wantPKMax, types.DecodeInt64(zm.GetMaxBuf()))

			rewrittenObjLoc := rewrittenStats.ObjectLocation()
			var objectReader objectio.ObjectReader
			objectReader.Init(rewrittenObjLoc, dstFS)
			header, err := objectReader.ReadHeader(ctx, engine.DebugAllocator)
			require.NoError(t, err)
			require.Equal(t, uint32(sourceSchemaVersion), header.SchemaVersion())
			rewrittenMeta, err := objectio.FastLoadObjectMeta(ctx, &rewrittenObjLoc, false, dstFS)
			require.NoError(t, err)
			dataMeta := rewrittenMeta.MustDataMeta()
			require.Equal(t, tc.wantSortKeySeqnum, dataMeta.BlockHeader().SortKey())
			rewrittenBlk := dataMeta.GetBlockMeta(0)
			require.Equal(t, tc.wantMaxSeqnum, rewrittenBlk.GetMaxSeqnum())
			require.Equal(t, tc.wantMaxSeqnum+1, rewrittenBlk.GetMetaColumnCount())
			require.Equal(t, tc.userSeqnums, objectio.PersistedColumnSeqnums(rewrittenBlk))

			for seq, expected := range tc.wantBySeq {
				bat, err := objectio.ReadOneBlockAllColumns(
					ctx,
					&dataMeta,
					rewrittenObjLoc.Name().String(),
					0,
					[]uint16{seq},
					fileservice.SkipAllCache,
					dstFS,
				)
				require.NoError(t, err)
				require.Equal(t, expected, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]), "seqnum=%d", seq)
				bat.Clean(engine.DebugAllocator)
			}
		})
	}
}

func TestRewriteCheckpointRejectsUnmatchedDataSortKey(t *testing.T) {
	ctx := context.Background()
	srcFS := testutil.NewSharedFS()
	dstFS := testutil.NewSharedFS()

	sourceBatch := batch.NewWithSize(4)
	sourceBatch.Vecs[0] = vector.NewVec(types.T_int64.ToType(), engine.DebugAllocator)
	sourceBatch.Vecs[1] = vector.NewVec(types.T_int64.ToType(), engine.DebugAllocator)
	sourceBatch.Vecs[2] = vector.NewVec(types.T_TS.ToType(), engine.DebugAllocator)
	sourceBatch.Vecs[3] = vector.NewVec(types.T_bool.ToType(), engine.DebugAllocator)
	require.NoError(t, vector.AppendFixed(sourceBatch.Vecs[0], int64(1), false, engine.DebugAllocator))
	require.NoError(t, vector.AppendFixed(sourceBatch.Vecs[1], int64(2), false, engine.DebugAllocator))
	require.NoError(t, vector.AppendFixed(sourceBatch.Vecs[2], types.BuildTS(10, 0), false, engine.DebugAllocator))
	require.NoError(t, vector.AppendFixed(sourceBatch.Vecs[3], false, false, engine.DebugAllocator))
	sourceBatch.SetRowCount(1)
	defer sourceBatch.Clean(engine.DebugAllocator)

	objectID := objectio.NewObjectid()
	sourceName := objectio.BuildObjectNameWithObjectID(&objectID)
	rawWriter, err := objectio.NewObjectWriter(
		sourceName,
		srcFS,
		0,
		[]uint16{0, 3, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
		nil,
	)
	require.NoError(t, err)
	rawWriter.SetAppendable()
	rawWriter.SetSortKeySeqnum(1) // dropped hole seqnum absent from user columns [0, 3]
	_, err = rawWriter.Write(sourceBatch)
	require.NoError(t, err)
	blocks, err := rawWriter.WriteEnd(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	sourceStats := rawWriter.GetObjectStats(objectio.WithAppendable())

	cata := catalog.MockCatalog(nil)
	defer cata.Close()
	db, err := cata.CreateDBEntry("backup_bad_sortkey", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)
	createTS := types.BuildTS(5, 0)
	backupTS := types.BuildTS(15, 0)
	dropTS := types.BuildTS(30, 0)
	sourceEntry, err := table.CreateCommittedObject(
		createTS,
		&objectio.CreateObjOpt{Stats: &sourceStats, IsTombstone: false},
		nil,
	)
	require.NoError(t, err)
	catalog.MockDroppedObjectEntry2List(sourceEntry, dropTS)

	collector := NewBaseCollector_V2(backupTS, dropTS, 0, srcFS)
	defer collector.Close()
	require.NoError(t, collector.Collect(cata))
	checkpointData := collector.OrphanData()
	defer checkpointData.Close()
	checkpointLocation, _, err := checkpointData.Sync(ctx, srcFS)
	require.NoError(t, err)

	lastReader, err := GetCheckpointReader(ctx, "backup-test", srcFS, checkpointLocation, CheckpointCurrentVersion)
	require.NoError(t, err)

	_, _, _, err = ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		srcFS,
		dstFS,
		checkpointLocation,
		lastReader,
		CheckpointCurrentVersion,
		backupTS,
	)
	require.ErrorContains(t, err, "sort key seqnum 1 not found in user columns")
}

// Sinker.Write copies its input. The rewrite still owns the metadata batches
// when the destination accepts the checkpoint or returns a write error.
func TestBackupRewriteReleasesInputBatches(t *testing.T) {
	ctx := t.Context()
	mp := engine.CheckpointAllocator
	for _, tc := range []struct {
		name         string
		create, drop types.TS
	}{
		{"unchanged", types.BuildTS(20, 0), types.TS{}},
		{"clear_delete", types.BuildTS(5, 0), types.BuildTS(30, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer src.Close(ctx)
			data := NewCheckpointData_V2(mp, 0, src)
			defer data.Close()
			packer := types.NewPacker()
			defer packer.Close()
			// Populate both inputs of the split data/tombstone rewrite.
			for _, kind := range []int8{ckputil.ObjectType_Data, ckputil.ObjectType_Tombstone} {
				id := objectio.NewObjectid()
				stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
				require.NoError(t, appendValToBatch(
					0, 1001, 2001, kind, *stats, tc.create, tc.drop, packer, data.batch, mp,
				))
			}
			loc, _, err := data.Sync(ctx, src)
			require.NoError(t, err)
			reader, err := GetCheckpointReader(ctx, "test", src, loc, CheckpointCurrentVersion)
			require.NoError(t, err)

			for _, mode := range []string{"success", "write_error"} {
				t.Run(mode, func(t *testing.T) {
					dst, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
					require.NoError(t, err)
					defer dst.Close(ctx)
					var target fileservice.FileService = dst
					if mode == "write_error" {
						target = &persistThenErrorBackupFileService{FileService: dst, failOn: 1}
					}
					before := mp.CurrNB()
					_, _, _, err = ReWriteCheckpointAndBlockFromKey(
						ctx, "test", src, target, loc, reader, CheckpointCurrentVersion, types.BuildTS(15, 0),
					)
					if mode == "write_error" {
						require.ErrorContains(t, err, "injected post-persist write failure")
					} else {
						require.NoError(t, err)
					}
					require.Equal(t, before, mp.CurrNB())
				})
			}
		})
	}
}

func TestSnapshotTombstonesReleaseOwnedBatches(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)
	input := newBackupTombstoneTestBatch(t, types.T_int64, []types.T{types.T_TS, types.T_bool})
	defer input.Clean(engine.DebugAllocator)
	writer := ioutil.ConstructTombstoneWriter(objectio.HiddenColumnSelection_CommitTS|objectio.HiddenColumnSelection_Abort, fs)
	writer.SetAppendable()
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats(objectio.WithAppendable())
	missing := stats
	require.NoError(t, objectio.SetObjectStatsObjectName(&missing, objectio.MockObjectName()))

	ts := types.BuildTS(15, 0)
	for _, tc := range []struct {
		name  string
		files []objectio.ObjectStats
		fail  bool
	}{
		{"replace", []objectio.ObjectStats{stats}, false},
		{"missing second object", []objectio.ObjectStats{stats, missing}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := engine.DebugAllocator.CurrNB()
			ds := NewSnapshotDataSource(ctx, fs, ts, tc.files)
			defer ds.Close()
			for i, want := range [][]int64{{0}, {0}, {0, 2}} {
				if i == 2 {
					ds.SetTS(types.BuildTS(20, 0))
					require.Equal(t, before, engine.DebugAllocator.CurrNB())
					require.Empty(t, ds.ds)
				}
				rows, err := ds.GetTombstones(ctx, &types.Blockid{})
				if tc.fail {
					require.Error(t, err)
					continue
				}
				require.NoError(t, err)
				got := rows.ToI64Array(nil)
				rows.Release()
				require.Equal(t, want, got)
			}
			ds.Close()
			require.Equal(t, before, engine.DebugAllocator.CurrNB())
		})
	}

	t.Run("borrowed", func(t *testing.T) {
		borrowed := map[string]*objData{"caller": {stats: &stats, data: []*batch.Batch{input}, appendable: true}}
		ds := NewBackupDeltaLocDataSource(ctx, fs, ts, borrowed)
		ds.Close()
		require.Contains(t, borrowed, "caller")
		require.Same(t, input, borrowed["caller"].data[0])
		require.Equal(t, 3, input.RowCount())
	})
}
