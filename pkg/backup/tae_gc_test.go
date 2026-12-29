// Copyright 2026 Matrix Origin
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

package backup

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	gc "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/gc/v3"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

func TestCopyGCDirInheritsLastCopiedMetadataWatermark(t *testing.T) {
	ctx := context.Background()
	src := newBackupMemoryFS(t, "gc-src")
	dst := newBackupMemoryFS(t, "gc-dst")

	missing := newBackupObjectStats(t, types.Uuid{1})
	present := newBackupObjectStats(t, types.Uuid{2})
	presentData := []byte("present object")
	require.NoError(t, writeFile(ctx, src, present.ObjectName().String(), presentData))
	// Cleanup ownership is stored below gc/unpublished/. Copying the GC root
	// must skip that directory while preserving ordinary GC metadata handling.
	require.NoError(t, writeFile(ctx, src, "gc/unpublished/marker.json", []byte("{}")))

	writeGCMetadata(t, ctx, src, types.BuildTS(1, 0), types.BuildTS(10, 0), *missing)
	lastName := writeGCMetadata(t, ctx, src, types.BuildTS(11, 0), types.BuildTS(20, 0), *present)

	files, err := CopyGCDir(ctx, src, dst, "gc", types.TS{}, types.BuildTS(30, 0))
	require.NoError(t, err)

	inheritedName := ioutil.InheritGCMetadataName(
		lastName,
		tsPtr(types.BuildTS(20, 0)),
		tsPtr(types.BuildTS(30, 0)),
	)
	require.Contains(t, taeFilePaths(files), "gc/"+inheritedName)
	require.NotContains(t, taeFilePaths(files), "gc/"+lastName)
	require.NotContains(t, taeFilePaths(files), "gc/unpublished/marker.json")
}

func TestCopyGCDirPreservesScannedRangeWhenWatermarkIsInherited(t *testing.T) {
	ctx := context.Background()
	src := newBackupMemoryFS(t, "gc-proof-src")
	dst := newBackupMemoryFS(t, "gc-proof-dst")

	scannedStart := types.BuildTS(1, 0)
	scannedEnd := types.BuildTS(10, 0)
	metaName := writeGCMetadataWithScanProof(t, ctx, src, scannedStart, scannedEnd, nil)

	files, err := CopyGCDir(ctx, src, dst, "gc", types.TS{}, types.BuildTS(30, 0))
	require.NoError(t, err)
	inheritedName := ioutil.InheritGCMetadataName(
		metaName,
		tsPtr(scannedEnd),
		tsPtr(types.BuildTS(30, 0)),
	)
	require.Contains(t, taeFilePaths(files), "gc/"+inheritedName)

	window := gc.NewGCWindow(engine.DebugAllocator, dst)
	defer window.Close()
	require.NoError(t, window.ReadTable(ctx, "gc/"+inheritedName, dst))
	gotStart, gotEnd := window.ScannedRange()
	require.Equal(t, scannedStart, gotStart)
	require.Equal(t, scannedEnd, gotEnd)
}

type backupReplayRunner struct{ checkpoint.Runner }

func (*backupReplayRunner) GetCompacted() *checkpoint.CheckpointEntry { return nil }

func (*backupReplayRunner) GetAllCheckpointsForBackup(*checkpoint.CheckpointEntry) []*checkpoint.CheckpointEntry {
	return nil
}

func TestCopyGCDirReplayDoesNotAdoptInheritedScanWatermark(t *testing.T) {
	ctx := context.Background()
	src := newBackupMemoryFS(t, "gc-replay-src")
	dst := newBackupMemoryFS(t, "gc-replay-dst")

	start, scannedEnd := types.BuildTS(1, 0), types.BuildTS(10, 0)
	snapshotName := ioutil.EncodeSnapshotMetadataName(start, scannedEnd)
	_, err := logtail.NewSnapshotMeta().SaveMeta(ioutil.MakeGCFullName(snapshotName), src)
	require.NoError(t, err)
	_, err = logtail.NewSnapshotMeta().SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(start, scannedEnd)), src)
	require.NoError(t, err)
	metaName := writeGCMetadataWithScanProof(t, ctx, src, start, scannedEnd, &start)

	_, err = CopyGCDir(ctx, src, dst, "gc", types.TS{}, types.BuildTS(30, 0))
	require.NoError(t, err)
	inheritedName := ioutil.InheritGCMetadataName(metaName, tsPtr(scannedEnd), tsPtr(types.BuildTS(30, 0)))
	_, err = dst.StatFile(ctx, "gc/"+inheritedName)
	require.NoError(t, err)

	cleaner := gc.NewCheckpointCleaner(ctx, "gc-replay-backup", dst, nil, &backupReplayRunner{})
	defer cleaner.Stop()
	require.NoError(t, cleaner.Replay(ctx))
	watermark := cleaner.GetScanWaterMark()
	require.NotNil(t, watermark)
	require.Equal(t, scannedEnd, watermark.GetEnd())
}

func TestCopyGCDirRecordsCopiedObjectSizeInManifests(t *testing.T) {
	ctx := context.Background()
	src := newBackupMemoryFS(t, "gc-src")
	dst := newBackupMemoryFS(t, "gc-dst")

	object := newBackupObjectStats(t, types.Uuid{3})
	objectData := make([]byte, 257)
	require.NoError(t, writeFile(ctx, src, object.ObjectName().String(), objectData))
	metaName := writeGCMetadata(t, ctx, src, types.BuildTS(1, 0), types.BuildTS(10, 0), *object)

	files, err := CopyGCDir(ctx, src, dst, "gc", types.TS{}, types.TS{})
	require.NoError(t, err)
	require.Equal(t, int64(len(objectData)), taeFileSize(t, files, object.ObjectName().String()))

	require.NoError(t, saveTaeFilesList(ctx, dst, files, "2026-07-21 00:00:00", "0-0", "full"))
	listData, err := readFile(ctx, dst, taeList)
	require.NoError(t, err)
	listRows, err := fromCsvBytes(listData)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(len(objectData)), csvFieldForPath(t, listRows, object.ObjectName().String(), 1))

	metaEntry, err := dst.StatFile(ctx, "gc/"+metaName)
	require.NoError(t, err)
	sumData, err := readFile(ctx, dst, taeSum)
	require.NoError(t, err)
	sumRows, err := fromCsvBytes(sumData)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(int64(len(objectData))+metaEntry.Size, 10), sumRows[0][1])
}

func TestCopyGCDirPropagatesObjectCopyFailure(t *testing.T) {
	ctx := t.Context()
	sentinel := errors.New("injected GC object read failure")

	for _, tc := range []struct {
		name            string
		omitSecond      bool
		injectReadError bool
	}{
		{name: "healthy"},
		{name: "source object already collected", omitSecond: true},
		{name: "object copy failure", injectReadError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newBackupMemoryFS(t, "gc-src")
			dst := newBackupMemoryFS(t, "gc-dst")
			first := newBackupObjectStats(t, types.Uuid{4})
			second := newBackupObjectStats(t, types.Uuid{5})
			firstName := first.ObjectName().String()
			secondName := second.ObjectName().String()
			require.NoError(t, writeFile(ctx, src, firstName, []byte("first object")))
			if !tc.omitSecond {
				require.NoError(t, writeFile(ctx, src, secondName, []byte("second object")))
			}
			firstMeta := writeGCMetadata(
				t, ctx, src, types.BuildTS(1, 0), types.BuildTS(10, 0), *first,
			)
			secondMeta := writeGCMetadata(
				t, ctx, src, types.BuildTS(11, 0), types.BuildTS(20, 0), *second,
			)

			var copySrc fileservice.FileService = src
			if tc.injectReadError {
				copySrc = &gcReadFaultFS{FileService: src, path: secondName, err: sentinel}
			}
			files, err := CopyGCDir(ctx, copySrc, dst, "gc", types.TS{}, types.TS{})
			if tc.injectReadError {
				require.ErrorIs(t, err, sentinel)
				require.Nil(t, files, "a failed backup must not return a partial manifest")
				_, statErr := dst.StatFile(ctx, "gc/"+secondMeta)
				require.True(t, moerr.IsMoErrCode(statErr, moerr.ErrFileNotFound))
				return
			}

			require.NoError(t, err)
			paths := taeFilePaths(files)
			require.Contains(t, paths, firstName)
			require.Contains(t, paths, "gc/"+firstMeta)
			if tc.omitSecond {
				require.Len(t, paths, 2)
				require.NotContains(t, paths, secondName)
				require.NotContains(t, paths, "gc/"+secondMeta)
				return
			}
			require.Len(t, paths, 4)
			require.Contains(t, paths, secondName)
			require.Contains(t, paths, "gc/"+secondMeta)
		})
	}
}

type gcReadFaultFS struct {
	fileservice.FileService
	path string
	err  error
}

func (f *gcReadFaultFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if vector.FilePath == f.path {
		return f.err
	}
	return f.FileService.Read(ctx, vector)
}

func newBackupMemoryFS(t *testing.T, name string) fileservice.FileService {
	fs, err := fileservice.NewMemoryFS(name, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	return fs
}

func newBackupObjectStats(t *testing.T, id types.Uuid) *objectio.ObjectStats {
	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(stats, objectio.BuildObjectName(&id, 0)))
	return stats
}

func writeGCMetadata(
	t *testing.T,
	ctx context.Context,
	fs fileservice.FileService,
	start, end types.TS,
	stats ...objectio.ObjectStats,
) string {
	bat := batch.NewWithTypes(gc.ObjectTableMetaTypes, engine.DebugAllocator)
	defer bat.Clean(engine.DebugAllocator)
	for _, stat := range stats {
		require.NoError(t, vector.AppendBytes(bat.GetVector(0), stat[:], false, engine.DebugAllocator))
	}

	name := ioutil.EncodeGCMetadataName(start, end)
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, ioutil.MakeFullName("gc/", name), fs)
	require.NoError(t, err)
	_, err = writer.WriteWithoutSeqnum(bat)
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)
	return name
}

func writeGCMetadataWithScanProof(
	t *testing.T,
	ctx context.Context,
	fs fileservice.FileService,
	scanStart, scanEnd types.TS,
	catalogStart *types.TS,
) string {
	metaStart := types.BuildTS(1, 0)
	metaEnd := types.BuildTS(10, 0)
	name := ioutil.EncodeGCMetadataName(metaStart, metaEnd)
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, ioutil.MakeFullName("gc/", name), fs)
	require.NoError(t, err)
	data := batch.NewWithTypes(gc.ObjectTableMetaTypes, engine.DebugAllocator)
	defer data.Clean(engine.DebugAllocator)
	_, err = writer.WriteWithoutSeqnum(data)
	require.NoError(t, err)
	data.CleanOnlyData()
	proof := append([]byte("GCS1"), scanStart[:]...)
	proof = append(proof, scanEnd[:]...)
	require.NoError(t, vector.AppendBytes(data.GetVector(0), proof, false, engine.DebugAllocator))
	if catalogStart != nil {
		start := vector.NewVec(objectio.TSType, engine.DebugAllocator)
		data.Vecs = append(data.Vecs, start)
		require.NoError(t, vector.AppendFixed(start, *catalogStart, false, engine.DebugAllocator))
	}
	_, err = writer.WriteWithoutSeqnum(data)
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)
	return name
}

func tsPtr(value types.TS) *types.TS {
	return &value
}

func taeFilePaths(files []*taeFile) []string {
	paths := make([]string, 0, len(files))
	for _, file := range files {
		paths = append(paths, file.path)
	}
	return paths
}

func taeFileSize(t *testing.T, files []*taeFile, path string) int64 {
	for _, file := range files {
		if file.path == path {
			return file.size
		}
	}
	t.Fatalf("tae file %q not found", path)
	return 0
}

func csvFieldForPath(t *testing.T, rows [][]string, path string, field int) string {
	for _, row := range rows {
		if len(row) > field && row[0] == path {
			return row[field]
		}
	}
	t.Fatalf("CSV row for %q not found", path)
	return ""
}
