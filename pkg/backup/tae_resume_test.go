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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

func TestExecBackupFindsResumeFileList(t *testing.T) {
	ctx := t.Context()
	src, objects, objectName, restoreTS, _ := newResumeCheckpointFixture(t, ctx)
	sourceChecksum, err := checksumFile(ctx, src, objectName)
	require.NoError(t, err)
	readErr := errors.New("injected file_list read failure")
	statErr := errors.New("injected destination stat failure")

	for _, tc := range []struct {
		name              string
		writeFileList     bool
		writeEarlierEntry bool
		writeSimilarName  bool
		deleteObject      bool
		useGlobalIndex    bool
		readErr           error
		statErr           error
		wantErr           error
		wantFileListReads int
		wantObjectStats   int
		wantObjectWrites  int
		wantNeedCopy      bool
		wantChecksum      bool
		wantDstPresent    bool
	}{
		{
			name:              "present object",
			writeFileList:     true,
			wantFileListReads: 1,
			wantObjectStats:   1,
			wantDstPresent:    true,
		},
		{
			name:              "earlier directory entry",
			writeFileList:     true,
			writeEarlierEntry: true,
			wantFileListReads: 1,
			wantObjectStats:   1,
			wantDstPresent:    true,
		},
		{
			name:              "listed but missing object",
			writeFileList:     true,
			deleteObject:      true,
			wantFileListReads: 1,
			wantObjectStats:   1,
			wantObjectWrites:  1,
			wantNeedCopy:      true,
			wantChecksum:      true,
			wantDstPresent:    true,
		},
		{
			name:             "no file list",
			deleteObject:     true,
			wantObjectWrites: 1,
			wantNeedCopy:     true,
			wantChecksum:     true,
			wantDstPresent:   true,
		},
		{
			name:             "similar name is not file list",
			writeSimilarName: true,
			deleteObject:     true,
			wantObjectWrites: 1,
			wantNeedCopy:     true,
			wantChecksum:     true,
			wantDstPresent:   true,
		},
		{
			name:              "file list read failure",
			writeFileList:     true,
			readErr:           readErr,
			wantErr:           readErr,
			wantFileListReads: 1,
		},
		{
			name:              "destination stat failure",
			writeFileList:     true,
			statErr:           statErr,
			wantErr:           statErr,
			wantFileListReads: 1,
			wantObjectStats:   1,
		},
		{
			name:              "global index ignores stale local entry",
			writeFileList:     true,
			deleteObject:      true,
			useGlobalIndex:    true,
			statErr:           statErr,
			wantFileListReads: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := &resumeTrackingFS{
				FileService: newBackupMemoryFS(t, "resume-dst"),
				reads:       make(map[string]int),
				writes:      make(map[string]int),
				stats:       make(map[string]int),
			}
			copier := backupFileCopier{}
			_, err := copier.copyFileWithRetry(ctx, src, dst, objectName, "")
			require.NoError(t, err)

			if tc.deleteObject {
				require.NoError(t, dst.Delete(ctx, objectName))
			}
			if tc.writeEarlierEntry {
				writeResumeEntry(t, ctx, dst, "aaa", []byte("earlier"))
			}
			if tc.writeSimilarName {
				writeResumeEntry(t, ctx, dst, "file_list.extra", []byte(objectName))
			}
			if tc.writeFileList {
				// Duplicate entries and a trailing newline must not repeat the
				// destination check or change resume selection.
				writeResumeEntry(t, ctx, dst, fileList, []byte(objectName+"\n"+objectName+"\n"))
			}
			dst.resetCounters()
			dst.readErr = tc.readErr
			dst.statErr = tc.statErr
			dst.statPath = objectName

			var globalIndex *GlobalFileIndex
			if tc.useGlobalIndex {
				globalIndex = NewGlobalFileIndex()
				globalIndex.Add(objectName)
			}
			eligible := selectBackupObjects(cloneResumeObjects(objects), restoreTS, nil, globalIndex)
			dstHave, err := loadLocalResumeObjects(ctx, dst, eligible, globalIndex)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Equal(t, tc.wantFileListReads, dst.readCount(fileList))
				require.Equal(t, tc.wantObjectStats, dst.statCount(objectName))
				require.Equal(t, tc.wantObjectWrites, dst.writeCount(objectName))
				return
			}
			require.NoError(t, err)

			selected := selectBackupObjects(cloneResumeObjects(objects), restoreTS, dstHave, globalIndex)
			files, err := copier.parallelCopyData(ctx, src, dst, selected, 1, map[string]string{})
			require.NoError(t, err)
			file := requireTaeFileAtPath(t, files, objectName)
			require.Equal(t, tc.wantNeedCopy, file.needCopy)
			if tc.wantChecksum {
				require.Equal(t, sourceChecksum, file.checksum)
			} else {
				require.Empty(t, file.checksum)
			}
			_, statErr := dst.FileService.StatFile(ctx, objectName)
			if tc.wantDstPresent {
				require.NoError(t, statErr)
			} else {
				require.True(t, moerr.IsMoErrCode(statErr, moerr.ErrFileNotFound))
			}
			require.Equal(t, tc.wantFileListReads, dst.readCount(fileList))
			require.Equal(t, tc.wantObjectStats, dst.statCount(objectName))
			require.Equal(t, tc.wantObjectWrites, dst.writeCount(objectName))
		})
	}
}

func TestResumeLocalObjectLength(t *testing.T) {
	ctx := t.Context()
	src, objects, objectName, restoreTS, checkpointNames := newResumeCheckpointFixture(t, ctx)
	var backupObject *objectio.BackupObject
	for _, object := range objects {
		if object.Location.Name().String() == objectName {
			backupObject = object
			break
		}
	}
	require.NotNil(t, backupObject)
	extent := backupObject.Location.Extent()
	requiredSize := int64(extent.Offset()) + int64(extent.Length()) + objectio.FooterSize
	sourceData, err := readFile(ctx, src, objectName)
	require.NoError(t, err)
	require.Equal(t, requiredSize, int64(len(sourceData)))
	sourceChecksum, err := checksumFile(ctx, src, objectName)
	require.NoError(t, err)
	statErr := errors.New("injected destination stat failure")
	copyErr := errors.New("injected destination write failure")

	for _, tc := range []struct {
		name         string
		initialSize  int64
		statErr      error
		writeErr     error
		unknownSize  bool
		wantErr      error
		wantNeedCopy bool
		wantWrites   int
		wantReadback bool
	}{
		{
			name:         "short object",
			initialSize:  requiredSize - 1,
			wantNeedCopy: true,
			wantWrites:   1,
			wantReadback: true,
		},
		{
			name:         "empty object",
			initialSize:  0,
			wantNeedCopy: true,
			wantWrites:   1,
			wantReadback: true,
		},
		{
			name:        "exact size",
			initialSize: requiredSize,
		},
		{
			name:        "longer object",
			initialSize: requiredSize + 1,
		},
		{
			name:         "missing object",
			initialSize:  -1,
			wantNeedCopy: true,
			wantWrites:   1,
			wantReadback: true,
		},
		{
			name:        "stat failure",
			initialSize: requiredSize,
			statErr:     statErr,
			wantErr:     statErr,
		},
		{
			name:         "recopy failure publishes no manifest",
			initialSize:  requiredSize - 1,
			writeErr:     copyErr,
			wantErr:      copyErr,
			wantNeedCopy: true,
			wantWrites:   1,
		},
		{
			name:        "unknown size",
			initialSize: requiredSize,
			unknownSize: true,
			wantErr:     moerr.NewInternalErrorNoCtx("unknown size"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rawDst, err := fileservice.NewFileService(ctx, fileservice.Config{
				Name:    defines.LocalFileServiceName,
				Backend: "DISK",
				DataDir: t.TempDir(),
				Cache:   fileservice.DisabledCacheConfig,
			}, nil)
			require.NoError(t, err)
			defer rawDst.Close(context.Background())
			if tc.initialSize >= 0 {
				initialData := make([]byte, tc.initialSize)
				copy(initialData, sourceData)
				writeResumeEntry(t, ctx, rawDst, objectName, initialData)
			}
			writeResumeEntry(t, ctx, rawDst, fileList, []byte(objectName+"\n"))
			dst := &resumeTrackingFS{
				FileService: rawDst,
				reads:       make(map[string]int),
				writes:      make(map[string]int),
				stats:       make(map[string]int),
				statErr:     tc.statErr,
				statPath:    objectName,
				writeErr:    tc.writeErr,
				writePath:   objectName,
			}
			if tc.unknownSize {
				unknownSize := int64(-1)
				dst.statSize = &unknownSize
			}

			if tc.writeErr != nil {
				var files []*taeFile
				err := execBackup(
					ctx, noCatalogPITR(), "", src, dst, checkpointNames, 1, types.TS{}, "full",
					&files, nil, backupFileCopier{},
				)
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, files)
				require.Equal(t, tc.wantWrites, dst.writeCount(objectName))
				_, manifestErr := rawDst.StatFile(ctx, taeList)
				require.True(t, moerr.IsMoErrCode(manifestErr, moerr.ErrFileNotFound))
				return
			}

			eligible := selectBackupObjects(cloneResumeObjects(objects), restoreTS, nil, nil)
			dstHave, err := loadLocalResumeObjects(ctx, dst, eligible, nil)
			if tc.unknownSize {
				require.ErrorContains(t, err, "negative size")
				require.Zero(t, dst.writeCount(objectName))
				_, manifestErr := rawDst.StatFile(ctx, taeList)
				require.True(t, moerr.IsMoErrCode(manifestErr, moerr.ErrFileNotFound))
				return
			}
			if tc.statErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Zero(t, dst.writeCount(objectName))
				_, manifestErr := rawDst.StatFile(ctx, taeList)
				require.True(t, moerr.IsMoErrCode(manifestErr, moerr.ErrFileNotFound))
				return
			}
			require.NoError(t, err)
			selected := selectBackupObjects(cloneResumeObjects(objects), restoreTS, dstHave, nil)
			files, err := (backupFileCopier{}).parallelCopyData(ctx, src, dst, selected, 1, map[string]string{})
			require.NoError(t, err)
			require.NoError(t, saveTaeFilesList(
				ctx, dst, files, "2026-12-19 00:00:00", "0-0", "full",
			))
			manifest, err := readFile(ctx, rawDst, taeList)
			require.NoError(t, err)
			manifestRows, err := fromCsvBytes(manifest)
			require.NoError(t, err)
			require.Equal(t,
				strconv.FormatInt(requiredSize, 10),
				csvFieldForPath(t, manifestRows, objectName, 1),
			)
			destinationData, err := readFile(ctx, rawDst, objectName)
			require.NoError(t, err)
			if tc.initialSize == requiredSize+1 {
				require.Equal(t, int(tc.initialSize), len(destinationData))
			} else {
				require.Equal(t, sourceData, destinationData)
			}
			if tc.wantReadback {
				reader, err := objectio.NewObjectReaderWithStr(objectName, rawDst)
				require.NoError(t, err)
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				_, err = reader.ReadAllMeta(ctx, mp)
				require.NoError(t, err)
			}
			file := requireTaeFileAtPath(t, files, objectName)
			require.Equal(t, tc.wantNeedCopy, file.needCopy)
			require.Equal(t, tc.wantWrites, dst.writeCount(objectName))
			if tc.wantNeedCopy {
				require.Equal(t, sourceChecksum, file.checksum)
			}
		})
	}
}

func TestResumeSelectionGuardsReplacement(t *testing.T) {
	ctx := t.Context()
	src, objects, objectName, restoreTS, _ := newResumeCheckpointFixture(t, ctx)
	var backupObject *objectio.BackupObject
	for _, object := range objects {
		if object.Location.Name().String() == objectName {
			backupObject = object
			break
		}
	}
	require.NotNil(t, backupObject)
	sourceData, err := readFile(ctx, src, objectName)
	require.NoError(t, err)
	shortData := sourceData[:len(sourceData)-1]
	sourceChecksum, err := checksumFile(ctx, src, objectName)
	require.NoError(t, err)

	cloneTarget := func(mutate func(*objectio.BackupObject)) []*objectio.BackupObject {
		cloned := cloneResumeObjects(objects)
		for _, object := range cloned {
			if object.Location.Name().String() == objectName {
				mutate(object)
			}
		}
		return cloned
	}

	for _, tc := range []struct {
		name            string
		dropTS          types.TS
		needCopy        bool
		initialData     []byte
		wantData        []byte
		wantWrites      int
		wantInSelection bool
		wantNeedCopy    bool
	}{
		{
			name:   "dropped before restore",
			dropTS: restoreTS.Prev(), needCopy: true,
			initialData: shortData, wantData: shortData,
			wantInSelection: false,
		},
		{
			name:        "incremental bypass",
			needCopy:    false,
			initialData: shortData, wantData: shortData,
			wantInSelection: true, wantNeedCopy: false,
		},
		{
			name:   "drop at restore boundary",
			dropTS: restoreTS, needCopy: true,
			initialData: shortData, wantData: sourceData,
			wantWrites: 1, wantInSelection: true, wantNeedCopy: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := cloneTarget(func(object *objectio.BackupObject) {
				object.DropTS = tc.dropTS
				object.NeedCopy = tc.needCopy
			})
			dst, rawDst := newResumeSelectionDestination(t, ctx, objectName, tc.initialData)
			selected, files, manifestRows, err := runResumeSelectionCopy(
				t, ctx, src, objects, restoreTS, dst,
			)
			require.NoError(t, err)
			require.Equal(t, tc.wantWrites, dst.writeCount(objectName))
			destinationData, err := readFile(ctx, rawDst, objectName)
			require.NoError(t, err)
			require.Equal(t, tc.wantData, destinationData)
			if !tc.wantInSelection {
				require.NotContains(t, selected, objectName)
				require.NotContains(t, taeFilePaths(files), objectName)
				for _, row := range manifestRows {
					require.NotEqual(t, objectName, row[0])
				}
				return
			}
			require.Contains(t, selected, objectName)
			file := requireTaeFileAtPath(t, files, objectName)
			require.Equal(t, tc.wantNeedCopy, file.needCopy)
			require.Equal(t,
				strconv.FormatBool(tc.wantNeedCopy),
				csvFieldForPath(t, manifestRows, objectName, 3),
			)
			if tc.wantNeedCopy {
				require.Equal(t, sourceChecksum, file.checksum)
			}
		})
	}

	t.Run("first eligible duplicate controls size", func(t *testing.T) {
		cloned := cloneResumeObjects(objects)
		candidates := make([]*objectio.BackupObject, 0, len(cloned)+1)
		inserted := false
		for _, object := range cloned {
			if object.Location.Name().String() != objectName {
				candidates = append(candidates, object)
				continue
			}
			if inserted {
				continue
			}
			inserted = true
			dropped := *object
			dropped.DropTS = restoreTS.Prev()
			dropped.NeedCopy = true
			location := dropped.Location
			extent := location.Extent()
			dropped.Location = objectio.BuildLocation(
				location.Name(),
				objectio.NewExtent(extent.Alg(), extent.Offset(), extent.Length()+1, extent.OriginSize()),
				location.Rows(), location.ID(),
			)
			eligible := *object
			eligible.DropTS = types.TS{}
			eligible.NeedCopy = true
			candidates = append(candidates, &dropped, &eligible)
		}
		dst, rawDst := newResumeSelectionDestination(t, ctx, objectName, sourceData)
		selected, files, _, err := runResumeSelectionCopy(t, ctx, src, candidates, restoreTS, dst)
		require.NoError(t, err)
		require.Contains(t, selected, objectName)
		require.True(t, selected[objectName].DropTS.IsEmpty())
		require.False(t, selected[objectName].NeedCopy)
		require.Zero(t, dst.writeCount(objectName))
		destinationData, err := readFile(ctx, rawDst, objectName)
		require.NoError(t, err)
		require.Equal(t, sourceData, destinationData)
		requireTaeFileAtPath(t, files, objectName)
	})

	t.Run("delete failure", func(t *testing.T) {
		objects := cloneTarget(func(object *objectio.BackupObject) {
			object.DropTS = types.TS{}
			object.NeedCopy = true
		})
		deleteErr := errors.New("injected destination delete failure")
		dst, rawDst := newResumeSelectionDestination(t, ctx, objectName, shortData)
		dst.deleteErr = deleteErr
		dst.deletePath = objectName
		selected, files, manifestRows, err := runResumeSelectionCopy(t, ctx, src, objects, restoreTS, dst)
		require.ErrorIs(t, err, deleteErr)
		require.Nil(t, selected)
		require.Nil(t, files)
		require.Nil(t, manifestRows)
		require.Zero(t, dst.writeCount(objectName))
		destinationData, readErr := readFile(ctx, rawDst, objectName)
		require.NoError(t, readErr)
		require.Equal(t, shortData, destinationData)
		_, manifestErr := rawDst.StatFile(ctx, taeList)
		require.True(t, moerr.IsMoErrCode(manifestErr, moerr.ErrFileNotFound))
	})
}

func newResumeSelectionDestination(
	t *testing.T,
	ctx context.Context,
	objectName string,
	data []byte,
) (*resumeTrackingFS, fileservice.FileService) {
	t.Helper()
	rawDst, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: t.TempDir(),
		Cache:   fileservice.DisabledCacheConfig,
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { rawDst.Close(context.Background()) })
	if data != nil {
		writeResumeEntry(t, ctx, rawDst, objectName, data)
	}
	writeResumeEntry(t, ctx, rawDst, fileList, []byte(objectName+"\n"))
	return &resumeTrackingFS{
		FileService: rawDst,
		reads:       make(map[string]int),
		writes:      make(map[string]int),
		stats:       make(map[string]int),
		statPath:    objectName,
	}, rawDst
}

func runResumeSelectionCopy(
	t *testing.T,
	ctx context.Context,
	src fileservice.FileService,
	objects []*objectio.BackupObject,
	restoreTS types.TS,
	dst fileservice.FileService,
) (map[string]*objectio.BackupObject, []*taeFile, [][]string, error) {
	t.Helper()
	eligible := selectBackupObjects(objects, restoreTS, nil, nil)
	dstHave, err := loadLocalResumeObjects(ctx, dst, eligible, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	selected := selectBackupObjects(objects, restoreTS, dstHave, nil)
	files, err := (backupFileCopier{}).parallelCopyData(ctx, src, dst, selected, 1, map[string]string{})
	if err != nil {
		return selected, nil, nil, err
	}
	for _, file := range files {
		if dstHave[file.path] {
			file.needCopy = true
		}
	}
	if err := saveTaeFilesList(ctx, dst, files, "2026-12-19 00:00:00", "0-0", "full"); err != nil {
		return selected, nil, nil, err
	}
	manifest, err := readFile(ctx, dst, taeList)
	if err != nil {
		return selected, nil, nil, err
	}
	manifestRows, err := fromCsvBytes(manifest)
	return selected, files, manifestRows, err
}

func TestBackupObjectSize(t *testing.T) {
	objectID := objectio.NewObjectid()
	objectName := objectio.BuildObjectNameWithObjectID(&objectID)
	for _, tc := range []struct {
		name           string
		offset, length uint32
		want           int64
	}{
		{name: "zero extent", want: objectio.FooterSize},
		{name: "offset and length", offset: 7, length: 11, want: 7 + 11 + objectio.FooterSize},
		{
			name:   "uint32 sum does not overflow",
			offset: ^uint32(0), length: ^uint32(0),
			want: int64(^uint32(0))*2 + objectio.FooterSize,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			location := objectio.BuildLocation(
				objectName, objectio.NewExtent(0, tc.offset, tc.length, tc.length), 0, 0,
			)
			require.Equal(t, tc.want, backupObjectSize(location))
		})
	}
}

func cloneResumeObjects(objects []*objectio.BackupObject) []*objectio.BackupObject {
	cloned := make([]*objectio.BackupObject, 0, len(objects))
	for _, object := range objects {
		copy := *object
		cloned = append(cloned, &copy)
	}
	return cloned
}

func newResumeCheckpointFixture(
	t *testing.T,
	ctx context.Context,
) (fileservice.FileService, []*objectio.BackupObject, string, types.TS, []string) {
	t.Helper()
	opts := config.WithLongScanAndCKPOpts(nil)
	engine := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	t.Cleanup(func() {
		require.NoError(t, engine.Close())
		opts.Fs.Close(context.Background())
	})
	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	engine.BindSchema(schema)
	data := testutils.MockSchemaBatch(schema, 20)
	defer data.Close()
	engine.CreateRelAndAppend2(data, true)

	backupTime := time.Now().UTC()
	location, err := engine.ForceCheckpointForBackup(ctx, types.BuildTS(backupTime.UnixNano(), 0))
	require.NoError(t, err)
	_, err = engine.BGCheckpointRunner.DisableCheckpoint(ctx)
	require.NoError(t, err)

	parts := strings.Split(location, ":")
	require.Len(t, parts, 5)
	key, err := objectio.StringToLocation(parts[0])
	require.NoError(t, err)
	objects, _, err := logtail.LoadCheckpointEntriesFromKey(
		ctx, "", opts.Fs, key, logtail.CheckpointCurrentVersion, nil, &types.TS{},
	)
	require.NoError(t, err)
	restoreTS := types.StringToTS(parts[4])
	selected := selectBackupObjects(objects, restoreTS, nil, nil)
	require.NotEmpty(t, selected)
	for name := range selected {
		return opts.Fs, objects, name, restoreTS, []string{backupTime.Format(time.DateTime), location}
	}
	t.Fatal("checkpoint contains no backup object")
	return nil, nil, "", types.TS{}, nil
}

func writeResumeEntry(
	t *testing.T,
	ctx context.Context,
	fs fileservice.FileService,
	name string,
	data []byte,
) {
	t.Helper()
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries: []fileservice.IOEntry{{
			Offset: 0,
			Size:   int64(len(data)),
			Data:   data,
		}},
	}))
}

func requireTaeFileAtPath(t *testing.T, files []*taeFile, path string) *taeFile {
	t.Helper()
	for _, file := range files {
		if file.path == path {
			return file
		}
	}
	t.Fatalf("tae file %q not found", path)
	return nil
}

type resumeTrackingFS struct {
	fileservice.FileService
	mu         sync.Mutex
	reads      map[string]int
	writes     map[string]int
	stats      map[string]int
	readErr    error
	statErr    error
	statPath   string
	statSize   *int64
	writeErr   error
	writePath  string
	deleteErr  error
	deletePath string
}

func (f *resumeTrackingFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	f.mu.Lock()
	f.reads[vector.FilePath]++
	readErr := f.readErr
	f.mu.Unlock()
	if vector.FilePath == fileList && readErr != nil {
		return readErr
	}
	return f.FileService.Read(ctx, vector)
}

func (f *resumeTrackingFS) Write(ctx context.Context, vector fileservice.IOVector) error {
	f.mu.Lock()
	f.writes[vector.FilePath]++
	writeErr := f.writeErr
	writePath := f.writePath
	f.mu.Unlock()
	if vector.FilePath == writePath && writeErr != nil {
		return writeErr
	}
	return f.FileService.Write(ctx, vector)
}

func (f *resumeTrackingFS) Delete(ctx context.Context, filePaths ...string) error {
	f.mu.Lock()
	deleteErr := f.deleteErr
	deletePath := f.deletePath
	f.mu.Unlock()
	if deleteErr != nil {
		for _, filePath := range filePaths {
			if filePath == deletePath {
				return deleteErr
			}
		}
	}
	return f.FileService.Delete(ctx, filePaths...)
}

func (f *resumeTrackingFS) StatFile(ctx context.Context, name string) (*fileservice.DirEntry, error) {
	f.mu.Lock()
	f.stats[name]++
	statErr := f.statErr
	statPath := f.statPath
	statSize := f.statSize
	f.mu.Unlock()
	if name == statPath && statErr != nil {
		return nil, statErr
	}
	entry, err := f.FileService.StatFile(ctx, name)
	if name == statPath && statSize != nil && entry != nil {
		entry.Size = *statSize
	}
	return entry, err
}

func (f *resumeTrackingFS) resetCounters() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = make(map[string]int)
	f.writes = make(map[string]int)
	f.stats = make(map[string]int)
}

func (f *resumeTrackingFS) readCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads[name]
}

func (f *resumeTrackingFS) writeCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writes[name]
}

func (f *resumeTrackingFS) statCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats[name]
}
