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
	"path"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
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

func TestBackupRetainsCompactedCatalogForRebuild(t *testing.T) {
	ctx := t.Context()
	fs := newBackupMemoryFS(t, "compacted")
	defer fs.Close(context.Background())
	end := types.BuildTS(30, 0)
	name := path.Clean(ioutil.EncodeCompactCKPMetadataFullName(types.TS{}, end))
	mp := engine.CheckpointAllocator
	bat := ckputil.NewObjectListBatch(mp)
	defer bat.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	segment := objectio.NewSegmentid()
	add := func(kind int8, appendable, retired bool) string {
		t.Helper()
		id := *objectio.BuildObjectName(segment, uint16(bat.Vecs[0].Length())).ObjectId()
		stats := objectio.NewObjectStatsWithObjectID(&id, appendable, false, false)
		require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
		packer.Reset()
		ckputil.EncodeCluser(packer, catalog.MO_TABLES_ID, kind, &id, false)
		var drop types.TS
		if retired {
			drop = types.BuildTS(28, 0)
		}
		for i, value := range []any{uint32(0), uint64(catalog.MO_CATALOG_ID), uint64(catalog.MO_TABLES_ID),
			kind, stats[:], types.BuildTS(1, 0), drop, packer.Bytes()} {
			require.NoError(t, vector.AppendAny(bat.Vecs[i], value, false, mp))
		}
		return stats.ObjectName().String()
	}
	appendable := add(ckputil.ObjectType_Data, true, true)
	retired := add(ckputil.ObjectType_Data, false, true)
	liveMask := add(ckputil.ObjectType_Tombstone, false, false)
	retiredMask := add(ckputil.ObjectType_Tombstone, false, true)
	bat.SetRowCount(4)
	sinker := ckputil.NewDataSinker(mp, fs)
	defer sinker.Close()
	require.NoError(t, sinker.Write(ctx, bat))
	data := logtail.NewCheckpointDataWithSinker(sinker, mp)
	index, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	writeBackupCheckpointMetadata(t, fs, types.TS{}, end, index, checkpoint.ET_Compacted)
	checkpoints, err := readBackupCheckpoints(ctx, "", fs, []*taeFile{{path: name}})
	require.NoError(t, err)
	// A crash before the first account file must leave backup dependent on
	// checkpoint history alone. The orphan is neither read nor copied.
	dst := newBackupMemoryFS(t, "gc-rebuild")
	defer dst.Close(context.Background())
	snapshot := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(types.TS{}, end))
	require.NoError(t, writeFile(ctx, fs, snapshot, []byte("unpublished")))
	gcFiles, catalogState, err := (backupFileCopier{}).copyGCDir(ctx, fs, dst, "gc", end, types.TS{})
	require.NoError(t, err)
	require.Empty(t, gcFiles)
	files := logtail.BackupFiles{}
	require.ErrorContains(t, (backupCheckpoints{}).addReplayFiles(ctx, fs, dst, catalogState, gcFiles, files), "incomplete GC catalog history")
	require.Empty(t, files)
	require.NoError(t, checkpoints.addReplayFiles(ctx, fs, dst, catalogState, gcFiles, files))
	for _, key := range []string{index.Name().String(), appendable, retired, liveMask} {
		require.Contains(t, files, key)
		require.True(t, files[key].NeedCopy)
	}
	require.NotContains(t, files, retiredMask)

	// An incremental suffix needs only appendable mo_tables data. The global
	// checkpoint remains the normal restore root and does not supply this suffix.
	globalEnd := types.BuildTS(10, 0)
	global := path.Clean(ioutil.EncodeCKPMetadataFullName(types.TS{}, globalEnd))
	incremental := path.Clean(ioutil.EncodeCKPMetadataFullName(globalEnd, end))
	writeBackupCheckpointMetadata(t, fs, types.TS{}, globalEnd, index, checkpoint.ET_Global)
	writeBackupCheckpointMetadata(t, fs, globalEnd, end, index, checkpoint.ET_Incremental)
	checkpoints, err = readBackupCheckpoints(ctx, "", fs, []*taeFile{{path: global}, {path: incremental}})
	require.NoError(t, err)
	gap := backupCheckpoints{rootThrough: checkpoints.rootThrough, entries: []*checkpoint.CheckpointEntry{
		checkpoint.NewCheckpointEntry("", globalEnd.Next(), end, checkpoint.ET_Incremental),
	}}
	require.ErrorContains(t, gap.addReplayFiles(ctx, fs, dst, gc.CatalogFiles{}, nil, nil), "GC catalog history gap")
	files = logtail.BackupFiles{}
	require.NoError(t, checkpoints.addReplayFiles(ctx, fs, fs, gc.CatalogFiles{}, nil, files))
	require.Contains(t, files, appendable)
	require.NotContains(t, files, retired)
	require.NotContains(t, files, liveMask)
}

func TestBackupCheckpointContinuity(t *testing.T) {
	ts := func(value int64) types.TS { return types.BuildTS(value, 0) }
	entryAt := func(start, end types.TS) *checkpoint.CheckpointEntry {
		return checkpoint.NewCheckpointEntry("", start, end, checkpoint.ET_Incremental)
	}
	entry := func(start, end int64) *checkpoint.CheckpointEntry {
		return entryAt(ts(start), ts(end))
	}
	contiguousStart := ts(20)
	contiguousStart = contiguousStart.Next()
	gapStart := contiguousStart.Next()
	rootStart := ts(10)
	rootStart = rootStart.Next()

	for _, tc := range []struct {
		name     string
		baseline types.TS
		entries  []*checkpoint.CheckpointEntry
		wantErr  bool
	}{
		{
			name:     "adjacent ranges",
			baseline: ts(10),
			entries:  []*checkpoint.CheckpointEntry{entry(10, 20), entryAt(contiguousStart, ts(30))},
		},
		{
			name:     "overlapping ranges",
			baseline: ts(10),
			entries:  []*checkpoint.CheckpointEntry{entry(8, 20), entry(15, 30)},
		},
		{
			name:     "missing checkpoint range",
			baseline: ts(10),
			entries:  []*checkpoint.CheckpointEntry{entry(10, 20), entryAt(gapStart, ts(30))},
			wantErr:  true,
		},
		{
			name:    "unanchored history",
			entries: []*checkpoint.CheckpointEntry{entry(1, 10)},
			wantErr: true,
		},
		{
			name:    "root checkpoint",
			entries: []*checkpoint.CheckpointEntry{entry(0, 10), entryAt(rootStart, ts(20))},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := (gc.CatalogFiles{}).ValidateHistory(t.Context(), tc.baseline, tc.entries)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCopyGCDirPairs4210CatalogMetadata(t *testing.T) {
	ctx := t.Context()
	src := newBackupMemoryFS(t, "gc-catalog-src")
	defer src.Close(ctx)
	start, end := types.BuildTS(1, 0), types.BuildTS(10, 0)
	snapshot := ioutil.EncodeSnapshotMetadataName(start, end)
	account := ioutil.EncodeAcctMetadataName(start, end)
	object := newBackupObjectStats(t, types.Uuid{9})
	objectio.SetObjectStatsAppendable(object, true)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(object, 1))
	write4210PendingSnapshot(t, src, "gc/"+snapshot, *object)
	require.NoError(t, writeFile(ctx, src, "gc/"+account, []byte("account")))
	for _, mode := range []string{"before-window", "merged-window"} {
		t.Run(mode, func(t *testing.T) {
			dst := newBackupMemoryFS(t, "gc-catalog-dst")
			defer dst.Close(ctx)
			if mode == "merged-window" {
				writeGCMetadata(t, ctx, src, types.TS{}, end)
			}

			gcFiles, catalog, err := (backupFileCopier{}).copyGCDir(ctx, src, dst, "gc", types.TS{}, types.TS{})
			require.NoError(t, err)
			require.Equal(t, end, *catalog.Snapshot.GetEnd())
			locations, err := pendingCatalogLocations(ctx, dst, catalog, gcFiles)
			require.NoError(t, err)
			require.Equal(t, []objectio.Location{object.ObjectLocation()}, locations)
			_, err = pendingCatalogLocations(ctx, dst, catalog, []*taeFile{{path: "gc/" + snapshot}})
			require.ErrorContains(t, err, account)

			if mode == "merged-window" {
				// A published window makes an unpaired file a recovery error.
				require.NoError(t, src.Delete(ctx, "gc/"+account))
				fresh := newBackupMemoryFS(t, "gc-broken-pair")
				defer fresh.Close(ctx)
				_, _, err = (backupFileCopier{}).copyGCDir(ctx, src, fresh, "gc", types.TS{}, types.TS{})
				require.ErrorContains(t, err, "no consistent GC catalog metadata pair")
			}
		})
	}
}

func TestCopyGCDirOmitsCatalogPairWhenWindowObjectIsMissing(t *testing.T) {
	ctx := t.Context()
	src := newBackupMemoryFS(t, "gc-catalog-missing-src")
	defer src.Close(ctx)
	dst := newBackupMemoryFS(t, "gc-catalog-missing-dst")
	defer dst.Close(ctx)

	start, end := types.BuildTS(1, 0), types.BuildTS(10, 0)
	snapshot := ioutil.EncodeSnapshotMetadataName(start, end)
	account := ioutil.EncodeAcctMetadataName(start, end)
	pending := newBackupObjectStats(t, types.Uuid{10})
	objectio.SetObjectStatsAppendable(pending, true)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(pending, 1))
	write4210PendingSnapshot(t, src, "gc/"+snapshot, *pending)
	require.NoError(t, writeFile(ctx, src, "gc/"+account, []byte("account")))

	missing := newBackupObjectStats(t, types.Uuid{11})
	require.NoError(t, objectio.SetObjectStatsBlkCnt(missing, 1))
	writeGCMetadata(t, ctx, src, start, end, *missing)

	gcFiles, catalog, err := (backupFileCopier{}).copyGCDir(ctx, src, dst, "gc", types.TS{}, types.TS{})
	require.NoError(t, err)
	require.Empty(t, gcFiles)
	require.Equal(t, gc.CatalogFiles{}, catalog)
	_, err = dst.StatFile(ctx, ioutil.MakeGCFullName(snapshot))
	require.Error(t, err)
	_, err = dst.StatFile(ctx, ioutil.MakeGCFullName(account))
	require.Error(t, err)
}

func write4210PendingSnapshot(
	t *testing.T, fs fileservice.FileService, name string, stats objectio.ObjectStats,
) {
	t.Helper()
	ctx := t.Context()
	objectTypes := []types.Type{
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_varchar, 5000, 0),
		types.New(types.T_uint64, 0, 0),
	}
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	require.NoError(t, err)
	empty := batch.NewWithTypes(objectTypes, engine.DebugAllocator)
	defer empty.Clean(engine.DebugAllocator)
	_, err = writer.WriteWithoutSeqnum(empty)
	require.NoError(t, err)
	pending := batch.NewWithTypes(objectTypes, engine.DebugAllocator)
	defer pending.Clean(engine.DebugAllocator)
	values := []any{stats[:], types.BuildTS(2, 0), types.TS{}, []byte(nil), uint64(catalog.MO_TABLES_ID)}
	for col, value := range values {
		require.NoError(t, vector.AppendAny(pending.Vecs[col], value, false, engine.DebugAllocator))
	}
	pending.SetRowCount(1)
	// The two pending blocks hold data objects and tombstones, respectively.
	for _, block := range []*batch.Batch{pending, empty} {
		_, _, err = writer.WriteSubBlock(block, objectio.ConvertToSchemaType(0))
		require.NoError(t, err)
	}
	id := types.T_uint64.ToType()
	owners := batch.NewWithTypes([]types.Type{id, id, id}, engine.DebugAllocator)
	defer owners.Clean(engine.DebugAllocator)
	_, _, err = writer.WriteSubBlock(owners, objectio.ConvertToSchemaType(1))
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)
}

func writeBackupCheckpointMetadata(
	t *testing.T, fs fileservice.FileService, start, end types.TS,
	location objectio.Location, kind checkpoint.EntryType,
) {
	t.Helper()
	meta := batch.NewBatchWithDeletes(0)
	defer meta.Close()
	values := []any{
		start, end, []byte(location), kind == checkpoint.ET_Incremental,
		uint32(logtail.CheckpointCurrentVersion), []byte(location), uint64(0), uint64(0), int8(kind), []byte(nil),
	}
	for col, value := range values {
		vec := vector.NewVec(checkpoint.CheckpointSchema.Types()[col], engine.CheckpointAllocator)
		meta.AddVector(vec)
		vec.MustAppendValue(value, false)
	}
	name := ioutil.EncodeCKPMetadataFullName(start, end)
	if kind == checkpoint.ET_Compacted {
		name = ioutil.EncodeCompactCKPMetadataFullName(start, end)
	}
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, path.Clean(name), fs)
	require.NoError(t, err)
	_, err = writer.Write(meta.AsBatch())
	require.NoError(t, err)
	_, err = writer.WriteEnd(t.Context())
	require.NoError(t, err)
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
