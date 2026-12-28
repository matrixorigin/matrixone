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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"path"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	gc "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/gc/v3"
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
	return writeGCMetadataWithProof(t, ctx, fs, start, end, false, stats...)
}

func writeScannedGCMetadata(t *testing.T, ctx context.Context, fs fileservice.FileService,
	start, end types.TS, stats ...objectio.ObjectStats) string {
	return writeGCMetadataWithProof(t, ctx, fs, start, end, true, stats...)
}

func writeGCMetadataWithProof(t *testing.T, ctx context.Context, fs fileservice.FileService,
	start, end types.TS, proven bool, stats ...objectio.ObjectStats) string {
	bat := batch.NewWithSchema(false, gc.ObjectTableMetaAttrs, gc.ObjectTableMetaTypes)
	defer bat.Clean(common.DebugAllocator)
	for _, stat := range stats {
		require.NoError(t, vector.AppendBytes(bat.GetVector(0), stat[:], false, common.DebugAllocator))
	}

	name := ioutil.EncodeGCMetadataName(start, end)
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, ioutil.MakeFullName("gc/", name), fs)
	require.NoError(t, err)
	_, err = writer.WriteWithoutSeqnum(bat)
	require.NoError(t, err)
	if proven {
		bat.CleanOnlyData()
		payload := append([]byte("GCS1"), start[:]...)
		payload = append(payload, end[:]...)
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], payload, false, common.DebugAllocator))
		_, err = writer.WriteWithoutSeqnum(bat)
		require.NoError(t, err)
	}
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

func TestBackupRetainsCompactedCatalogForRebuild(t *testing.T) {
	ctx := t.Context()
	fs := newBackupMemoryFS(t, "compacted")
	defer fs.Close(context.Background())
	end := types.BuildTS(30, 0)
	name := path.Clean(ioutil.EncodeCompactCKPMetadataFullName(types.TS{}, end))
	mp := common.CheckpointAllocator
	b := ckputil.NewObjectListBatch()
	defer b.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	segment := objectio.NewSegmentid()
	add := func(kind int8, appendable, retired bool) string {
		t.Helper()
		id := *objectio.BuildObjectName(segment, uint16(b.Vecs[0].Length())).ObjectId()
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
			require.NoError(t, vector.AppendAny(b.Vecs[i], value, false, mp))
		}
		return stats.ObjectName().String()
	}
	appendable := add(ckputil.ObjectType_Data, true, true)
	retired := add(ckputil.ObjectType_Data, false, true)
	liveMask := add(ckputil.ObjectType_Tombstone, false, false)
	retiredMask := add(ckputil.ObjectType_Tombstone, false, true)
	b.SetRowCount(4)
	sinker := ckputil.NewDataSinker(mp, fs)
	defer sinker.Close()
	require.NoError(t, sinker.Write(ctx, b))
	data := logtail.NewCheckpointDataWithSinker(sinker, mp)
	index, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	writeMeta := func(name string, start, end types.TS, kind checkpoint.EntryType) {
		t.Helper()
		meta := containers.NewBatch()
		defer meta.Close()
		values := []any{
			start, end, []byte(index), kind == checkpoint.ET_Incremental, uint32(logtail.CheckpointCurrentVersion),
			[]byte(index), uint64(0), uint64(0), int8(kind), []byte(nil),
		}
		for col, v := range values {
			vec := containers.MakeVector(checkpoint.CheckpointSchema.Types()[col], mp)
			meta.AddVector(checkpoint.CheckpointSchema.Attrs()[col], vec)
			vec.Append(v, false)
		}
		writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, name, fs)
		require.NoError(t, err)
		_, err = writer.Write(containers.ToCNBatch(meta))
		require.NoError(t, err)
		_, err = writer.WriteEnd(ctx)
		require.NoError(t, err)
	}
	writeMeta(name, types.TS{}, end, checkpoint.ET_Compacted)
	files := make(map[string]*objectio.BackupObject)
	require.NoError(t, (backupCatalog{}).addReplayFiles(ctx, "", fs, fs, []*taeFile{{path: name}}, nil, files))
	for _, key := range []string{index.Name().String(), appendable, retired, liveMask} {
		require.Contains(t, files, key)
		require.True(t, files[key].NeedCopy)
	}
	require.NotContains(t, files, retiredMask)

	// Without a compacted root, a newer incremental can carry DDL
	// that is absent from the last global. It needs only appendable rows.
	globalEnd := types.BuildTS(10, 0)
	global := path.Clean(ioutil.EncodeCKPMetadataFullName(types.TS{}, globalEnd))
	inc := path.Clean(ioutil.EncodeCKPMetadataFullName(globalEnd, end))
	writeMeta(global, types.TS{}, globalEnd, checkpoint.ET_Global)
	writeMeta(inc, globalEnd, end, checkpoint.ET_Incremental)
	files = make(map[string]*objectio.BackupObject)
	require.NoError(t, (backupCatalog{}).addReplayFiles(ctx, "", fs, fs, []*taeFile{{path: inc}, {path: global}}, nil, files))
	require.Contains(t, files, appendable)
	require.NotContains(t, files, retired)
	require.NotContains(t, files, liveMask)
}
