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

package backup

import (
	"context"
	"errors"
	"path"
	"testing"
	"time"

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
	taecatalog "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	gc "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/gc/v3"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

func TestBackupPITRReplayBoundaries(t *testing.T) {
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	global := checkpoint.NewCheckpointEntry("", types.TS{}, ts(10), checkpoint.ET_Global)
	old := checkpoint.NewCheckpointEntry("", ts(1), ts(8), checkpoint.ET_Incremental)
	next := checkpoint.NewCheckpointEntry("", ts(11), ts(20), checkpoint.ET_Incremental)
	entries := []*checkpoint.CheckpointEntry{old, global, next}
	caughtUp := (backupCatalog{end: ts(20)}).history(entries, nil, ts(10))
	require.Equal(t, []logtail.GCBackupCheckpoint{global, next}, caughtUp.Parents)
	require.Empty(t, caughtUp.Policies)
	behind := (backupCatalog{end: ts(10)}).history(entries, nil, ts(10))
	require.Equal(t, caughtUp.Parents, behind.Parents)
	require.Equal(t, []logtail.GCBackupCheckpoint{next}, behind.Policies)
	root := checkpoint.NewCheckpointEntry("", types.TS{}, ts(7), checkpoint.ET_Compacted)
	compacted := (backupCatalog{end: ts(6)}).history(entries, root, ts(10))
	require.Equal(t, []logtail.GCBackupCheckpoint{root, old, global, next}, compacted.Parents)
	require.Equal(t, []logtail.GCBackupCheckpoint{root, old, next}, compacted.Policies)
}

func writeHistoryTable(t *testing.T, fs fileservice.FileService, segment *objectio.Segmentid, num uint16, commit types.TS) objectio.ObjectStats {
	t.Helper()
	mp := engine.CheckpointAllocator
	packer := types.NewPacker()
	defer packer.Close()
	row, err := catalog.GenCreateTableTuple(catalog.Table{TableId: 500, DatabaseId: catalog.MO_CATALOG_ID, DatabaseName: catalog.MO_CATALOG, TableName: catalog.MO_PITR}, mp, packer)
	require.NoError(t, err)
	defer row.Clean(mp)
	seq := make([]uint16, len(row.Vecs), len(row.Vecs)+2)
	for i := range seq {
		seq[i] = uint16(i)
	}
	return writeHistoryRow(t, fs, segment, num, row, seq, commit)
}

func writeHistoryRow(t *testing.T, fs fileservice.FileService, segment *objectio.Segmentid, num uint16, b *batch.Batch, cols []uint16, at types.TS) objectio.ObjectStats {
	t.Helper()
	mp := engine.CheckpointAllocator
	appendable := !at.IsEmpty()
	if appendable {
		commit, abort := vector.NewVec(objectio.TSType, mp), vector.NewVec(types.T_bool.ToType(), mp)
		b.Vecs = append(b.Vecs, commit, abort)
		require.NoError(t, vector.AppendFixed(commit, at, false, mp))
		require.NoError(t, vector.AppendFixed(abort, false, false, mp))
		cols = append(cols, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)
	}
	w := ioutil.ConstructWriterWithSegmentID(segment, num, 0, cols, -1, false, false, fs, nil)
	if appendable {
		w.SetAppendable()
	}
	_, err := w.WriteBatch(b)
	require.NoError(t, err)
	_, _, err = w.Sync(t.Context())
	require.NoError(t, err)
	if appendable {
		return w.GetObjectStats(objectio.WithAppendable())
	}
	return w.GetObjectStats()
}

func TestBackupRetainsCompactedCatalogForRebuild(t *testing.T) {
	ctx := t.Context()
	fs := newBackupMemoryFS(t, "compacted")
	defer fs.Close(context.Background())
	end := types.BuildTS(30, 0)
	name := path.Clean(ioutil.EncodeCompactCKPMetadataFullName(types.TS{}, end))
	mp := engine.CheckpointAllocator
	b := ckputil.NewObjectListBatch(mp)
	defer b.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	segment := objectio.NewSegmentid()
	add := func(kind int8, appendable, retired bool) string {
		t.Helper()
		id := *objectio.BuildObjectName(segment, uint16(b.Vecs[0].Length())).ObjectId()
		stats := objectio.NewObjectStatsWithObjectID(&id, appendable, false, false)
		require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
		if kind == ckputil.ObjectType_Data {
			var commit types.TS
			if appendable {
				commit = types.BuildTS(2, 0)
			}
			*stats = writeHistoryTable(t, fs, segment, uint16(b.Vecs[0].Length()), commit)
		}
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
	index := writeBackupHistoryRoot(t, fs, b, name, end, checkpoint.ET_Compacted)
	// Even a cached normal scan does not include the immutable history.
	for _, refs := range []map[string][]objectio.Location{nil, {string(index): nil}} {
		files := make(map[string]*objectio.BackupObject)
		require.NoError(t, (backupCatalog{}).addReplayFiles(ctx, "", fs, fs, []*taeFile{{path: name}}, nil, files, refs))
		for _, key := range []string{index.Name().String(), appendable, retired, liveMask} {
			require.Contains(t, files, key)
			require.True(t, files[key].NeedCopy)
		}
		require.NotContains(t, files, retiredMask)
	}
}

func writeBackupHistoryRoot(t *testing.T, fs fileservice.FileService, b *batch.Batch, name string, end types.TS, kind checkpoint.EntryType) objectio.Location {
	t.Helper()
	ctx, mp := t.Context(), engine.CheckpointAllocator
	sinker := ckputil.NewDataSinker(mp, fs)
	defer sinker.Close()
	require.NoError(t, sinker.Write(ctx, b))
	data := logtail.NewCheckpointDataWithSinker(sinker, mp)
	index, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	meta := checkpoint.NewMetadataBatch()
	defer meta.Close()
	values := []any{
		types.TS{}, end, []byte(index), false, uint32(logtail.CheckpointCurrentVersion),
		[]byte(index), uint64(0), uint64(0), int8(kind), []byte(nil),
	}
	for col, v := range values {
		meta.Vecs[col].MustAppendValue(v, false)
	}
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, name, fs)
	require.NoError(t, err)
	_, err = writer.Write(meta.AsBatch())
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)
	return index
}

type policyReplayRunner struct {
	backupReplayRunner
	entry *checkpoint.CheckpointEntry
}

func (r *policyReplayRunner) MinIncrementalCheckpoint() *checkpoint.CheckpointEntry { return r.entry }
func (*policyReplayRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry        { return nil }
func (*policyReplayRunner) GetCatalog() *taecatalog.Catalog                         { return nil }
func (r *policyReplayRunner) ICKPSeekLT(ts types.TS, _ int) []*checkpoint.CheckpointEntry {
	if !ts.IsEmpty() {
		return nil
	}
	return []*checkpoint.CheckpointEntry{r.entry}
}
func (r *policyReplayRunner) GetAllCheckpointsForBackup(*checkpoint.CheckpointEntry) []*checkpoint.CheckpointEntry {
	return []*checkpoint.CheckpointEntry{r.entry}
}

func TestBackupPITRWithoutGCWindow(t *testing.T) {
	ctx := t.Context()
	src, dst := newBackupMemoryFS(t, "source"), newBackupMemoryFS(t, "restore")
	defer src.Close(ctx)
	defer dst.Close(ctx)
	mp := engine.CheckpointAllocator
	now := time.Now()
	ts := func(minutes int) types.TS {
		return types.BuildTS(now.Add(-time.Duration(minutes)*time.Minute).UnixNano(), 0)
	}
	end := ts(1)
	packer := types.NewPacker()
	defer packer.Close()
	table := writeHistoryTable(t, src, objectio.NewSegmentid(), 0, ts(6))
	policy := func(id uint64, appendable bool) objectio.ObjectStats {
		t.Helper()
		b := batch.NewWithTypes([]types.Type{types.T_uuid.ToType(), types.T_int64.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_uint8.ToType(), types.T_varchar.ToType()}, mp)
		defer b.Clean(mp)
		for i, v := range []any{types.Uuid{1}, ts(7).Physical(), []byte(logtail.PitrLevelTable), id, uint8(1), []byte("h")} {
			require.NoError(t, vector.AppendAny(b.Vecs[i], v, false, mp))
		}
		b.SetRowCount(1)
		var commit types.TS
		if appendable {
			commit = ts(6)
		}
		return writeHistoryRow(t, src, objectio.NewSegmentid(), 0, b, []uint16{logtail.ColPitrId, logtail.ColPitrCreateTime, logtail.ColPitrLevel, logtail.ColPitrObjId, logtail.ColPitrLength, logtail.ColPitrUnit}, commit)
	}
	old, live := policy(11, true), policy(12, false)
	b := ckputil.NewObjectListBatch(mp)
	defer b.Clean(mp)
	add := func(tid uint64, stats objectio.ObjectStats, create, drop types.TS) {
		packer.Reset()
		ckputil.EncodeCluser(packer, tid, ckputil.ObjectType_Data, stats.ObjectName().ObjectId(), false)
		for i, v := range []any{uint32(0), uint64(catalog.MO_CATALOG_ID), tid, ckputil.ObjectType_Data, stats[:], create, drop, packer.Bytes()} {
			require.NoError(t, vector.AppendAny(b.Vecs[i], v, false, mp))
		}
	}
	add(catalog.MO_TABLES_ID, table, ts(7), types.TS{})
	add(500, old, ts(6), ts(3))
	add(500, live, ts(3), types.TS{})
	b.SetRowCount(3)
	name := path.Clean(ioutil.EncodeCKPMetadataFullName(types.TS{}, end))
	index := writeBackupHistoryRoot(t, src, b, name, end, checkpoint.ET_Incremental)
	copyFile := func(name string) {
		data, err := readFile(ctx, src, name)
		require.NoError(t, err)
		require.NoError(t, writeFile(ctx, dst, name, data))
	}
	copyFile(name)
	reader, err := logtail.GetCheckpointReader(ctx, "", src, index, logtail.CheckpointCurrentVersion)
	require.NoError(t, err)
	var refs []objectio.Location
	start := end.Next()
	objects, err := reader.BackupObjects(ctx, nil, &start, func(l objectio.Location) { refs = append(refs, l) })
	require.NoError(t, err)
	files := selectBackupObjects(objects, start, nil, nil)
	missing := old.ObjectName().String()
	require.NotContains(t, files, missing)
	gcFiles, scan, err := (backupFileCopier{}).copyGCDir(ctx, src, dst, "gc", start, types.TS{})
	require.NoError(t, err)
	require.NoError(t, scan.addReplayFiles(ctx, "", src, dst, []*taeFile{{path: name}}, gcFiles, files, map[string][]objectio.Location{string(index): refs}))
	require.Contains(t, files, missing)
	// An incomplete window must not suppress policy replay through its end.
	incomplete := backupCatalog{end: end}
	fallback := selectBackupObjects(objects, start, nil, nil)
	require.NoError(t, incomplete.addReplayFiles(ctx, "", src, dst, []*taeFile{{path: name}}, nil, fallback, nil))
	require.Contains(t, fallback, missing)
	for key := range files {
		if key != missing {
			copyFile(key)
		}
	}
	entry := checkpoint.NewCheckpointEntry("", types.TS{}, end, checkpoint.ET_Incremental)
	entry.SetLocation(index, index)
	runner := &policyReplayRunner{entry: entry}
	replay := func(process bool) error {
		cleaner := gc.NewCheckpointCleaner(ctx, "restore", dst, nil, runner, gc.WithMaxScanCheckpointCount(10))
		defer cleaner.Stop()
		if err := cleaner.Replay(ctx); err != nil {
			return err
		}
		if process {
			cleaner.EnableGC()
			require.NoError(t, cleaner.Process(ctx, func(*checkpoint.CheckpointEntry) bool { return true }))
		}
		require.NotNil(t, cleaner.GetScanWaterMark())
		return nil
	}
	require.NoError(t, replay(true))
	require.ErrorContains(t, replay(false), missing)
	copyFile(missing)
	require.NoError(t, replay(false))
}

func TestCopyBackupTableIDHistory(t *testing.T) {
	for _, tc := range []struct {
		name          string
		entryType     checkpoint.EntryType
		previousTick  bool
		gap           bool
		emptyIndex    bool
		missingSource bool
		dstContent    string
		wantError     string
	}{
		{name: "incremental exact predecessor", entryType: checkpoint.ET_Incremental},
		{name: "global-only exact predecessor", entryType: checkpoint.ET_Global},
		{name: "backup exact predecessor", entryType: checkpoint.ET_Backup},
		{name: "legacy global previous tick stays partial", entryType: checkpoint.ET_Global, previousTick: true, emptyIndex: true},
		{name: "indexed global previous tick cannot bridge a gap", entryType: checkpoint.ET_Global, previousTick: true, wantError: "no exact predecessor"},
		{name: "nonadjacent incremental cannot bridge a gap", entryType: checkpoint.ET_Incremental, gap: true, wantError: "no exact predecessor"},
		{name: "nonadjacent global cannot bridge a gap", entryType: checkpoint.ET_Global, gap: true, wantError: "no exact predecessor"},
		{name: "legacy incremental does not invent history", entryType: checkpoint.ET_Incremental, emptyIndex: true},
		{name: "legacy global does not invent history", entryType: checkpoint.ET_Global, emptyIndex: true},
		{name: "missing source index fails backup", entryType: checkpoint.ET_Incremental, missingSource: true, wantError: "not found"},
		{name: "existing identical index is reusable", entryType: checkpoint.ET_Incremental, dstContent: "source index bytes"},
		{name: "existing different index is not overwritten", entryType: checkpoint.ET_Incremental, dstContent: "different index bytes", wantError: "checksum mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			src := newBackupMemoryFS(t, "history-src")
			defer src.Close(context.Background())
			dst := newBackupMemoryFS(t, "history-dst")
			defer dst.Close(context.Background())
			start := types.BuildTS(100, 0)
			predecessorEnd := start.Prev()
			if tc.entryType == checkpoint.ET_Global && !tc.previousTick {
				predecessorEnd = start
			}
			if tc.gap {
				predecessorEnd = types.BuildTS(90, 0)
			}
			objectID := objectio.NewObjectid()
			name := objectio.BuildObjectNameWithObjectID(&objectID)
			location := objectio.BuildLocation(name, objectio.NewExtent(0, 0, 1, 1), 1, 0)
			var locations objectio.LocationSlice
			if !tc.emptyIndex {
				locations = append(locations, location...)
				if !tc.missingSource {
					require.NoError(t, writeFile(ctx, src, name.String(), []byte("source index bytes")))
				}
				if tc.dstContent != "" {
					require.NoError(t, writeFile(ctx, dst, name.String(), []byte(tc.dstContent)))
				}
			}

			// This component owns byte copying and exact-boundary selection, not
			// index interpretation. Real history ranges are covered by the restore
			// regression; only the durable metadata format is needed here.
			func() {
				meta := batch.NewBatchWithDeletes(0)
				defer meta.Close()
				values := []any{
					types.TS{}, predecessorEnd, []byte(nil), tc.entryType != checkpoint.ET_Global,
					uint32(logtail.CheckpointCurrentVersion), []byte(nil), uint64(8), uint64(8),
					int8(tc.entryType), []byte(locations),
				}
				for col := range checkpoint.CheckpointSchema.Attrs() {
					vec := vector.NewVec(checkpoint.CheckpointSchema.Types()[col], engine.CheckpointAllocator)
					meta.AddVector(vec)
					vec.MustAppendValue(values[col], false)
				}
				metaName := path.Clean(ioutil.EncodeCKPMetadataFullName(types.TS{}, predecessorEnd))
				writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, metaName, dst)
				require.NoError(t, err)
				_, err = writer.Write(meta.AsBatch())
				require.NoError(t, err)
				_, err = writer.WriteEnd(ctx)
				require.NoError(t, err)
			}()

			copied := []*taeFile{{path: path.Clean(ioutil.EncodeCKPMetadataFullName(types.TS{}, predecessorEnd))}}
			gotLocations, files, err := (backupFileCopier{}).copyBackupTableIDHistory(ctx, "", src, dst, start, copied)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				if tc.missingSource {
					require.ErrorContains(t, err, name.String())
				}
				require.Empty(t, gotLocations)
				require.Empty(t, files)
				if tc.dstContent != "" {
					content, err := readFile(ctx, dst, name.String())
					require.NoError(t, err)
					require.Equal(t, tc.dstContent, string(content))
				}
				return
			}
			require.NoError(t, err)
			if tc.emptyIndex {
				require.Empty(t, gotLocations)
				require.Empty(t, files)
				return
			}
			require.Equal(t, locations, gotLocations)
			require.Len(t, files, 1)
			require.Equal(t, name.String(), files[0].path)
			checksum, err := checksumFile(ctx, src, name.String())
			require.NoError(t, err)
			require.Equal(t, checksum, files[0].checksum)
			content, err := readFile(ctx, dst, name.String())
			require.NoError(t, err)
			require.Equal(t, "source index bytes", string(content))
		})
	}
}

func TestBackupRejectsUnselectedReplayRoots(t *testing.T) {
	ctx := t.Context()
	src := newBackupMemoryFS(t, "history-src")
	defer src.Close(context.Background())
	dst := newBackupMemoryFS(t, "history-dst")
	defer dst.Close(context.Background())
	start := types.BuildTS(100, 1)
	copier := backupFileCopier{}
	_, _, err := copier.copyBackupTableIDHistory(ctx, "", src, dst, start, nil)
	require.ErrorContains(t, err, "no checkpoint metadata")

	// The newest file belongs to this attempt, but an older global root
	// exists only on the destination. Replay would open both independently.
	globalEnd := types.BuildTS(90, 1)
	stale := path.Clean(ioutil.EncodeCKPMetadataFullName(types.TS{}, globalEnd))
	latest := path.Clean(ioutil.EncodeCKPMetadataFullName(globalEnd, start.Prev()))
	require.NoError(t, writeFile(ctx, dst, stale, []byte("stale")))
	require.NoError(t, writeFile(ctx, dst, latest, []byte("latest")))
	_, _, err = copier.copyBackupTableIDHistory(ctx, "", src, dst, start, []*taeFile{{path: latest}})
	require.ErrorContains(t, err, "unselected checkpoint "+stale)
}

type backupHistoryFaultFS struct {
	fileservice.FileService
	failPath  string
	statErr   error
	readErr   error
	deleteErr error
	deleted   []string
}

func (fs *backupHistoryFaultFS) StatFile(ctx context.Context, name string) (*fileservice.DirEntry, error) {
	if name == fs.failPath && fs.statErr != nil {
		return nil, fs.statErr
	}
	return fs.FileService.StatFile(ctx, name)
}

func (fs *backupHistoryFaultFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if vector.FilePath == fs.failPath && fs.readErr != nil {
		return fs.readErr
	}
	return fs.FileService.Read(ctx, vector)
}

func (fs *backupHistoryFaultFS) Delete(ctx context.Context, names ...string) error {
	fs.deleted = append(fs.deleted, names...)
	if fs.deleteErr != nil {
		return fs.deleteErr
	}
	return fs.FileService.Delete(ctx, names...)
}

func TestCollectBackupTableIDFilesCleansOnlyUnpublishedIndexes(t *testing.T) {
	for _, tc := range []struct {
		name        string
		failRead    bool
		failCleanup bool
	}{
		{name: "stat failure"},
		{name: "read failure", failRead: true},
		{name: "cleanup preserves original error", failCleanup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			base := newBackupMemoryFS(t, "unpublished-history")
			defer base.Close(context.Background())
			locations := make(objectio.LocationSlice, 0, 3*objectio.LocationLen)
			names := make([]string, 0, 2)
			for range 2 {
				objectID := objectio.NewObjectid()
				name := objectio.BuildObjectNameWithObjectID(&objectID)
				location := objectio.BuildLocation(name, objectio.NewExtent(0, 0, 1, 1), 1, 0)
				locations = append(locations, location...)
				names = append(names, name.String())
				require.NoError(t, writeFile(ctx, base, name.String(), []byte("new index")))
			}
			// A repeated location must not broaden cleanup or duplicate a delete.
			locations = append(locations, locations[:objectio.LocationLen]...)
			require.NoError(t, writeFile(ctx, base, "retained-predecessor", []byte("old index")))
			injected := errors.New("injected index metadata failure")
			fs := &backupHistoryFaultFS{FileService: base, failPath: names[1]}
			if tc.failRead {
				fs.readErr = injected
			} else {
				fs.statErr = injected
			}
			cleanupErr := errors.New("injected index cleanup failure")
			if tc.failCleanup {
				fs.deleteErr = cleanupErr
			}
			files, err := collectBackupTableIDFiles(ctx, fs, locations, types.BuildTS(100, 0))
			require.ErrorIs(t, err, injected)
			require.Empty(t, files)
			require.Equal(t, names, fs.deleted)
			for _, name := range names {
				_, statErr := base.StatFile(ctx, name)
				if tc.failCleanup {
					require.NoError(t, statErr)
					require.ErrorIs(t, err, cleanupErr)
				} else {
					require.True(t, moerr.IsMoErrCode(statErr, moerr.ErrFileNotFound))
				}
			}
			retained, err := readFile(ctx, base, "retained-predecessor")
			require.NoError(t, err)
			require.Equal(t, "old index", string(retained))
		})
	}
}
