// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

type scanFailureFS struct {
	fileservice.FileService
	readPath        string
	reads           atomic.Int32
	failWrite       bool
	writeAfterFault func(string) error
	deleteFault     func(string) error
	failure         error
}

func (f *scanFailureFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if v.FilePath == f.readPath {
		f.reads.Add(1)
		if f.failure != nil {
			return f.failure
		}
	}
	return f.FileService.Read(ctx, v)
}
func (f *scanFailureFS) Write(ctx context.Context, v fileservice.IOVector) error {
	if f.failWrite && strings.HasPrefix(v.FilePath, "gc/") {
		return f.failure
	}
	if err := f.FileService.Write(ctx, v); err != nil {
		return err
	}
	if f.writeAfterFault != nil {
		return f.writeAfterFault(v.FilePath)
	}
	return nil
}
func (f *scanFailureFS) Delete(ctx context.Context, paths ...string) error {
	if f.deleteFault != nil {
		for _, path := range paths {
			if err := f.deleteFault(path); err != nil {
				return err
			}
		}
	}
	return f.FileService.Delete(ctx, paths...)
}

type mergeReadFailureFS struct {
	*scanFailureFS
	windowReads, unexpectedReads atomic.Int32
}

func (f *mergeReadFailureFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if v.FilePath == f.readPath {
		f.windowReads.Add(1)
		return f.scanFailureFS.Read(ctx, v)
	}
	f.unexpectedReads.Add(1)
	return errors.New("unexpected checkpoint read")
}

type mergeReadFailureRunner struct {
	checkpoint.Runner
	entry *checkpoint.CheckpointEntry
}

type replayCheckpointRunner struct{ checkpoint.Runner }

func (*replayCheckpointRunner) GetCompacted() *checkpoint.CheckpointEntry              { return nil }
func (*replayCheckpointRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry       { return nil }
func (*replayCheckpointRunner) MinIncrementalCheckpoint() *checkpoint.CheckpointEntry  { return nil }
func (*replayCheckpointRunner) ICKPSeekLT(types.TS, int) []*checkpoint.CheckpointEntry { return nil }

type scanCheckpointRunner struct {
	replayCheckpointRunner
	entries []*checkpoint.CheckpointEntry
}

func (r *scanCheckpointRunner) MinIncrementalCheckpoint() *checkpoint.CheckpointEntry {
	return r.entries[0]
}

func (r *scanCheckpointRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry {
	return checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(50, 0), checkpoint.ET_Global)
}

func (*scanCheckpointRunner) GetCatalog() *catalog.Catalog { return nil }

func (r *scanCheckpointRunner) ICKPSeekLT(ts types.TS, limit int) []*checkpoint.CheckpointEntry {
	var entries []*checkpoint.CheckpointEntry
	for _, entry := range r.entries {
		start := entry.GetStart()
		if start.GE(&ts) && len(entries) < limit {
			entries = append(entries, entry)
		}
	}
	return entries
}

func (r *mergeReadFailureRunner) GetCompacted() *checkpoint.CheckpointEntry { return nil }

func (r *mergeReadFailureRunner) ICKPRange(_, _ *types.TS, _ int) []*checkpoint.CheckpointEntry {
	return []*checkpoint.CheckpointEntry{r.entry}
}

func TestMergeCheckpointStopsOnBloomFilterReadError(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("merge-read-error", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)

	windowID, checkpointID := types.NewObjectid(), types.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&windowID, false, true, true)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 1))
	require.NoError(t, objectio.SetObjectStatsExtent(stats, objectio.NewExtent(0, 128, 128, 128)))
	failure := errors.New("injected GC window read failure")
	wrapped := &mergeReadFailureFS{scanFailureFS: &scanFailureFS{
		FileService: fs,
		readPath:    stats.ObjectName().String(),
		failure:     failure,
	}}

	end := types.BuildTS(10, 0)
	entry := createMockCheckpointEntry(1, 10)
	location := objectio.BuildLocation(objectio.BuildObjectNameWithObjectID(&checkpointID), objectio.NewExtent(0, 128, 128, 128), 1, 0)
	entry.SetLocation(location, location)
	cleaner := NewCheckpointCleaner(ctx, "", wrapped, nil, &mergeReadFailureRunner{entry: entry}, WithMaxMergeCheckpointCount(1)).(*checkpointCleaner)
	defer cleaner.Stop()
	cleaner.StartMutationTask("merge-read-error")
	defer cleaner.StopMutationTask()
	window := NewGCWindow(cleaner.mp, wrapped)
	defer window.Close()
	window.tsRange.end = end
	window.files = []objectio.ObjectStats{*stats}
	cleaner.mutation.scanned = window
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(cleaner.mp)

	err = cleaner.mergeCheckpointFilesLocked(ctx, &end, buffer, nil, nil)
	require.Positive(t, wrapped.windowReads.Load())
	require.Zero(t, wrapped.unexpectedReads.Load(), "checkpoint merge must not read after a window read failure")
	require.ErrorIs(t, err, failure)
	require.Nil(t, cleaner.GetCheckpointGCWaterMark())
}

func TestGCWindowPublishesScanProof(t *testing.T) {
	ctx := t.Context()
	mp := common.DebugAllocator
	fs, err := fileservice.NewMemoryFS("scan-proof", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	cat := catalog.MockCatalog(nil)
	defer cat.Close()
	db, err := cat.CreateDBEntry("scan", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
	require.NoError(t, objectio.SetObjectStatsLocation(stats, objectio.BuildLocation(objectio.BuildObjectNameWithObjectID(&id), objectio.NewExtent(0, 0, 1, 1), 1, 0)))
	_, err = table.CreateCommittedObject(types.BuildTS(5, 0), &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)
	start, end := types.BuildTS(1, 0), types.BuildTS(20, 0)
	data, err := logtail.IncrementalCheckpointDataFactory(start, end, 0, fs)(cat)
	require.NoError(t, err)
	defer data.Close()
	loc, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	entry := checkpoint.NewCheckpointEntry("", start, end, checkpoint.ET_Incremental)
	reader, err := logtail.GetCheckpointReader(ctx, "", fs, loc, logtail.CheckpointCurrentVersion)
	require.NoError(t, err)
	require.NotEmpty(t, reader.GetLocations())
	failure := errors.New("scan failed")
	for _, mode := range []string{"read error", "metadata write error", "cancel", "success"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			wrapped := &scanFailureFS{FileService: fs, failure: failure}
			if mode == "read error" {
				wrapped.readPath = reader.GetLocations()[0].Name().String()
			}
			wrapped.failWrite = mode == "metadata write error"
			window := NewGCWindow(mp, wrapped)
			defer window.Close()
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)
			name, err := window.ScanCheckpoints(ctx, []*checkpoint.CheckpointEntry{entry}, func(ctx context.Context, _ *checkpoint.CheckpointEntry) (*logtail.CKPReader, error) {
				return logtail.GetCheckpointReader(ctx, "", wrapped, loc, logtail.CheckpointCurrentVersion)
			}, nil, func() error {
				if mode == "cancel" {
					cancel()
				}
				return nil
			}, buffer)
			if mode != "success" {
				require.Error(t, err)
				if mode == "cancel" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.ErrorIs(t, err, failure)
				}
				_, proofEnd := window.ScannedRange()
				require.True(t, proofEnd.IsEmpty())
				metas, err := ioutil.ListTSRangeFilesInGCDir(t.Context(), fs)
				require.NoError(t, err)
				require.Empty(t, metas)
				return
			}
			require.NoError(t, err)
			reloaded := NewGCWindow(mp, fs)
			defer reloaded.Close()
			require.NoError(t, reloaded.ReadTable(ctx, ioutil.MakeGCFullName(name), fs))
			proofStart, proofEnd := reloaded.ScannedRange()
			require.Equal(t, start, proofStart)
			require.Equal(t, end, proofEnd)
			require.NotEmpty(t, reloaded.GetObjectStats())
			// Legacy readers load only block zero, which remains a stats-only batch.
			oldReader, err := ioutil.NewFileReaderNoCache(fs, ioutil.MakeGCFullName(name))
			require.NoError(t, err)
			blocks, err := oldReader.LoadAllBlocks(ctx, mp)
			require.NoError(t, err)
			require.Len(t, blocks, 2)
			oldData, release, err := oldReader.LoadColumns(ctx, []uint16{0}, nil, blocks[0].GetID(), mp)
			require.NoError(t, err)
			defer release()
			require.Equal(t, len(reloaded.GetObjectStats()), oldData.Vecs[0].Length())
			require.Equal(t, reloaded.GetObjectStats()[0][:], oldData.Vecs[0].GetBytesAt(0))
		})
	}
	for _, tc := range []struct {
		name                       string
		entries                    []*checkpoint.CheckpointEntry
		expectedStart, expectedEnd types.TS
		invalid                    bool
	}{
		{"global is filtered", []*checkpoint.CheckpointEntry{checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(21, 0), checkpoint.ET_Global)}, types.TS{}, types.TS{}, false},
		{"compacted is filtered", []*checkpoint.CheckpointEntry{checkpoint.NewCheckpointEntry("", start, types.BuildTS(22, 0), checkpoint.ET_Compacted)}, types.TS{}, types.TS{}, false},
		{"gap keeps suffix", []*checkpoint.CheckpointEntry{checkpoint.NewCheckpointEntry("", start, types.BuildTS(10, 0), checkpoint.ET_Incremental), checkpoint.NewCheckpointEntry("", types.BuildTS(15, 0), types.BuildTS(23, 0), checkpoint.ET_Incremental)}, types.BuildTS(15, 0), types.BuildTS(23, 0), false},
		{"filtered checkpoint cannot bridge gap", []*checkpoint.CheckpointEntry{checkpoint.NewCheckpointEntry("", start, types.BuildTS(10, 0), checkpoint.ET_Incremental), checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(20, 0), checkpoint.ET_Global), checkpoint.NewCheckpointEntry("", types.BuildTS(20, 0), types.BuildTS(24, 0), checkpoint.ET_Incremental)}, types.BuildTS(20, 0), types.BuildTS(24, 0), false},
		{"out of order", []*checkpoint.CheckpointEntry{checkpoint.NewCheckpointEntry("", types.BuildTS(15, 0), types.BuildTS(24, 0), checkpoint.ET_Incremental), checkpoint.NewCheckpointEntry("", start, types.BuildTS(10, 0), checkpoint.ET_Incremental)}, types.TS{}, types.TS{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			window := NewGCWindow(mp, fs)
			defer window.Close()
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)
			name, err := window.ScanCheckpoints(ctx, tc.entries, func(ctx context.Context, _ *checkpoint.CheckpointEntry) (*logtail.CKPReader, error) {
				return logtail.GetCheckpointReader(ctx, "", fs, loc, logtail.CheckpointCurrentVersion)
			}, nil, nil, buffer)
			if tc.invalid {
				require.Error(t, err)
				require.Empty(t, name)
				return
			}
			require.NoError(t, err)
			loaded := NewGCWindow(mp, fs)
			defer loaded.Close()
			require.NoError(t, loaded.ReadTable(ctx, ioutil.MakeGCFullName(name), fs))
			a, b := loaded.ScannedRange()
			require.Equal(t, tc.expectedStart, a)
			require.Equal(t, tc.expectedEnd, b)
		})
	}

}

func TestCheckpointReplayUsesOnlyProvenMetadata(t *testing.T) {
	for _, tc := range []struct {
		name      string
		withProof bool
	}{
		{name: "proof ignores newer snapshot published before window", withProof: true},
		{name: "legacy metadata rebuilds from checkpoints"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			baseFS, err := fileservice.NewMemoryFS("gc-replay-proof", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer baseFS.Close(ctx)
			mp := common.DebugAllocator

			start, committedEnd, uncommittedEnd := types.BuildTS(1, 0), types.BuildTS(10, 0), types.BuildTS(20, 0)
			oldSnapshot := ioutil.EncodeSnapshotMetadataName(start, committedEnd)
			_, err = logtail.NewSnapshotMeta().SaveMeta(ioutil.MakeGCFullName(oldSnapshot), baseFS)
			require.NoError(t, err)
			_, err = logtail.NewSnapshotMeta().SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(start, committedEnd)), baseFS)
			require.NoError(t, err)
			newSnapshot := ioutil.EncodeSnapshotMetadataName(types.BuildTS(11, 0), uncommittedEnd)
			_, err = logtail.NewSnapshotMeta().SaveMeta(ioutil.MakeGCFullName(newSnapshot), baseFS)
			require.NoError(t, err)

			windowEnd := types.BuildTS(30, 0) // backup inherited a higher GC filename watermark
			window := NewGCWindow(mp, baseFS)
			window.tsRange.start, window.tsRange.end = start, windowEnd
			if tc.withProof {
				window.scanRange = gcScanRange{start, committedEnd}
				window.catalogRange = window.scanRange
			}
			_, err = window.writeMetaForRemainings(ctx, nil)
			require.NoError(t, err)
			window.Close()

			sentinel := errors.New("uncommitted snapshot must not be read")
			fs := &scanFailureFS{FileService: baseFS, readPath: ioutil.MakeGCFullName(newSnapshot), failure: sentinel}
			cleaner := NewCheckpointCleaner(ctx, "gc-replay-proof", fs, nil, &replayCheckpointRunner{}).(*checkpointCleaner)
			defer cleaner.Stop()
			require.NoError(t, cleaner.Replay(ctx))
			watermark := cleaner.GetScanWaterMark()
			if tc.withProof {
				require.NotNil(t, watermark)
				require.Equal(t, committedEnd, watermark.GetEnd())
				require.True(t, cleaner.catalogCaughtUpLocked())
			} else {
				require.Nil(t, watermark)
				require.False(t, cleaner.catalogCaughtUpLocked())
				buffer := MakeGCWindowBuffer(mpool.MB)
				defer buffer.Close(mp)
				cleaner.mutation.Lock()
				_, tryGC := cleaner.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
				cleaner.mutation.Unlock()
				require.False(t, tryGC, "legacy metadata must rebuild before GC can delete objects")
			}
		})
	}
}

func writeCatalogCheckpoint(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, start, end int64, tid uint64) *checkpoint.CheckpointEntry {
	t.Helper()
	object := writeCatalogObject(t, fs, mp, tid, fmt.Sprintf("t%d", tid), end-1, nil, 0)
	return writeCatalogEntries(t, fs, mp, start, end, scanCatalogEntry{stats: object, kind: ckputil.ObjectType_Data})
}

func writeCatalogObject(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, tid uint64, name string, ts int64, segment *objectio.Segmentid, num uint16) objectio.ObjectStats {
	t.Helper()
	return writeCatalogTable(t, fs, mp, catalog2.Table{
		TableId: tid, DatabaseId: 50, DatabaseName: "db", TableName: name,
	}, ts, segment, num)
}

func writeCatalogTable(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, table catalog2.Table, ts int64, segment *objectio.Segmentid, num uint16) objectio.ObjectStats {
	t.Helper()
	packer := types.NewPacker()
	defer packer.Close()
	row, err := catalog2.GenCreateTableTuple(table, mp, packer)
	require.NoError(t, err)
	defer row.Clean(mp)
	seq := make([]uint16, len(row.Vecs))
	for i := range seq {
		seq[i] = uint16(i)
	}
	if ts != 0 {
		commit := vector.NewVec(objectio.TSType)
		row.Vecs = append(row.Vecs, commit)
		require.NoError(t, vector.AppendFixed(commit, types.BuildTS(ts, 0), false, mp))
		seq = append(seq, objectio.SEQNUM_COMMITTS)
	}
	if segment == nil {
		segment = objectio.NewSegmentid()
	}
	writer := ioutil.ConstructWriterWithSegmentID(segment, num, 0, seq, -1, false, false, fs, nil)
	if ts != 0 {
		writer.SetAppendable()
	}
	_, err = writer.WriteBatch(row)
	require.NoError(t, err)
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	if ts != 0 {
		return writer.GetObjectStats(objectio.WithAppendable())
	}
	return writer.GetObjectStats()
}

func writeFlushedPrefix(t *testing.T, fs fileservice.FileService, mp *mpool.MPool) (*checkpoint.CheckpointEntry, string) {
	t.Helper()
	segment := objectio.NewSegmentid()
	write := func(tid uint64, num uint16) objectio.ObjectStats {
		return writeCatalogObject(t, fs, mp, tid, "t1030", 0, segment, num)
	}
	retired, masked, live := write(1010, 0), write(1020, 1), write(1030, 2)
	entry := writeCatalogEntries(t, fs, mp, 0, 30,
		scanCatalogEntry{stats: retired, kind: ckputil.ObjectType_Data, drop: types.BuildTS(28, 0)},
		scanCatalogEntry{stats: masked, kind: ckputil.ObjectType_Data},
		scanCatalogEntry{stats: live, kind: ckputil.ObjectType_Data},
		scanCatalogEntry{stats: writeCatalogMask(t, fs, mp, masked), kind: ckputil.ObjectType_Tombstone})
	return entry, retired.ObjectName().String()
}

type scanCatalogEntry struct {
	table  uint64 // zero denotes mo_tables
	owner  uint32
	db     uint64
	create int64
	stats  objectio.ObjectStats
	kind   int8
	drop   types.TS
}

func writeCatalogMask(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, data objectio.ObjectStats) objectio.ObjectStats {
	t.Helper()
	bid := data.ConstructBlockId(0)
	b := batch.NewWithSize(1)
	b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	defer b.Clean(mp)
	require.NoError(t, vector.AppendFixed(b.Vecs[0], types.NewRowid(&bid, 0), false, mp))
	b.SetRowCount(1)
	w := ioutil.ConstructWriter(0, []uint16{0}, -1, false, true, fs)
	_, err := w.WriteBatch(b)
	require.NoError(t, err)
	_, _, err = w.Sync(t.Context())
	require.NoError(t, err)
	return w.GetObjectStats(objectio.WithCNCreated())
}

func writeCatalogEntries(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, start, end int64, objects ...scanCatalogEntry) *checkpoint.CheckpointEntry {
	t.Helper()
	bat := ckputil.NewObjectListBatch()
	defer bat.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	for i, object := range objects {
		packer.Reset()
		tid, db := object.table, object.db
		if tid == 0 {
			tid, db = catalog2.MO_TABLES_ID, catalog2.MO_CATALOG_ID
		} else if db == 0 {
			db = 2
		}
		create := object.create
		if create == 0 {
			create = start + int64(i) + 1
		}
		ckputil.EncodeCluser(packer, tid, object.kind, object.stats.ObjectName().ObjectId(), false)
		values := []any{object.owner, db, tid, object.kind,
			object.stats[:], types.BuildTS(create, 0), object.drop, packer.Bytes()}
		for col, value := range values {
			require.NoError(t, vector.AppendAny(bat.Vecs[col], value, false, mp))
		}
	}
	bat.SetRowCount(len(objects))
	sinker := ckputil.NewDataSinker(mp, fs, ioutil.WithMemorySizeThreshold(mpool.MB))
	defer sinker.Close()
	require.NoError(t, sinker.Write(t.Context(), bat))
	data := logtail.NewCheckpointDataWithSinker(sinker, mp)
	location, _, err := data.Sync(t.Context(), fs)
	require.NoError(t, err)
	entry := createMockCheckpointEntry(start, end)
	entry.SetLocation(location, location)
	return entry
}

func TestCheckpointScanPreservesDependenciesAfterAmbiguousMetadataWrite(t *testing.T) {
	ctx := t.Context()
	mp := common.DebugAllocator
	baseFS, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name: "gc-scan-ambiguous-window", Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
	}, nil)
	require.NoError(t, err)
	defer baseFS.Close(ctx)

	entry := writeCatalogCheckpoint(t, baseFS, mp, 1, 100, 1001)
	start, end := entry.GetStart(), entry.GetEnd()
	windowPath := ioutil.MakeGCFullName(ioutil.EncodeGCMetadataName(start, end))
	injectedWrite := errors.New("metadata write returned an error after publication")
	injectedDelete := errors.New("ambiguous metadata delete failed")
	deleteAttempts := 0
	fs := &scanFailureFS{FileService: baseFS}
	fs.writeAfterFault = func(path string) error {
		if path == windowPath {
			return injectedWrite
		}
		return nil
	}
	fs.deleteFault = func(path string) error {
		if path == windowPath {
			deleteAttempts++
			return injectedDelete
		}
		return nil
	}
	cleaner := NewCheckpointCleaner(ctx, "gc-scan-ambiguous-window", fs, nil,
		&scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{entry}},
		WithMaxScanCheckpointCount(2)).(*checkpointCleaner)
	defer cleaner.Stop()
	cleaner.watermarks.scanWaterMark.Store(createMockCheckpointEntry(0, 1))
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	cleaner.mutation.Lock()
	err, _ = cleaner.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
	cleaner.mutation.Unlock()
	require.ErrorIs(t, err, injectedWrite)
	require.Zero(t, deleteAttempts, "an ambiguously published window must remain with its dependencies")

	files, err := ioutil.ListTSRangeFilesInGCDir(ctx, baseFS)
	require.NoError(t, err)
	paths := make(map[string]struct{}, len(files))
	for _, file := range files {
		paths[ioutil.MakeGCFullName(file.GetName())] = struct{}{}
	}
	for _, name := range []string{
		ioutil.EncodeSnapshotMetadataName(start, end),
		ioutil.EncodeAcctMetadataName(start, end),
		ioutil.EncodeGCMetadataName(start, end),
	} {
		require.Contains(t, paths, ioutil.MakeGCFullName(name))
	}

	restarted := NewCheckpointCleaner(ctx, "gc-scan-ambiguous-window-replay", baseFS, nil, &replayCheckpointRunner{}).(*checkpointCleaner)
	defer restarted.Stop()
	require.NoError(t, restarted.Replay(ctx))
	require.NotNil(t, restarted.GetScanWaterMark())
	require.Equal(t, end, restarted.GetScanWaterMark().GetEnd())
	require.NotNil(t, restarted.GetScannedWindow())
	require.Contains(t, restarted.mutation.snapshotMeta.GetAllTableIDs(), uint64(1001))
	// LocalFS retries a same-name write by deleting the old file first.
	// Restart in that gap, while the previous window is still visible.
	stale := ioutil.EncodeAcctMetadataName(types.TS{}, entry.GetStart())
	_, err = logtail.NewSnapshotMeta().SaveTableInfo(ioutil.MakeGCFullName(stale), baseFS)
	require.NoError(t, err)
	account := ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(entry.GetStart(), entry.GetEnd()))
	interrupted := false
	fs.writeAfterFault = nil
	fs.deleteFault = func(path string) error {
		if path != account || interrupted {
			return nil
		}
		interrupted = true
		require.NoError(t, baseFS.Delete(ctx, path))
		recovery := NewCheckpointCleaner(ctx, "gc-retry", baseFS, nil, &replayCheckpointRunner{}).(*checkpointCleaner)
		defer recovery.Stop()
		require.NoError(t, recovery.Replay(ctx))
		require.NotNil(t, recovery.GetScannedWindow())
		require.Nil(t, recovery.GetScanWaterMark())
		require.False(t, recovery.catalogCaughtUpLocked())
		return nil
	}
	cleaner.mutation.Lock()
	defer cleaner.mutation.Unlock()
	err, _ = cleaner.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
	require.NoError(t, err)
	require.True(t, interrupted)
	require.Contains(t, cleaner.mutation.snapshotMeta.GetAllTableIDs(), uint64(1001))

}

func TestGCWindowScanProofMergeAndEncoding(t *testing.T) {
	ctx := t.Context()
	mp := common.DebugAllocator
	fs, err := fileservice.NewMemoryFS("proof-encoding", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	proven := func(a, b int64) *GCWindow {
		w := NewGCWindow(mp, fs)
		w.tsRange.start, w.tsRange.end = ts(a), ts(b)
		w.scanRange = gcScanRange{ts(a), ts(b)}
		return w
	}
	window := proven(1, 20)
	unknown := NewGCWindow(mp, fs)
	unknown.tsRange.start, unknown.tsRange.end = ts(20), ts(40)
	window.Merge(unknown)
	a, b := window.ScannedRange()
	require.Equal(t, ts(1), a)
	require.Equal(t, ts(20), b)
	adjacent := proven(20, 30)
	adjacent.scanRange.start = adjacent.scanRange.start.Next()
	window.Merge(adjacent)
	a, b = window.ScannedRange()
	require.Equal(t, ts(1), a)
	require.Equal(t, ts(30), b)
	window.Merge(proven(40, 50)) // A hole must not acquire evidence through Merge.
	a, b = window.ScannedRange()
	require.Equal(t, ts(40), a)
	require.Equal(t, ts(50), b)
	window.Merge(proven(45, 60))
	window.Merge(proven(30, 40))
	a, b = window.ScannedRange()
	require.Equal(t, ts(30), a)
	require.Equal(t, ts(60), b)
	clone := window.Clone()
	require.Equal(t, window.scanRange, clone.scanRange)
	// Empty remaining-object census still carries its proof through disk replay.
	name, err := window.writeMetaForRemainings(ctx, nil)
	require.NoError(t, err)
	read := NewGCWindow(mp, fs)
	require.NoError(t, read.ReadTable(ctx, ioutil.MakeGCFullName(name), fs))
	require.Equal(t, window.scanRange, read.scanRange)
	require.Empty(t, read.GetObjectStats())
	encode := func(start, end types.TS) []byte {
		raw := append([]byte("GCS1"), start[:]...)
		return append(raw, end[:]...)
	}
	for _, test := range []struct {
		name      string
		raw       []byte
		wantError bool
	}{
		{"legacy", nil, false}, {"truncated", []byte("GCS1"), true}, {"unknown version", make([]byte, 28), true},
		{"empty end", encode(ts(1), types.TS{}), true},
		{"reversed range", encode(ts(20), ts(10)), true},
		{"beyond recovery watermark", encode(ts(1), ts(80)), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := "gc/" + ioutil.EncodeGCMetadataName(ts(1), ts(70))
			require.NoError(t, fs.Delete(ctx, path))
			writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, path, fs)
			require.NoError(t, err)
			data := batch.NewWithSchema(false, ObjectTableMetaAttrs, ObjectTableMetaTypes)
			defer data.Clean(mp)
			_, err = writer.WriteWithoutSeqnum(data)
			require.NoError(t, err)
			if test.raw != nil {
				require.NoError(t, vector.AppendBytes(data.Vecs[0], test.raw, false, mp))
				_, err = writer.WriteWithoutSeqnum(data)
				require.NoError(t, err)
			}
			_, err = writer.WriteEnd(ctx)
			require.NoError(t, err)
			loaded := NewGCWindow(mp, fs)
			defer loaded.Close()
			err = loaded.ReadTable(ctx, path, fs)
			if test.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				_, end := loaded.ScannedRange()
				require.True(t, end.IsEmpty())
			}
		})
	}
}

func fillWindowRow(t *testing.T, bat *batch.Batch, mp *mpool.MPool, table uint64) {
	t.Helper()
	id := types.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, true, true)
	require.NoError(t, vector.AppendBytes(bat.Vecs[0], stats[:], false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(1, 0), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[2], types.BuildTS(2, 0), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[3], uint64(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[4], table, false, mp))
	bat.SetRowCount(1)
}

func TestGCWindowLockedScanReusesDiskCache(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	dir := t.TempDir()
	capacity := toml.ByteSize(8 * mpool.MB)
	fs, err := fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
		Name: "shared", Endpoint: "disk", Bucket: t.TempDir(),
	}, fileservice.CacheConfig{MemoryCapacity: &capacity, DiskCapacity: &capacity, DiskPath: &dir}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(ctx)
	fs.SetAsyncUpdate(false)

	w := NewGCWindow(mp, fs)
	defer w.Close()
	bat := NewObjectTableBatch()
	defer bat.Clean(mp)
	// The first block uses the default policy. Only the second is a late read.
	for table := uint64(1); table <= 2; table++ {
		bat.CleanOnlyData()
		fillWindowRow(t, bat, mp, table)
		writer := ioutil.ConstructWriter(ObjectTableVersion, ObjectTableSeqnums, ObjectTablePrimaryKeyIdx, true, false, fs)
		_, err = writer.WriteBatch(bat)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		w.files = append(w.files, writer.GetObjectStats(objectio.WithCNCreated()))
	}

	scan := func(locked bool) int64 {
		t.Helper()
		open := w.MakeFilesReader
		if locked {
			open = w.makeFilesReaderLocked
		}
		reader := open(ctx, fs)
		defer reader.Close()
		counters := new(perfcounter.CounterSet)
		readCtx := perfcounter.WithCounterSet(ctx, counters)
		for table := uint64(1); table <= 2; table++ {
			counters.Reset()
			bat.CleanOnlyData()
			done, err := reader.Read(readCtx, bat.Attrs, nil, mp, bat)
			require.NoError(t, err)
			require.False(t, done)
			require.Equal(t, []uint64{table}, vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[4]))
		}
		if locked {
			require.Positive(t, counters.FileService.Cache.Disk.Hit.Load())
		}
		return counters.FileService.S3.Get.Load()
	}
	require.Zero(t, scan(true))
	require.Zero(t, scan(true), "late data must not populate the memory cache")
	require.Positive(t, scan(false), "backup readers must retain unpinned behavior")

	// Losing a later block must still abort a partially built filter.
	failure := errors.New("second window object unreadable")
	broken := &scanFailureFS{FileService: fs, readPath: w.files[1].ObjectName().String(), failure: failure}
	reader := w.makeFilesReaderLocked(ctx, broken)
	defer reader.Close()
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	_, err = BuildBloomfilter(ctx, 100, Default_Coarse_Probility, 0, reader.Read, buffer, mp)
	require.ErrorIs(t, err, failure)
}

func TestGCSpillCleanupPreservesFilterError(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-spill", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	// A zero tail cap forces the coarse candidate into a temporary object.
	exec := NewGCExecutor(MakeGCWindowBuffer(mpool.MB), true, 0, mp, fs)
	defer exec.Close()
	sent := false
	source := func(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
		if sent {
			return true, nil
		}
		fillWindowRow(t, bat, mp, 1)
		sent = true
		return false, nil
	}
	coarse := func(_ context.Context, bm *bitmap.Bitmap, _ *batch.Batch, _ *mpool.MPool) error {
		bm.Add(0)
		return nil
	}
	failure := errors.New("fine filter failed")
	fine := func(_ context.Context, _ *bitmap.Bitmap, bat *batch.Batch, _ *mpool.MPool) error {
		require.Equal(t, 1, bat.RowCount())
		return failure
	}
	files, err := exec.Run(ctx, source, coarse, fine, func(context.Context, *batch.Batch) error {
		t.Fatal("unexpected publication after failed filter")
		return nil
	})
	require.ErrorIs(t, err, failure)
	require.Empty(t, files)
}

func TestCheckpointReplayCatalogFallback(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-fallback", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	write := func(start, end int64, commit bool) string {
		t.Helper()
		r := gcScanRange{types.BuildTS(start, 0), types.BuildTS(end, 0)}
		snap := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(r.start, r.end))
		acct := ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(r.start, r.end))
		meta := logtail.NewSnapshotMeta()
		_, err := meta.SaveMeta(snap, fs)
		require.NoError(t, err)
		_, err = meta.SaveTableInfo(acct, fs)
		require.NoError(t, err)
		if commit {
			window := NewGCWindow(mp, fs)
			defer window.Close()
			window.tsRange.start, window.tsRange.end = r.start, r.end
			window.scanRange = r
			window.catalogRange = r
			_, err = window.writeMetaForRemainings(ctx, nil)
			require.NoError(t, err)
		}
		return acct
	}
	write(0, 10, true)
	account := write(10, 40, true)
	write(30, 40, false) // Both files exist, but the window was never committed.
	runner := &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{
		createMockCheckpointEntry(10, 20), createMockCheckpointEntry(20, 40),
	}}
	injected := errors.New("catalog read failed")
	fault := &scanFailureFS{FileService: fs, readPath: account, failure: injected}
	c := NewCheckpointCleaner(ctx, "gc-fallback", fault, nil, runner).(*checkpointCleaner)
	defer c.Stop()
	c.mp = mp
	require.ErrorIs(t, c.Replay(ctx), injected, "do not hide I/O errors by falling back")
	require.Nil(t, c.GetScanWaterMark())
	require.Nil(t, c.GetScannedWindow())

	require.NoError(t, fs.Delete(ctx, account))
	require.NoError(t, c.Replay(ctx))
	require.NotNil(t, c.GetScanWaterMark())
	require.Equal(t, types.BuildTS(10, 0), c.GetScanWaterMark().GetEnd())
	require.False(t, c.catalogCaughtUpLocked())

	// The same fallback is unsafe after [10,20] has been compacted.
	runner.entries = runner.entries[1:]
	restarted := NewCheckpointCleaner(ctx, "gc-gap", fs, nil, runner).(*checkpointCleaner)
	defer restarted.Stop()
	restarted.mp = mp
	require.NoError(t, restarted.Replay(ctx))
	require.Nil(t, restarted.GetScanWaterMark())
	require.False(t, restarted.catalogCaughtUpLocked())
}

type compactedScanRunner struct {
	cat *catalog.Catalog
	*scanCheckpointRunner
	compacted, global *checkpoint.CheckpointEntry
}

func (r *compactedScanRunner) GetCompacted() *checkpoint.CheckpointEntry        { return r.compacted }
func (r *compactedScanRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry { return r.global }

func (r *compactedScanRunner) GetCatalog() *catalog.Catalog {
	if r.cat == nil {
		r.cat = catalog.MockCatalog(nil)
		r.cat.SetUsageMemo(logtail.NewTNUsageMemo(r.cat))
	}
	return r.cat
}

func TestCheckpointReplayRejectsMixedUpgrade(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-upgrade", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	runner := &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{
		writeCatalogCheckpoint(t, fs, mp, 0, 10, 1010),
		writeCatalogCheckpoint(t, fs, mp, 10, 20, 1020),
	}}
	start, end := types.TS{}, types.BuildTS(20, 0)
	meta := logtail.NewSnapshotMeta()
	consume := func(entry *checkpoint.CheckpointEntry) {
		t.Helper()
		reader, err := logtail.GetCheckpointReader(ctx, "gc-upgrade", fs, entry.GetLocation(), entry.GetVersion())
		require.NoError(t, err)
		require.NoError(t, meta.Update(ctx, fs, reader, entry.GetStart(), entry.GetEnd(), t.Name()))
	}

	// The pre-upgrade GCS1 block proves a scan through 20. Its account
	// index missed a catalog row and has the same name as the replacement.
	consume(runner.entries[0])
	_, err = meta.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(start, end)), fs)
	require.NoError(t, err)
	window := NewGCWindow(mp, fs)
	window.tsRange.end = end
	window.scanRange = gcScanRange{start, end}
	_, err = window.writeMetaForRemainings(ctx, nil)
	require.NoError(t, err)
	window.Close()

	// Crash after the new snapshot, before replacing the account index.
	consume(runner.entries[1])
	require.Contains(t, meta.GetAllTableIDs(), uint64(1020))
	_, err = meta.SaveMeta(ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(start, end)), fs)
	require.NoError(t, err)
	restart := func() *checkpointCleaner {
		t.Helper()
		c := NewCheckpointCleaner(ctx, "gc-upgrade", fs, nil, runner, WithMaxScanCheckpointCount(2)).(*checkpointCleaner)
		c.mp = mp
		require.NoError(t, c.Replay(ctx))
		return c
	}
	c := restart()
	defer c.Stop()
	require.Nil(t, c.GetScanWaterMark())
	require.False(t, c.catalogCaughtUpLocked())
	require.Equal(t, end, c.mutation.replayThrough)

	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	c.mutation.Lock()
	err, gc := c.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
	c.mutation.Unlock()
	require.NoError(t, err)
	require.False(t, gc)
	restored := restart()
	defer restored.Stop()
	require.True(t, restored.catalogCaughtUpLocked())
	require.Equal(t, meta.GetAllTableIDs(), restored.mutation.snapshotMeta.GetAllTableIDs())
}

func replayScanCleaner(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, runner checkpoint.Runner, limit int) *checkpointCleaner {
	t.Helper()
	c := NewCheckpointCleaner(t.Context(), "gc-rescan", fs, nil, runner, WithMaxScanCheckpointCount(limit)).(*checkpointCleaner)
	c.mp = mp
	require.NoError(t, c.Replay(t.Context()))
	return c
}

func scanBatch(t *testing.T, c *checkpointCleaner, buffer *containers.OneSchemaBatchBuffer, checker func(*checkpoint.CheckpointEntry) bool) bool {
	t.Helper()
	c.mutation.Lock()
	defer c.mutation.Unlock()
	err, allowed := c.tryScanLocked(t.Context(), buffer, checker)
	require.NoError(t, err)
	return allowed
}

func TestCheckpointReplayRequiresPreGlobalHistory(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-restore", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	// A 4.2.9 backup may list incrementals before the global without copying
	// their files. Its GC filename was advanced to the global end.
	first := writeCatalogCheckpoint(t, fs, mp, 0, 10, 1010)
	missing := writeCatalogCheckpoint(t, fs, mp, 10, 20, 1020)
	tail := writeCatalogCheckpoint(t, fs, mp, 20, 30, 1030)
	globalEnd := types.BuildTS(20, 1)
	runner := &compactedScanRunner{
		scanCheckpointRunner: &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{first, missing, tail}},
		global:               checkpoint.NewCheckpointEntry("", types.TS{}, globalEnd, checkpoint.ET_Global),
	}
	runner.global.SetLocation(first.GetLocation(), first.GetLocation())
	window := NewGCWindow(mp, fs)
	window.tsRange.start, window.tsRange.end = first.GetEnd(), globalEnd
	_, err = window.writeMetaForRemainings(ctx, nil)
	window.Close()
	require.NoError(t, err)

	name := missing.GetLocation().Name().String()
	file := fileservice.IOVector{FilePath: name, Entries: []fileservice.IOEntry{{Size: -1}}}
	require.NoError(t, fs.Read(ctx, &file))
	defer file.Release()
	require.NoError(t, fs.Delete(ctx, name))

	c := replayScanCleaner(t, fs, mp, runner, 3)
	defer c.Stop()
	c.EnableGC()
	for range 2 {
		err = c.Process(ctx, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
		require.ErrorContains(t, err, name)
		require.ErrorContains(t, err, missing.String())
		require.ErrorContains(t, err, "full backup")
		require.Nil(t, c.GetScanWaterMark())
		require.Nil(t, c.GetGCWaterMark())
		require.Empty(t, c.mutation.snapshotMeta.GetAllTableIDs())
	}

	// Retry with the exact bytes from the source. The failed scan must
	// neither have published the first table nor have skipped the second.
	file.Entries[0].Size = int64(len(file.Entries[0].Data))
	require.NoError(t, fs.Write(ctx, file))
	require.NoError(t, c.Process(ctx, nil))
	require.Same(t, tail, c.GetScanWaterMark())
	require.True(t, c.catalogCaughtUpLocked())
	require.Equal(t, map[uint64]bool{1010: true, 1020: true, 1030: true}, c.mutation.snapshotMeta.GetAllTableIDs())
}

func TestCheckpointScanStopsAtGap(t *testing.T) {
	for _, tc := range []struct {
		name             string
		replay, filtered bool
	}{
		{name: "rebuilding catalog", replay: true},
		{name: "regular scan"},
		{name: "filtered middle checkpoint", filtered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs, err := fileservice.NewMemoryFS("gc-gap", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)

			entries := make([]*checkpoint.CheckpointEntry, 0, 3)
			for end := int64(10); end <= 30; end += 10 {
				tid := uint64(1000 + end)
				entry := writeCatalogCheckpoint(t, fs, mp, end-10, end, tid)
				entries = append(entries, entry)
			}
			runner := &scanCheckpointRunner{entries: entries}
			if tc.replay {
				window := NewGCWindow(mp, fs)
				window.tsRange.end = entries[2].GetEnd()
				_, err = window.writeMetaForRemainings(ctx, nil)
				window.Close()
				require.NoError(t, err)
			}
			if !tc.filtered {
				runner.entries = []*checkpoint.CheckpointEntry{entries[0], entries[2]}
			}
			checkGap := func(c *checkpointCleaner) {
				t.Helper()
				allowed := scanBatch(t, c, buffer, func(e *checkpoint.CheckpointEntry) bool {
					return !tc.filtered || e != entries[1]
				})
				if !tc.filtered {
					require.False(t, allowed)
				}
				require.NotNil(t, c.GetScanWaterMark())
				require.Equal(t, entries[0].GetEnd(), c.GetScanWaterMark().GetEnd())
				require.Equal(t, map[uint64]bool{1010: true}, c.mutation.snapshotMeta.GetAllTableIDs())
			}
			first := replayScanCleaner(t, fs, mp, runner, 3)
			defer first.Stop()
			checkGap(first)

			// After restart the same gap moves from inside the batch to its start.
			c := replayScanCleaner(t, fs, mp, runner, 3)
			defer c.Stop()
			checkGap(c)
			runner.entries = entries
			scanBatch(t, c, buffer, nil)
			require.Same(t, entries[2], c.GetScanWaterMark())
			require.True(t, c.catalogCaughtUpLocked())
			require.Equal(t, map[uint64]bool{1010: true, 1020: true, 1030: true}, c.mutation.snapshotMeta.GetAllTableIDs())
		})
	}
}

func TestCheckpointRecoveryAfterPrefixGC(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-prefix", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	write := func(start, end int64, tid uint64) *checkpoint.CheckpointEntry {
		t.Helper()
		return writeCatalogCheckpoint(t, fs, mp, start, end, tid)
	}
	runner := &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{
		write(0, 20, 1020), write(20, 30, 1030), write(30, 40, 1040),
	}}
	c := NewCheckpointCleaner(ctx, "gc-prefix", fs, nil, runner, WithMaxScanCheckpointCount(1)).(*checkpointCleaner)
	defer c.Stop()
	c.mp = mp
	c.mutation.Lock()
	defer c.mutation.Unlock()
	c.mutation.replayThrough = types.BuildTS(40, 0)
	allow := func(*checkpoint.CheckpointEntry) bool { return true }
	err, gc := c.tryScanLocked(ctx, buffer, allow)
	require.NoError(t, err)
	require.False(t, gc)
	mark := c.GetScanWaterMark()
	require.NotNil(t, mark)
	require.Equal(t, types.BuildTS(20, 0), mark.GetEnd())

	// Checkpoint GC removes the prefix through 30 between recovery batches.
	// Only the compacted checkpoint still carries table 1030.
	compact := checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(30, 0), checkpoint.ET_Compacted)
	global := checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(40, 1), checkpoint.ET_Global)
	old := runner.entries[1].GetLocation()
	last := runner.entries[2].GetLocation()
	global.SetLocation(last, last)
	runner.entries = runner.entries[2:]
	rebuilt := &compactedScanRunner{scanCheckpointRunner: runner, global: global}
	c.checkpointCli = rebuilt
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.NoError(t, err)
	require.False(t, gc)
	require.Same(t, mark, c.GetScanWaterMark())

	// An older compacted file does not cover the gap either.
	rebuilt.compacted = checkpoint.NewCheckpointEntry("", types.TS{}, mark.GetEnd(), checkpoint.ET_Compacted)
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.NoError(t, err)
	require.False(t, gc)
	require.Same(t, mark, c.GetScanWaterMark())

	rebuilt.compacted = compact
	// An unreadable compacted checkpoint must leave the partial catalog intact.
	compact.SetLocation(old, old)
	injected := errors.New("compacted checkpoint unavailable")
	c.fs = &scanFailureFS{FileService: fs, readPath: old.Name().String(), failure: injected}
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.ErrorIs(t, err, injected)
	require.False(t, gc)
	require.Same(t, mark, c.GetScanWaterMark())
	require.Nil(t, c.GetGCWaterMark())
	require.Contains(t, c.mutation.snapshotMeta.GetAllTableIDs(), uint64(1020))

	// Replay can still list a covered incremental after compaction deleted
	// its files. The stale entry makes the incremental range look contiguous.
	stale := write(20, 30, 1021)
	require.NoError(t, fs.Delete(ctx, stale.GetLocation().Name().String()))
	runner.entries = append([]*checkpoint.CheckpointEntry{stale}, runner.entries...)
	c.fs = fs
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.NoError(t, err)
	require.False(t, gc)
	require.Equal(t, types.BuildTS(40, 0), c.GetScanWaterMark().GetEnd())
	require.Nil(t, c.GetGCWaterMark())
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.NoError(t, err)
	require.True(t, gc)
	require.Contains(t, c.mutation.snapshotMeta.GetAllTableIDs(), uint64(1040))
	require.Contains(t, c.mutation.snapshotMeta.GetAllTableIDs(), uint64(1030))
	row := gcObjectRow(t, mp, 1030, 31, 38)
	defer row.Clean(mp)
	checkPITRReclaimBoundary(t, c, rebuilt, row, mp)
}

func TestGCFineFilterRequiresCommittedTableDrop(t *testing.T) {
	runner := &compactedScanRunner{}
	cat := runner.GetCatalog()
	defer cat.Close()
	db, err := cat.CreateDBEntry("gc_drop", "", "", nil)
	require.NoError(t, err)
	create := txnbase.MockTxnReaderWithStartTS(types.BuildTS(1, 0))
	table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), create, nil)
	require.NoError(t, err)
	require.NoError(t, create.SetCommitTS(types.BuildTS(2, 0)))
	require.NoError(t, table.ApplyCommit(create.GetID()))

	// The catalog is the only protection for this object: neither snapshot
	// metadata nor an object-level deletion record is present.
	mp := common.DebugAllocator
	tid := table.GetID()
	row := gcObjectRow(t, mp, tid, 3, 0)
	defer row.Clean(mp)
	stats := objectio.ObjectStats(row.Vecs[0].GetRawBytesAt(0))
	candidates := map[string]map[uint64]*ObjectEntry{
		stats.ObjectName().UnsafeString(): {
			tid: {stats: &stats, table: tid, createTS: types.BuildTS(3, 0)},
		},
	}
	horizon := types.BuildTS(10, 0)
	canReclaim := func() (bool, error) {
		filter, err := MakeSnapshotAndPitrFineFilter(
			&horizon, logtail.NewSnapshotInfo(), logtail.NewPitrInfo(),
			logtail.NewSnapshotMeta(), candidates, nil, runner,
		)
		if err != nil {
			return false, err
		}
		var reclaim bitmap.Bitmap
		reclaim.InitWithSize(1)
		err = filter(t.Context(), &reclaim, row, mp)
		return reclaim.Contains(0), err
	}
	checkReclaim := func(want bool, phase string) {
		t.Helper()
		got, err := canReclaim()
		require.NoError(t, err, phase)
		require.Equal(t, want, got, phase)
	}

	// GC can observe either side of publishing the intent. Neither permits reclamation.
	deadline := time.After(10 * time.Second)
	done := make(chan error, 1)
	go func() {
		drop := txnbase.MockTxnReaderWithStartTS(types.BuildTS(4, 0))
		_, _, err := db.DropTableEntryByID(tid, drop)
		done <- err
	}()
	duringDrop, filterErr := canReclaim()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-deadline:
		t.Fatal("timed out waiting for concurrent DROP")
	}
	require.NoError(t, filterErr)
	require.False(t, duringDrop)
	checkReclaim(false, "uncommitted drop")
	require.NoError(t, table.PrepareRollback())
	checkReclaim(false, "rolled back drop")

	drop := txnbase.MockTxnReaderWithStartTS(types.BuildTS(5, 0))
	_, _, err = db.DropTableEntryByID(tid, drop)
	require.NoError(t, err)
	require.NoError(t, drop.SetCommitTS(types.BuildTS(6, 0)))
	require.NoError(t, table.ApplyCommit(drop.GetID()))
	checkReclaim(true, "committed drop")
}

func gcObjectRow(t *testing.T, mp *mpool.MPool, tid uint64, create, drop int64) *batch.Batch {
	t.Helper()
	row := NewObjectTableBatch()
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
	for i, v := range []any{stats[:], types.BuildTS(create, 0), types.BuildTS(drop, 0), uint64(1), tid} {
		require.NoError(t, vector.AppendAny(row.Vecs[i], v, false, mp))
	}
	row.SetRowCount(1)
	return row
}

func checkPITRReclaimBoundary(t *testing.T, c *checkpointCleaner, runner checkpoint.Runner, row *batch.Batch, mp *mpool.MPool) {
	t.Helper()
	horizon := runner.MaxGlobalCheckpoint().GetEnd()
	drop := vector.MustFixedColWithTypeCheck[types.TS](row.Vecs[2])[0].Physical()
	for _, bound := range []int64{drop - 3, drop + 1} {
		pitrs := logtail.NewPitrInfo()
		pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)[0] = types.BuildTS(bound, 0)
		filter, err := MakeSnapshotAndPitrFineFilter(&horizon, logtail.NewSnapshotInfo(), pitrs, c.mutation.snapshotMeta, nil, nil, runner)
		require.NoError(t, err)
		var reclaim bitmap.Bitmap
		reclaim.InitWithSize(1)
		require.NoError(t, filter(t.Context(), &reclaim, row, mp))
		require.Equal(t, bound > drop, reclaim.Contains(0), "PITR bound %d, object dropped at %d", bound, drop)
	}
}

func TestCheckpointReplayBlocksGCUntilCatalogCatchesUp(t *testing.T) {
	for _, tc := range []struct {
		name        string
		limit       int
		missing     string
		restartEach bool
		compacted   bool
		flushed     bool
	}{
		{name: "legacy with flushed prefix", limit: 3, compacted: true, flushed: true},
		{name: "legacy single batch", limit: 4},
		{name: "legacy restart between batches", limit: 1, restartEach: true},
		{name: "missing account restart between batches", limit: 1, missing: ioutil.AcctExt, restartEach: true},
		{name: "missing snapshot restart between batches", limit: 1, missing: ioutil.SnapshotExt, restartEach: true},
		{name: "same end after uninterrupted rebuild", limit: 1, missing: ioutil.AcctExt},
		{name: "compacted prefix and retained suffix", limit: 3, compacted: true},
		{name: "restart within retained suffix", limit: 1, compacted: true, restartEach: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := tc.limit
			ctx := t.Context()
			fs, err := fileservice.NewMemoryFS("gc-rescan", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			runner := &compactedScanRunner{
				scanCheckpointRunner: &scanCheckpointRunner{},
				global:               checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(40, 1), checkpoint.ET_Global),
			}
			var faultPath string
			if tc.flushed {
				var prefix *checkpoint.CheckpointEntry
				prefix, faultPath = writeFlushedPrefix(t, fs, mp)
				runner.entries = []*checkpoint.CheckpointEntry{prefix, writeCatalogCheckpoint(t, fs, mp, 30, 40, 1040)}
			} else {
				for end := int64(10); end <= 40; end += 10 {
					tid := uint64(1000 + end)
					entry := writeCatalogCheckpoint(t, fs, mp, end-10, end, tid)
					runner.entries = append(runner.entries, entry)
				}
			}
			if tc.compacted {
				// Only the prefix and retained increments can recover the full history.
				first, last := runner.entries[0], runner.entries[len(runner.entries)-1]
				runner.compacted = checkpoint.NewCheckpointEntry("", first.GetStart(), first.GetEnd(), checkpoint.ET_Compacted)
				runner.compacted.SetLocation(first.GetLocation(), first.GetLocation())
				runner.global.SetLocation(last.GetLocation(), last.GetLocation())
				runner.entries = runner.entries[1:]
			}
			row := gcObjectRow(t, mp, 1030, 31, 38)
			defer row.Clean(mp)
			writer := ioutil.ConstructWriter(ObjectTableVersion, ObjectTableSeqnums, ObjectTablePrimaryKeyIdx, true, false, fs)
			_, err = writer.WriteBatch(row)
			require.NoError(t, err)
			_, _, err = writer.Sync(ctx)
			require.NoError(t, err)
			window := NewGCWindow(mp, fs)
			end := types.BuildTS(40, 0)
			window.tsRange.end = end
			if tc.flushed {
				legacy := logtail.NewSnapshotMeta()
				for _, tid := range []uint64{1030, 1040} {
					entry := writeCatalogCheckpoint(t, fs, mp, 0, 40, tid)
					reader, err := logtail.GetCheckpointReader(ctx, "", fs, entry.GetLocation(), entry.GetVersion())
					require.NoError(t, err)
					require.NoError(t, legacy.Update(ctx, fs, reader, types.TS{}, end, t.Name()))
				}
				_, err = legacy.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(types.TS{}, end)), fs)
				require.NoError(t, err)
			}
			if tc.missing != "" {
				// A retry lost one dependency of the already published window.
				window.scanRange = gcScanRange{types.TS{}, end}
				window.catalogRange = window.scanRange
				meta := logtail.NewSnapshotMeta()
				if tc.missing == ioutil.AcctExt {
					_, err = meta.SaveMeta(ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(types.TS{}, end)), fs)
				} else {
					_, err = meta.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(types.TS{}, end)), fs)
				}
				require.NoError(t, err)
			}
			_, err = window.writeMetaForRemainings(ctx, []objectio.ObjectStats{writer.GetObjectStats(objectio.WithCNCreated())})
			require.NoError(t, err)
			window.Close()
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)
			c := replayScanCleaner(t, fs, mp, runner, limit)
			defer c.Stop()
			require.Nil(t, c.GetScanWaterMark())

			if tc.flushed {
				failure := errors.New("unreadable historical catalog")
				c.mutation.Lock()
				c.fs = &scanFailureFS{FileService: fs, readPath: faultPath, failure: failure}
				err, allowed := c.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
				c.fs = fs
				c.mutation.Unlock()
				require.ErrorIs(t, err, failure)
				require.False(t, allowed)
				require.Nil(t, c.GetScanWaterMark())
				require.False(t, c.catalogCaughtUpLocked())
			}
			for scanned := 0; scanned < len(runner.entries); scanned += limit {
				if scanned > 0 && tc.restartEach {
					c = replayScanCleaner(t, fs, mp, runner, limit)
					defer c.Stop()
					require.NotNil(t, c.GetScanWaterMark())
					require.Equal(t, runner.entries[scanned-1].GetEnd(), c.GetScanWaterMark().GetEnd())
					require.False(t, c.catalogCaughtUpLocked())
				}
				require.False(t, scanBatch(t, c, buffer, nil))
				require.Nil(t, c.GetGCWaterMark())
				require.NotNil(t, c.GetScanWaterMark())
				count := min(scanned+limit, len(runner.entries))
				require.Equal(t, runner.entries[count-1].GetEnd(), c.GetScanWaterMark().GetEnd())
				require.Equal(t, count == len(runner.entries), c.catalogCaughtUpLocked())
			}
			c = replayScanCleaner(t, fs, mp, runner, limit)
			defer c.Stop()
			require.NotNil(t, c.GetScanWaterMark())
			require.Equal(t, end, c.GetScanWaterMark().GetEnd())
			require.True(t, scanBatch(t, c, buffer, nil))

			// A merged window covers [0,40], but a bounded scan saved its
			// cumulative catalog under [30,40]. Remove the individual proofs
			// as GC would, then recover from just the merged window.
			merged := c.GetScannedWindow()
			name, err := merged.writeMetaForRemainings(ctx, merged.files)
			require.NoError(t, err)
			for key, file := range c.mutation.metaFiles {
				if file.IsCKPFile() && key != name {
					require.NoError(t, fs.Delete(ctx, file.GetGCFullName()))
					delete(c.mutation.metaFiles, key)
				}
			}
			require.NoError(t, c.deleteStaleSnapshotFilesLocked())
			require.Len(t, c.mutation.metaFiles, 3)
			c = replayScanCleaner(t, fs, mp, runner, limit)
			defer c.Stop()
			require.NotNil(t, c.GetScanWaterMark())
			require.Equal(t, end, c.GetScanWaterMark().GetEnd())
			require.True(t, c.catalogCaughtUpLocked())
			require.Equal(t, map[uint64]bool{1010: true, 1020: true, 1030: true, 1040: true}, c.mutation.snapshotMeta.GetAllTableIDs())
			checkPITRReclaimBoundary(t, c, runner, row, mp)
			if tc.flushed {
				meta := c.mutation.snapshotMeta
				for _, tid := range []uint64{1010, 1020} {
					historical := gcObjectRow(t, mp, tid, 11, 28)
					defer historical.Clean(mp)
					checkPITRReclaimBoundary(t, c, runner, historical, mp)
				}
				pitrs := logtail.NewPitrInfo()
				pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)[0] = types.BuildTS(31, 0)
				require.NoError(t, meta.MergeTableInfo(logtail.NewSnapshotInfo(), pitrs))
				require.Equal(t, map[uint64]bool{1030: true, 1040: true}, meta.GetAllTableIDs())
			}
		})
	}
}

func writeCatalogDelete(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, old objectio.ObjectStats, name string, ts int64) objectio.ObjectStats {
	t.Helper()
	return writeCatalogTableDelete(t, fs, mp, old, catalog2.Table{DatabaseName: "db", TableName: name}, ts)
}

func writeCatalogTableDelete(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, old objectio.ObjectStats, table catalog2.Table, ts int64) objectio.ObjectStats {
	t.Helper()
	pk := types.NewPacker()
	defer pk.Close()
	pk.EncodeUint32(table.AccountId)
	pk.EncodeStringType([]byte(table.DatabaseName))
	pk.EncodeStringType([]byte(table.TableName))
	bid := old.ConstructBlockId(0)
	b := batch.NewWithSchema(false, []string{"rowid", "pk", "ts"}, []types.Type{types.T_Rowid.ToType(), catalog2.MoTablesTypes[catalog2.MO_TABLES_CPKEY_IDX], objectio.TSType})
	defer b.Clean(mp)
	require.NoError(t, vector.AppendFixed(b.Vecs[0], types.NewRowid(&bid, 0), false, mp))
	require.NoError(t, vector.AppendBytes(b.Vecs[1], pk.Bytes(), false, mp))
	require.NoError(t, vector.AppendFixed(b.Vecs[2], types.BuildTS(ts, 0), false, mp))
	b.SetRowCount(1)
	w := ioutil.ConstructWriter(0, []uint16{0, 1, objectio.SEQNUM_COMMITTS}, -1, false, true, fs)
	w.SetAppendable()
	_, err := w.WriteBatch(b)
	require.NoError(t, err)
	_, _, err = w.Sync(t.Context())
	require.NoError(t, err)
	return w.GetObjectStats(objectio.WithAppendable())
}

func TestCompactedCatalogMaskReuse(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("catalog-mask", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	// One TN tombstone object covers several data objects. Only committed
	// deletes up to and including the checkpoint horizon can mask a row.
	b := batch.NewWithSize(4)
	for i, typ := range []types.Type{types.T_Rowid.ToType(), types.T_varchar.ToType(), objectio.TSType, types.T_bool.ToType()} {
		b.Vecs[i] = vector.NewVec(typ)
	}
	defer b.Clean(mp)
	commits := [...]int64{20, 31, 21, 30}
	objects := make([]scanCatalogEntry, 0, len(commits)+1)
	segment := objectio.NewSegmentid()
	for i, ts := range commits {
		name := fmt.Sprintf("t%d", i)
		stats := writeCatalogObject(t, fs, mp, uint64(1100+i), name, 0, segment, uint16(i))
		objects = append(objects, scanCatalogEntry{stats: stats, kind: ckputil.ObjectType_Data})
		bid := stats.ConstructBlockId(0)
		require.NoError(t, vector.AppendFixed(b.Vecs[0], types.NewRowid(&bid, 0), false, mp))
		require.NoError(t, vector.AppendBytes(b.Vecs[1], []byte(name), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[2], types.BuildTS(ts, 0), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[3], i == 2, false, mp))
	}
	b.SetRowCount(len(objects))
	writeMask := func() objectio.ObjectStats {
		t.Helper()
		w := ioutil.ConstructWriter(0, []uint16{0, 1, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT}, 0, false, true, fs)
		_, err := w.WriteBatch(b)
		require.NoError(t, err)
		_, _, err = w.Sync(ctx)
		require.NoError(t, err)
		mask := w.GetObjectStats()
		require.False(t, mask.ZMIsEmpty())
		return mask
	}
	mask := writeMask()
	objects = append(objects, scanCatalogEntry{stats: mask, kind: ckputil.ObjectType_Tombstone})
	entry := writeCatalogEntries(t, fs, mp, 0, 30, objects...)
	failure := errors.New("catalog mask read failed")
	service := &scanFailureFS{FileService: fs, readPath: mask.ObjectName().String(), failure: failure}
	meta := logtail.NewSnapshotMeta()
	replay := func() error {
		return meta.ApplyScan(true, func(next *logtail.SnapshotMeta) error {
			reader, err := logtail.GetCheckpointReader(ctx, "", service, entry.GetLocation(), entry.GetVersion())
			require.NoError(t, err)
			return next.UpdateCompacted(ctx, service, reader, entry.GetStart(), entry.GetEnd(), t.Name())
		})
	}
	require.ErrorIs(t, replay(), failure)
	require.Empty(t, meta.GetAllTableIDs())
	service.failure = nil
	service.reads.Store(0)
	require.NoError(t, replay())
	for i := range b.RowCount() {
		drop, ok := meta.GetTableDropAt(uint64(1100 + i))
		require.True(t, ok)
		if i == 0 || i == 3 {
			require.Equal(t, entry.GetEnd(), drop)
		} else {
			require.True(t, drop.IsEmpty())
		}
	}
	// At most one metadata read and one data read, independent of target count.
	require.LessOrEqual(t, service.reads.Load(), int32(2))

	// A bad count in either direction cannot replace the published catalog.
	for i, count := range []uint32{0, 2} {
		bad := objects[i]
		require.NoError(t, objectio.SetObjectStatsBlkCnt(&bad.stats, count))
		entry = writeCatalogEntries(t, fs, mp, 0, 30, bad)
		require.ErrorContains(t, replay(), "invalid mo_tables block index")
		require.Len(t, meta.GetAllTableIDs(), b.RowCount())
	}

	// A zone map containing only the bad block must not hide the error.
	b.Shrink([]int64{0}, false)
	badBlock := objects[0].stats.ConstructBlockId(1)
	require.NoError(t, vector.SetFixedAtWithTypeCheck(b.Vecs[0], 0, types.NewRowid(&badBlock, 0)))
	badDelete := scanCatalogEntry{stats: writeMask(), kind: ckputil.ObjectType_Tombstone}
	entry = writeCatalogEntries(t, fs, mp, 0, 30, objects[0], badDelete)
	require.ErrorContains(t, replay(), "invalid catalog tombstone block offset")
	require.Len(t, meta.GetAllTableIDs(), len(commits))

	// A delete for an object absent from the checkpoint remains irrelevant.
	entry = writeCatalogEntries(t, fs, mp, 0, 30, objects[1], badDelete)
	require.NoError(t, replay())
	require.Equal(t, map[uint64]bool{1101: true}, meta.GetAllTableIDs())
}

func TestCompactedCatalogReplacementAfterPruning(t *testing.T) {
	for _, tc := range []struct {
		name       string
		id         uint64
		created    int64
		targetGone bool
		oldCreate  bool
		unflushed  bool
		laterDrop  bool
	}{
		{name: "recreate", id: 1040, created: 21},
		{name: "alter", id: 1030, created: 20},
		{name: "flushed-alter", id: 1030},
		{name: "recreate-after-target-gc", id: 1040, created: 21, targetGone: true},
		{name: "alter-after-target-gc", id: 1030, created: 20, targetGone: true},
		{name: "alter-retains-only-old-create", id: 1030, oldCreate: true},
		{name: "recreate-retains-both-creates", id: 1040, created: 21, oldCreate: true},
		{name: "alter-retains-both-creates", id: 1030, created: 20, oldCreate: true},
		{name: "unflushed-alter", id: 1030, created: 20, targetGone: true, unflushed: true},
		{name: "unflushed-recreate", id: 1040, created: 21, targetGone: true, unflushed: true},
		{name: "later-drop", id: 1030, created: 20, targetGone: true, laterDrop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs, err := fileservice.NewMemoryFS("replacement", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			old := writeCatalogObject(t, fs, mp, 1030, "t", 0, objectio.NewSegmentid(), 0)
			drop := types.BuildTS(26, 0)
			// Compaction retains objects independently. The delete can outlive
			// its target, and either CREATE can be missing after collection.
			objects := []scanCatalogEntry{
				{stats: writeCatalogDelete(t, fs, mp, old, "t", 20), kind: ckputil.ObjectType_Tombstone, drop: drop},
			}
			var replacement objectio.ObjectStats
			if !tc.unflushed {
				replacement = writeCatalogObject(t, fs, mp, tc.id, "t", 0, objectio.NewSegmentid(), 0)
				objects = append(objects, scanCatalogEntry{stats: replacement, kind: ckputil.ObjectType_Data})
			}
			if !tc.targetGone {
				objects = append(objects,
					scanCatalogEntry{stats: old, kind: ckputil.ObjectType_Data},
					scanCatalogEntry{stats: writeCatalogMask(t, fs, mp, old), kind: ckputil.ObjectType_Tombstone})
			}
			if tc.oldCreate {
				objects = append(objects, scanCatalogEntry{stats: writeCatalogObject(t, fs, mp, 1030, "t", 5, nil, 0), kind: ckputil.ObjectType_Data, drop: types.BuildTS(10, 0)})
			}
			if tc.created != 0 {
				create := writeCatalogObject(t, fs, mp, tc.id, "t", tc.created, nil, 0)
				if tc.unflushed {
					drop = types.TS{}
				}
				objects = append(objects, scanCatalogEntry{stats: create, kind: ckputil.ObjectType_Data, drop: drop})
			}
			first := writeCatalogEntries(t, fs, mp, 0, 30, objects...)
			suffix := []scanCatalogEntry{{stats: writeCatalogObject(t, fs, mp, 1050, "other", 39, nil, 0), kind: ckputil.ObjectType_Data}}
			var wantDrop types.TS
			if tc.laterDrop {
				wantDrop = types.BuildTS(39, 0)
				suffix = append(suffix, scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, replacement, "t", 39), kind: ckputil.ObjectType_Tombstone})
			}
			last := writeCatalogEntries(t, fs, mp, 30, 40, suffix...)
			checkCatalogReplacement(t, fs, mp, first, last, tc.id, wantDrop)
		})
	}
}

func TestCompactedCatalogRepeatedAlter(t *testing.T) {
	for _, tc := range []struct {
		name       string
		keepMiddle bool
		laterDrop  bool
	}{
		{name: "all-creates", keepMiddle: true},
		{name: "middle-create-pruned"},
		{name: "drop-after-gap", laterDrop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs, err := fileservice.NewMemoryFS("alter", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			const tid = 1030
			create := func(ts int64) objectio.ObjectStats {
				return writeCatalogObject(t, fs, mp, tid, "t", ts, nil, 0)
			}
			flushed := func() objectio.ObjectStats {
				return writeCatalogObject(t, fs, mp, tid, "t", 0, objectio.NewSegmentid(), 0)
			}
			// ALTER at 15 and 25 reuses the ID and name. Either tombstone
			// can survive the appendable object carrying the middle CREATE.
			old, middle, current := flushed(), flushed(), create(25)
			objects := []scanCatalogEntry{
				{stats: create(5), kind: ckputil.ObjectType_Data, drop: types.BuildTS(10, 0)},
				{stats: old, kind: ckputil.ObjectType_Data},
				{stats: writeCatalogDelete(t, fs, mp, old, "t", 15), kind: ckputil.ObjectType_Tombstone},
			}
			if tc.keepMiddle {
				objects = append(objects, scanCatalogEntry{stats: create(15), kind: ckputil.ObjectType_Data, drop: types.BuildTS(17, 0)})
			}
			objects = append(objects,
				scanCatalogEntry{stats: middle, kind: ckputil.ObjectType_Data},
				scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, middle, "t", 25), kind: ckputil.ObjectType_Tombstone},
				scanCatalogEntry{stats: current, kind: ckputil.ObjectType_Data})
			first := writeCatalogEntries(t, fs, mp, 0, 30, objects...)
			var wantDrop types.TS
			suffix := scanCatalogEntry{stats: writeCatalogObject(t, fs, mp, 1050, "other", 39, nil, 0), kind: ckputil.ObjectType_Data}
			if tc.laterDrop {
				wantDrop = types.BuildTS(39, 0)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, current, "t", 39), kind: ckputil.ObjectType_Tombstone}
			}
			last := writeCatalogEntries(t, fs, mp, 30, 40, suffix)
			checkCatalogReplacement(t, fs, mp, first, last, tid, wantDrop)
		})
	}
}

func TestCompactedCatalogNameReuse(t *testing.T) {
	for _, tc := range []struct {
		name       string
		keepDelete bool
		dropAt     int64
	}{
		{"complete", true, 39},
		{"missing-delete", false, 0},
		{"drop-in-prefix", false, 29},
		{"drop-in-suffix", false, 39},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, err := fileservice.NewMemoryFS("reuse", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(t.Context())
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
			old := writeCatalogObject(t, fs, mp, 1030, "b", 0, objectio.NewSegmentid(), 0)
			current := writeCatalogObject(t, fs, mp, 1040, "b", 25, nil, 0)
			// Keep the physical mask in both cases. Only the appendable
			// delete carries the exact timestamp of the old DROP.
			objects := []scanCatalogEntry{
				{stats: writeCatalogObject(t, fs, mp, 1030, "b", 15, nil, 0), kind: ckputil.ObjectType_Data, drop: ts(17)},
				{stats: old, kind: ckputil.ObjectType_Data},
				{stats: writeCatalogMask(t, fs, mp, old), kind: ckputil.ObjectType_Tombstone},
				{stats: current, kind: ckputil.ObjectType_Data},
			}
			oldEnd := ts(25)
			if tc.keepDelete {
				oldEnd = ts(23)
				objects = append(objects, scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, old, "b", 23), kind: ckputil.ObjectType_Tombstone, drop: ts(28)})
			}
			var want types.TS
			suffix := scanCatalogEntry{stats: writeCatalogObject(t, fs, mp, 1050, "other", 39, nil, 0), kind: ckputil.ObjectType_Data}
			if tc.dropAt != 0 {
				want = ts(tc.dropAt)
				drop := scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, current, "b", tc.dropAt), kind: ckputil.ObjectType_Tombstone}
				if tc.dropAt <= 30 {
					objects = append(objects, drop)
				} else {
					suffix = drop
				}
			}
			first := writeCatalogEntries(t, fs, mp, 0, 30, objects...)
			last := writeCatalogEntries(t, fs, mp, 30, 40, suffix)
			meta := logtail.NewSnapshotMeta()
			ctx := t.Context()
			for _, entry := range []*checkpoint.CheckpointEntry{first, last} {
				reader, err := logtail.GetCheckpointReader(ctx, "", fs, entry.GetLocation(), entry.GetVersion())
				require.NoError(t, err)
				apply := meta.Update
				if entry == first {
					apply = meta.UpdateCompacted
				}
				require.NoError(t, apply(ctx, fs, reader, entry.GetStart(), entry.GetEnd(), t.Name()))
			}
			_, err = meta.SaveTableInfo("reuse.acct", fs)
			require.NoError(t, err)
			meta = logtail.NewSnapshotMeta()
			require.NoError(t, meta.ReadTableInfo(ctx, "reuse.acct", fs))
			got, ok := meta.GetTableDropAt(1030)
			require.True(t, ok)
			require.Equal(t, oldEnd, got)
			got, ok = meta.GetTableDropAt(1040)
			require.True(t, ok)
			require.Equal(t, want, got)
			pitrs := logtail.NewPitrInfo()
			bound := pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)
			bound[0] = ts(20)
			require.NoError(t, meta.MergeTableInfo(logtail.NewSnapshotInfo(), pitrs))
			require.Contains(t, meta.GetAllTableIDs(), uint64(1030))
			bound[0] = ts(26)
			require.NoError(t, meta.MergeTableInfo(logtail.NewSnapshotInfo(), pitrs))
			require.NotContains(t, meta.GetAllTableIDs(), uint64(1030))
			require.Contains(t, meta.GetAllTableIDs(), uint64(1040))
		})
	}
}

func TestCompactedCatalogRenameIntoVacatedName(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		keepDelete, dropCurrent bool
	}{
		{"retained-drop", true, false},
		{"masked-only", false, false},
		{"later-drop", true, true},
		{"masked-and-later-drop", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, err := fileservice.NewMemoryFS("vacated", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(t.Context())
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
			// A predates B, but acquires B's name after B is dropped.
			// Only the visible flushed row survives from the new binding.
			const current, previous = 1030, 1040
			a := writeCatalogObject(t, fs, mp, current, "a", 0, objectio.NewSegmentid(), 0)
			b := writeCatalogObject(t, fs, mp, previous, "b", 0, objectio.NewSegmentid(), 0)
			renamed := writeCatalogObject(t, fs, mp, current, "b", 0, objectio.NewSegmentid(), 0)
			var deleted objectio.ObjectStats
			if tc.keepDelete {
				deleted = writeCatalogDelete(t, fs, mp, b, "b", 20)
			} else {
				deleted = writeCatalogMask(t, fs, mp, b)
			}
			objects := []scanCatalogEntry{
				{stats: writeCatalogObject(t, fs, mp, current, "a", 5, nil, 0), kind: ckputil.ObjectType_Data, drop: ts(10)},
				{stats: a, kind: ckputil.ObjectType_Data},
				{stats: writeCatalogObject(t, fs, mp, previous, "b", 15, nil, 0), kind: ckputil.ObjectType_Data, drop: ts(17)},
				{stats: b, kind: ckputil.ObjectType_Data},
				{stats: writeCatalogDelete(t, fs, mp, a, "a", 25), kind: ckputil.ObjectType_Tombstone},
				{stats: renamed, kind: ckputil.ObjectType_Data},
				{stats: deleted, kind: ckputil.ObjectType_Tombstone},
			}
			first := writeCatalogEntries(t, fs, mp, 0, 30, objects...)
			var want types.TS
			var suffix scanCatalogEntry
			if tc.dropCurrent {
				want = ts(39)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, renamed, "b", 39), kind: ckputil.ObjectType_Tombstone}
			} else {
				suffix = scanCatalogEntry{stats: writeCatalogObject(t, fs, mp, 1050, "other", 39, nil, 0), kind: ckputil.ObjectType_Data}
			}
			last := writeCatalogEntries(t, fs, mp, 30, 40, suffix)
			meta := checkCatalogReplacement(t, fs, mp, first, last, current, want)
			require.Equal(t, "(0,db,b)", meta.GetTablePK(current))
			require.NotContains(t, meta.GetAllTableIDs(), uint64(previous))
		})
	}
}

func TestCompactedCatalogRename(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		keepCreate, reuse, drop bool
		pruneDelete             bool
	}{
		{name: "complete", keepCreate: true, reuse: true},
		{name: "flushed-only"},
		{name: "reuse-old-name", reuse: true},
		{name: "drop-renamed", drop: true},
		{name: "reuse-and-drop", reuse: true, drop: true},
		{name: "flushed-rename-without-delete", reuse: true, pruneDelete: true},
		{name: "appendable-rename-without-delete", keepCreate: true, reuse: true, pruneDelete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, err := fileservice.NewMemoryFS("rename", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(t.Context())
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			const tid = 1030
			old := writeCatalogObject(t, fs, mp, tid, "a", 0, objectio.NewSegmentid(), 0)
			renamed := writeCatalogObject(t, fs, mp, tid, "b", 0, objectio.NewSegmentid(), 0)
			// RENAME preserves the table ID. The flushed row can be the only
			// surviving record of the new name when the old name is reused.
			objects := []scanCatalogEntry{
				{stats: writeCatalogObject(t, fs, mp, tid, "a", 5, nil, 0), kind: ckputil.ObjectType_Data, drop: types.BuildTS(10, 0)},
				{stats: old, kind: ckputil.ObjectType_Data},
				{stats: renamed, kind: ckputil.ObjectType_Data},
			}
			var tombstone objectio.ObjectStats
			if tc.pruneDelete {
				tombstone = writeCatalogMask(t, fs, mp, old)
			} else {
				tombstone = writeCatalogDelete(t, fs, mp, old, "a", 15)
			}
			objects = append(objects, scanCatalogEntry{stats: tombstone, kind: ckputil.ObjectType_Tombstone})
			if tc.keepCreate {
				objects = append(objects, scanCatalogEntry{stats: writeCatalogObject(t, fs, mp, tid, "b", 15, nil, 0), kind: ckputil.ObjectType_Data, drop: types.BuildTS(17, 0)})
			}
			var reused objectio.ObjectStats
			if tc.reuse {
				reused = writeCatalogObject(t, fs, mp, 1040, "a", 25, nil, 0)
				objects = append(objects, scanCatalogEntry{stats: reused, kind: ckputil.ObjectType_Data})
			}
			first := writeCatalogEntries(t, fs, mp, 0, 30, objects...)
			var wantDrop types.TS
			suffix := scanCatalogEntry{stats: writeCatalogObject(t, fs, mp, 1050, "other", 39, nil, 0), kind: ckputil.ObjectType_Data}
			if tc.drop {
				wantDrop = types.BuildTS(39, 0)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, renamed, "b", 39), kind: ckputil.ObjectType_Tombstone}
			}
			var wantReusedDrop types.TS
			if tc.pruneDelete {
				wantReusedDrop = types.BuildTS(39, 0)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, reused, "a", 39), kind: ckputil.ObjectType_Tombstone}
			}
			last := writeCatalogEntries(t, fs, mp, 30, 40, suffix)
			meta := checkCatalogReplacement(t, fs, mp, first, last, tid, wantDrop)
			require.Equal(t, "(0,db,b)", meta.GetTablePK(tid))
			if tc.reuse {
				require.Equal(t, "(0,db,a)", meta.GetTablePK(1040))
				drop, ok := meta.GetTableDropAt(1040)
				require.True(t, ok)
				require.Equal(t, wantReusedDrop, drop)
			}
		})
	}
}

func checkCatalogReplacement(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, first, last *checkpoint.CheckpointEntry, tid uint64, wantDrop types.TS) *logtail.SnapshotMeta {
	t.Helper()
	ctx := t.Context()
	runner := &compactedScanRunner{scanCheckpointRunner: &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{last}},
		compacted: checkpoint.NewCheckpointEntry("", first.GetStart(), first.GetEnd(), checkpoint.ET_Compacted),
		global:    checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(40, 1), checkpoint.ET_Global)}
	runner.compacted.SetLocation(first.GetLocation(), first.GetLocation())
	runner.global.SetLocation(last.GetLocation(), last.GetLocation())
	row := gcObjectRow(t, mp, tid, 31, 38)
	defer row.Clean(mp)
	writer := ioutil.ConstructWriter(ObjectTableVersion, ObjectTableSeqnums, ObjectTablePrimaryKeyIdx, true, false, fs)
	_, err := writer.WriteBatch(row)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	window := NewGCWindow(mp, fs)
	window.tsRange.end = last.GetEnd()
	_, err = window.writeMetaForRemainings(ctx, []objectio.ObjectStats{writer.GetObjectStats(objectio.WithCNCreated())})
	require.NoError(t, err)
	window.Close()
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	c := replayScanCleaner(t, fs, mp, runner, 3)
	defer c.Stop()
	require.False(t, scanBatch(t, c, buffer, nil))
	c = replayScanCleaner(t, fs, mp, runner, 3)
	defer c.Stop()
	require.True(t, c.catalogCaughtUpLocked())
	checkPITRReclaimBoundary(t, c, runner, row, mp)
	meta := c.mutation.snapshotMeta
	deleted, ok := meta.GetTableDropAt(tid)
	require.True(t, ok)
	pitrs := logtail.NewPitrInfo()
	pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)[0] = types.BuildTS(35, 0)
	require.NoError(t, meta.MergeTableInfo(logtail.NewSnapshotInfo(), pitrs))
	checkPITRReclaimBoundary(t, c, runner, row, mp)
	require.Equal(t, wantDrop, deleted)
	return meta
}

// Exercise both GC passes on the same physical file. The global checkpoint
// excludes it in both passes. Only the PITR lower bound moves past its drop.
func TestPITRReclaimsProtectedObjectAfterExpiry(t *testing.T) {
	for _, level := range []string{logtail.PitrLevelCluster, logtail.PitrLevelTable} {
		t.Run(level, func(t *testing.T) { checkPITRLifetime(t, level) })
	}
}

func writePITRPolicy(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, level string, tid uint64) objectio.ObjectStats {
	t.Helper()
	b := batch.NewWithSize(4)
	defer b.Clean(mp)
	for i, typ := range []types.T{types.T_varchar, types.T_uint64, types.T_uint8, types.T_varchar} {
		b.Vecs[i] = vector.NewVec(typ.ToType())
	}
	for i, value := range []any{[]byte(level), tid, uint8(1), []byte(logtail.PitrUnitHour)} {
		require.NoError(t, vector.AppendAny(b.Vecs[i], value, false, mp))
	}
	b.SetRowCount(1)
	columns := []uint16{logtail.ColPitrLevel, logtail.ColPitrObjId, logtail.ColPitrLength, logtail.ColPitrUnit}
	w := ioutil.ConstructWriter(0, columns, -1, false, false, fs)
	_, err := w.WriteBatch(b)
	require.NoError(t, err)
	_, _, err = w.Sync(t.Context())
	require.NoError(t, err)
	return w.GetObjectStats()
}

func checkPITRLifetime(t *testing.T, level string) {
	ctx := t.Context()
	fs, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name: "pitr-lifetime", Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
	}, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	// The global checkpoint omits the old table, its hidden index and
	// their catalog rows. The saved scan must still protect the index.
	table := catalog2.Table{TableId: 1030, LogicalId: 1020, DatabaseId: 50, DatabaseName: "db", TableName: "t"}
	old := writeCatalogTable(t, fs, mp, table, 5, nil, 0)
	extra, err := (&api.SchemaExtra{FeatureFlag: features.IndexTable, ParentTableID: 1030}).Marshal()
	require.NoError(t, err)
	index := writeCatalogTable(t, fs, mp, catalog2.Table{
		TableId: 1031, DatabaseId: 50, DatabaseName: "db", TableName: "idx", ExtraInfo: extra,
	}, 6, nil, 0)
	table.TableId = 1040
	replacement := writeCatalogTable(t, fs, mp, table, 25, nil, 0)
	data := writeCatalogObject(t, fs, mp, 1031, "payload", 0, nil, 0)
	path := data.ObjectName().String()
	policyTable := writeCatalogTable(t, fs, mp, catalog2.Table{
		TableId: 1060, DatabaseId: catalog2.MO_CATALOG_ID, DatabaseName: catalog2.MO_CATALOG, TableName: catalog2.MO_PITR,
	}, 3, nil, 0)
	policy := writePITRPolicy(t, fs, mp, level, 1020)
	first := writeCatalogEntries(t, fs, mp, 0, 10,
		scanCatalogEntry{kind: ckputil.ObjectType_Data, stats: old},
		scanCatalogEntry{kind: ckputil.ObjectType_Data, stats: index},
		scanCatalogEntry{kind: ckputil.ObjectType_Data, stats: policyTable},
		scanCatalogEntry{kind: ckputil.ObjectType_Data, table: 1060, stats: policy})
	drop := types.BuildTS(25, 0)
	second := writeCatalogEntries(t, fs, mp, 10, 30,
		scanCatalogEntry{kind: ckputil.ObjectType_Data, table: 1031, stats: data, drop: drop},
		scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, index, "idx", 25), kind: ckputil.ObjectType_Tombstone},
		scanCatalogEntry{kind: ckputil.ObjectType_Data, stats: replacement})
	last := writeCatalogEntries(t, fs, mp, 30, 50,
		scanCatalogEntry{kind: ckputil.ObjectType_Data, stats: writeCatalogObject(t, fs, mp, 1050, "other", 45, nil, 0)})
	global := writeCatalogEntries(t, fs, mp, 0, 30,
		scanCatalogEntry{kind: ckputil.ObjectType_Data, stats: replacement},
		scanCatalogEntry{kind: ckputil.ObjectType_Data, stats: policyTable},
		scanCatalogEntry{kind: ckputil.ObjectType_Data, table: 1060, stats: policy})
	runner := &compactedScanRunner{
		scanCheckpointRunner: &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{first, second, last}},
		global:               checkpoint.NewCheckpointEntry("", types.TS{}, global.GetEnd(), checkpoint.ET_Global),
	}
	runner.global.SetLocation(global.GetLocation(), global.GetLocation())
	c := replayScanCleaner(t, fs, mp, runner, 1)
	scanBatch(t, c, buffer, nil)
	scanBatch(t, c, buffer, nil)
	c.Stop()
	c = replayScanCleaner(t, fs, mp, runner, 1)
	defer c.Stop()
	require.Equal(t, second.GetEnd(), c.GetScanWaterMark().GetEnd())
	c.config.estimateRows = 1024
	c.config.probility = 1e-9
	collect := func(end, bound int64) {
		t.Helper()
		gckp := checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(end, 0), checkpoint.ET_Global)
		gckp.SetLocation(global.GetLocation(), global.GetLocation())
		policies, err := c.mutation.snapshotMeta.GetPITR(ctx, "", time.Unix(0, bound).Add(time.Hour), fs, mp)
		require.NoError(t, err)
		require.Equal(t, []types.TS{types.BuildTS(bound, 0)}, policies.GetSnapshotsByLevel(level, 1020))
		c.mutation.Lock()
		defer c.mutation.Unlock()
		_, err = c.doGCAgainstGlobalCheckpointLocked(ctx, gckp, logtail.NewSnapshotInfo(), policies, buffer)
		require.NoError(t, err)
	}
	collect(30, 20)
	_, err = fs.StatFile(ctx, path)
	require.NoError(t, err)
	scanBatch(t, c, buffer, nil)
	collect(50, 26)
	_, err = fs.StatFile(ctx, path)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%s still present after expiry: %v", path, err)
}

func TestReplaySnapshotUsage(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seed    uint64
		through int64
		orphan  bool
	}{
		{name: "no window"},
		{name: "orphaned catalog", seed: 2 << 20, orphan: true},
		{name: "cold", through: 10},
		{name: "warm", seed: 2 << 20, through: 10},
		{name: "partial then retry", seed: 2 << 20, through: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs, err := fileservice.NewMemoryFS("gc-usage", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			id := objectio.NewObjectid()
			stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
			require.NoError(t, objectio.SetObjectStatsSize(stats, 1<<20))
			entry := writeCatalogEntries(t, fs, mp, 0, 10,
				scanCatalogEntry{stats: writeCatalogObject(t, fs, mp, 1030, "t", 1, nil, 0), kind: ckputil.ObjectType_Data},
				scanCatalogEntry{table: 1030, stats: *stats, kind: ckputil.ObjectType_Data, drop: types.BuildTS(8, 0)})
			compact := checkpoint.NewCheckpointEntry("", entry.GetStart(), entry.GetEnd(), checkpoint.ET_Compacted)
			compact.SetLocation(entry.GetLocation(), entry.GetLocation())
			runner := &compactedScanRunner{scanCheckpointRunner: &scanCheckpointRunner{}, compacted: compact}
			memo := runner.GetCatalog().GetUsageMemo().(*logtail.TNUsageMemo)
			if tc.seed != 0 {
				memo.GetCache().SetOrReplace(logtail.UsageData{TblId: 1030, DbId: 2, SnapshotSize: tc.seed})
			}
			size := func() uint64 {
				_, n, _ := memo.GatherAccountSize(0)
				return n
			}
			if tc.through != 0 {
				window := NewGCWindow(mp, fs)
				window.tsRange.end = types.BuildTS(tc.through, 0)
				window.scanRange = gcScanRange{entry.GetStart(), window.tsRange.end}
				_, err = window.writeMetaForRemainings(ctx, nil)
				require.NoError(t, err)
				window.Close()
			} else if tc.orphan {
				meta := logtail.NewSnapshotMeta()
				start, end := entry.GetStart(), entry.GetEnd()
				_, err = meta.SaveMeta(ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(start, end)), fs)
				require.NoError(t, err)
				_, err = meta.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(start, end)), fs)
				require.NoError(t, err)
			}
			restart := func() *checkpointCleaner {
				t.Helper()
				c := NewCheckpointCleaner(ctx, "gc-usage", fs, nil, runner, WithMaxScanCheckpointCount(1)).(*checkpointCleaner)
				c.mp = mp
				require.NoError(t, c.SetBackupProtection(types.BuildTS(5, 0)))
				require.NoError(t, c.Replay(ctx))
				return c
			}
			c := restart()
			defer c.Stop()
			require.False(t, c.catalogCaughtUpLocked())
			require.Equal(t, tc.seed, size())
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)
			require.False(t, scanBatch(t, c, buffer, nil))
			partial := tc.through > compact.GetEnd().Physical()
			if partial {
				require.False(t, c.catalogCaughtUpLocked())
				require.Equal(t, tc.seed, size())
			} else {
				require.Equal(t, uint64(1<<20), size())
				if tc.through == 0 {
					return
				}
			}

			// A compacted checkpoint cannot prove absence. Only a subsequent
			// incremental supplies the scan proof for the next restart.
			runner.entries = []*checkpoint.CheckpointEntry{writeCatalogCheckpoint(t, fs, mp, 10, 20, 1040)}
			allow := func(*checkpoint.CheckpointEntry) bool { return true }
			injected := errors.New("compacted usage read failed")
			c.fs = &scanFailureFS{FileService: fs, readPath: compact.GetLocation().Name().String(), failure: injected}
			c.mutation.Lock()
			err, gc := c.tryScanLocked(ctx, buffer, allow)
			c.mutation.Unlock()
			require.Equal(t, types.BuildTS(20, 0), c.GetScanWaterMark().GetEnd())
			if partial {
				require.ErrorIs(t, err, injected)
				require.False(t, gc)
				require.Equal(t, tc.seed, size())
				c.fs = fs
				scanBatch(t, c, buffer, allow) // No new checkpoint or merge.
			} else {
				require.NoError(t, err, "ordinary scans must not reread the compacted checkpoint")
			}
			require.Equal(t, uint64(1<<20), size())

			memo.GetCache().ClearForUpdate()
			restored := restart()
			defer restored.Stop()
			require.True(t, restored.catalogCaughtUpLocked())
			require.Equal(t, uint64(1<<20), size())
		})
	}
}
