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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	taecatalog "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type scanFaultFS struct {
	fileservice.FileService
	readFault, writeFault, writeAfterFault, deleteFault func(string) error
}

func (fs *scanFaultFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if fs.readFault != nil {
		if err := fs.readFault(v.FilePath); err != nil {
			return err
		}
	}
	return fs.FileService.Read(ctx, v)
}

func (fs *scanFaultFS) Write(ctx context.Context, v fileservice.IOVector) error {
	if fs.writeFault != nil {
		if err := fs.writeFault(v.FilePath); err != nil {
			return err
		}
	}
	if err := fs.FileService.Write(ctx, v); err != nil {
		return err
	}
	if fs.writeAfterFault != nil {
		return fs.writeAfterFault(v.FilePath)
	}
	return nil
}

func (fs *scanFaultFS) Delete(ctx context.Context, files ...string) error {
	if fs.deleteFault != nil {
		for _, file := range files {
			if err := fs.deleteFault(file); err != nil {
				return err
			}
		}
	}
	return fs.FileService.Delete(ctx, files...)
}

type scanCheckpointRunner struct {
	replayCheckpointRunner
	entries []*checkpoint.CheckpointEntry
}

type replayCheckpointRunner struct{ checkpoint.Runner }

func (*replayCheckpointRunner) GetCompacted() *checkpoint.CheckpointEntry              { return nil }
func (*replayCheckpointRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry       { return nil }
func (*replayCheckpointRunner) MinIncrementalCheckpoint() *checkpoint.CheckpointEntry  { return nil }
func (*replayCheckpointRunner) ICKPSeekLT(types.TS, int) []*checkpoint.CheckpointEntry { return nil }
func (*replayCheckpointRunner) GetAllCheckpointsForBackup(*checkpoint.CheckpointEntry) []*checkpoint.CheckpointEntry {
	return nil
}

func (r *scanCheckpointRunner) MinIncrementalCheckpoint() *checkpoint.CheckpointEntry {
	return r.entries[0]
}

func (r *scanCheckpointRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry {
	return checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(50, 0), checkpoint.ET_Global)
}

func (*scanCheckpointRunner) GetCatalog() *taecatalog.Catalog { return nil }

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

// One real appendable catalog row, including the storage commit/abort columns.
func writeScanCatalogRow(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, tid uint64, ts int64) objectio.ObjectStats {
	t.Helper()
	return writeCatalogObject(t, fs, mp, tid, fmt.Sprintf("t%d", tid), ts, nil, 0)
}

func writeCatalogObject(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, tid uint64, name string, ts int64, segment *objectio.Segmentid, num uint16) objectio.ObjectStats {
	t.Helper()
	appendable := segment == nil
	if appendable {
		segment = objectio.NewSegmentid()
	}
	bat, seqnums := catalogTestBatch(t, mp, tid, name, ts, appendable)
	defer bat.Clean(mp)
	writer := ioutil.ConstructWriterWithSegmentID(segment, num, 0, seqnums, -1, false, false, fs, nil)
	if appendable {
		writer.SetAppendable()
	}
	_, err := writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	if !appendable {
		return writer.GetObjectStats()
	}
	return writer.GetObjectStats(objectio.WithAppendable())
}

func catalogTestBatch(t *testing.T, mp *mpool.MPool, tid uint64, name string, ts int64, appendable bool) (*batch.Batch, []uint16) {
	t.Helper()
	columns := len(catalog.MoTablesTypes)
	if appendable {
		columns += 2
	}
	bat := batch.NewWithSize(columns)
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(1)
	packer.EncodeStringType([]byte("gc_scan"))
	packer.EncodeStringType([]byte(name))
	seqnums := make([]uint16, len(bat.Vecs))
	for i, typ := range catalog.MoTablesTypes {
		seqnums[i] = uint16(i)
		bat.Vecs[i] = vector.NewVec(typ, mp)
		var value any
		switch i {
		case 0:
			value = tid
		case 1:
			value = []byte(name)
		case 2:
			value = []byte("gc_scan")
		case 3:
			value = uint64(2)
		case 11:
			value = uint32(1)
		case catalog.MO_TABLES_CPKEY_IDX:
			value = packer.Bytes()
		}
		require.NoError(t, vector.AppendAny(bat.Vecs[i], value, value == nil, mp))
	}
	if appendable {
		n := len(catalog.MoTablesTypes)
		seqnums[n], seqnums[n+1] = objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT
		bat.Vecs[n], bat.Vecs[n+1] = vector.NewVec(objectio.TSType, mp), vector.NewVec(types.T_bool.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[n], types.BuildTS(ts, 0), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[n+1], false, false, mp))
	}
	bat.SetRowCount(1)
	return bat, seqnums
}

func TestCompactedCatalogMultiBlock(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("catalog-blocks", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const first = uint64(1100)
	const count = 35
	seqnums := make([]uint16, len(catalog.MoTablesTypes))
	for i := range seqnums {
		seqnums[i] = uint16(i)
	}
	writer := ioutil.ConstructWriterWithSegmentID(objectio.NewSegmentid(), 0, 0, seqnums, -1, false, false, fs, nil)
	for i := range count {
		bat, _ := catalogTestBatch(t, mp, first+uint64(i), fmt.Sprintf("t%d", i), 0, false)
		_, err = writer.WriteBatch(bat)
		bat.Clean(mp)
		require.NoError(t, err)
	}
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	require.EqualValues(t, count, stats.BlkCnt())
	entry := writeCatalogCheckpoint(t, fs, mp, 0, 30, scanCatalogEntry{stats: stats, kind: ckputil.ObjectType_Data})
	reader, err := logtail.GetCheckpointReader(ctx, "", fs, entry.GetLocation(), entry.GetVersion())
	require.NoError(t, err)
	meta := logtail.NewSnapshotMeta()
	require.NoError(t, meta.UpdateCompacted(ctx, fs, reader, entry.GetStart(), entry.GetEnd(), t.Name()))
	for i := range count {
		id := first + uint64(i)
		drop, ok := meta.GetTableDropAt(id)
		require.True(t, ok)
		require.True(t, drop.IsEmpty())
		require.Equal(t, fmt.Sprintf("(1,gc_scan,t%d)", i), meta.GetTablePK(id))
	}
}

type scanCatalogEntry struct {
	stats objectio.ObjectStats
	kind  int8
	drop  types.TS
}

func writeCatalogMask(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, data objectio.ObjectStats) objectio.ObjectStats {
	t.Helper()
	bid := data.ConstructBlockId(0)
	b := batch.NewWithTypes([]types.Type{types.T_Rowid.ToType()}, mp)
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

func writeScanCheckpoint(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, start, end int64, objects ...objectio.ObjectStats) *checkpoint.CheckpointEntry {
	t.Helper()
	entries := make([]scanCatalogEntry, len(objects))
	for i, obj := range objects {
		entries[i] = scanCatalogEntry{stats: obj, kind: ckputil.ObjectType_Data}
	}
	return writeCatalogCheckpoint(t, fs, mp, start, end, entries...)
}

func writeCatalogCheckpoint(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, start, end int64, objects ...scanCatalogEntry) *checkpoint.CheckpointEntry {
	t.Helper()
	bat := ckputil.NewObjectListBatch(mp)
	defer bat.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	for i, object := range objects {
		packer.Reset()
		ckputil.EncodeCluser(packer, catalog.MO_TABLES_ID, object.kind, object.stats.ObjectName().ObjectId(), false)
		values := []any{uint32(0), uint64(catalog.MO_CATALOG_ID), uint64(catalog.MO_TABLES_ID), object.kind,
			object.stats[:], types.BuildTS(start+int64(i)+1, 0), object.drop, packer.Bytes()}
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

func requireLiveTable(t *testing.T, meta *logtail.SnapshotMeta, tid uint64) {
	t.Helper()
	account, ok := meta.GetAccountId(tid)
	require.True(t, ok)
	require.Equal(t, uint32(1), account)
	drop, ok := meta.GetTableDropAt(tid)
	require.True(t, ok)
	require.True(t, drop.IsEmpty(), "table %d retired at %v", tid, drop)
}

func TestCheckpointScanFailureReplay(t *testing.T) {
	for _, stage := range []string{"after_update", "later_checkpoint", "inside_update"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			baseFS, err := fileservice.NewFileService(ctx, fileservice.Config{
				Name: "gc-scan", Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
			}, nil)
			require.NoError(t, err)
			t.Cleanup(func() { baseFS.Close(context.Background()) })
			mp := mpool.MustNewZeroNoFixed()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			a := writeScanCatalogRow(t, baseFS, mp, 1001, 50)
			b := writeScanCatalogRow(t, baseFS, mp, 1002, 150)
			entries := []*checkpoint.CheckpointEntry{
				writeScanCheckpoint(t, baseFS, mp, 1, 100, a),
				writeScanCheckpoint(t, baseFS, mp, 100, 200, b),
			}
			if stage == "inside_update" {
				entries = []*checkpoint.CheckpointEntry{writeScanCheckpoint(t, baseFS, mp, 1, 200, a, b)}
			}
			fs := &scanFaultFS{FileService: baseFS}
			c := NewCheckpointCleaner(ctx, "gc-scan", fs, nil, &scanCheckpointRunner{entries: entries}, WithMaxScanCheckpointCount(2)).(*checkpointCleaner)
			c.mp = mp
			t.Cleanup(func() {
				if c.mutation.scanned != nil {
					c.mutation.scanned.Close()
				}
				c.Stop()
			})
			seed := createMockCheckpointEntry(0, 1)
			c.watermarks.scanWaterMark.Store(seed)
			before := c.mutation.snapshotMeta.Clone()
			injected := errors.New("checkpoint scan storage failure")
			hits := 0
			observeUnpublished := func(tids ...uint64) {
				for _, tid := range tids {
					_, published := c.mutation.snapshotMeta.GetTableDropAt(tid)
					require.False(t, published, "uncommitted table %d became visible", tid)
				}
			}
			switch stage {
			case "after_update":
				name := ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(entries[0].GetStart(), entries[len(entries)-1].GetEnd()))
				fs.writeFault = func(path string) error {
					if path != name {
						return nil
					}
					observeUnpublished(1001, 1002)
					hits++
					return injected
				}
			case "later_checkpoint":
				name := entries[1].GetLocation().Name().String()
				fs.readFault = func(path string) error {
					if path != name {
						return nil
					}
					observeUnpublished(1001)
					hits++
					return injected
				}
			case "inside_update":
				fs.readFault = func(path string) error {
					if path != b.ObjectName().String() {
						return nil
					}
					// The cleaner must keep the published catalog readable during I/O.
					observeUnpublished(1001)
					hits++
					return injected
				}
			}
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)
			c.mutation.Lock()
			defer c.mutation.Unlock()
			for attempt := 0; attempt < 2; attempt++ {
				err, _ = c.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
				require.ErrorIs(t, err, injected)
				require.Equal(t, attempt+1, hits)
				require.Same(t, seed, c.GetScanWaterMark())
				require.Nil(t, c.mutation.scanned)
				require.Empty(t, c.mutation.metaFiles)
				require.Equal(t, before, c.mutation.snapshotMeta.Clone())
			}
			fs.readFault, fs.writeFault = nil, nil
			err, _ = c.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
			require.NoError(t, err)
			require.Same(t, entries[len(entries)-1], c.GetScanWaterMark())
			require.NotNil(t, c.mutation.scanned)
			require.Len(t, c.mutation.metaFiles, 3)
			for _, tid := range []uint64{1001, 1002} {
				requireLiveTable(t, c.mutation.snapshotMeta, tid)
			}
			after := c.mutation.snapshotMeta.Clone()
			err, _ = c.tryScanLocked(ctx, buffer, nil)
			require.NoError(t, err)
			require.Equal(t, after, c.mutation.snapshotMeta.Clone())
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
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)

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
			fs := &scanFaultFS{FileService: baseFS}
			fs.readFault = func(path string) error {
				if path == ioutil.MakeGCFullName(newSnapshot) {
					return sentinel
				}
				return nil
			}
			cleaner := NewCheckpointCleaner(ctx, "gc-replay-proof", fs, nil, &replayCheckpointRunner{}).(*checkpointCleaner)
			defer cleaner.Stop()
			cleaner.mp = mp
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

func TestCheckpointScanPreservesDependenciesAfterAmbiguousMetadataWrite(t *testing.T) {
	ctx := t.Context()
	baseFS, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name: "gc-scan-ambiguous-window", Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
	}, nil)
	require.NoError(t, err)
	defer baseFS.Close(ctx)
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)

	object := writeScanCatalogRow(t, baseFS, mp, 1001, 50)
	entry := writeScanCheckpoint(t, baseFS, mp, 1, 100, object)
	windowPath := ioutil.MakeGCFullName(ioutil.EncodeGCMetadataName(entry.GetStart(), entry.GetEnd()))
	injectedWrite := errors.New("metadata write returned an error after publication")
	injectedDelete := errors.New("ambiguous metadata delete failed")
	fs := &scanFaultFS{FileService: baseFS}
	fs.writeAfterFault = func(path string) error {
		if path == windowPath {
			return injectedWrite
		}
		return nil
	}
	fs.deleteFault = func(path string) error {
		if path == windowPath {
			return injectedDelete
		}
		return nil
	}
	cleaner := NewCheckpointCleaner(ctx, "gc-scan-ambiguous-window", fs, nil, &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{entry}}, WithMaxScanCheckpointCount(2)).(*checkpointCleaner)
	defer cleaner.Stop()
	cleaner.mp = mp
	seed := createMockCheckpointEntry(0, 1)
	cleaner.watermarks.scanWaterMark.Store(seed)
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)

	cleaner.mutation.Lock()
	err, _ = cleaner.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
	cleaner.mutation.Unlock()
	require.ErrorIs(t, err, injectedWrite)
	require.ErrorIs(t, err, injectedDelete)

	files, err := fileservice.SortedList(baseFS.List(ctx, ioutil.GetGCDir()))
	require.NoError(t, err)
	paths := make(map[string]struct{}, len(files))
	for _, file := range files {
		paths[ioutil.MakeGCFullName(file.Name)] = struct{}{}
	}
	for _, name := range []string{
		ioutil.EncodeSnapshotMetadataName(entry.GetStart(), entry.GetEnd()),
		ioutil.EncodeAcctMetadataName(entry.GetStart(), entry.GetEnd()),
		ioutil.EncodeGCMetadataName(entry.GetStart(), entry.GetEnd()),
	} {
		require.Contains(t, paths, ioutil.MakeGCFullName(name))
	}
	require.Same(t, seed, cleaner.GetScanWaterMark())

	// A process restart must treat the published window and its dependencies as
	// one committed set, even though the writer returned an error after publish.
	restarted := NewCheckpointCleaner(ctx, "gc-scan-ambiguous-window-replay", baseFS, nil, &replayCheckpointRunner{}).(*checkpointCleaner)
	defer restarted.Stop()
	restarted.mp = mp
	require.NoError(t, restarted.Replay(ctx))
	require.NotNil(t, restarted.GetScanWaterMark())
	require.Equal(t, entry.GetEnd(), restarted.GetScanWaterMark().GetEnd())
	require.NotNil(t, restarted.GetScannedWindow())
	requireLiveTable(t, restarted.mutation.snapshotMeta, 1001)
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
	fault := &scanFaultFS{FileService: fs, readFault: func(path string) error {
		if path == account {
			return injected
		}
		return nil
	}}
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
	*scanCheckpointRunner
	compacted, global *checkpoint.CheckpointEntry
}

func (r *compactedScanRunner) GetCompacted() *checkpoint.CheckpointEntry        { return r.compacted }
func (r *compactedScanRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry { return r.global }

func (*compactedScanRunner) GetCatalog() *taecatalog.Catalog {
	cat := taecatalog.MockCatalog(nil)
	cat.SetUsageMemo(logtail.NewTNUsageMemo())
	return cat
}

func replayScanCleaner(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, runner checkpoint.Runner, limit int) *checkpointCleaner {
	t.Helper()
	c := NewCheckpointCleaner(t.Context(), "gc-rescan", fs, nil, runner, WithMaxScanCheckpointCount(limit)).(*checkpointCleaner)
	c.mp = mp
	require.NoError(t, c.Replay(t.Context()))
	return c
}

func scanBatch(t *testing.T, c *checkpointCleaner, buffer *batch.FreeList, checker func(*checkpoint.CheckpointEntry) bool) bool {
	t.Helper()
	c.mutation.Lock()
	defer c.mutation.Unlock()
	err, allowed := c.tryScanLocked(t.Context(), buffer, checker)
	require.NoError(t, err)
	return allowed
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
				entry := writeScanCheckpoint(t, fs, mp, end-10, end, writeScanCatalogRow(t, fs, mp, tid, end-1))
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
		return writeScanCheckpoint(t, fs, mp, start, end, writeScanCatalogRow(t, fs, mp, tid, end-1))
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
	c.fs = &scanFaultFS{FileService: fs, readFault: func(path string) error {
		if path == old.Name().String() {
			return injected
		}
		return nil
	}}
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.ErrorIs(t, err, injected)
	require.False(t, gc)
	require.Same(t, mark, c.GetScanWaterMark())
	require.Nil(t, c.GetGCWaterMark())
	require.Contains(t, c.mutation.snapshotMeta.GetAllTableIDs(), uint64(1020))

	c.fs = fs
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.NoError(t, err)
	require.False(t, gc)
	require.Equal(t, runner.entries[0].GetEnd(), c.GetScanWaterMark().GetEnd())
	require.Nil(t, c.GetGCWaterMark())
	err, gc = c.tryScanLocked(ctx, buffer, allow)
	require.NoError(t, err)
	require.True(t, gc)
	require.Contains(t, c.mutation.snapshotMeta.GetAllTableIDs(), uint64(1040))
	require.Contains(t, c.mutation.snapshotMeta.GetAllTableIDs(), uint64(1030))
	row := droppedPITRObject(t, mp, 1030, 31, 38)
	defer row.Clean(mp)
	checkPITRReclaimBoundary(t, c, rebuilt, row, mp)
}

func droppedPITRObject(t *testing.T, mp *mpool.MPool, tid uint64, create, drop int64) *batch.Batch {
	t.Helper()
	row := batch.NewWithTypes(ObjectTableTypes, mp)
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
	drop := vector.GetFixedAtWithTypeCheck[types.TS](row.Vecs[2], 0).Physical()
	for _, bound := range []int64{drop - 3, drop + 1} {
		pitrs := logtail.NewPitrInfo()
		pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)[0] = types.BuildTS(bound, 0)
		filter, err := MakeSnapshotAndPitrFineFilter(&horizon, logtail.NewSnapshotInfo(), pitrs, c.mutation.snapshotMeta, nil, nil, runner)
		require.NoError(t, err)
		var reclaim bitmap.Bitmap
		require.NoError(t, reclaim.InitWithSize(1, mp))
		defer reclaim.Free()
		require.NoError(t, filter(t.Context(), &reclaim, row, mp))
		require.Equal(t, bound > drop, reclaim.Contains(0), "PITR bound %d, object dropped at %d", bound, drop)
	}
}

func writeCatalogDelete(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, old objectio.ObjectStats, name string, ts int64) objectio.ObjectStats {
	t.Helper()
	pk := types.NewPacker()
	defer pk.Close()
	pk.EncodeUint32(1)
	pk.EncodeStringType([]byte("gc_scan"))
	pk.EncodeStringType([]byte(name))
	bid := old.ConstructBlockId(0)
	b := batch.NewWithTypes([]types.Type{types.T_Rowid.ToType(), catalog.MoTablesTypes[catalog.MO_TABLES_CPKEY_IDX], objectio.TSType, types.T_bool.ToType()}, mp)
	defer b.Clean(mp)
	require.NoError(t, vector.AppendFixed(b.Vecs[0], types.NewRowid(&bid, 0), false, mp))
	require.NoError(t, vector.AppendBytes(b.Vecs[1], pk.Bytes(), false, mp))
	require.NoError(t, vector.AppendFixed(b.Vecs[2], types.BuildTS(ts, 0), false, mp))
	require.NoError(t, vector.AppendFixed(b.Vecs[3], false, false, mp))
	b.SetRowCount(1)
	w := ioutil.ConstructWriter(0, []uint16{0, 1, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT}, -1, false, true, fs)
	w.SetAppendable()
	_, err := w.WriteBatch(b)
	require.NoError(t, err)
	_, _, err = w.Sync(t.Context())
	require.NoError(t, err)
	return w.GetObjectStats(objectio.WithAppendable())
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
			first := writeCatalogCheckpoint(t, fs, mp, 0, 30, objects...)
			suffix := []scanCatalogEntry{{stats: writeScanCatalogRow(t, fs, mp, 1050, 39), kind: ckputil.ObjectType_Data}}
			var wantDrop types.TS
			if tc.laterDrop {
				wantDrop = types.BuildTS(39, 0)
				suffix = append(suffix, scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, replacement, "t", 39), kind: ckputil.ObjectType_Tombstone})
			}
			last := writeCatalogCheckpoint(t, fs, mp, 30, 40, suffix...)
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
			first := writeCatalogCheckpoint(t, fs, mp, 0, 30, objects...)
			var wantDrop types.TS
			suffix := scanCatalogEntry{stats: writeScanCatalogRow(t, fs, mp, 1050, 39), kind: ckputil.ObjectType_Data}
			if tc.laterDrop {
				wantDrop = types.BuildTS(39, 0)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, current, "t", 39), kind: ckputil.ObjectType_Tombstone}
			}
			last := writeCatalogCheckpoint(t, fs, mp, 30, 40, suffix)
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
			suffix := scanCatalogEntry{stats: writeScanCatalogRow(t, fs, mp, 1050, 39), kind: ckputil.ObjectType_Data}
			if tc.dropAt != 0 {
				want = ts(tc.dropAt)
				drop := scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, current, "b", tc.dropAt), kind: ckputil.ObjectType_Tombstone}
				if tc.dropAt <= 30 {
					objects = append(objects, drop)
				} else {
					suffix = drop
				}
			}
			first := writeCatalogCheckpoint(t, fs, mp, 0, 30, objects...)
			last := writeCatalogCheckpoint(t, fs, mp, 30, 40, suffix)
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
			first := writeCatalogCheckpoint(t, fs, mp, 0, 30, objects...)
			var want types.TS
			var suffix scanCatalogEntry
			if tc.dropCurrent {
				want = ts(39)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, renamed, "b", 39), kind: ckputil.ObjectType_Tombstone}
			} else {
				suffix = scanCatalogEntry{stats: writeScanCatalogRow(t, fs, mp, 1050, 39), kind: ckputil.ObjectType_Data}
			}
			last := writeCatalogCheckpoint(t, fs, mp, 30, 40, suffix)
			meta := checkCatalogReplacement(t, fs, mp, first, last, current, want)
			require.Equal(t, "(1,gc_scan,b)", meta.GetTablePK(current))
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
			first := writeCatalogCheckpoint(t, fs, mp, 0, 30, objects...)
			var wantDrop types.TS
			suffix := scanCatalogEntry{stats: writeScanCatalogRow(t, fs, mp, 1050, 39), kind: ckputil.ObjectType_Data}
			if tc.drop {
				wantDrop = types.BuildTS(39, 0)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, renamed, "b", 39), kind: ckputil.ObjectType_Tombstone}
			}
			var wantReusedDrop types.TS
			if tc.pruneDelete {
				wantReusedDrop = types.BuildTS(39, 0)
				suffix = scanCatalogEntry{stats: writeCatalogDelete(t, fs, mp, reused, "a", 39), kind: ckputil.ObjectType_Tombstone}
			}
			last := writeCatalogCheckpoint(t, fs, mp, 30, 40, suffix)
			meta := checkCatalogReplacement(t, fs, mp, first, last, tid, wantDrop)
			require.Equal(t, "(1,gc_scan,b)", meta.GetTablePK(tid))
			if tc.reuse {
				require.Equal(t, "(1,gc_scan,a)", meta.GetTablePK(1040))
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
	row := droppedPITRObject(t, mp, tid, 31, 38)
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
	assert.Equal(t, wantDrop, deleted)
	pitrs := logtail.NewPitrInfo()
	pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)[0] = types.BuildTS(35, 0)
	require.NoError(t, meta.MergeTableInfo(logtail.NewSnapshotInfo(), pitrs))
	checkPITRReclaimBoundary(t, c, runner, row, mp)
	return meta
}

func TestCheckpointReplayBlocksGCUntilCatalogCatchesUp(t *testing.T) {
	for _, tc := range []struct {
		name        string
		limit       int
		missing     string
		restartEach bool
		compacted   bool
		immutable   bool
	}{
		{name: "legacy single batch", limit: 4},
		{name: "legacy restart between batches", limit: 1, restartEach: true},
		{name: "missing account restart between batches", limit: 1, missing: ioutil.AcctExt, restartEach: true},
		{name: "missing snapshot restart between batches", limit: 1, missing: ioutil.SnapshotExt, restartEach: true},
		{name: "same end after uninterrupted rebuild", limit: 1, missing: ioutil.AcctExt},
		{name: "legacy with immutable prefix", limit: 3, compacted: true, immutable: true},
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
			var replacement objectio.ObjectStats
			if tc.immutable {
				// Three generations share a name. Only the newest may own it,
				// but the others must still participate in PITR after restart.
				// A merge shares one segment across numbered output files.
				segment := objectio.NewSegmentid()
				replacement = writeCatalogObject(t, fs, mp, 1030, "t1030", 0, objectio.NewSegmentid(), 0)
				retired := writeCatalogObject(t, fs, mp, 1010, "t1030", 0, segment, 0)
				masked := writeCatalogObject(t, fs, mp, 1020, "t1030", 0, segment, 1)
				runner.entries = []*checkpoint.CheckpointEntry{
					writeCatalogCheckpoint(t, fs, mp, 0, 30,
						scanCatalogEntry{stats: retired, kind: ckputil.ObjectType_Data, drop: types.BuildTS(28, 0)},
						scanCatalogEntry{stats: masked, kind: ckputil.ObjectType_Data},
						scanCatalogEntry{stats: replacement, kind: ckputil.ObjectType_Data},
						scanCatalogEntry{stats: writeCatalogMask(t, fs, mp, masked), kind: ckputil.ObjectType_Tombstone}),
					writeScanCheckpoint(t, fs, mp, 30, 40, writeScanCatalogRow(t, fs, mp, 1040, 39)),
				}
			} else {
				for end := int64(10); end <= 40; end += 10 {
					tid := uint64(1000 + end)
					entry := writeScanCheckpoint(t, fs, mp, end-10, end, writeScanCatalogRow(t, fs, mp, tid, end-1))
					runner.entries = append(runner.entries, entry)
				}
			}
			if tc.compacted {
				// The global has only 1040.
				first, last := runner.entries[0], runner.entries[len(runner.entries)-1]
				runner.compacted = checkpoint.NewCheckpointEntry("", first.GetStart(), first.GetEnd(), checkpoint.ET_Compacted)
				runner.compacted.SetLocation(first.GetLocation(), first.GetLocation())
				runner.global.SetLocation(last.GetLocation(), last.GetLocation())
				runner.entries = runner.entries[1:]
			}
			row := droppedPITRObject(t, mp, 1030, 31, 38)
			defer row.Clean(mp)
			writer := ioutil.ConstructWriter(ObjectTableVersion, ObjectTableSeqnums, ObjectTablePrimaryKeyIdx, true, false, fs)
			_, err = writer.WriteBatch(row)
			require.NoError(t, err)
			_, _, err = writer.Sync(ctx)
			require.NoError(t, err)
			window := NewGCWindow(mp, fs)
			end := types.BuildTS(40, 0)
			window.tsRange.end = end
			if tc.immutable {
				legacy := logtail.NewSnapshotMeta()
				entry := writeScanCheckpoint(t, fs, mp, 0, 40, writeScanCatalogRow(t, fs, mp, 1030, 29), writeScanCatalogRow(t, fs, mp, 1040, 39))
				reader, err := logtail.GetCheckpointReader(ctx, "", fs, entry.GetLocation(), entry.GetVersion())
				require.NoError(t, err)
				require.NoError(t, legacy.Update(ctx, fs, reader, types.TS{}, end, t.Name()))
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

			if tc.immutable {
				injected := errors.New("unreadable flushed catalog")
				c.mutation.Lock()
				c.fs = &scanFaultFS{FileService: fs, readFault: func(path string) error {
					if path == replacement.ObjectName().String() {
						return injected
					}
					return nil
				}}
				err, allowed := c.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
				c.fs = fs
				c.mutation.Unlock()
				require.ErrorIs(t, err, injected)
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
			meta := c.mutation.snapshotMeta
			require.Equal(t, map[uint64]bool{1010: true, 1020: true, 1030: true, 1040: true}, meta.GetAllTableIDs())
			checkPITRReclaimBoundary(t, c, runner, row, mp)
			if tc.immutable {
				requireLiveTable(t, meta, 1030)
				for _, tid := range []uint64{1010, 1020} {
					historical := droppedPITRObject(t, mp, tid, 11, 28)
					defer historical.Clean(mp)
					checkPITRReclaimBoundary(t, c, runner, historical, mp)
				}
				pitrs := logtail.NewPitrInfo()
				pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)[0] = types.BuildTS(25, 0)
				require.NoError(t, meta.MergeTableInfo(logtail.NewSnapshotInfo(), pitrs))
				require.Len(t, meta.GetAllTableIDs(), 4)
				pitrs.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)[0] = types.BuildTS(31, 0)
				require.NoError(t, meta.MergeTableInfo(logtail.NewSnapshotInfo(), pitrs))
				require.Equal(t, map[uint64]bool{1030: true, 1040: true}, meta.GetAllTableIDs())
			}
		})
	}
}

type catalogReadFailureFS struct {
	fileservice.FileService
	blocked, failing string
	started, stopped chan struct{}
	failure          error
}

func (fs *catalogReadFailureFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	// Let the metadata reads finish. Fail a data read while another is in flight.
	if len(v.Entries) > 1 {
		switch v.FilePath {
		case fs.blocked:
			close(fs.started)
			defer close(fs.stopped)
			<-ctx.Done()
			return ctx.Err()
		case fs.failing:
			select {
			case <-fs.started:
				return fs.failure
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return fs.FileService.Read(ctx, v)
}

func TestCompactedCatalogReadFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	fs, err := fileservice.NewMemoryFS("catalog-read", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	a := writeCatalogObject(t, fs, mp, 1100, "a", 0, objectio.NewSegmentid(), 0)
	b := writeCatalogObject(t, fs, mp, 1101, "b", 0, objectio.NewSegmentid(), 0)
	// A failure while streaming live rows must also discard history
	// recovered before the DDL replay.
	retired := writeCatalogObject(t, fs, mp, 1099, "old", 0, objectio.NewSegmentid(), 0)
	entry := writeCatalogCheckpoint(t, fs, mp, 0, 30,
		scanCatalogEntry{stats: retired, kind: ckputil.ObjectType_Data, drop: types.BuildTS(20, 0)},
		scanCatalogEntry{stats: writeScanCatalogRow(t, fs, mp, 1102, 10), kind: ckputil.ObjectType_Data},
		scanCatalogEntry{stats: a, kind: ckputil.ObjectType_Data},
		scanCatalogEntry{stats: b, kind: ckputil.ObjectType_Data})
	meta := logtail.NewSnapshotMeta()
	replay := func(service fileservice.FileService) error {
		reader, err := logtail.GetCheckpointReader(ctx, "", service, entry.GetLocation(), entry.GetVersion())
		require.NoError(t, err)
		return meta.UpdateCompacted(ctx, service, reader, entry.GetStart(), entry.GetEnd(), t.Name())
	}
	fault := &catalogReadFailureFS{FileService: fs, blocked: a.ObjectName().String(), failing: b.ObjectName().String(), started: make(chan struct{}), stopped: make(chan struct{}), failure: errors.New("catalog read failure")}
	require.ErrorIs(t, replay(fault), fault.failure)
	select {
	case <-fault.stopped:
	default:
		t.Fatal("catalog read outlived replay")
	}
	require.Empty(t, meta.GetAllTableIDs())
	require.NoError(t, replay(fs))
	retiredAt, found := meta.GetTableDropAt(1099)
	require.True(t, found)
	require.Equal(t, types.BuildTS(20, 0), retiredAt)
	for _, id := range []uint64{1100, 1101, 1102} {
		drop, ok := meta.GetTableDropAt(id)
		require.True(t, ok)
		require.True(t, drop.IsEmpty())
	}
}

func TestCompactedCatalogBlockCountMismatch(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("catalog-count", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	stats := writeCatalogObject(t, fs, mp, 1100, "a", 0, objectio.NewSegmentid(), 0)
	meta := logtail.NewSnapshotMeta()
	replay := func(count uint32) error {
		obj := stats
		require.NoError(t, objectio.SetObjectStatsBlkCnt(&obj, count))
		entry := writeScanCheckpoint(t, fs, mp, 0, 30, writeScanCatalogRow(t, fs, mp, 1101, 10), obj)
		reader, err := logtail.GetCheckpointReader(ctx, "", fs, entry.GetLocation(), entry.GetVersion())
		require.NoError(t, err)
		return meta.UpdateCompacted(ctx, fs, reader, entry.GetStart(), entry.GetEnd(), t.Name())
	}
	for _, count := range []uint32{0, 2, 1<<16 + 1} {
		require.ErrorContains(t, replay(count), "invalid mo_tables block index")
		require.Empty(t, meta.GetAllTableIDs())
	}
	require.NoError(t, replay(stats.BlkCnt()))
	require.Len(t, meta.GetAllTableIDs(), 2)
}

func TestCompactedCatalogMaskReuse(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("catalog-mask", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const count = 12
	objects := make([]scanCatalogEntry, 0, count+1)
	rows := make([]types.Rowid, 0, count)
	for i := range count {
		stats := writeCatalogObject(t, fs, mp, uint64(1100+i), fmt.Sprintf("t%d", i), 0, objectio.NewSegmentid(), 0)
		objects = append(objects, scanCatalogEntry{stats: stats, kind: ckputil.ObjectType_Data})
		bid := stats.ConstructBlockId(0)
		rows = append(rows, types.NewRowid(&bid, 0))
	}
	// Only deletes at or before the horizon that committed are visible.
	b := batch.NewWithTypes([]types.Type{types.T_Rowid.ToType(), catalog.MoTablesTypes[catalog.MO_TABLES_CPKEY_IDX], objectio.TSType, types.T_bool.ToType()}, mp)
	defer b.Clean(mp)
	pk := types.NewPacker()
	defer pk.Close()
	for i, ts := range []int64{20, 31, 21, 30} {
		pk.Reset()
		pk.EncodeUint32(1)
		pk.EncodeStringType([]byte("gc_scan"))
		pk.EncodeStringType([]byte(fmt.Sprintf("t%d", i)))
		require.NoError(t, vector.AppendFixed(b.Vecs[0], rows[i], false, mp))
		require.NoError(t, vector.AppendBytes(b.Vecs[1], pk.Bytes(), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[2], types.BuildTS(ts, 0), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[3], i == 2, false, mp))
	}
	b.SetRowCount(4)
	w := ioutil.ConstructWriter(0, []uint16{0, 1, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT}, -1, false, true, fs)
	w.SetAppendable()
	_, err = w.WriteBatch(b)
	require.NoError(t, err)
	_, _, err = w.Sync(ctx)
	require.NoError(t, err)
	mask := w.GetObjectStats(objectio.WithAppendable())
	require.True(t, mask.ZMIsEmpty())
	objects = append(objects, scanCatalogEntry{stats: mask, kind: ckputil.ObjectType_Tombstone})
	entry := writeCatalogCheckpoint(t, fs, mp, 0, 30, objects...)
	meta := logtail.NewSnapshotMeta()
	fault := errors.New("mask read failed")
	reads := 0
	service := &scanFaultFS{FileService: fs, readFault: func(path string) error {
		if path == mask.ObjectName().String() {
			reads++
			if reads == 1 {
				return fault
			}
		}
		return nil
	}}
	replay := func() error {
		reader, err := logtail.GetCheckpointReader(ctx, "", service, entry.GetLocation(), entry.GetVersion())
		require.NoError(t, err)
		return meta.UpdateCompacted(ctx, service, reader, entry.GetStart(), entry.GetEnd(), t.Name())
	}
	require.ErrorIs(t, replay(), fault)
	require.Empty(t, meta.GetAllTableIDs())
	require.NoError(t, replay())
	// One failure, then metadata and one data read each for DDL and masking.
	require.LessOrEqual(t, reads, 4)
	for i := range rows {
		drop, ok := meta.GetTableDropAt(uint64(1100 + i))
		require.True(t, ok)
		if i == 0 || i == 3 {
			require.Equal(t, entry.GetEnd(), drop)
		} else {
			require.True(t, drop.IsEmpty())
		}
	}
}
