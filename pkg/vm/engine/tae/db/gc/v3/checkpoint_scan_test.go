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
	"reflect"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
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
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

type scanFaultFS struct {
	fileservice.FileService
	readFault, writeFault func(string) error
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
	return fs.FileService.Write(ctx, v)
}

type scanCheckpointRunner struct {
	checkpoint.Runner
	entries []*checkpoint.CheckpointEntry
}

func (r *scanCheckpointRunner) ICKPSeekLT(ts types.TS, limit int) []*checkpoint.CheckpointEntry {
	var entries []*checkpoint.CheckpointEntry
	for _, entry := range r.entries {
		start, end := entry.GetStart(), entry.GetEnd()
		if start.GE(&ts) && end.GT(&ts) && len(entries) < limit {
			entries = append(entries, entry)
		}
	}
	return entries
}

func (r *scanCheckpointRunner) CheckpointsForReplay(types.TS, types.TS) []*checkpoint.CheckpointEntry {
	return r.entries
}

func (r *scanCheckpointRunner) GetAllCheckpointsForBackup(*checkpoint.CheckpointEntry) []*checkpoint.CheckpointEntry {
	return r.entries
}

func (*scanCheckpointRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry {
	return nil
}

func (r *scanCheckpointRunner) MinIncrementalCheckpoint() *checkpoint.CheckpointEntry {
	if len(r.entries) == 0 {
		return nil
	}
	return r.entries[0]
}

func (*scanCheckpointRunner) GetCompacted() *checkpoint.CheckpointEntry {
	return nil
}

// One real appendable catalog row, including the storage commit/abort columns. It is
// a table of snapshots, because only such live tables are kept in memory.
func writeScanCatalogRow(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, tid uint64, ts int64) objectio.ObjectStats {
	t.Helper()
	return writeScanCatalogTable(t, fs, mp, 1, tid, catalog.MO_SNAPSHOTS, ts)
}

func writeScanCatalogTable(
	t *testing.T, fs fileservice.FileService, mp *mpool.MPool, owner uint32, tid uint64, name string, ts int64,
) objectio.ObjectStats {
	t.Helper()
	bat := batch.NewWithSize(len(catalog.MoTablesTypes) + 2)
	defer bat.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(owner)
	packer.EncodeStringType([]byte(catalog.MO_CATALOG))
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
			value = []byte(catalog.MO_CATALOG)
		case 3:
			value = uint64(catalog.MO_CATALOG_ID)
		case 11:
			value = owner
		case catalog.MO_TABLES_CPKEY_IDX:
			value = packer.Bytes()
		}
		require.NoError(t, vector.AppendAny(bat.Vecs[i], value, value == nil, mp))
	}
	n := len(catalog.MoTablesTypes)
	seqnums[n], seqnums[n+1] = objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT
	bat.Vecs[n], bat.Vecs[n+1] = vector.NewVec(objectio.TSType, mp), vector.NewVec(types.T_bool.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat.Vecs[n], types.BuildTS(ts, 0), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[n+1], false, false, mp))
	bat.SetRowCount(1)
	writer := ioutil.ConstructWriter(0, seqnums, -1, false, false, fs)
	writer.SetAppendable()
	_, err := writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	return writer.GetObjectStats(objectio.WithAppendable())
}

func writeScanCheckpoint(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, start, end int64, objects ...objectio.ObjectStats) *checkpoint.CheckpointEntry {
	t.Helper()
	rows := make([]scanObject, len(objects))
	for i, stats := range objects {
		rows[i] = scanObject{stats: stats, kind: ckputil.ObjectType_Data, create: start + int64(i) + 1}
	}
	return writeScanCheckpointOf(t, fs, mp, start, end, rows...)
}

// Inspect only the indexes whose alias contract public getters cannot express. This
// avoids adding production inspection APIs for this test.
func scanTableHistory(meta *logtail.SnapshotMeta, tid uint64) (int, bool) {
	state := reflect.ValueOf(meta).Elem()
	info := state.FieldByName("tableIDIndex").MapIndex(reflect.ValueOf(tid))
	if !info.IsValid() {
		return 0, false
	}
	account := state.FieldByName("tables").MapIndex(reflect.ValueOf(uint32(1)))
	return 1, info.Pointer() == account.MapIndex(reflect.ValueOf(tid)).Pointer()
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
			published := false
			observePublished := func(tids ...uint64) {
				published = true
				for _, tid := range tids {
					n, coherent := scanTableHistory(c.mutation.snapshotMeta, tid)
					published = published && n == 1 && coherent
				}
			}
			switch stage {
			case "after_update":
				name := ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(entries[0].GetStart(), entries[len(entries)-1].GetEnd()))
				fs.writeFault = func(path string) error {
					if path != name {
						return nil
					}
					observePublished(1001, 1002)
					hits++
					return injected
				}
			case "later_checkpoint":
				name := entries[1].GetLocation().Name().String()
				fs.readFault = func(path string) error {
					if path != name {
						return nil
					}
					observePublished(1001)
					hits++
					return injected
				}
			case "inside_update":
				fs.readFault = func(path string) error {
					if path != b.ObjectName().String() {
						return nil
					}
					// Update owns its write lock here; do not call locking getters.
					observePublished(1001)
					hits++
					return injected
				}
			}
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)
			c.mutation.Lock()
			defer c.mutation.Unlock()
			for attempt := 0; attempt < 2; attempt++ {
				if stage == "inside_update" {
					entry := entries[0]
					reader, readErr := logtail.GetCheckpointReader(ctx, c.sid, fs, entry.GetLocation(), entry.GetVersion())
					require.NoError(t, readErr)
					err = c.mutation.snapshotMeta.Update(ctx, fs, reader, entry.GetStart(), entry.GetEnd(), t.Name())
				} else {
					err, _ = c.tryScanLocked(ctx, buffer, func(*checkpoint.CheckpointEntry) bool { return true })
				}
				require.ErrorIs(t, err, injected)
				require.Equal(t, attempt+1, hits)
				require.True(t, published, "fault must occur after the earlier catalog update")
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
			// Even when no snapshot objects remain, publish a real pair.
			start, end := entries[0].GetStart(), entries[len(entries)-1].GetEnd()
			require.Len(t, c.mutation.metaFiles, 3)
			for _, name := range []string{
				ioutil.EncodeSnapshotMetadataName(start, end),
				ioutil.EncodeAcctMetadataName(start, end),
				ioutil.EncodeGCMetadataName(start, end),
			} {
				require.Contains(t, c.mutation.metaFiles, name)
				_, err = fs.StatFile(ctx, ioutil.MakeGCFullName(name))
				require.NoError(t, err)
			}
			for _, tid := range []uint64{1001, 1002} {
				n, coherent := scanTableHistory(c.mutation.snapshotMeta, tid)
				require.Equal(t, 1, n)
				require.True(t, coherent)
			}
			after := c.mutation.snapshotMeta.Clone()
			err, _ = c.tryScanLocked(ctx, buffer, nil)
			require.NoError(t, err)
			require.Equal(t, after, c.mutation.snapshotMeta.Clone())
		})
	}
}

func TestCheckpointReplayInterruptedFirstCatalog(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name: "gc-first", Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	mp := engine.CheckpointAllocator
	entry := writeScanCheckpoint(t, fs, mp, 0, 10, writeScanCatalogRow(t, fs, mp, 1001, 5))
	start, end := entry.GetStart(), entry.GetEnd()
	meta := logtail.NewSnapshotMeta()
	reader := logtail.NewCKPReader(entry.GetVersion(), entry.GetLocation(), mp, fs)
	require.NoError(t, reader.ReadMeta(ctx))
	require.NoError(t, meta.Update(ctx, fs, reader, start, end, t.Name()))
	require.Contains(t, meta.TableInfoString(), "tableID: 1001")
	// Stop after the first durable write, before the account index or window.
	_, err = meta.SaveMeta(ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(start, end)), fs)
	require.NoError(t, err)

	runner := &scanCheckpointRunner{}
	open := func() *checkpointCleaner {
		c := NewCheckpointCleaner(ctx, "gc-first", fs, nil, runner, WithMaxScanCheckpointCount(1)).(*checkpointCleaner)
		t.Cleanup(func() {
			if c.mutation.scanned != nil {
				c.mutation.scanned.Close()
			}
			c.Stop()
		})
		return c
	}
	c := open()
	for _, history := range [][]*checkpoint.CheckpointEntry{
		nil, {createMockCheckpointEntry(1, 10)}, {createMockCheckpointEntry(0, 9)},
		{createMockCheckpointEntry(0, 4), createMockCheckpointEntry(5, 10)},
	} {
		runner.entries = history
		require.ErrorContains(t, c.Replay(ctx), "GC catalog history")
		require.Nil(t, c.GetScanWaterMark())
	}
	runner.entries = []*checkpoint.CheckpointEntry{entry}
	require.NoError(t, c.Replay(ctx))
	require.Nil(t, c.GetScanWaterMark())
	require.NotContains(t, c.mutation.snapshotMeta.TableInfoString(), "tableID: 1001")
	require.NoError(t, c.Process(ctx, nil))
	require.NotNil(t, c.GetScanWaterMark())
	require.Equal(t, end, c.GetScanWaterMark().GetEnd())
	require.Equal(t, meta.TableInfoString(), c.mutation.snapshotMeta.TableInfoString())

	restarted := open()
	runner.entries = nil
	require.NoError(t, restarted.Replay(ctx))
	require.NotNil(t, restarted.GetScanWaterMark())
	require.Equal(t, end, restarted.GetScanWaterMark().GetEnd())
	require.Equal(t, meta.TableInfoString(), restarted.mutation.snapshotMeta.TableInfoString())
}

func scanCatalogWithTable(t *testing.T, fs fileservice.FileService, mp *mpool.MPool) *logtail.SnapshotMeta {
	t.Helper()
	ctx := t.Context()
	object := writeScanCatalogRow(t, fs, mp, 1001, 5)
	entry := writeScanCheckpoint(t, fs, mp, 0, 10, object)
	meta := logtail.NewSnapshotMeta()
	reader := logtail.NewCKPReader(entry.GetVersion(), entry.GetLocation(), mp, fs)
	require.NoError(t, reader.ReadMeta(ctx))
	require.NoError(t, meta.Update(ctx, fs, reader, entry.GetStart(), entry.GetEnd(), t.Name()))
	return meta
}

func TestCheckpointReplayCatalogPublication(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-replay-catalog", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)

	mp := engine.CheckpointAllocator
	meta := scanCatalogWithTable(t, fs, mp)

	start, end := types.BuildTS(1, 0), types.BuildTS(10, 0)
	acctName := ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(start, end))
	snapName := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(start, end))
	_, err = meta.SaveTableInfo(acctName, fs)
	require.NoError(t, err)
	_, err = meta.SaveMeta(snapName, fs)
	require.NoError(t, err)

	// A crash can leave the next snapshot durable before its account index,
	// or the account index durable before its snapshot. Replay the newest
	// matching pair and let later GC windows advance it.
	next := logtail.NewSnapshotMeta()
	nextStart, later := types.BuildTS(11, 0), types.BuildTS(20, 0)
	nextSnap := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(nextStart, later))
	_, err = next.SaveMeta(nextSnap, fs)
	require.NoError(t, err)
	_, err = next.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(
		types.BuildTS(12, 0), later,
	)), fs)
	require.NoError(t, err)

	replay := func() *checkpointCleaner {
		t.Helper()
		cleaner := NewCheckpointCleaner(ctx, "gc-replay-catalog", fs, nil, &scanCheckpointRunner{}).(*checkpointCleaner)
		cleaner.mp = mp
		t.Cleanup(cleaner.Stop)
		require.NoError(t, cleaner.Replay(ctx))
		return cleaner
	}
	publish := func(through types.TS) {
		window := NewGCWindow(mp, fs)
		defer window.Close()
		window.tsRange.start, window.tsRange.end = start, through
		_, err := window.writeMetaForRemainings(ctx, nil)
		require.NoError(t, err)
	}

	// No window yet. Only the first pair is complete.
	cleaner := replay()
	require.Nil(t, cleaner.GetScanWaterMark())
	require.Contains(t, cleaner.mutation.snapshotMeta.TableInfoString(), "tableID: 1001")

	require.NoError(t, cleaner.deleteStaleSnapshotFilesLocked())
	files, err := ioutil.ListTSRangeFilesInGCDir(ctx, fs)
	require.NoError(t, err)
	require.Len(t, files, 2)
	for _, name := range []string{acctName, snapName} {
		_, err := fs.StatFile(ctx, name)
		require.NoError(t, err)
	}

	// The next pair can reach storage before its window. The previous
	// window neither consumes it nor authorizes its deletion.
	publish(end)
	_, err = next.SaveMeta(nextSnap, fs)
	require.NoError(t, err)
	_, err = next.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(nextStart, later)), fs)
	require.NoError(t, err)
	cleaner = replay()
	require.Equal(t, end, cleaner.GetScanWaterMark().GetEnd())
	require.Contains(t, cleaner.mutation.snapshotMeta.TableInfoString(), "tableID: 1001")
	require.NoError(t, cleaner.deleteStaleSnapshotFilesLocked())

	// No checkpoint history is available to fill a hole left by cleanup.
	publish(later)
	cleaner = replay()
	require.Equal(t, later, cleaner.GetScanWaterMark().GetEnd())
	require.NotContains(t, cleaner.mutation.snapshotMeta.TableInfoString(), "tableID: 1001")
	require.NoError(t, cleaner.deleteStaleSnapshotFilesLocked())
	for _, name := range []string{acctName, snapName} {
		_, err := fs.StatFile(ctx, name)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	}
	require.Equal(t, later, replay().GetScanWaterMark().GetEnd())
}

// A 4.2 filesystem backup can rename an incremental GC window to the raw
// global end. The second block still identifies the scan that actually ran.
func TestReplayInheritedScanRange(t *testing.T) {
	ctx := t.Context()
	fs := newPendingDeleteFS(t)
	t.Cleanup(func() { fs.Close(ctx) })
	mp := engine.CheckpointAllocator
	start, scanned, global := types.TS{}, types.BuildTS(10, 0), types.BuildTS(20, 1)
	catalogStart := types.BuildTS(2, 0)
	name := ioutil.MakeGCFullName(ioutil.EncodeGCMetadataName(scanned, global))
	write := func(end types.TS) {
		t.Helper()
		writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
		require.NoError(t, err)
		stats := batch.NewWithTypes(ObjectTableMetaTypes, mp)
		defer stats.Clean(mp)
		_, err = writer.WriteWithoutSeqnum(stats)
		require.NoError(t, err)
		proof := batch.NewWithTypes([]types.Type{types.T_varchar.ToType(), types.T_TS.ToType()}, mp)
		defer proof.Clean(mp)
		raw := append([]byte("GCS1"), start[:]...)
		require.NoError(t, vector.AppendBytes(proof.Vecs[0], append(raw, end[:]...), false, mp))
		require.NoError(t, vector.AppendFixed(proof.Vecs[1], catalogStart, false, mp))
		proof.SetRowCount(1)
		_, err = writer.WriteWithoutSeqnum(proof)
		require.NoError(t, err)
		_, err = writer.WriteEnd(ctx)
		require.NoError(t, err)
	}

	// A merged window starts before its final scan batch. A retry can
	// leave another complete pair ending at the same tick.
	committed := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(catalogStart, scanned))
	for first, meta := range map[types.TS]*logtail.SnapshotMeta{
		catalogStart:        scanCatalogWithTable(t, fs, mp),
		catalogStart.Next(): logtail.NewSnapshotMeta(),
	} {
		_, err := meta.SaveMeta(ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(first, scanned)), fs)
		require.NoError(t, err)
		_, err = meta.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(first, scanned)), fs)
		require.NoError(t, err)
	}
	runner := &snapshotReplayRunner{}
	open := func() *checkpointCleaner {
		c := NewCheckpointCleaner(ctx, "gc-inherited", fs, nil, runner, WithMaxScanCheckpointCount(2)).(*checkpointCleaner)
		t.Cleanup(c.Stop)
		return c
	}
	c := open()
	write(global.Next())
	require.ErrorContains(t, c.Replay(ctx), "invalid GC scan proof range")
	require.Nil(t, c.GetScanWaterMark())
	require.NoError(t, fs.Delete(ctx, name))

	write(scanned)
	require.NoError(t, c.Replay(ctx))
	require.Contains(t, c.mutation.snapshotMeta.TableInfoString(), "tableID: 1001")
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	runner.global = writeScanEntry(t, fs, mp, checkpoint.ET_Global, start, global)
	failure := errors.New("cannot retire competing catalog")
	fs.setDeleteHook(func(context.Context, []string, fileservice.FileService) error { return failure })
	require.ErrorIs(t, c.tryGCLocked(ctx, buffer), failure)
	require.Nil(t, c.GetGCWaterMark())
	fs.setDeleteHook(nil)
	require.NoError(t, c.deleteStaleSnapshotFilesLocked())
	_, err := fs.StatFile(ctx, committed)
	require.NoError(t, err)
	require.Equal(t, scanned, c.GetScanWaterMark().GetEnd())

	// Do not cross a real gap, even when the next increment starts at G.
	tail := writeScanEntry(t, fs, mp, checkpoint.ET_Incremental, global, types.BuildTS(30, 0))
	runner.entries = []*checkpoint.CheckpointEntry{tail}
	err, _ = c.tryScanLocked(ctx, buffer, nil)
	require.ErrorContains(t, err, "GC catalog history gap")
	require.Equal(t, scanned, c.GetScanWaterMark().GetEnd())
	runner.entries = []*checkpoint.CheckpointEntry{writeScanCheckpointOf(t, fs, mp, 10, 20), tail}
	err, _ = c.tryScanLocked(ctx, buffer, nil)
	require.NoError(t, err)
	require.Equal(t, tail.GetEnd(), c.GetScanWaterMark().GetEnd())

	// Without the old history, a cold restart needs the newly persisted pair.
	runner.entries = nil
	restarted := open()
	require.NoError(t, restarted.Replay(ctx))
	require.Equal(t, tail.GetEnd(), restarted.GetScanWaterMark().GetEnd())
}

// scanObject is an object in a checkpoint.
type scanObject struct {
	stats        objectio.ObjectStats
	table        uint64 // defaults to mo_tables
	owner        uint32
	kind         int8
	create, drop int64
	dropped      bool
}

func writeScanCheckpointOf(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, previous, end int64, objects ...scanObject) *checkpoint.CheckpointEntry {
	t.Helper()
	start := types.BuildTS(previous, 0)
	if previous != 0 {
		start = start.Next()
	}
	return writeScanEntry(t, fs, mp, checkpoint.ET_Incremental, start, types.BuildTS(end, 0), objects...)
}

func writeScanEntry(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, kind checkpoint.EntryType, start, end types.TS, objects ...scanObject) *checkpoint.CheckpointEntry {
	t.Helper()
	bat := ckputil.NewObjectListBatch(mp)
	defer bat.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	for _, object := range objects {
		packer.Reset()
		tid := object.table
		if tid == 0 {
			tid = catalog.MO_TABLES_ID
		}
		ckputil.EncodeCluser(packer, tid, object.kind, object.stats.ObjectName().ObjectId(), object.dropped)
		var drop types.TS
		if object.dropped {
			drop = types.BuildTS(object.drop, 0)
		}
		for col, value := range []any{object.owner, uint64(catalog.MO_CATALOG_ID), tid, object.kind,
			object.stats[:], types.BuildTS(object.create, 0), drop, packer.Bytes()} {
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
	entry := checkpoint.NewCheckpointEntry("gc-scan", start, end, kind, checkpoint.WithStateEntryOption(checkpoint.ST_Finished))
	entry.SetLocation(location, location)
	return entry
}

func writeScanCatalogDrop(
	t *testing.T, fs fileservice.FileService, mp *mpool.MPool, table objectio.ObjectStats, name string, ts types.TS,
) objectio.ObjectStats {
	t.Helper()
	bat := batch.NewWithSize(4)
	defer bat.Clean(mp)
	seqnums := []uint16{0, 1, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT}
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(1)
	packer.EncodeStringType([]byte(catalog.MO_CATALOG))
	packer.EncodeStringType([]byte(name))
	block := objectio.NewBlockidWithObjectID(table.ObjectName().ObjectId(), 0)
	for i, column := range []struct {
		typ   types.Type
		value any
	}{
		{objectio.RowidType, types.NewRowid(&block, 0)},
		{types.T_varchar.ToType(), packer.Bytes()},
		{objectio.TSType, ts},
		{types.T_bool.ToType(), false},
	} {
		bat.Vecs[i] = vector.NewVec(column.typ, mp)
		require.NoError(t, vector.AppendAny(bat.Vecs[i], column.value, false, mp))
	}
	bat.SetRowCount(1)
	writer := ioutil.ConstructWriter(0, seqnums, 0, true, true, fs)
	writer.SetAppendable()
	_, err := writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	return writer.GetObjectStats(objectio.WithAppendable())
}

// An appendable object that is open for a whole checkpoint interval is only in the
// checkpoints before and after it. The table dropped in between must be known in
// time, or its files are deleted although a snapshot has them.
func TestScanFindsDropBetweenCheckpoints(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-span", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := engine.DebugAllocator
	const tid = 1000
	table := writeScanCatalogRow(t, fs, mp, tid, 5)

	// The drop at 15, in an object that was created at 8 and flushed at 25.
	drop := writeScanCatalogDrop(t, fs, mp, table, catalog.MO_SNAPSHOTS, types.BuildTS(15, 0))

	meta := logtail.NewSnapshotMeta()
	noTables := func(context.Context, []uint16, func(*batch.Batch, int) error) error { return nil }
	scan := func(ckp *checkpoint.CheckpointEntry) {
		reader := logtail.NewCKPReader(ckp.GetVersion(), ckp.GetLocation(), mp, fs)
		require.NoError(t, reader.ReadMeta(ctx))
		require.NoError(t, meta.Update(ctx, fs, reader, ckp.GetStart(), ckp.GetEnd(), t.Name()))
	}
	prune := func(end int64) {
		// The only snapshot, at 1, is older than the table.
		snapshots, err := logtail.NewSnapshotMeta().GetSnapshot(ctx, "", fs, mp, types.BuildTS(1, 0))
		require.NoError(t, err)
		require.NoError(t, meta.TableSnapshots(snapshots, logtail.NewPitrInfo(), noTables).PruneDroppedTables(ctx, types.BuildTS(end, 0)))
	}
	dropAt := func() types.TS {
		ts, _ := meta.GetTableDropAt(tid)
		return ts
	}
	scan(writeScanCheckpointOf(t, fs, mp, 0, 10,
		scanObject{stats: table, kind: ckputil.ObjectType_Data, create: 4},
		scanObject{stats: drop, kind: ckputil.ObjectType_Tombstone, create: 8}))
	require.Equal(t, types.TS{}, dropAt())
	// A snapshot between 10 and 15 is not known yet.
	prune(10)
	require.Equal(t, types.TS{}, dropAt())

	middle := writeScanCheckpointOf(t, fs, mp, 11, 20)
	t.Run("inherited window", func(t *testing.T) {
		// Backup can rename the physical GC window to end at 20 while
		// its catalog still has a pending DROP between 10 and 20.
		start, end := types.BuildTS(10, 0), types.BuildTS(20, 0)
		_, err := meta.SaveTableInfo(ioutil.MakeGCFullName(ioutil.EncodeAcctMetadataName(types.TS{}, start)), fs)
		require.NoError(t, err)
		_, err = meta.SaveMeta(ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(types.TS{}, start)), fs)
		require.NoError(t, err)
		window := NewGCWindow(mp, fs)
		defer window.Close()
		window.tsRange.start, window.tsRange.end = start, end
		_, err = window.writeMetaForRemainings(ctx, nil)
		require.NoError(t, err)

		// A gap, even at the logical part of the timestamp, must not
		// advance the watermark. A retry with the full interval can.
		runner := &scanCheckpointRunner{entries: []*checkpoint.CheckpointEntry{middle}}
		cleaner := NewCheckpointCleaner(ctx, "gc-span", fs, nil, runner).(*checkpointCleaner)
		defer cleaner.Stop()
		require.ErrorContains(t, cleaner.Replay(ctx), "GC catalog history gap")
		require.Nil(t, cleaner.GetScanWaterMark())
		entry := checkpoint.NewCheckpointEntry("gc-span", start.Next(), end, checkpoint.ET_Incremental,
			checkpoint.WithStateEntryOption(checkpoint.ST_Finished))
		entry.SetLocation(middle.GetLocation(), middle.GetLocation())
		runner.entries[0] = entry
		require.NoError(t, cleaner.Replay(ctx))
		require.Equal(t, end, cleaner.GetScanWaterMark().GetEnd())
		at, found := cleaner.mutation.snapshotMeta.GetTableDropAt(tid)
		require.True(t, found)
		require.Equal(t, types.BuildTS(15, 0), at)
	})

	scan(middle)
	require.Equal(t, types.BuildTS(15, 0), dropAt())
	prune(20)
	require.Equal(t, types.TS{}, dropAt())

	// The object is listed again when it is flushed, but its rows are not new.
	scan(writeScanCheckpointOf(t, fs, mp, 20, 30,
		scanObject{stats: drop, kind: ckputil.ObjectType_Tombstone, create: 8, drop: 25, dropped: true}))
	require.Equal(t, types.TS{}, dropAt())
}

type snapshotReplayRunner struct {
	scanCheckpointRunner
	global *checkpoint.CheckpointEntry
}

func (r *snapshotReplayRunner) GetAllIncrementalCheckpoints() []*checkpoint.CheckpointEntry {
	return r.entries
}
func (r *snapshotReplayRunner) GetAllGlobalCheckpoints() []*checkpoint.CheckpointEntry {
	return []*checkpoint.CheckpointEntry{r.global}
}
func (r *snapshotReplayRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry { return r.global }
func (r *snapshotReplayRunner) GetCatalog() *taecatalog.Catalog                  { return nil }
func (r *snapshotReplayRunner) ICKPRange(*types.TS, *types.TS, int) []*checkpoint.CheckpointEntry {
	return nil
}
func (r *snapshotReplayRunner) CheckpointsUpTo(end types.TS) []logtail.CheckpointLocation {
	var locations []logtail.CheckpointLocation
	for _, entry := range r.entries {
		if ts := entry.GetEnd(); ts.LE(&end) {
			locations = append(locations, logtail.CheckpointLocation{Version: entry.GetVersion(), Location: entry.GetLocation()})
		}
	}
	return locations
}

func writeScanAccountSnapshot(t *testing.T, fs fileservice.FileService, mp *mpool.MPool) objectio.ObjectStats {
	t.Helper()
	cols := []uint16{logtail.ColSName, logtail.ColTS, logtail.ColLevel, logtail.ColObjId, logtail.ColKind}
	b := batch.NewWithSize(len(cols))
	defer b.Clean(mp)
	for i, col := range []struct {
		typ   types.T
		value any
	}{
		{types.T_varchar, []byte("same")},
		{types.T_int64, int64(20)},
		{types.T_enum, types.Enum(logtail.SnapshotTypeAccount)},
		{types.T_uint64, uint64(1)},
		{types.T_varchar, []byte("user")},
	} {
		b.Vecs[i] = vector.NewVec(col.typ.ToType(), mp)
		require.NoError(t, vector.AppendAny(b.Vecs[i], col.value, false, mp))
	}
	b.SetRowCount(1)
	writer := ioutil.ConstructWriter(0, cols, -1, false, false, fs)
	_, err := writer.WriteBatch(b)
	require.NoError(t, err)
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	return writer.GetObjectStats()
}

func TestCatalogDropAtGlobalBoundary(t *testing.T) {
	for _, mode := range []string{"same scan", "restart after global"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			fs, err := fileservice.NewMemoryFS("gc-boundary", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			mp := engine.CheckpointAllocator
			const tid = 1001
			g := types.BuildTS(20, 1)
			table := writeScanCatalogTable(t, fs, mp, 1, tid, "orders", 5)
			drop := writeScanCatalogDrop(t, fs, mp, table, "orders", g)
			global := writeScanEntry(t, fs, mp, checkpoint.ET_Global, types.TS{}, g, scanObject{stats: table, kind: ckputil.ObjectType_Data, create: 4})
			incr := writeScanEntry(t, fs, mp, checkpoint.ET_Incremental, g, types.BuildTS(30, 0), scanObject{stats: drop, kind: ckputil.ObjectType_Tombstone, create: 20})
			runner := &snapshotReplayRunner{global: global}
			open := func() *checkpointCleaner {
				t.Helper()
				c := NewCheckpointCleaner(ctx, "gc-boundary", fs, nil, runner, WithMaxScanCheckpointCount(1)).(*checkpointCleaner)
				t.Cleanup(func() {
					if window := c.GetScannedWindow(); window != nil {
						window.Close()
					}
					c.Stop()
				})
				require.NoError(t, c.Replay(ctx))
				return c
			}
			buffer := MakeGCWindowBuffer(mpool.MB)
			defer buffer.Close(mp)
			scan := func(c *checkpointCleaner) error {
				err, _ := c.tryScanLocked(ctx, buffer, nil)
				return err
			}
			check := func(c *checkpointCleaner) {
				t.Helper()
				meta := c.mutation.snapshotMeta
				at, ok := meta.GetTableDropAt(tid)
				require.True(t, ok)
				require.Equal(t, g, at)
				// No live row remains. Only the recorded DROP can protect the table.
				floor := types.BuildTS(10, 0)
				pitr, err := logtail.NewSnapshotMeta().GetSnapshot(ctx, "", fs, mp, floor)
				require.NoError(t, err)
				noTables := func(context.Context, []uint16, func(*batch.Batch, int) error) error { return nil }
				_, bound, err := meta.TableSnapshots(logtail.NewSnapshotInfo(), pitr, noTables).Get(ctx, catalog.MO_CATALOG_ID, tid)
				require.NoError(t, err)
				require.Equal(t, &floor, bound)
			}
			c := open()
			if mode == "restart after global" {
				runner.entries = nil
				require.NoError(t, scan(c))
				c = open()
				require.Equal(t, g.Prev(), c.GetScanWaterMark().GetEnd())
				require.ErrorContains(t, c.DoCheck(ctx), "needs incremental history")
			}
			runner.entries = []*checkpoint.CheckpointEntry{checkpoint.NewCheckpointEntry("", g.Next(), incr.GetEnd(), checkpoint.ET_Incremental)}
			require.ErrorContains(t, scan(c), "GC catalog history gap")
			runner.entries[0] = incr
			require.NoError(t, scan(c))
			check(c)
			check(open())
		})
	}
}

// A newer global checkpoint can omit the tenant's snapshot catalog while
// the incremental scan still rejects the next checkpoint as too young.
// The last persisted snapshot metadata still references the catalog then.
func TestDroppedSnapshotCatalogReplay(t *testing.T) {
	for _, tc := range []struct {
		name string
		sys  bool
	}{{"last_snapshot", false}, {"sys_control", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			disk, err := fileservice.NewFileService(ctx, fileservice.Config{
				Name: "gc-replay", Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
			}, nil)
			require.NoError(t, err)
			defer disk.Close(ctx)
			fs := &pendingDeleteFS{FileService: disk}
			mp := engine.DebugAllocator

			// Account 1 drops all three catalogs at 30. Its snapshot object has
			// no object drop timestamp. Sys can have an independent recovery point.
			const tid = 1000
			var retained []scanObject
			for i, table := range []string{catalog.MO_SNAPSHOTS, catalog.MO_USER, "mo_role"} {
				row := writeScanCatalogTable(t, fs, mp, 1, tid+uint64(i), table, 5)
				drop := writeScanCatalogDrop(t, fs, mp, row, table, types.BuildTS(30, 0))
				retained = append(retained,
					scanObject{stats: row, kind: ckputil.ObjectType_Data, create: 4},
					scanObject{stats: drop, kind: ckputil.ObjectType_Tombstone, create: 29})
			}
			if tc.sys {
				row := writeScanCatalogTable(t, fs, mp, 0, 2000, catalog.MO_SNAPSHOTS, 5)
				retained = append(retained,
					scanObject{stats: row, kind: ckputil.ObjectType_Data, create: 4},
					scanObject{stats: writeScanAccountSnapshot(t, fs, mp), kind: ckputil.ObjectType_Data, table: 2000, create: 19})
			}
			self := writeScanAccountSnapshot(t, fs, mp)
			path := self.ObjectName().String()
			first := append(retained, scanObject{stats: self, kind: ckputil.ObjectType_Data, owner: 1, table: tid, create: 19})
			incr := writeScanCheckpointOf(t, fs, mp, 0, 40, first...)
			runner := &snapshotReplayRunner{}
			runner.entries = []*checkpoint.CheckpointEntry{incr}
			newCleaner := func() *checkpointCleaner {
				return NewCheckpointCleaner(ctx, "gc-replay", fs, nil, runner,
					WithEstimateRows(64), WithGCProbility(1e-9), WithCanGCCacheSize(mpool.MB),
					WithMaxScanCheckpointCount(2)).(*checkpointCleaner)
			}
			c := newCleaner()
			defer c.Stop()
			run := func(end int64, objects []scanObject, watermark *checkpoint.CheckpointEntry) {
				t.Helper()
				runner.global = writeScanEntry(t, fs, mp, checkpoint.ET_Global, types.TS{}, types.BuildTS(end, 0), objects...)
				require.NoError(t, c.Process(ctx, func(e *checkpoint.CheckpointEntry) bool { return e == watermark }))
				require.Equal(t, watermark.GetEnd(), c.GetScanWaterMark().GetEnd())
				require.Same(t, runner.global, c.GetGCWaterMark())
			}
			replay := func() {
				t.Helper()
				cold := newCleaner()
				defer cold.Stop()
				require.NoError(t, cold.Replay(ctx))
				require.Equal(t, c.GetScanWaterMark().GetEnd(), cold.GetScanWaterMark().GetEnd())
				snaps, err := cold.GetSnapshots()
				require.NoError(t, err)
				points := snaps.GetSnapshotsByLevel(logtail.PitrLevelAccount, 1)
				if tc.sys {
					require.Equal(t, []types.TS{types.BuildTS(20, 0)}, points)
				} else {
					require.Empty(t, points)
				}
			}

			run(50, first, incr)
			_, err = fs.StatFile(ctx, path)
			require.NoError(t, err)
			next := writeScanCheckpointOf(t, fs, mp, 40, 60)
			runner.entries = append(runner.entries, next)
			run(70, retained, incr)
			replay()
			_, err = fs.StatFile(ctx, path)
			require.NoError(t, err)

			// Leave the previous .snap on disk as if cleanup had not run yet.
			// The empty generation must supersede it before the catalog disappears.
			old := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(incr.GetStart(), incr.GetEnd()))
			fs.setDeleteHook(func(ctx context.Context, paths []string, delegate fileservice.FileService) error {
				if len(paths) == 1 && paths[0] == old {
					return nil
				}
				return delegate.Delete(ctx, paths...)
			})
			run(90, retained, next)
			_, err = fs.StatFile(ctx, old)
			require.NoError(t, err)
			_, err = fs.StatFile(ctx, path)
			if tc.sys {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "stat after GC: %v", err)
			}
			replay()

			// The old file can outlive several scans. An empty scan must not
			// displace the last durable replacement with a nonexistent file.
			third := writeScanCheckpointOf(t, fs, mp, 60, 80)
			runner.entries = append(runner.entries, third)
			run(110, retained, third)
			name := ioutil.EncodeSnapshotMetadataName(third.GetStart(), third.GetEnd())
			require.Contains(t, c.mutation.metaFiles, name)
			_, err = fs.StatFile(ctx, ioutil.MakeGCFullName(name))
			require.NoError(t, err)
			replay()
		})
	}
}

func TestSnapshotMetadataCleanup(t *testing.T) {
	ctx := t.Context()
	fs := newPendingDeleteFS(t)
	defer fs.Close(ctx)
	c := NewCheckpointCleaner(ctx, "gc-cleanup", fs, nil, nil).(*checkpointCleaner)
	defer c.Stop()

	// Only the pair at 30 is complete. A newer account file alone
	// cannot replace either member of that pair.
	add := func(ext string, end int64) string {
		startTS, endTS := types.BuildTS(end-10, 0), types.BuildTS(end, 0)
		name := ioutil.EncodeSnapshotMetadataName(startTS, endTS)
		if ext == ioutil.AcctExt {
			name = ioutil.EncodeAcctMetadataName(startTS, endTS)
		}
		file := ioutil.NewTSRangeFile(name, ext, startTS, endTS)
		writePendingDeleteFile(t, fs, file.GetGCFullName())
		c.mutation.metaFiles[name] = file
		return name
	}
	stale := add(ioutil.SnapshotExt, 10)
	add(ioutil.SnapshotExt, 20)
	snapshot := add(ioutil.SnapshotExt, 30)
	account := add(ioutil.AcctExt, 30)
	add(ioutil.AcctExt, 40)

	failure := errors.New("cannot delete stale snapshot")
	fs.setDeleteHook(func(ctx context.Context, paths []string, delegate fileservice.FileService) error {
		if paths[0] == ioutil.MakeGCFullName(stale) {
			return failure
		}
		return delegate.Delete(ctx, paths...)
	})
	require.ErrorIs(t, c.deleteStaleSnapshotFilesLocked(), failure)
	require.Contains(t, c.mutation.metaFiles, stale)
	fs.setDeleteHook(nil)
	require.NoError(t, c.deleteStaleSnapshotFilesLocked())
	require.Len(t, c.mutation.metaFiles, 2)
	for _, name := range []string{snapshot, account} {
		require.Contains(t, c.mutation.metaFiles, name)
		_, err := fs.StatFile(ctx, ioutil.MakeGCFullName(name))
		require.NoError(t, err)
	}
}
