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

package logtail

import (
	"context"
	"errors"
	"strconv"
	"strings"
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
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/stretchr/testify/require"
)

// A checkpoint records object creation and retirement, not each append.
type catalogCheckpointReader struct {
	t               *testing.T
	data, tombstone objectio.ObjectStats
	drop            types.TS
	done            bool
}

func (r *catalogCheckpointReader) Reset(context.Context) { r.done = false }

func (r *catalogCheckpointReader) Read(_ context.Context, b *batch.Batch, mp *mpool.MPool) (bool, error) {
	if r.done || r.data.BlkCnt() == 0 {
		return true, nil
	}
	r.done = true
	for i, stats := range []objectio.ObjectStats{r.data, r.tombstone} {
		kind := ckputil.ObjectType_Data
		if i == 1 {
			kind = ckputil.ObjectType_Tombstone
		}
		require.NoError(r.t, vector.AppendFixed(b.Vecs[ckputil.TableObjectsAttr_Accout_Idx], uint32(0), false, mp))
		require.NoError(r.t, vector.AppendFixed(b.Vecs[ckputil.TableObjectsAttr_DB_Idx], uint64(catalog.MO_CATALOG_ID), false, mp))
		require.NoError(r.t, vector.AppendFixed(b.Vecs[ckputil.TableObjectsAttr_Table_Idx], uint64(catalog.MO_TABLES_ID), false, mp))
		require.NoError(r.t, vector.AppendFixed(b.Vecs[ckputil.TableObjectsAttr_ObjectType_Idx], kind, false, mp))
		require.NoError(r.t, vector.AppendBytes(b.Vecs[ckputil.TableObjectsAttr_ID_Idx], stats[:], false, mp))
		require.NoError(r.t, vector.AppendFixed(b.Vecs[ckputil.TableObjectsAttr_CreateTS_Idx], types.BuildTS(1, 0), false, mp))
		require.NoError(r.t, vector.AppendFixed(b.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], r.drop, false, mp))
		require.NoError(r.t, vector.AppendFixed(b.Vecs[ckputil.TableObjectsAttr_PhysicalAddr_Idx], types.Rowid{}, false, mp))
	}
	b.SetRowCount(2)
	return false, nil
}

func TestSnapshotMetaSaveAppendError(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)
	const capacity = 1 << 20
	mp, err := mpool.NewMPool(t.Name(), capacity, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	sm := NewSnapshotMeta()
	sm.pendingCatalog.objects[objectio.NewObjectid()] = &objectInfo{}
	for i := 0; i < 512; i++ {
		sm.pendingCatalog.tombstones[objectio.NewObjectid()] = &objectInfo{}
	}
	sm.indexTable(&tableInfo{tid: 1, pk: strings.Repeat("x", 64<<10)})

	// Leave room for the first columns, but not the last catalog block
	// or the table's primary key. Neither failure may publish a file.
	for _, tc := range []struct {
		name string
		save func(string, fileservice.FileService, *mpool.MPool) (uint32, error)
	}{
		{"snapshot", sm.saveMeta},
		{"tables", func(name string, fs fileservice.FileService, mp *mpool.MPool) (uint32, error) {
			return sm.saveTableInfo(name, fs, mp, false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			held, err := mp.Alloc(capacity-(32<<10), true)
			require.NoError(t, err)
			size, err := tc.save(tc.name, fs, mp)
			mp.Free(held)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity), "%v", err)
			require.Zero(t, size)
			require.Zero(t, mp.CurrNB())
			_, err = fs.StatFile(ctx, tc.name)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)

			size, err = tc.save(tc.name, fs, mp)
			require.NoError(t, err)
			require.Positive(t, size)
			require.Zero(t, mp.CurrNB())
		})
	}
}

// Reproduce the ordinary blocks of an earlier snapshot without using the current writer.
func writeSnapshotBatches(name string, fs fileservice.FileService, version uint32, batches ...*containers.Batch) (uint32, error) {
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	writer.SetSchemaVersion(version)
	for _, bat := range batches {
		if _, err := writer.WriteWithoutSeqnum(containers.ToCNBatch(bat)); err != nil {
			return 0, err
		}
	}
	if _, err := writer.WriteEnd(context.Background()); err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	return stats.OriginSize(), nil
}

func TestLegacySnapshotDoesNotCertifyCatalog(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("legacy-snapshot", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	data := containers.BuildBatch(objectInfoSchemaAttr, objectInfoSchemaTypes, containers.Options{Allocator: mp})
	defer data.Close()
	delta := containers.BuildBatch(objectInfoSchemaAttr, objectInfoSchemaTypes, containers.Options{Allocator: mp})
	defer delta.Close()
	_, err = writeSnapshotBatches("legacy.snap", fs, 0, data, delta)
	require.NoError(t, err)
	_, err = NewSnapshotMeta().SaveTableInfo("legacy.acct", fs)
	require.NoError(t, err)
	require.NoError(t, NewSnapshotMeta().ReadMeta(ctx, "legacy.snap", fs))
	recovered, err := LoadScanMeta(ctx, "legacy.snap", "legacy.acct", fs)
	require.NoError(t, err)
	require.Nil(t, recovered)
	// The first implementation persisted pending state in four unversioned blocks.
	_, err = writeSnapshotBatches("prior.snap", fs, 0, data, delta, data, delta)
	require.NoError(t, err)
	recovered, err = LoadScanMeta(ctx, "prior.snap", "legacy.acct", fs)
	require.NoError(t, err)
	require.NotNil(t, recovered)

	// One auxiliary block cannot prove that the tombstone index was saved.
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, "incomplete.snap", fs)
	require.NoError(t, err)
	_, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(data))
	require.NoError(t, err)
	_, _, err = writer.WriteSubBlock(containers.ToCNBatch(delta), objectio.CkpMetaStart)
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)
	_, err = LoadScanMeta(ctx, "incomplete.snap", "legacy.acct", fs)
	require.ErrorContains(t, err, "incomplete pending catalog")

	_, err = writeSnapshotBatches("future.snap", fs, catalogSnapshotVersion+1, data)
	require.NoError(t, err)
	_, err = LoadScanMeta(ctx, "future.snap", "legacy.acct", fs)
	require.ErrorContains(t, err, "unsupported snapshot metadata version")
}

func TestScanMetaCompactLayout(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("compact-snapshot", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	sm := NewSnapshotMeta()
	roundTrip := func(name string, snapBlocks, accountBlocks int) *SnapshotMeta {
		t.Helper()
		snap, acct := name+".snap", name+".acct"
		_, err := sm.SaveMeta(snap, fs)
		require.NoError(t, err)
		_, err = sm.SaveTableInfo(acct, fs)
		require.NoError(t, err)
		for path, count := range map[string]int{snap: snapBlocks, acct: accountBlocks} {
			reader, err := ioutil.NewFileReaderNoCache(fs, path)
			require.NoError(t, err)
			header, err := reader.LoadFileHeader(ctx, mp)
			require.NoError(t, err)
			require.Zero(t, header.SchemaVersion(), path)
			blocks, subs, err := reader.LoadAllBlocksWithSubCount(ctx, mp)
			require.NoError(t, err)
			if path == snap {
				require.NotZero(t, subs, path)
			} else {
				require.Zero(t, subs, path)
			}
			require.Len(t, blocks, count, path)
		}
		loaded, err := LoadScanMeta(ctx, snap, acct, fs)
		require.NoError(t, err)
		require.NotNil(t, loaded)
		return loaded
	}
	empty := roundTrip("empty", 1, 5)
	require.Empty(t, empty.GetAllTableIDs())
	_, err = LoadScanMeta(ctx, "empty.snap", "missing.acct", fs)
	require.Error(t, err)

	// Interior empty blocks must not shift the delete index or special tables.
	ts := types.BuildTS(42, 0)
	sm.aobjDelTsMap[ts] = struct{}{}
	require.Contains(t, roundTrip("deletes", 1, 5).aobjDelTsMap, ts)
	sm.iscp.tid = 1001
	sm.indexTable(&tableInfo{tid: 1001, pk: "iscp"})
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
	sm.iscp.tombstones[id] = &objectInfo{stats: *stats, createAt: ts}
	restored := roundTrip("iscp", 2, 5)
	require.Equal(t, sm.iscp.tid, restored.iscp.tid)
	require.Contains(t, restored.iscp.tombstones, id)
	require.Empty(t, restored.pitr.tombstones)

	segment := objectio.NewSegmentid()
	want := make([]objectio.Location, 0, 2)
	for num := range uint16(2) {
		id := *objectio.BuildObjectName(segment, num).ObjectId()
		stats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
		sm.pendingCatalog.objects[id] = &objectInfo{stats: *stats, createAt: ts}
		want = append(want, stats.ObjectLocation())
	}
	pending := roundTrip("pending", 2, 5)
	require.Equal(t, sm.pendingCatalog.objects, pending.pendingCatalog.objects)
	locations, committed, err := LoadPendingCatalogLocations(ctx, "pending.snap", fs)
	require.NoError(t, err)
	require.True(t, committed)
	require.ElementsMatch(t, want, locations)
	require.NoError(t, pending.ReadMeta(ctx, "empty.snap", fs))
	require.Empty(t, pending.pendingCatalog.objects)

}

func TestCatalogKeyRejectsMalformedTuple(t *testing.T) {
	p := types.NewPacker()
	defer p.Close()
	p.EncodeUint32(7)
	p.EncodeStringType([]byte("db"))
	_, err := decodeCatalogKey(p.GetBuf())
	require.Error(t, err)
	p.EncodeUint64(100)
	_, err = decodeCatalogKey(p.GetBuf())
	require.Error(t, err)
}

func TestCatalogRowKeyMatchesStoredTuple(t *testing.T) {
	packer := types.NewPacker()
	defer packer.Close()
	const account = uint32(4294967295)
	for _, tc := range []struct {
		database, name, stored string
		packed                 bool
	}{
		{"db", "table", "table", false},
		{"中文,库", "a\x00b", "a\x00b", true},
		{"db", "renamed", "original", false},
		{"db", "renamed", "old,name", true},
		{"db", strings.Repeat("表", 128), strings.Repeat("表", 128), false},
	} {
		packer.Reset()
		packer.EncodeUint32(account)
		packer.EncodeStringType([]byte(tc.database))
		packer.EncodeStringType([]byte(tc.stored))
		raw := packer.Bytes()
		want := "(4294967295," + tc.database + "," + tc.stored + ")"
		if tc.packed {
			want = string(raw)
		}
		got, err := catalogRowKey(packer, raw, account, []byte(tc.database), []byte(tc.name))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err := catalogRowKey(packer, []byte{0xff}, account, []byte("db"), []byte("table"))
	require.Error(t, err)
}

func TestCatalogSizeHint(t *testing.T) {
	var baseline specialTableInfo
	baseline.init()
	add := func(index objectIndex, rows uint32, retired bool) {
		info := &objectInfo{}
		require.NoError(t, objectio.SetObjectStatsBlkCnt(&info.stats, 1))
		require.NoError(t, objectio.SetObjectStatsRowCnt(&info.stats, rows))
		if retired {
			info.deleteAt = types.BuildTS(10, 0)
		}
		index[objectio.NewObjectid()] = info
	}
	add(baseline.objects, 120, false)
	add(baseline.objects, 500, true)
	add(baseline.objects, ^uint32(0), false)
	add(baseline.tombstones, 20, false)
	add(baseline.tombstones, 100, true)
	require.Equal(t, 100, baseline.catalogSizeHint())
	add(baseline.tombstones, 200, false)
	require.Zero(t, baseline.catalogSizeHint())
}

func TestSnapshotMetaCatalogSpansCheckpoints(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	packer := types.NewPacker()
	defer packer.Close()
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	writeMVCC := func(b *batch.Batch, tombstone bool, commits []int64, aborted []bool) objectio.ObjectStats {
		t.Helper()
		defer b.Clean(mp)
		seq := make([]uint16, len(b.Vecs))
		for i := range seq {
			seq[i] = uint16(i)
		}
		commit := vector.NewVec(objectio.TSType)
		b.Vecs = append(b.Vecs, commit)
		for _, n := range commits {
			require.NoError(t, vector.AppendFixed(commit, ts(n), false, mp))
		}
		seq = append(seq, objectio.SEQNUM_COMMITTS)
		if aborted != nil {
			flags := vector.NewVec(types.T_bool.ToType())
			b.Vecs = append(b.Vecs, flags)
			seq = append(seq, objectio.SEQNUM_ABORT)
			for _, v := range aborted {
				require.NoError(t, vector.AppendFixed(flags, v, false, mp))
			}
		}
		writer := ioutil.ConstructWriter(0, seq, -1, false, tombstone, fs)
		writer.SetAppendable()
		_, err := writer.WriteBatch(b)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		return writer.GetObjectStats(objectio.WithAppendable())
	}
	write := func(b *batch.Batch, tombstone bool, commits ...int64) objectio.ObjectStats {
		return writeMVCC(b, tombstone, commits, nil)
	}
	row := func(id uint64) *batch.Batch {
		b, err := catalog.GenCreateTableTuple(catalog.Table{
			TableId: id, DatabaseId: 50, DatabaseName: "db", TableName: "t",
		}, mp, packer)
		require.NoError(t, err)
		return b
	}
	makeTombstones := func(rows ...*batch.Batch) *batch.Batch {
		b := batch.NewWithSize(2)
		b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
		b.Vecs[1] = vector.NewVec(catalog.MoTablesTypes[catalog.MO_TABLES_CPKEY_IDX])
		for _, r := range rows {
			require.NoError(t, vector.AppendFixed(b.Vecs[0], types.Rowid{}, false, mp))
			require.NoError(t, vector.AppendBytes(b.Vecs[1], r.Vecs[catalog.MO_TABLES_CPKEY_IDX].GetBytesAt(0), false, mp))
		}
		b.SetRowCount(len(rows))
		return b
	}
	data := row(100)
	next := row(101)
	_, err := data.AppendWithCopy(ctx, mp, next)
	require.NoError(t, err)
	next.Clean(mp)
	tomb := makeTombstones(data)
	carrier := &catalogCheckpointReader{t: t, data: write(data, false, 11, 20), tombstone: write(tomb, true, 20)}
	apply := func(sm *SnapshotMeta, from, to int64, reader ckpDataReader) error {
		t.Helper()
		return sm.Update(ctx, fs, &CKPReader{mp: mp, ckpDataReader: reader}, ts(from), ts(to), "catalog-span")
	}
	applyWindow := func(sm *SnapshotMeta, from, to int64, reader ckpDataReader) error {
		t.Helper()
		return sm.ApplyScan(false, func(next *SnapshotMeta) error {
			return apply(next, from, to, reader)
		})
	}

	t.Run("aborted replacement leaves the original owner live", func(t *testing.T) {
		first, second := row(100), row(101)
		defer second.Clean(mp)
		_, err := first.AppendWithCopy(ctx, mp, second)
		require.NoError(t, err)
		drop := makeTombstones(first)
		sm := NewSnapshotMeta()
		require.NoError(t, applyWindow(sm, 1, 20, &catalogCheckpointReader{
			t: t, data: writeMVCC(first, false, []int64{11, 20}, []bool{false, true}),
			tombstone: writeMVCC(drop, true, []int64{20}, []bool{true}),
		}))
		require.Equal(t, map[uint64]bool{100: true}, sm.GetAllTableIDs())
		retired, found := sm.GetTableDropAt(100)
		require.True(t, found)
		require.True(t, retired.IsEmpty())
	})

	t.Run("database and table boundaries survive restart", func(t *testing.T) {
		// Both names used to print as (7,a,b,c). Only the first is dropped,
		// and its tombstone commits after the checkpoint.
		first, err := catalog.GenCreateTableTuple(catalog.Table{
			AccountId: 7, DatabaseId: 50, TableId: 100, DatabaseName: "a,b", TableName: "c",
		}, mp, packer)
		require.NoError(t, err)
		second, err := catalog.GenCreateTableTuple(catalog.Table{
			AccountId: 7, DatabaseId: 51, TableId: 101, DatabaseName: "a", TableName: "b,c",
		}, mp, packer)
		require.NoError(t, err)
		defer second.Clean(mp)
		_, err = first.AppendWithCopy(ctx, mp, second)
		require.NoError(t, err)
		drops := makeTombstones(first)
		r := &catalogCheckpointReader{t: t, data: write(first, false, 10, 20), tombstone: write(drops, true, 40)}
		m := NewSnapshotMeta()
		require.NoError(t, applyWindow(m, 1, 30, r))
		_, err = m.SaveTableInfo("names.acct", fs)
		require.NoError(t, err)
		_, err = m.SaveMeta("names.snap", fs)
		require.NoError(t, err)
		m, err = LoadScanMeta(ctx, "names.snap", "names.acct", fs)
		require.NoError(t, err)
		require.NotNil(t, m)

		bound := ts(30)
		policy := NewPitrInfo()
		policy.database[50] = []types.TS{bound}
		require.NoError(t, m.MergeTableInfo(NewSnapshotInfo(), policy))
		checkDrop := func(id uint64, want types.TS) {
			t.Helper()
			got, ok := m.GetTableDropAt(id)
			require.True(t, ok, "missing table %d", id)
			require.Equal(t, want, got, "table %d", id)
		}
		checkDrop(100, types.TS{})
		checkDrop(101, types.TS{})
		_, bounds := m.AccountToTableSnapshots(NewSnapshotInfo(), policy)
		require.Equal(t, &bound, bounds[100])

		require.NoError(t, applyWindow(m, 31, 40, &catalogCheckpointReader{t: t}))
		checkDrop(100, ts(40))
		checkDrop(101, types.TS{})
	})

	// Keep active appendable objects after their current rows are consumed.
	// They can receive more rows before the next object event, which may be retirement.
	active := NewSnapshotMeta()
	activeData := row(100)
	activeTombstone := makeTombstones(activeData)
	activeDataStats := write(activeData, false, 11)
	activeTombstoneStats := write(activeTombstone, true, 20)
	require.NoError(t, applyWindow(active, 1, 10, &catalogCheckpointReader{
		t: t, data: activeDataStats, tombstone: activeTombstoneStats,
	}))
	require.NoError(t, applyWindow(active, 11, 20, &catalogCheckpointReader{t: t}))
	require.NotEmpty(t, active.pendingCatalog.objects)
	require.NotEmpty(t, active.pendingCatalog.tombstones)
	_, err = active.SaveMeta("active-catalog", fs)
	require.NoError(t, err)
	restoredActive := NewSnapshotMeta()
	require.NoError(t, restoredActive.ReadMeta(ctx, "active-catalog", fs))
	require.Equal(t, active.pendingCatalog, restoredActive.pendingCatalog)
	active = restoredActive
	require.NoError(t, applyWindow(active, 21, 30, &catalogCheckpointReader{t: t}))
	require.NotEmpty(t, active.pendingCatalog.objects)
	require.NotEmpty(t, active.pendingCatalog.tombstones)
	updatedDataStats := activeDataStats
	updatedTombstoneStats := activeTombstoneStats
	require.NoError(t, objectio.SetObjectStatsRowCnt(&updatedDataStats, activeDataStats.Rows()+1))
	require.NoError(t, objectio.SetObjectStatsRowCnt(&updatedTombstoneStats, activeTombstoneStats.Rows()+1))
	require.NoError(t, applyWindow(active, 21, 30, &catalogCheckpointReader{
		t: t, data: updatedDataStats, tombstone: updatedTombstoneStats,
	}))
	require.Equal(t, updatedDataStats.Rows(), active.pendingCatalog.objects[*activeDataStats.ObjectName().ObjectId()].stats.Rows())
	require.Equal(t, updatedTombstoneStats.Rows(), active.pendingCatalog.tombstones[*activeTombstoneStats.ObjectName().ObjectId()].stats.Rows())
	require.NoError(t, applyWindow(active, 31, 40, &catalogCheckpointReader{
		t: t, data: updatedDataStats, tombstone: updatedTombstoneStats, drop: ts(40),
	}))
	require.Empty(t, active.pendingCatalog.objects)
	require.Empty(t, active.pendingCatalog.tombstones)

	// Replay selects the newest snapshot. Retiring the last pending object
	// must leave a durable snapshot that supersedes the earlier references.
	size, err := active.SaveMeta("retired-catalog", fs)
	require.NoError(t, err)
	require.NotZero(t, size)
	retired := NewSnapshotMeta()
	require.NoError(t, retired.ReadMeta(ctx, "retired-catalog", fs))
	require.Empty(t, retired.pendingCatalog.objects)
	require.Empty(t, retired.pendingCatalog.tombstones)

	// Change only the checkpoint boundaries. Keep the physical blocks and policy identical.
	p := NewPitrInfo()
	p.database[50] = []types.TS{ts(12)}
	testProtection := func(m *SnapshotMeta, phase string) bool {
		drop, found := m.GetTableDropAt(100)
		snaps, bounds := m.AccountToTableSnapshots(NewSnapshotInfo(), p)
		created, deleted := ts(13), ts(20)
		pinned := ObjectIsSnapshotRefers(&carrier.data, bounds[100], &created, &deleted, snaps[100])
		t.Logf("%s ids=%v oldFound=%t oldDrop=%s policy=%v bound=%v pinned=%t", phase, m.GetAllTableIDs(), found, drop.ToString(), p.database[50], bounds[100], pinned)
		return found && drop.EQ(&deleted) && pinned
	}

	mono := NewSnapshotMeta()
	require.NoError(t, applyWindow(mono, 1, 20, carrier))
	require.True(t, testProtection(mono, "control [1,20]"))

	split := NewSnapshotMeta()
	require.NoError(t, applyWindow(split, 1, 10, carrier))
	require.Empty(t, split.GetAllTableIDs())

	// Either kind of catalog object can be the only pending reference.
	for _, tc := range []struct {
		name     string
		keepData bool
	}{
		{name: "pending-data-only", keepData: true},
		{name: "pending-tombstone-only"},
	} {
		pending := NewSnapshotMeta()
		require.NoError(t, applyWindow(pending, 1, 10, carrier))
		if tc.keepData {
			clear(pending.pendingCatalog.tombstones)
		} else {
			clear(pending.pendingCatalog.objects)
		}
		_, err := pending.SaveMeta(tc.name, fs)
		require.NoError(t, err)
		reloaded := NewSnapshotMeta()
		require.NoError(t, reloaded.ReadMeta(ctx, tc.name, fs))
		require.Equal(t, pending.pendingCatalog, reloaded.pendingCatalog)
	}

	require.NotEmpty(t, split.pendingCatalog.objects)
	require.NotEmpty(t, split.pendingCatalog.tombstones)
	_, err = split.SaveMeta("pending-catalog", fs)
	require.NoError(t, err)
	replay := NewSnapshotMeta()
	require.NoError(t, replay.ReadMeta(ctx, "pending-catalog", fs))
	require.Equal(t, split.pendingCatalog, replay.pendingCatalog)

	// A failed scan after processing the rows must publish no partial state.
	failure := errors.New("snapshot metadata write failed")
	err = replay.ApplyScan(false, func(next *SnapshotMeta) error {
		require.NoError(t, apply(next, 11, 20, &catalogCheckpointReader{t: t}))
		return failure
	})
	require.ErrorIs(t, err, failure)
	require.Empty(t, replay.GetAllTableIDs())
	require.Equal(t, split.pendingCatalog, replay.pendingCatalog)

	require.NoError(t, applyWindow(replay, 11, 20, &catalogCheckpointReader{t: t}))
	mid := testProtection(replay, "replay and retry [11,20]")
	carrier.drop = ts(30)
	require.NoError(t, applyWindow(replay, 21, 30, carrier))
	end := testProtection(replay, "split [21,30]")
	require.True(t, mid && end, "every historical generation covered by PITR must remain protected")
	require.Empty(t, replay.pendingCatalog.objects)
	require.Empty(t, replay.pendingCatalog.tombstones)

	// Once the one-hour PITR expires, the old generation can be collected.
	require.NoError(t, replay.MergeTableInfo(NewSnapshotInfo(), p))
	require.True(t, replay.GetAllTableIDs()[100])
	require.NoError(t, replay.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
	require.Equal(t, map[uint64]bool{101: true}, replay.GetAllTableIDs())
}

func TestSnapshotMetaRebuildInterleavedTables(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := containers.BuildBatch(objectInfoSchemaAttr, objectInfoSchemaTypes, containers.Options{Allocator: mp})
	meta := NewSnapshotMeta()
	meta.pitr.tid, meta.iscp.tid = 1001, 1002
	segment := objectio.NewSegmentid()
	// File numbers identify distinct objects even within a single segment.
	// Each table reappears after another table interrupts its run.
	for num, tid := range []uint64{1001, 1001, 1002, 1003, 1004, 1003, 1002, 1001} {
		id := *objectio.BuildObjectName(segment, uint16(num)).ObjectId()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		info := &objectInfo{stats: *stats, createAt: types.BuildTS(int64(num+1), 0)}
		require.NoError(t, appendSnapshotObjects(b, tid, objectIndex{id: info}, mp))
	}
	for range 2 {
		meta.Rebuild(b, &meta.objects, &meta.pitr.objects, &meta.iscp.objects)
		require.Len(t, meta.pitr.objects, 3)
		require.Len(t, meta.iscp.objects, 2)
		require.Len(t, meta.objects[1003], 2)
		require.Len(t, meta.objects[1004], 1)
		require.Len(t, meta.snapshotTableIDs, 2)
	}
	id := *objectio.BuildObjectName(segment, 1).ObjectId()
	require.Equal(t, types.BuildTS(2, 0), meta.pitr.objects[id].createAt)
	b.Close()
	// Restored statistics must survive release of the source vectors.
	require.Equal(t, id, *meta.pitr.objects[id].stats.ObjectName().ObjectId())
}

func TestAccountTableContinuationPages(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("account-pages", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	sm := NewSnapshotMeta()
	for id := 1; id <= 2*tablePageRows; id++ {
		row := &tableInfo{tid: uint64(id), pk: strconv.Itoa(id)}
		if id%2 == 0 {
			row.deleteAt = types.BuildTS(42, 0)
		}
		sm.indexTable(row)
		if id != tablePageRows && id != tablePageRows+1 && id != 2*tablePageRows {
			continue
		}
		if id == 2*tablePageRows {
			sm.snapshotTableIDs[1] = struct{}{}
			sm.pitr.tid = 3
			sm.iscp.tid = 5
		}
		for _, paged := range []bool{false, true} {
			name := strconv.Itoa(id) + "-" + strconv.FormatBool(paged) + ".acct"
			save := sm.SaveTableInfo
			if paged {
				save = sm.SavePagedTableInfo
			}
			_, err := save(name, fs)
			require.NoError(t, err)
			reader, err := ioutil.NewFileReaderNoCache(fs, name)
			require.NoError(t, err)
			blocks, err := reader.LoadAllBlocks(ctx, mp)
			require.NoError(t, err)
			want := []int{id, 0, 0, 0, 0}
			if id == 2*tablePageRows {
				want[1], want[3], want[4] = 1, 1, 1
			}
			if paged && id > tablePageRows {
				want[0] = tablePageRows
				want = append(want, id-tablePageRows)
			}
			require.Len(t, blocks, len(want), name)
			for i, block := range blocks {
				require.Equal(t, want[i], int(block.GetRows()), "%s block %d", name, i)
				cols := len(tableInfoSchemaTypes)
				if i == int(AObjectDelIdx) {
					cols = len(aObjectDelSchemaTypes)
				}
				require.Equal(t, cols, int(block.GetColumnCount()))
			}
			restored := NewSnapshotMeta()
			require.NoError(t, restored.ReadTableInfo(ctx, name, fs))
			require.Len(t, restored.tableIDIndex, id)
			for tid, want := range sm.tableIDIndex {
				if got := restored.tableIDIndex[tid]; got == nil || *got != *want {
					t.Fatalf("table %d changed after restoring %s", tid, name)
				}
			}

			require.Equal(t, sm.snapshotTableIDs, restored.snapshotTableIDs)
			require.Equal(t, sm.pitr.tid, restored.pitr.tid)
			require.Equal(t, sm.iscp.tid, restored.iscp.tid)
		}
	}
}

func TestSnapshotMetaStagedCatalog(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("staged", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	sm := NewSnapshotMeta()
	for i := 1; i <= 2*tablePageRows+1; i++ {
		sm.bindTable(&tableInfo{tid: uint64(i), accountID: 1, pk: strconv.Itoa(i), createAt: ts(1)}, ts(1))
	}
	sm.pitr.tid = 12
	sm.iscp.tid = 13
	sm.snapshotTableIDs[14] = struct{}{}
	sm.aobjDelTsMap[ts(3)] = struct{}{}
	original := sm.lookupTable(1)
	untouched := sm.lookupTable(11)
	change := func(next *SnapshotMeta) error {
		// Reversed input order, same-commit rename, then reuse and a stale
		// physical delete. Only the two changed IDs should be staged.
		next.replayCatalog([]*tableInfo{
			{tid: 90000, accountID: 1, pk: "1", createAt: ts(6)},
			{tid: 1, accountID: 1, pk: "renamed", createAt: ts(5)},
		}, []tombstone{{pk: "1", ts: ts(7), targetID: 1}, {pk: "1", ts: ts(5)}})
		require.Len(t, next.tableIDIndex, 2)
		require.Same(t, original, sm.lookupTable(1))
		require.Equal(t, uint64(1), sm.owner("1"))
		next.replayCatalog(nil, []tombstone{{pk: "renamed", ts: ts(8)}})
		require.Zero(t, next.owner("renamed"))
		require.Equal(t, uint64(90000), next.owner("1"))
		return nil
	}
	failure := errors.New("window not durable")
	require.ErrorIs(t, sm.ApplyScan(false, func(next *SnapshotMeta) error {
		require.NoError(t, change(next))
		return failure
	}), failure)
	require.Same(t, original, sm.lookupTable(1))
	require.True(t, original.deleteAt.IsEmpty())
	require.Nil(t, sm.lookupTable(90000))
	require.NoError(t, sm.ApplyScan(false, func(next *SnapshotMeta) error {
		require.NoError(t, change(next))
		_, err := next.SavePagedTableInfo("staged.acct", fs)
		return err
	}))
	require.Same(t, untouched, sm.lookupTable(11))
	loaded := NewSnapshotMeta()
	require.NoError(t, loaded.ReadTableInfo(ctx, "staged.acct", fs))
	require.Len(t, loaded.tableIDIndex, 2*tablePageRows+2)
	require.Equal(t, sm.liveNames, loaded.liveNames)
	require.Equal(t, sm.tableIDIndex, loaded.tableIDIndex)
	require.Equal(t, ts(1), loaded.lookupTable(1).createAt)
	require.Equal(t, ts(8), loaded.lookupTable(1).deleteAt)
	require.Equal(t, sm.pitr.tid, loaded.pitr.tid)
	require.Equal(t, sm.iscp.tid, loaded.iscp.tid)
	require.Equal(t, sm.snapshotTableIDs, loaded.snapshotTableIDs)
	require.Equal(t, sm.aobjDelTsMap, loaded.aobjDelTsMap)

	// The 4.2.9 reader rejects every block after the four special indexes.
	exported, err := fileservice.NewMemoryFS("exported", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer exported.Close(ctx)
	require.NoError(t, ExportLegacyTableInfo(ctx, fs, exported, "staged.acct"))
	reader, err := ioutil.NewFileReaderNoCache(exported, "staged.acct")
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	blocks, err := reader.LoadAllBlocks(ctx, mp)
	require.NoError(t, err)
	require.Len(t, blocks, 5)
	require.Equal(t, len(sm.tableIDIndex), int(blocks[0].GetRows()))
	legacy := NewSnapshotMeta()
	require.NoError(t, legacy.ReadTableInfo(ctx, "staged.acct", exported))
	require.Equal(t, sm.tableIDIndex, legacy.tableIDIndex)
	require.Equal(t, sm.liveNames, legacy.liveNames)
	require.Equal(t, sm.snapshotTableIDs, legacy.snapshotTableIDs)
	require.Equal(t, sm.aobjDelTsMap, legacy.aobjDelTsMap)
	require.Equal(t, sm.pitr.tid, legacy.pitr.tid)
	require.Equal(t, sm.iscp.tid, legacy.iscp.tid)
}

// Separate the cost of changing one binding from writing a full durable catalog.
func BenchmarkSnapshotCatalogScan(b *testing.B) {
	for _, n := range []int{10_000, 100_000, 1_000_000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			ctx := b.Context()
			fs, err := fileservice.NewMemoryFS("catalog", fileservice.DisabledCacheConfig, nil)
			require.NoError(b, err)
			defer fs.Close(ctx)
			sm := NewSnapshotMeta()
			created := types.BuildTS(1, 0)
			for id := 1; id <= n; id++ {
				sm.bindTable(&tableInfo{tid: uint64(id), accountID: 1, dbID: 8, pk: "(1,db,table" + strconv.Itoa(id) + ")", createAt: created}, created)
			}
			b.Run("alter", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					at := types.BuildTS(int64(i+2), 0)
					err := sm.ApplyScan(false, func(next *SnapshotMeta) error {
						row := &tableInfo{tid: 1, accountID: 1, dbID: 8, pk: "(1,db,table1)", createAt: at}
						next.replayCatalog([]*tableInfo{row}, []tombstone{{pk: row.pk, ts: at}})
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("save", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					err := sm.ApplyScan(false, func(next *SnapshotMeta) error {
						_, err := next.SaveTableInfo("catalog.acct", fs)
						return err
					})
					if err != nil {
						b.Fatal(err)
					}
					if err := fs.Delete(ctx, "catalog.acct"); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
