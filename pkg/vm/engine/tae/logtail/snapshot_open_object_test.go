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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
)

// moTablesRow is a create or a drop of the table with this ID at this time.
type moTablesRow struct {
	tid     uint64
	ts      int64
	name    string
	logical uint64
	extra   *api.SchemaExtra
}

// moTablesObject is an appendable object of mo_tables.
type moTablesObject struct {
	kind         int8
	stats        objectio.ObjectStats
	create, drop int64
}

type moTablesTest struct {
	t    *testing.T
	fs   fileservice.FileService
	mp   *mpool.MPool
	sm   *SnapshotMeta
	rows map[uint64]types.Rowid
}

func (m *moTablesTest) object(kind int8, create, drop int64, rows ...moTablesRow) moTablesObject {
	typs := []types.Type{objectio.RowidType, types.T_varchar.ToType()}
	if kind == ckputil.ObjectType_Data {
		typs = catalog.MoTablesTypes
	}
	seqnums := make([]uint16, len(typs), len(typs)+1)
	for i := range seqnums {
		seqnums[i] = uint16(i)
	}
	bat := batch.NewWithSize(len(typs) + 1)
	defer bat.Clean(m.mp)
	for i, typ := range append(append([]types.Type{}, typs...), objectio.TSType) {
		bat.Vecs[i] = vector.NewVec(typ)
	}
	packer := types.NewPacker()
	defer packer.Close()
	for _, row := range rows {
		packer.Reset()
		packer.EncodeUint32(1)
		packer.EncodeStringType([]byte("db"))
		packer.EncodeStringType([]byte(row.name))
		for i := range typs {
			var value any
			switch {
			case kind == ckputil.ObjectType_Tombstone && i == 0:
				value = m.rows[row.tid]
			case kind == ckputil.ObjectType_Tombstone, i == catalog.MO_TABLES_CPKEY_IDX:
				value = packer.Bytes()
			case i == catalog.MO_TABLES_REL_ID_IDX:
				value = row.tid
			case i == catalog.MO_TABLES_REL_NAME_IDX:
				value = []byte(row.name)
			case i == catalog.MO_TABLES_RELDATABASE_IDX:
				value = []byte("db")
			case i == catalog.MO_TABLES_RELDATABASE_ID_IDX:
				value = uint64(100)
			case i == catalog.MO_TABLES_EXTRA_INFO_IDX && row.extra != nil:
				extra, err := row.extra.Marshal()
				require.NoError(m.t, err)
				value = extra
			case i == catalog.MO_TABLES_LOGICAL_ID_IDX && row.logical != 0:
				value = row.logical
			case i == catalog.MO_TABLES_ACCOUNT_ID_IDX:
				value = uint32(1)
			}
			require.NoError(m.t, vector.AppendAny(bat.Vecs[i], value, value == nil, m.mp))
		}
		require.NoError(m.t, vector.AppendFixed(bat.Vecs[len(typs)], types.BuildTS(row.ts, 0), false, m.mp))
	}
	bat.SetRowCount(len(rows))
	writer := ioutil.ConstructWriter(
		0, append(seqnums, objectio.SEQNUM_COMMITTS), -1, false, kind == ckputil.ObjectType_Tombstone, m.fs)
	writer.SetAppendable()
	_, err := writer.WriteBatch(bat)
	require.NoError(m.t, err)
	_, _, err = writer.Sync(m.t.Context())
	require.NoError(m.t, err)
	stats := writer.GetObjectStats(objectio.WithAppendable())
	if kind == ckputil.ObjectType_Data {
		block := stats.ConstructBlockId(0)
		for i, row := range rows {
			m.rows[row.tid] = types.NewRowid(&block, uint32(i))
		}
	}
	return moTablesObject{kind: kind, stats: stats, create: create, drop: drop}
}

func (m *moTablesTest) scan(start, end int64, objects ...moTablesObject) objectio.Location {
	m.t.Helper()
	loc, err := m.tryScan(start, end, objects...)
	require.NoError(m.t, err)
	return loc
}

// A checkpoint lists objects only on creation or retirement.
func (m *moTablesTest) tryScan(start, end int64, objects ...moTablesObject) (objectio.Location, error) {
	m.t.Helper()
	ctx := m.t.Context()
	location := m.checkpoint(start, end, objects...)
	reader := NewCKPReader(CheckpointCurrentVersion, location, m.mp, m.fs)
	require.NoError(m.t, reader.ReadMeta(ctx))
	return location, m.sm.ApplyScan(false, func(next *SnapshotMeta) error {
		return next.Update(ctx, m.fs, reader, types.BuildTS(start, 0), types.BuildTS(end, 0), "open-object")
	})
}

func (m *moTablesTest) checkpoint(start, end int64, objects ...moTablesObject) objectio.Location {
	m.t.Helper()
	ctx := m.t.Context()
	bat := ckputil.NewObjectListBatch()
	defer bat.Clean(m.mp)
	packer := types.NewPacker()
	defer packer.Close()
	add := func(object moTablesObject, drop types.TS) {
		packer.Reset()
		ckputil.EncodeCluser(packer, catalog.MO_TABLES_ID, object.kind, object.stats.ObjectName().ObjectId(), !drop.IsEmpty())
		for i, value := range []any{uint32(0), uint64(catalog.MO_CATALOG_ID), uint64(catalog.MO_TABLES_ID), object.kind,
			object.stats[:], types.BuildTS(object.create, 0), drop, packer.Bytes()} {
			require.NoError(m.t, vector.AppendAny(bat.Vecs[i], value, false, m.mp))
		}
		bat.SetRowCount(bat.Vecs[0].Length())
	}
	for _, object := range objects {
		if object.create >= start && object.create <= end {
			add(object, types.TS{})
		}
		if object.drop >= start && object.drop <= end {
			add(object, types.BuildTS(object.drop, 0))
		}
	}
	sinker := ckputil.NewDataSinker(m.mp, m.fs)
	defer sinker.Close()
	require.NoError(m.t, sinker.Write(ctx, bat))
	location, _, err := NewCheckpointDataWithSinker(sinker, m.mp).Sync(ctx, m.fs)
	require.NoError(m.t, err)
	return location
}

// protected tells if GC keeps the files of the table for a snapshot of its account.
func (m *moTablesTest) protected(tid uint64, snapshot int64) bool {
	snapshots := NewSnapshotInfo()
	snapshots.account[1] = []types.TS{types.BuildTS(snapshot, 0)}
	require.NoError(m.t, m.sm.MergeTableInfo(snapshots, NewPitrInfo()))
	tables, _ := m.sm.AccountToTableSnapshots(snapshots, NewPitrInfo())
	return len(tables[tid]) > 0
}

func newMoTablesTest(t *testing.T) *moTablesTest {
	fs, err := fileservice.NewMemoryFS("mo-tables", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	return &moTablesTest{t: t, fs: fs, mp: common.DebugAllocator, sm: NewSnapshotMeta(), rows: make(map[uint64]types.Rowid)}
}

type objectReadCounter struct {
	fileservice.FileService
	name  string
	reads int
}

func (fs *objectReadCounter) Read(ctx context.Context, v *fileservice.IOVector) error {
	if v.FilePath == fs.name {
		fs.reads++
	}
	return fs.FileService.Read(ctx, v)
}

func TestCatalogRejectsInvalidBlockCount(t *testing.T) {
	m := newMoTablesTest(t)
	data := m.object(ckputil.ObjectType_Data, 5, 25, moTablesRow{tid: 1001, ts: 5, name: "t"})
	tomb := m.object(ckputil.ObjectType_Tombstone, 7, 25, moTablesRow{tid: 1001, ts: 7, name: "t"})
	for i := range 2 {
		objects := []moTablesObject{data, tomb}
		require.NoError(t, objectio.SetObjectStatsBlkCnt(&objects[i].stats, 2))
		_, err := m.tryScan(1, 10, objects...)
		require.ErrorContains(t, err, "expected one appendable mo_tables block")
		require.Empty(t, m.sm.tableIDIndex)
	}
	m.scan(1, 10, data, tomb)
	require.Equal(t, types.BuildTS(7, 0), m.sm.tableIDIndex[1001].deleteAt)
}

// The objects of mo_tables are flushed late: they are open for the whole second
// checkpoint, so only the first and the third have them. GC must know in time which
// tables were created and dropped. Otherwise it deletes files of a table that a
// snapshot has.
func TestTablesOfObjectOpenForWholeCheckpoint(t *testing.T) {
	m := newMoTablesTest(t)
	objects := []moTablesObject{
		m.object(ckputil.ObjectType_Data, 5, 25,
			moTablesRow{tid: 1001, ts: 5, name: "t1001"}, moTablesRow{tid: 1002, ts: 13, name: "t1002"}, moTablesRow{tid: 1003, ts: 14, name: "t1003"}, moTablesRow{tid: 1004, ts: 24, name: "t1004"}),
		m.object(ckputil.ObjectType_Tombstone, 8, 25,
			moTablesRow{tid: 1009, ts: 8, name: "t1009"}, moTablesRow{tid: 1004, ts: 25, name: "t1004"}, moTablesRow{tid: 1001, ts: 18, name: "t1001"}, moTablesRow{tid: 1002, ts: 17, name: "t1002"}),
	}
	dropAt := func(tid uint64) types.TS {
		require.Contains(t, m.sm.tableIDIndex, tid)
		return m.sm.tableIDIndex[tid].deleteAt
	}
	data := &objectReadCounter{FileService: m.fs, name: objects[0].stats.ObjectName().String()}
	tomb := &objectReadCounter{FileService: data, name: objects[1].stats.ObjectName().String()}
	m.fs = tomb
	m.scan(1, 10, objects...)
	require.Positive(t, data.reads)
	require.Positive(t, tomb.reads)
	data.reads, tomb.reads = 0, 0
	// The later drops do not count yet: a snapshot of that time is not known.
	require.Equal(t, types.TS{}, dropAt(1001))
	require.True(t, m.protected(1001, 9))

	m.scan(11, 20, objects...)
	require.Zero(t, data.reads)
	require.Zero(t, tomb.reads)
	require.Equal(t, types.BuildTS(18, 0), dropAt(1001))
	require.Equal(t, types.BuildTS(17, 0), dropAt(1002))
	require.Equal(t, types.TS{}, dropAt(1003))
	require.True(t, m.protected(1001, 15))
	require.True(t, m.protected(1002, 15))
	require.True(t, m.protected(1003, 15))
	// After the snapshot is dropped, only the live tables are left.
	require.False(t, m.protected(1002, 19))
	require.NotContains(t, m.sm.tableIDIndex, uint64(1001))
	require.NotContains(t, m.sm.tableIDIndex, uint64(1002))

	// The objects are in the third checkpoint, but no row counts twice.
	m.scan(21, 30, objects...)
	require.Zero(t, data.reads)
	require.Zero(t, tomb.reads)
	require.NotContains(t, m.sm.tableIDIndex, uint64(1001))
	require.NotContains(t, m.sm.tableIDIndex, uint64(1002))
	require.Equal(t, types.TS{}, dropAt(1003))
	// A tombstone at the time an object is dropped was only moved by the flush.
	require.Equal(t, types.TS{}, dropAt(1004))
	require.Empty(t, m.sm.pendingCatalog.objects)
	require.Empty(t, m.sm.pendingCatalog.tombstones)
}

func (m *moTablesTest) restart() {
	m.t.Helper()
	_, err := m.sm.SaveTableInfo("gc/window.acct", m.fs)
	require.NoError(m.t, err)
	_, err = m.sm.SaveMeta("gc/window.snap", m.fs)
	require.NoError(m.t, err)
	m.sm = NewSnapshotMeta()
	require.NoError(m.t, m.sm.ReadTableInfo(m.t.Context(), "gc/window.acct", m.fs))
	require.NoError(m.t, m.sm.ReadMeta(m.t.Context(), "gc/window.snap", m.fs))
}

func TestTablesOfOpenObjectAfterRestart(t *testing.T) {
	m := newMoTablesTest(t)
	objects := []moTablesObject{
		m.object(ckputil.ObjectType_Data, 5, 25,
			moTablesRow{tid: 1001, ts: 5, name: "t1001"}, moTablesRow{tid: 1002, ts: 13, name: "t1002"}, moTablesRow{tid: 1003, ts: 24, name: "t1003"}),
		m.object(ckputil.ObjectType_Tombstone, 8, 25,
			moTablesRow{tid: 1009, ts: 8, name: "t1009"}, moTablesRow{tid: 1002, ts: 17, name: "t1002"}),
	}
	m.scan(1, 10, objects...)
	m.restart()
	m.scan(11, 20, objects...)
	require.True(t, m.protected(1002, 15))
	m.scan(21, 30, objects...)
	require.True(t, m.protected(1001, 26))
	require.False(t, m.protected(1002, 26))
	require.True(t, m.protected(1003, 26))
}

func TestOpenObjectReusedNameAfterRestart(t *testing.T) {
	m := newMoTablesTest(t)
	// The second CREATE is in the same physical object, but the DROP
	// of the first owner will only appear in the next checkpoint.
	data := m.object(ckputil.ObjectType_Data, 5, 25,
		moTablesRow{tid: 1001, ts: 5, name: "t"}, moTablesRow{tid: 1002, ts: 13, name: "t"})
	drop := m.object(ckputil.ObjectType_Tombstone, 12, 27, moTablesRow{tid: 1001, ts: 12, name: "t"})
	m.scan(1, 10, data, drop)
	require.True(t, m.protected(1001, 9))
	require.NotContains(t, m.sm.tableIDIndex, uint64(1002))
	m.restart()
	require.NotContains(t, m.sm.tableIDIndex, uint64(1002))
	m.scan(11, 20, data, drop)
	require.True(t, m.protected(1001, 9))
	require.True(t, m.protected(1002, 15))
	require.False(t, m.protected(1001, 15))
}

// The original physical row for 1000 is gone before the policy is created.
// A replacement, its partition and its local index still belong to 1000.
func TestTableRetentionAfterReplacement(t *testing.T) {
	m := newMoTablesTest(t)
	ctx := t.Context()
	rows := m.object(ckputil.ObjectType_Data, 5, 30,
		moTablesRow{tid: 1001, ts: 5, name: "t1001", logical: 1000},
		moTablesRow{tid: 1002, ts: 5, name: "t1002", extra: &api.SchemaExtra{FeatureFlag: features.Partition, ParentTableID: 1001}},
		moTablesRow{tid: 1003, ts: 5, name: "t1003", extra: &api.SchemaExtra{FeatureFlag: features.IndexTable, ParentTableID: 1002}},
		moTablesRow{tid: 1004, ts: 5, name: "t1004", logical: 1004},
	)
	drops := m.object(ckputil.ObjectType_Tombstone, 20, 30,
		moTablesRow{tid: 1001, ts: 20, name: "t1001"}, moTablesRow{tid: 1002, ts: 20, name: "t1002"}, moTablesRow{tid: 1003, ts: 20, name: "t1003"}, moTablesRow{tid: 1004, ts: 20, name: "t1004"},
	)
	// Save one cut before the policy, and one after the catalog file
	// was replaced. Only the first checkpoint has its creation record.
	before := m.scan(1, 10, rows, drops)
	const early = "gc/before.acct"
	_, err := m.sm.SaveTableInfo(early, m.fs)
	require.NoError(t, err)
	after := m.scan(11, 35, rows, drops)
	const file = "gc/retention.acct"
	_, err = m.sm.SaveTableInfo(file, m.fs)
	require.NoError(t, err)
	replay := func(sm *SnapshotMeta, end int64, snapshots, pitr *SnapshotInfo) error {
		readers := []*CKPReader{
			NewCKPReaderWithTableID_V2(CheckpointCurrentVersion, after, catalog.MO_TABLES_ID, m.mp, m.fs),
			NewCKPReaderWithTableID_V2(CheckpointCurrentVersion, before, catalog.MO_TABLES_ID, m.mp, m.fs),
		}
		return sm.ReplayTableOwners(ctx, m.fs, m.mp, readers, types.BuildTS(end, 0), snapshots, pitr)
	}
	point := types.BuildTS(12, 0)
	pitr := NewPitrInfo()
	pitr.tables[1000] = []types.TS{point}
	pitr.tables[1003] = []types.TS{point.Next()}
	snapshots := NewSnapshotInfo()
	snapshots.tables[1000] = []types.TS{point}
	check := func(t *testing.T, sm *SnapshotMeta) {
		t.Helper()
		points, bounds := sm.AccountToTableSnapshots(snapshots, pitr)
		for _, tid := range []uint64{1001, 1002, 1003} {
			require.Equal(t, []types.TS{point}, points[tid])
			require.Equal(t, point, *bounds[tid])
		}
		require.True(t, bounds[1004].IsEmpty())
	}
	check(t, m.sm)
	for _, test := range []struct {
		name            string
		snapshots, pitr *SnapshotInfo
		sibling         bool
	}{
		{"table PITR", NewSnapshotInfo(), pitr, false},
		{"table snapshot", snapshots, NewPitrInfo(), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			sm := NewSnapshotMeta()
			require.NoError(t, sm.ReadTableInfo(ctx, file, m.fs))
			require.NoError(t, replay(sm, 35, test.snapshots, test.pitr))
			check(t, sm)
			require.NoError(t, sm.MergeTableInfo(test.snapshots, test.pitr))
			for _, id := range []uint64{1001, 1002, 1003} {
				require.Contains(t, sm.tableIDIndex, id)
			}
			// A table snapshot includes database dependencies. PITR does not.
			require.Equal(t, test.sibling, sm.tableIDIndex[1004] != nil)
			require.NoError(t, sm.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
			require.Empty(t, sm.tableIDIndex)
			require.Empty(t, sm.owners)
		})
	}
	// The last GC scan predates the policy. The file at its watermark
	// has since been replaced by a catalog merge.
	sm := NewSnapshotMeta()
	require.NoError(t, sm.ReadTableInfo(ctx, early, m.fs))
	require.NoError(t, replay(sm, 10, NewSnapshotInfo(), NewPitrInfo()))
	check(t, sm)

	// A catalog file strictly between snapshots is allowed to be missing.
	// A missing file visible at an active point must fail the replay.
	require.NoError(t, m.fs.Delete(ctx, rows.stats.ObjectName().String()))
	require.Error(t, replay(m.sm, 35, snapshots, NewPitrInfo()))
	check(t, m.sm)
	snapshots.tables[1000] = []types.TS{types.BuildTS(4, 0), types.BuildTS(30, 0)}
	require.NoError(t, replay(m.sm, 35, snapshots, NewPitrInfo()))
}

// Two physical versions of a catalog row may be read in either order.
// A conflicting link must leave the previously published ownership intact.
func TestReplayTableOwnersAcrossObjects(t *testing.T) {
	m := newMoTablesTest(t)
	ctx := t.Context()
	row := moTablesRow{tid: 1001, ts: 5, name: "t", logical: 1000}
	first := m.object(ckputil.ObjectType_Data, 5, 0, row)
	child := moTablesRow{tid: 1002, ts: 6, name: "idx", extra: &api.SchemaExtra{
		FeatureFlag: features.IndexTable, ParentTableID: 1001,
	}}
	second := m.object(ckputil.ObjectType_Data, 6, 0, child)
	loc := m.scan(1, 10, first, second)
	replay := func() error {
		reader := NewCKPReaderWithTableID_V2(CheckpointCurrentVersion, loc, catalog.MO_TABLES_ID, m.mp, m.fs)
		return m.sm.ReplayTableOwners(ctx, m.fs, m.mp, []*CKPReader{reader}, types.BuildTS(10, 0), NewSnapshotInfo(), NewPitrInfo())
	}
	m.sm.owners = nil
	require.NoError(t, replay())
	pitr := NewPitrInfo()
	point := types.BuildTS(7, 0)
	pitr.tables[1000] = []types.TS{point}
	require.Equal(t, point, *m.sm.GetPitrByTable(pitr, 100, 1002))

	row.logical = 999
	conflict := m.object(ckputil.ObjectType_Data, 7, 0, row)
	loc = m.checkpoint(1, 10, first, conflict)
	require.ErrorContains(t, replay(), "conflicting mo_tables ownership")
	require.Equal(t, point, *m.sm.GetPitrByTable(pitr, 100, 1002))
}
