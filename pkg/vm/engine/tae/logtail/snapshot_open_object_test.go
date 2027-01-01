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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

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
)

// moTablesRow is a create or a drop of the table with this ID at this time. A drop
// has the row that it deletes.
type moTablesRow struct {
	tid, dbID    uint64
	account      uint32
	dbName, name string
	ts           int64
	row          types.Rowid
	aborted      bool
}

// moTablesObject is an appendable object of mo_tables.
type moTablesObject struct {
	kind         int8
	stats        objectio.ObjectStats
	create, drop int64
	rows         []moTablesRow
}

type moTablesTest struct {
	t  *testing.T
	fs fileservice.FileService
	mp *mpool.MPool
	sm *SnapshotMeta
	// live has the tables that are not dropped at the end of the last checkpoint.
	live []liveTable
}

// A tombstone must carry the same catalog key as its target row.
func (o moTablesObject) deleteOf(row uint32, ts int64) moTablesRow {
	block := objectio.NewBlockidWithObjectID(o.stats.ObjectName().ObjectId(), 0)
	target := o.rows[row]
	target.ts = ts
	target.row = types.NewRowid(&block, row)
	return target
}

func (m *moTablesTest) object(kind int8, create, drop int64, rows ...moTablesRow) moTablesObject {
	typs := []types.Type{objectio.RowidType, types.T_varchar.ToType()}
	if kind == ckputil.ObjectType_Data {
		typs = catalog.MoTablesTypes
	}
	seqnums := make([]uint16, len(typs), len(typs)+2)
	for i := range seqnums {
		seqnums[i] = uint16(i)
	}
	bat := batch.NewWithSize(len(typs) + 2)
	defer bat.Clean(m.mp)
	for i, typ := range append(append([]types.Type{}, typs...), objectio.TSType, types.T_bool.ToType()) {
		bat.Vecs[i] = vector.NewVec(typ, m.mp)
	}
	packer := types.NewPacker()
	defer packer.Close()
	for _, row := range rows {
		if row.dbID == 0 {
			row.account, row.dbID = 1, 100
			row.dbName, row.name = "db", fmt.Sprintf("t%d", row.tid)
		}
		packer.Reset()
		packer.EncodeUint32(row.account)
		packer.EncodeStringType([]byte(row.dbName))
		packer.EncodeStringType([]byte(row.name))
		for i := range typs {
			var value any
			switch {
			case kind == ckputil.ObjectType_Tombstone && i == 0:
				value = row.row
			case kind == ckputil.ObjectType_Tombstone, i == catalog.MO_TABLES_CPKEY_IDX:
				value = packer.Bytes()
			case i == catalog.MO_TABLES_REL_ID_IDX:
				value = row.tid
			case i == catalog.MO_TABLES_REL_NAME_IDX:
				value = []byte(row.name)
			case i == catalog.MO_TABLES_RELDATABASE_IDX:
				value = []byte(row.dbName)
			case i == catalog.MO_TABLES_RELDATABASE_ID_IDX:
				value = row.dbID
			case i == catalog.MO_TABLES_ACCOUNT_ID_IDX:
				value = row.account
			}
			require.NoError(m.t, vector.AppendAny(bat.Vecs[i], value, value == nil, m.mp))
		}
		require.NoError(m.t, vector.AppendFixed(bat.Vecs[len(typs)], types.BuildTS(row.ts, 0), false, m.mp))
		require.NoError(m.t, vector.AppendFixed(bat.Vecs[len(typs)+1], row.aborted, false, m.mp))
	}
	bat.SetRowCount(len(rows))
	seqnums = append(seqnums, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)
	writer := ioutil.ConstructWriter(0, seqnums, -1, false, kind == ckputil.ObjectType_Tombstone, m.fs)
	writer.SetAppendable()
	_, err := writer.WriteBatch(bat)
	require.NoError(m.t, err)
	_, _, err = writer.Sync(m.t.Context())
	require.NoError(m.t, err)
	return moTablesObject{kind: kind, stats: writer.GetObjectStats(objectio.WithAppendable()), create: create, drop: drop, rows: rows}
}

// scan consumes a checkpoint. Like a real one, it has an object only if it was
// created or dropped in the interval.
func (m *moTablesTest) scan(start, end int64, objects ...moTablesObject) CheckpointLocation {
	m.t.Helper()
	ckp, err := m.update(start, end, objects...)
	require.NoError(m.t, err)
	return ckp
}

func (m *moTablesTest) update(start, end int64, objects ...moTablesObject) (CheckpointLocation, error) {
	ctx := m.t.Context()
	bat := ckputil.NewObjectListBatch(m.mp)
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
	reader := NewCKPReader(CheckpointCurrentVersion, location, m.mp, m.fs)
	require.NoError(m.t, reader.ReadMeta(ctx))
	err = m.sm.Update(ctx, m.fs, reader, types.BuildTS(start, 0), types.BuildTS(end, 0), m.t.Name())
	return CheckpointLocation{Version: CheckpointCurrentVersion, Location: location.Clone()}, err
}

func (m *moTablesTest) restart(end int64) {
	m.t.Helper()
	snapFile := fmt.Sprintf("gc/snap%d", end)
	acctFile := fmt.Sprintf("gc/acct%d", end)
	_, err := m.sm.SaveMeta(snapFile, m.fs)
	require.NoError(m.t, err)
	_, err = m.sm.SaveTableInfo(acctFile, m.fs)
	require.NoError(m.t, err)
	m.sm = NewSnapshotMeta()
	require.NoError(m.t, m.sm.ReadTableInfo(m.t.Context(), acctFile, m.fs))
	require.NoError(m.t, m.sm.ReadMeta(m.t.Context(), snapFile, m.fs))
	m.sm.SetCatalogEnd(types.BuildTS(end, 0))
}

// protected tells if GC keeps the files of the table for a snapshot of its account.
// Like a GC run, it forgets the dropped tables that nothing protects.
func (m *moTablesTest) protected(end int64, tid uint64, snapshot int64) bool {
	snapshots, calls := NewSnapshotInfo(), 0
	snapshots.account[1] = []types.TS{types.BuildTS(snapshot, 0)}
	tables := m.sm.TableSnapshots(snapshots, NewPitrInfo(), scanOf(m.t, &calls, m.live...))
	found, _, err := tables.Get(m.t.Context(), 100, tid)
	require.NoError(m.t, err)
	require.NoError(m.t, tables.PruneDroppedTables(m.t.Context(), types.BuildTS(end, 0)))
	return len(found) > 0
}

func (m *moTablesTest) dropAt(tid uint64) types.TS {
	ts, _ := m.sm.GetTableDropAt(tid)
	return ts
}

func (m *moTablesTest) setLive(tids ...uint64) {
	m.live = nil
	for _, tid := range tids {
		m.live = append(m.live, liveTable{id: tid, db: 100, account: 1, name: fmt.Sprintf("t%d", tid)})
	}
}

func newMoTablesTest(t *testing.T) *moTablesTest {
	fs, err := fileservice.NewMemoryFS("mo-tables", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	return &moTablesTest{t: t, fs: fs, mp: engine.DebugAllocator, sm: NewSnapshotMeta()}
}

// The objects of mo_tables are flushed late: they are open for the whole second
// checkpoint, so only the first and the third have them. GC must know in time which
// tables were dropped. Otherwise it deletes files of a table that a snapshot has.
func TestTablesOfObjectOpenForWholeCheckpoint(t *testing.T) {
	for _, restart := range []bool{false, true} {
		m := newMoTablesTest(t)
		data := m.object(ckputil.ObjectType_Data, 5, 25, moTablesRow{tid: 1001, ts: 5}, moTablesRow{tid: 1002, ts: 13}, moTablesRow{tid: 1003, ts: 14})
		objects := []moTablesObject{data, m.object(ckputil.ObjectType_Tombstone, 8, 25, data.deleteOf(1, 17), data.deleteOf(0, 18))}
		scan := func(start, end int64) {
			m.scan(start, end, objects...)
			if restart {
				m.restart(end)
			}
		}
		scan(1, 10)
		m.setLive(1001)
		// The object remains live at this checkpoint; future deletes stay pending.
		require.True(t, m.protected(10, 1001, 9))
		require.Equal(t, types.TS{}, m.dropAt(1001))

		scan(11, 20)
		m.setLive(1003)
		require.True(t, m.protected(20, 1001, 15))
		require.True(t, m.protected(20, 1002, 15))
		require.True(t, m.protected(20, 1003, 15))
		require.Equal(t, types.BuildTS(18, 0), m.dropAt(1001))
		require.Equal(t, types.BuildTS(17, 0), m.dropAt(1002))
		// After the snapshot is dropped, only the live table is left.
		m.protected(20, 1002, 19)
		require.False(t, m.protected(20, 1001, 19))
		require.False(t, m.protected(20, 1002, 19))
		require.True(t, m.protected(20, 1003, 19))

		// The objects are in the third checkpoint, but no row counts twice.
		scan(21, 30)
		m.protected(30, 1003, 26)
		require.Empty(t, m.sm.tableIDIndex)
	}
}

func TestLiveTablePITRSurvivesCatalogNameCollision(t *testing.T) {
	// ("a,b", "c") and ("a", "b,c") both print as (7,a,b,c). Their
	// catalog keys are distinct and must behave like the unambiguous control.
	for _, dbName := range []string{"a,b", "a_b"} {
		t.Run(dbName, func(t *testing.T) {
			ctx := t.Context()
			m := newMoTablesTest(t)
			first := moTablesRow{tid: 1001, account: 7, dbID: 70, dbName: dbName, name: "c", ts: 10}
			second := moTablesRow{tid: 1002, account: 7, dbID: 71, dbName: "a", name: "b,c", ts: 20}
			firstData := m.object(ckputil.ObjectType_Data, first.ts, 0, first)
			secondData := m.object(ckputil.ObjectType_Data, second.ts, 0, second)
			checkpoints := make([]CheckpointLocation, 0, 3)
			checkpoints = append(checkpoints, m.scan(1, 10, firstData))
			checkpoints = append(checkpoints, m.scan(11, 40, secondData))
			pitr := NewPitrInfo()
			limit := types.BuildTS(30, 0)
			pitr.database[first.dbID] = []types.TS{limit}

			check := func(end int64, secondDrop types.TS) {
				t.Helper()
				require.Equal(t, types.TS{}, m.dropAt(first.tid))
				require.Equal(t, secondDrop, m.dropAt(second.tid))
				at := types.BuildTS(end, 0)
				tables := func() *TableSnapshots {
					return m.sm.TableSnapshots(NewSnapshotInfo(), pitr, NewScanMoTables(checkpoints, at, m.fs, m.mp))
				}
				require.NoError(t, tables().PruneDroppedTables(ctx, at))
				// Start a new GC run so cached lookups cannot mask lost protection.
				next := tables()
				account, found, err := next.Account(ctx, first.dbID, first.tid)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, first.account, account)
				_, bound, err := next.Get(ctx, first.dbID, first.tid)
				require.NoError(t, err)
				require.Equal(t, &limit, bound)

				account, found, err = next.Account(ctx, second.dbID, second.tid)
				require.NoError(t, err)
				require.Equal(t, secondDrop.IsEmpty(), found)
				if found {
					require.Equal(t, second.account, account)
					_, bound, err = next.Get(ctx, second.dbID, second.tid)
					require.NoError(t, err)
					require.Equal(t, &types.TS{}, bound)
				}
			}

			check(40, types.TS{})
			m.restart(40)
			check(40, types.TS{})
			drop := m.object(ckputil.ObjectType_Tombstone, 50, 0, secondData.deleteOf(0, 50))
			checkpoints = append(checkpoints, m.scan(41, 60, drop))
			check(60, types.BuildTS(50, 0))
		})
	}
}

func TestPendingDeleteRequiresTargetAtCommit(t *testing.T) {
	ctx := t.Context()
	m := newMoTablesTest(t)
	data := m.object(ckputil.ObjectType_Data, 5, 0, moTablesRow{tid: 1001, ts: 5})
	drops := m.object(ckputil.ObjectType_Tombstone, 8, 0, data.deleteOf(0, 17))
	m.scan(1, 10, data, drops)

	// Neither object appears in the next checkpoint. Once the delete is due,
	// a missing target must fail the scan without consuming the pending row.
	file := fileservice.IOVector{
		FilePath: data.stats.ObjectName().String(),
		Entries:  []fileservice.IOEntry{{Size: -1}},
	}
	require.NoError(t, m.fs.Read(ctx, &file))
	defer file.Release()
	require.NoError(t, m.fs.Delete(ctx, file.FilePath))
	_, err := m.update(11, 17)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
	require.Equal(t, types.TS{}, m.dropAt(1001))

	require.NoError(t, m.fs.Write(ctx, file))
	m.scan(11, 17)
	require.Equal(t, types.BuildTS(17, 0), m.dropAt(1001))
}

func TestMoTablesScanReleasesFilteredTombstones(t *testing.T) {
	m := newMoTablesTest(t)
	data := m.object(ckputil.ObjectType_Data, 1, 0, moTablesRow{tid: 1001, ts: 1}, moTablesRow{tid: 1002, ts: 2})
	drops := m.object(ckputil.ObjectType_Tombstone, 3, 0, data.deleteOf(0, 5), data.deleteOf(1, 15))
	ckp := m.scan(1, 10, data, drops)
	scan := NewScanMoTables([]CheckpointLocation{ckp}, types.BuildTS(10, 0), m.fs, m.mp)
	for _, stop := range []error{context.Canceled, nil} {
		before := engine.DebugAllocator.CurrNB()
		var seen []uint64
		err := scan(t.Context(), []uint16{catalog.MO_TABLES_REL_ID_IDX}, func(bat *batch.Batch, row int) error {
			seen = append(seen, vector.GetFixedAtWithTypeCheck[uint64](bat.Vecs[0], row))
			return stop
		})
		require.ErrorIs(t, err, stop)
		require.Equal(t, []uint64{1002}, seen)
		require.Equal(t, before, engine.DebugAllocator.CurrNB())
	}
}

func TestPendingCatalogUsesLastAppliedCommit(t *testing.T) {
	m := newMoTablesTest(t)
	data := m.object(ckputil.ObjectType_Data, 5, 0,
		moTablesRow{tid: 1001, ts: 5}, moTablesRow{tid: 1001, ts: 15})
	mixed := m.object(ckputil.ObjectType_Data, 6, 0, moTablesRow{tid: 1002, ts: 6},
		moTablesRow{tid: 1003, dbID: catalog.MO_CATALOG_ID, dbName: catalog.MO_CATALOG, name: catalog.MO_PITR, ts: 16})
	drops := m.object(ckputil.ObjectType_Tombstone, 8, 0, data.deleteOf(0, 15), mixed.deleteOf(0, 17))
	m.scan(1, 10, data, mixed, drops)
	require.Zero(t, m.sm.pitr.tid)

	// No new object events. The next checkpoint starts after the queued
	// commits. Apply the ALTER, special-table creation and DROP exactly once.
	m.scan(21, 30)
	require.Equal(t, types.TS{}, m.dropAt(1001))
	require.Equal(t, types.BuildTS(17, 0), m.dropAt(1002))
	require.Equal(t, uint64(1003), m.sm.pitr.tid)
	require.Equal(t, types.BuildTS(16, 0), m.sm.tableIDIndex[1003].createAt)
}

// A single transaction can drop several tables. Aborted rows split a
// group, and a later physical row may belong to an earlier checkpoint.
func TestPendingCatalogDeleteVisibility(t *testing.T) {
	m := newMoTablesTest(t)
	times := []int64{15, 15, 15, 15, 25, 15, 15}
	rows := make([]moTablesRow, len(times))
	for i := range rows {
		rows[i] = moTablesRow{tid: 1001 + uint64(i), ts: 1}
	}
	data := m.object(ckputil.ObjectType_Data, 1, 0, rows...)
	deletes := make([]moTablesRow, len(times))
	for i, at := range times {
		deletes[i] = data.deleteOf(uint32(i), at)
	}
	deletes[2].aborted = true
	m.scan(1, 10, data, m.object(ckputil.ObjectType_Tombstone, 5, 0, deletes...))
	m.scan(11, 15)
	for _, id := range []uint64{1001, 1002, 1004, 1006, 1007} {
		require.Equal(t, types.BuildTS(15, 0), m.dropAt(id))
	}
	require.Zero(t, m.dropAt(1003))
	require.Zero(t, m.dropAt(1005))
	m.scan(16, 25)
	require.Equal(t, types.BuildTS(25, 0), m.dropAt(1005))
	require.Zero(t, m.dropAt(1003))
}

func TestSnapshotMetaRestoreReloadsPendingCatalogProjection(t *testing.T) {
	m := newMoTablesTest(t)
	data := m.object(ckputil.ObjectType_Data, 5, 25,
		moTablesRow{tid: 1001, ts: 5}, moTablesRow{tid: 1002, ts: 13}, moTablesRow{tid: 1003, ts: 14})
	drops := m.object(ckputil.ObjectType_Tombstone, 8, 25,
		data.deleteOf(1, 17), data.deleteOf(0, 18))
	objects := []moTablesObject{data, drops}

	m.scan(1, 10, objects...)
	require.Len(t, m.sm.catalogProjections, 2)
	snapshot := m.sm.Clone()

	m.scan(11, 20, objects...)
	require.Empty(t, m.sm.catalogProjections)
	m.sm.RestoreFrom(snapshot)
	require.Empty(t, m.sm.catalogProjections)

	m.scan(11, 20, objects...)
	require.Equal(t, types.BuildTS(18, 0), m.dropAt(1001))
	require.Equal(t, types.BuildTS(17, 0), m.dropAt(1002))
}

// ALTER deletes the row of a table and writes a new one. If the new row was in an
// earlier checkpoint than the delete, or if a flush moved the delete, the table looks
// dropped. But it is live, and a table of snapshots must keep its objects.
func TestLiveTableThatLooksDropped(t *testing.T) {
	m := newMoTablesTest(t)
	m.sm.snapshotTableIDs[1002] = struct{}{}
	m.sm.objects[1002] = map[objectio.Segmentid]*objectInfo{{}: {}}
	data := m.object(ckputil.ObjectType_Data, 5, 25, moTablesRow{tid: 1001, ts: 5}, moTablesRow{tid: 1002, ts: 6},
		moTablesRow{tid: 1001, ts: 12}, moTablesRow{tid: 1002, ts: 12})
	drops := m.object(ckputil.ObjectType_Tombstone, 11, 25, data.deleteOf(0, 12), data.deleteOf(1, 12), data.deleteOf(1, 13))
	m.setLive(1001, 1002)
	m.scan(1, 10, data, drops)
	m.scan(11, 20, data, drops)
	// The delete and replacement row commit at the same timestamp. Replaying
	// both rows in this checkpoint leaves the table live.
	require.Equal(t, types.TS{}, m.dropAt(1001))
	require.Equal(t, types.BuildTS(13, 0), m.dropAt(1002))

	// Also without any snapshot.
	calls := 0
	require.NoError(t, m.sm.TableSnapshots(NewSnapshotInfo(), NewPitrInfo(), scanOf(t, &calls, m.live...)).
		PruneDroppedTables(t.Context(), types.BuildTS(20, 0)))
	require.Equal(t, 1, calls)
	require.NotContains(t, m.sm.tableIDIndex, uint64(1001))
	require.Contains(t, m.sm.tableIDIndex, uint64(1002))
	require.Equal(t, types.TS{}, m.dropAt(1002))
	require.Contains(t, m.sm.objects, uint64(1002))
	require.True(t, m.protected(20, 1001, 19))
}
