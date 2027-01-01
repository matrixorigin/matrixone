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
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type liveTable struct {
	id, db, logicalID, parent uint64
	account                   uint32
	name                      string
}

// scanOf returns a scan of these live tables that counts its calls.
func scanOf(t *testing.T, calls *int, tables ...liveTable) ScanMoTables {
	return func(_ context.Context, columns []uint16, visit func(*batch.Batch, int) error) error {
		*calls++
		mp := engine.DebugAllocator
		bat := batch.NewWithSize(len(columns))
		defer bat.Clean(mp)
		for i, column := range columns {
			bat.Vecs[i] = vector.NewVec(catalog2.MoTablesTypes[column], mp)
			for _, table := range tables {
				var value any
				switch column {
				case catalog2.MO_TABLES_REL_ID_IDX:
					value = table.id
				case catalog2.MO_TABLES_RELDATABASE_ID_IDX:
					value = table.db
				case catalog2.MO_TABLES_ACCOUNT_ID_IDX:
					value = table.account
				case catalog2.MO_TABLES_REL_NAME_IDX:
					value = []byte(table.name)
				case catalog2.MO_TABLES_LOGICAL_ID_IDX:
					value = table.logicalID
				case catalog2.MO_TABLES_EXTRA_INFO_IDX:
					extra := api.SchemaExtra{ParentTableID: table.parent}
					if table.parent != 0 {
						extra.FeatureFlag = features.Partition
					}
					data, err := extra.Marshal()
					require.NoError(t, err)
					value = data
				}
				require.NoError(t, vector.AppendAny(bat.Vecs[i], value, false, mp))
			}
		}
		for row := range tables {
			if err := visit(bat, row); err != nil {
				return err
			}
		}
		return nil
	}
}

func TestProtectionOfLiveTables(t *testing.T) {
	ctx := t.Context()
	ts := func(i int64) types.TS { return types.BuildTS(i, 0) }
	tables := []liveTable{
		{id: 1000, db: 100, logicalID: 1000, account: 1, name: "t"},
		{id: 1001, db: 100, logicalID: 1001, account: 1, name: "partitioned"},
		{id: 1002, db: 100, logicalID: 1002, parent: 1001, account: 1, name: "p0"},
		{id: 1003, db: 200, logicalID: 1003, account: 2, name: "t"},
		// mo_catalog has the tables of all accounts.
		{id: 1004, db: catalog2.MO_CATALOG_ID, account: 0, name: catalog2.MO_BRANCH_METADATA},
		{id: 1005, db: catalog2.MO_CATALOG_ID, account: 1, name: catalog2.MO_USER},
		{id: 1006, db: catalog2.MO_CATALOG_ID, account: 2, name: "other"},
	}
	calls := 0
	sm := NewSnapshotMeta()
	get := func(lookup *TableSnapshots, tid uint64) ([]types.TS, types.TS) {
		for _, table := range tables {
			if table.id == tid {
				snapshots, bound, err := lookup.Get(ctx, table.db, tid)
				require.NoError(t, err)
				require.NotNil(t, bound)
				return snapshots, *bound
			}
		}
		t.Fatal("no such table")
		return nil, types.TS{}
	}

	// Without a snapshot or PITR, mo_tables is not read for this.
	lookup := sm.TableSnapshots(NewSnapshotInfo(), NewPitrInfo(), scanOf(t, &calls, tables...))
	snapshots, bound, err := lookup.Get(ctx, 100, 1000)
	require.NoError(t, err)
	require.Empty(t, snapshots)
	require.Nil(t, bound)
	require.NoError(t, lookup.PruneDroppedTables(ctx, types.MaxTs()))
	require.Zero(t, calls)
	for _, table := range tables {
		account, ok, err := lookup.Account(ctx, table.db, table.id)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, table.account, account)
	}
	_, ok, err := lookup.Account(ctx, 100, 9999)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, 1, calls)

	info := NewSnapshotInfo()
	info.account[1] = []types.TS{ts(10)}
	info.database[200] = []types.TS{ts(20)}
	info.tables[1000] = []types.TS{ts(30)}
	info.databaseCatalog[1] = info.database[200] // the account of the snapshot
	pitr := NewPitrInfo()
	pitr.tables[1001] = []types.TS{ts(5)}
	lookup = sm.TableSnapshots(info, pitr, scanOf(t, &calls, tables...))
	for tid, want := range map[uint64]struct {
		snapshots []types.TS
		pitr      types.TS
	}{
		1000: {[]types.TS{ts(10), ts(30)}, types.TS{}},
		1001: {[]types.TS{ts(10), ts(30)}, ts(5)},
		1002: {[]types.TS{ts(10), ts(30)}, ts(5)}, // like its parent
		1003: {[]types.TS{ts(20)}, types.TS{}},
		1004: {[]types.TS{ts(10), ts(20), ts(30)}, ts(5)},
		1005: {[]types.TS{ts(10), ts(20)}, ts(5)},
		1006: {nil, ts(5)},
	} {
		snapshots, bound := get(lookup, tid)
		require.Equal(t, want.snapshots, snapshots, tid)
		require.Equal(t, want.pitr, bound, tid)
	}
	require.Equal(t, 3, calls) // one more for the database under the PITR
	infos := func(lookup *TableSnapshots) (ids []uint64) {
		return slices.Sorted(maps.Keys(lookup.live.infos))
	}
	require.Equal(t, []uint64{1002, 1004, 1005}, infos(lookup))

	// Other tables of this database are not in infos. A table that replaced
	// another one is, because the PITR can have its logical ID.
	more := slices.Clone(tables)
	for id := uint64(2000); id < 2100; id++ {
		more = append(more, liveTable{id: id, db: 100, logicalID: id, account: 1, name: "sibling"})
	}
	more = append(more, liveTable{id: 2100, db: 100, account: 1, name: "without logical ID"})
	more = append(more, liveTable{id: 2101, db: 100, logicalID: 1001, account: 1, name: "replaced"})
	siblings := sm.TableSnapshots(info, pitr, scanOf(t, new(int), more...))
	for tid, want := range map[uint64]types.TS{1001: ts(5), 1002: ts(5), 2000: {}, 2100: {}, 2101: ts(5)} {
		snapshots, bound, err := siblings.Get(ctx, 100, tid)
		require.NoError(t, err)
		require.Equal(t, []types.TS{ts(10), ts(30)}, snapshots, tid)
		require.Equal(t, want, *bound, tid)
	}
	require.Equal(t, []uint64{1002, 1004, 1005, 2101}, infos(siblings))
	snapshots, bound, err = lookup.Get(ctx, 100, 9999)
	require.NoError(t, err)
	require.Empty(t, snapshots)
	require.Nil(t, bound)

	// A dropped partition is still under the PITR of its live parent, and a
	// failed scan forgets no table.
	sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: 1007, createAt: ts(1), deleteAt: ts(8), owner: pitrOwnership{parentID: 1001, logicalID: 1007}})
	sm.addTableLocked(&tableInfo{accountID: 2, dbID: 200, tid: 1008, createAt: ts(1), deleteAt: ts(8)})
	failure := errors.New("cannot read mo_tables")
	failed := sm.TableSnapshots(info, pitr, func(context.Context, []uint16, func(*batch.Batch, int) error) error { return failure })
	require.ErrorIs(t, failed.PruneDroppedTables(ctx, types.MaxTs()), failure)
	_, _, err = failed.Get(ctx, 100, 1000)
	require.ErrorIs(t, err, failure)
	_, _, err = failed.Account(ctx, 100, 1000)
	require.ErrorIs(t, err, failure)
	require.Len(t, sm.tableIDIndex, 2)
	require.NoError(t, sm.TableSnapshots(info, pitr, scanOf(t, &calls, tables...)).PruneDroppedTables(ctx, types.MaxTs()))
	_, ok = sm.GetTableDropAt(1007)
	require.True(t, ok)
	_, ok = sm.GetTableDropAt(1008)
	require.False(t, ok)
}

func TestPrunePreservesInheritedPITR(t *testing.T) {
	ctx := t.Context()
	ts := func(i int64) types.TS { return types.BuildTS(i, 0) }
	sm := NewSnapshotMeta()
	add := func(id, parent, logical uint64, drop int64) {
		sm.addTableLocked(&tableInfo{tid: id, accountID: 7, dbID: 50, createAt: ts(10), deleteAt: ts(drop),
			owner: pitrOwnership{parentID: parent, logicalID: logical}})
	}
	add(2000, 0, 1500, 20)
	add(2500, 2000, 0, 20)
	add(3000, 2500, 0, 30)
	add(3001, 2500, 0, 20)
	pitr := NewPitrInfo()
	pitr.tables[1500] = []types.TS{ts(25)}
	lookup := func() *TableSnapshots { return sm.TableSnapshots(NewSnapshotInfo(), pitr, noLiveTables) }
	require.NoError(t, lookup().PruneDroppedTables(ctx, ts(40)))
	_, bound, err := lookup().Get(ctx, 50, 3000)
	require.NoError(t, err)
	require.Equal(t, ts(25), *bound)
	require.NotContains(t, sm.tableIDIndex, uint64(3001))

	pitr.tables[1500] = []types.TS{ts(31)}
	require.NoError(t, lookup().PruneDroppedTables(ctx, ts(41)))
	require.Empty(t, sm.tableIDIndex)
}

func TestActiveSnapshotsRetainOnlyVisibleDroppedTables(t *testing.T) {
	ctx := t.Context()
	ts := func(i int64) types.TS { return types.BuildTS(i, 1) }
	sm := NewSnapshotMeta()
	add := func(id uint64, start, end int64) {
		sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: id, createAt: ts(start), deleteAt: ts(end)})
	}
	add(1001, 1, 10)
	add(1002, 11, 19)
	add(1003, 20, 21)
	add(1004, 21, 22)
	lookup := sm.TableSnapshots(NewSnapshotInfo(), NewPitrInfo(), noLiveTables)
	lookup.SetActiveSnapshots([]types.TS{ts(10), ts(20)})
	// No extra durable snapshots are exposed, even for catalog tables.
	points, pitr, err := lookup.Get(ctx, catalog2.MO_CATALOG_ID, catalog2.MO_TABLES_ID)
	require.NoError(t, err)
	require.Empty(t, points)
	require.Nil(t, pitr)
	first := ts(10)
	require.False(t, lookup.ActiveSnapshotRefers(first.Next(), ts(20).Prev()))
	require.True(t, lookup.ActiveSnapshotRefers(ts(21), ts(20)))
	require.NoError(t, lookup.PruneDroppedTables(ctx, types.MaxTs()))
	for _, id := range []uint64{1001, 1002, 1003, 1004} {
		_, ok := sm.GetTableDropAt(id)
		require.Equal(t, id == 1001 || id == 1003, ok, id)
	}
	next := sm.TableSnapshots(NewSnapshotInfo(), NewPitrInfo(), noLiveTables)
	require.NoError(t, next.PruneDroppedTables(ctx, types.MaxTs()))
	require.Empty(t, sm.tableIDIndex)
}

// Restore validates live owner links before handing ordinary tables to mo_tables.
func TestRestoreLiveCatalogRows(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("old-table-info", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	ts := func(i int64) types.TS { return types.BuildTS(i, 0) }
	old := NewSnapshotMeta()
	old.snapshotTableIDs[1] = struct{}{}
	old.pitr.tid, old.iscp.tid = 2, 3
	for tid := range uint64(100) {
		old.addTableLocked(&tableInfo{accountID: uint32(tid % 3), dbID: 7, tid: tid + 1, createAt: ts(1), pk: "pk"})
	}
	old.tableIDIndex[50].deleteAt = ts(9)
	old.tableIDIndex[51].owner = pitrOwnership{parentID: 52}
	_, err = old.SaveMeta("gc/snap", fs)
	require.NoError(t, err)
	_, err = old.SaveTableInfo("gc/old", fs)
	require.NoError(t, err)

	sm := NewSnapshotMeta()
	require.NoError(t, sm.ReadTableInfo(ctx, "gc/old", fs))
	require.NoError(t, sm.ReadMeta(ctx, "gc/snap", fs))
	require.Len(t, sm.tableIDIndex, 4)
	for _, tid := range []uint64{1, 2, 3, 50} {
		require.Contains(t, sm.tableIDIndex, tid)
	}
	dropAt, ok := sm.GetTableDropAt(50)
	require.True(t, ok)
	require.Equal(t, ts(9), dropAt)
}
