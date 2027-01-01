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
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSnapshotInfo tests the basic functionality of SnapshotInfo
func TestSnapshotInfo(t *testing.T) {
	t.Run("NewSnapshotInfo", func(t *testing.T) {
		info := NewSnapshotInfo()
		assert.NotNil(t, info)
		assert.True(t, info.IsEmpty())
		assert.NotNil(t, info.cluster)
		assert.NotNil(t, info.account)
		assert.NotNil(t, info.database)
		assert.NotNil(t, info.tables)
	})

	t.Run("AddSnapshots", func(t *testing.T) {
		info := NewSnapshotInfo()
		ts1 := types.BuildTS(1000, 0)
		ts2 := types.BuildTS(2000, 0)
		ts3 := types.BuildTS(3000, 0)

		// Add cluster snapshots
		info.cluster = append(info.cluster, ts1, ts2)
		assert.False(t, info.IsEmpty())

		// Add account snapshots
		info.account[1] = []types.TS{ts1, ts3}
		info.account[2] = []types.TS{ts2}

		// Add database snapshots
		info.database[100] = []types.TS{ts1}
		info.database[200] = []types.TS{ts2, ts3}

		// Add table snapshots
		info.tables[1001] = []types.TS{ts1}
		info.tables[1002] = []types.TS{ts2}

		// Test GetTS (should return first timestamp for PITR compatibility)
		assert.Equal(t, ts1, info.GetTS(1, 100, 1001)) // cluster level
		assert.Equal(t, ts1, info.GetTS(1, 0, 0))      // account level
		assert.Equal(t, ts1, info.GetTS(0, 100, 0))    // database level
		assert.Equal(t, ts1, info.GetTS(0, 0, 1001))   // table level

		// Test MinTS
		minTS := info.MinTS()
		assert.Equal(t, ts1, minTS)

		// Test ToTsList
		allTS := info.ToTsList()
		assert.Contains(t, allTS, ts1)
		assert.Contains(t, allTS, ts2)
		assert.Contains(t, allTS, ts3)
	})
}

// TestAccountToTableSnapshots tests the core logic of snapshot distribution
func TestAccountToTableSnapshots(t *testing.T) {
	t.Run("SharedCatalogHistoryRetainsTenantSnapshots", func(t *testing.T) {
		const originTableID = uint64(5001)
		const tenantTableID = uint64(5002)
		const metadataTableID = uint64(5003)
		const accountTableID = uint64(5004)
		const indexTableID = uint64(5005)
		const otherTableID = uint64(5006)
		protected := []uint64{originTableID, metadataTableID, accountTableID, indexTableID}
		accountAt := types.BuildTS(1000, 0)
		tableAt := types.BuildTS(2000, 0)
		snapshots := NewSnapshotInfo()
		snapshots.account[7] = []types.TS{accountAt}
		snapshots.tables[tenantTableID] = []types.TS{tableAt}
		catalogInfo := func(id uint64, name string) *tableInfo {
			p := types.NewPacker()
			defer p.Close()
			p.EncodeUint32(catalog.System_Account)
			p.EncodeStringType([]byte(catalog.MO_CATALOG))
			p.EncodeStringType([]byte(name))
			key, _, _, err := types.DecodeTuple(p.Bytes())
			require.NoError(t, err)
			return &tableInfo{tid: id, dbID: catalog.MO_CATALOG_ID, pk: key.ErrString(nil),
				deleteAt: types.BuildTS(3000, 0)}
		}
		meta := &SnapshotMeta{tableIDIndex: map[uint64]*tableInfo{
			originTableID:   catalogInfo(originTableID, catalog.MO_BRANCH_ORIGIN),
			metadataTableID: catalogInfo(metadataTableID, catalog.MO_BRANCH_METADATA),
			accountTableID:  catalogInfo(accountTableID, "mo_account"),
			indexTableID:    catalogInfo(indexTableID, catalog.UniqueIndexTableNamePrefix+"42"),
			otherTableID:    catalogInfo(otherTableID, "mo_account_extra"),
			tenantTableID:   {tid: tenantTableID, dbID: 42, accountID: 7},
		}}
		meta.tables = map[uint32]map[uint64]*tableInfo{catalog.System_Account: {
			accountTableID:  meta.tableIDIndex[accountTableID],
			indexTableID:    meta.tableIDIndex[indexTableID],
			otherTableID:    meta.tableIDIndex[otherTableID],
			originTableID:   meta.tableIDIndex[originTableID],
			metadataTableID: meta.tableIDIndex[metadataTableID],
		}}
		pitr := NewPitrInfo()
		require.NoError(t, meta.MergeTableInfo(snapshots, pitr))
		tableSnapshots, _ := meta.AccountToTableSnapshots(snapshots, pitr)
		require.NotContains(t, meta.tableIDIndex, otherTableID)
		for _, id := range protected {
			require.Equal(t, []types.TS{accountAt, tableAt}, tableSnapshots[id], "table %d", id)
		}
		pitr.account[7] = []types.TS{accountAt}
		require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), pitr))
		for _, id := range protected {
			require.Contains(t, meta.tableIDIndex, id)
		}
		require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
		for _, id := range protected {
			require.NotContains(t, meta.tableIDIndex, id)
		}
	})

	// Create a mock SnapshotMeta
	sm := &SnapshotMeta{
		tableIDIndex: make(map[uint64]*tableInfo),
	}

	// Setup test data: 2 accounts, 2 databases, 4 tables
	// Account 1: DB 100 (Table 1001, 1002), DB 200 (Table 2001)
	// Account 2: DB 300 (Table 3001)
	sm.tableIDIndex[1001] = &tableInfo{accountID: 1, dbID: 100, tid: 1001}
	sm.tableIDIndex[1002] = &tableInfo{accountID: 1, dbID: 100, tid: 1002}
	sm.tableIDIndex[2001] = &tableInfo{accountID: 1, dbID: 200, tid: 2001}
	sm.tableIDIndex[3001] = &tableInfo{accountID: 2, dbID: 300, tid: 3001}

	t.Run("TableSnapshotAppliedToAllTablesInDatabase", func(t *testing.T) {
		// Create snapshots with table-level snapshot for table 1001
		snapshots := NewSnapshotInfo()
		ts1 := types.BuildTS(1000, 0)
		ts2 := types.BuildTS(2000, 0)

		// Add table snapshot for table 1001 (in DB 100)
		snapshots.tables[1001] = []types.TS{ts1}
		// Add account snapshot for account 1
		snapshots.account[1] = []types.TS{ts2}

		pitr := NewSnapshotInfo()

		tableSnapshots, tablePitrs := sm.AccountToTableSnapshots(snapshots, pitr)

		// Verify that table 1001 has both its own snapshot and account snapshot
		require.Contains(t, tableSnapshots, uint64(1001))
		assert.Contains(t, tableSnapshots[1001], ts1) // table snapshot
		assert.Contains(t, tableSnapshots[1001], ts2) // account snapshot

		// CRITICAL: Verify that table 1002 (in same DB 100) also gets table 1001's snapshot
		require.Contains(t, tableSnapshots, uint64(1002))
		assert.Contains(t, tableSnapshots[1002], ts1) // table snapshot from 1001
		assert.Contains(t, tableSnapshots[1002], ts2) // account snapshot

		// Verify that table 2001 (in different DB 200) only gets account snapshot
		require.Contains(t, tableSnapshots, uint64(2001))
		assert.NotContains(t, tableSnapshots[2001], ts1) // should NOT have table snapshot from 1001
		assert.Contains(t, tableSnapshots[2001], ts2)    // account snapshot

		// Verify that table 3001 (different account) doesn't get any of these snapshots
		if snapshots3001, exists := tableSnapshots[3001]; exists {
			assert.NotContains(t, snapshots3001, ts1) // should NOT have table snapshot from 1001
			assert.NotContains(t, snapshots3001, ts2) // should NOT have account snapshot from account 1
		}

		// Verify PITR info is set correctly
		assert.NotNil(t, tablePitrs[1001])
		assert.NotNil(t, tablePitrs[1002])
		assert.NotNil(t, tablePitrs[2001])
		assert.NotNil(t, tablePitrs[3001])
	})

	t.Run("MultipleTableSnapshotsInSameDatabase", func(t *testing.T) {
		// Create snapshots with table-level snapshots for both tables in DB 100
		snapshots := NewSnapshotInfo()
		ts1 := types.BuildTS(1000, 0)
		ts2 := types.BuildTS(2000, 0)
		ts3 := types.BuildTS(3000, 0)

		// Add table snapshots for both tables in DB 100
		snapshots.tables[1001] = []types.TS{ts1}
		snapshots.tables[1002] = []types.TS{ts2}
		// Add account snapshot
		snapshots.account[1] = []types.TS{ts3}

		pitr := NewPitrInfo()

		tableSnapshots, _ := sm.AccountToTableSnapshots(snapshots, pitr)

		// Both tables should have all snapshots from their database
		require.Contains(t, tableSnapshots, uint64(1001))
		require.Contains(t, tableSnapshots, uint64(1002))

		// Table 1001 should have: its own snapshot + table 1002's snapshot + account snapshot
		assert.Contains(t, tableSnapshots[1001], ts1) // its own
		assert.Contains(t, tableSnapshots[1001], ts2) // from table 1002
		assert.Contains(t, tableSnapshots[1001], ts3) // account

		// Table 1002 should have: its own snapshot + table 1001's snapshot + account snapshot
		assert.Contains(t, tableSnapshots[1002], ts1) // from table 1001
		assert.Contains(t, tableSnapshots[1002], ts2) // its own
		assert.Contains(t, tableSnapshots[1002], ts3) // account

		// Verify snapshots are sorted and deduplicated
		assert.True(t, len(tableSnapshots[1001]) >= 3)
		assert.True(t, len(tableSnapshots[1002]) >= 3)
	})

	t.Run("DatabaseSnapshotTest", func(t *testing.T) {
		// Test database-level snapshots
		snapshots := NewSnapshotInfo()
		ts1 := types.BuildTS(1000, 0)
		ts2 := types.BuildTS(2000, 0)

		// Add database snapshot for DB 100
		snapshots.database[100] = []types.TS{ts1}
		// Add account snapshot
		snapshots.account[1] = []types.TS{ts2}

		pitr := NewPitrInfo()

		tableSnapshots, _ := sm.AccountToTableSnapshots(snapshots, pitr)

		// Both tables in DB 100 should have database snapshot
		require.Contains(t, tableSnapshots, uint64(1001))
		require.Contains(t, tableSnapshots, uint64(1002))
		assert.Contains(t, tableSnapshots[1001], ts1) // database snapshot
		assert.Contains(t, tableSnapshots[1001], ts2) // account snapshot
		assert.Contains(t, tableSnapshots[1002], ts1) // database snapshot
		assert.Contains(t, tableSnapshots[1002], ts2) // account snapshot

		// Table in DB 200 should only have account snapshot
		require.Contains(t, tableSnapshots, uint64(2001))
		assert.NotContains(t, tableSnapshots[2001], ts1) // should NOT have DB 100 snapshot
		assert.Contains(t, tableSnapshots[2001], ts2)    // account snapshot
	})

	t.Run("ClusterSnapshotTest", func(t *testing.T) {
		// Test cluster-level snapshots
		snapshots := NewSnapshotInfo()
		ts1 := types.BuildTS(1000, 0)

		// Add cluster snapshot
		snapshots.cluster = []types.TS{ts1}

		pitr := NewPitrInfo()

		tableSnapshots, _ := sm.AccountToTableSnapshots(snapshots, pitr)

		// All tables should have cluster snapshot
		for _, tid := range []uint64{1001, 1002, 2001, 3001} {
			require.Contains(t, tableSnapshots, tid)
			assert.Contains(t, tableSnapshots[tid], ts1, "Table %d should have cluster snapshot", tid)
		}
	})

	t.Run("SnapshotPriorityTest", func(t *testing.T) {
		// Test that all levels of snapshots are combined correctly
		snapshots := NewSnapshotInfo()
		tsCluster := types.BuildTS(1000, 0)
		tsAccount := types.BuildTS(2000, 0)
		tsDatabase := types.BuildTS(3000, 0)
		tsTable := types.BuildTS(4000, 0)

		// Add all levels of snapshots
		snapshots.cluster = []types.TS{tsCluster}
		snapshots.account[1] = []types.TS{tsAccount}
		snapshots.database[100] = []types.TS{tsDatabase}
		snapshots.tables[1001] = []types.TS{tsTable}

		pitr := NewPitrInfo()

		tableSnapshots, _ := sm.AccountToTableSnapshots(snapshots, pitr)

		// Table 1001 should have all snapshots
		require.Contains(t, tableSnapshots, uint64(1001))
		snapshots1001 := tableSnapshots[1001]
		assert.Contains(t, snapshots1001, tsCluster)
		assert.Contains(t, snapshots1001, tsAccount)
		assert.Contains(t, snapshots1001, tsDatabase)
		assert.Contains(t, snapshots1001, tsTable)

		// Table 1002 (same DB) should have all except direct table snapshot, but should have table 1001's snapshot
		require.Contains(t, tableSnapshots, uint64(1002))
		snapshots1002 := tableSnapshots[1002]
		assert.Contains(t, snapshots1002, tsCluster)
		assert.Contains(t, snapshots1002, tsAccount)
		assert.Contains(t, snapshots1002, tsDatabase)
		assert.Contains(t, snapshots1002, tsTable) // from table 1001 in same DB
	})
}

// TestMergeTableInfo tests the MergeTableInfo functionality
func TestMergeTableInfo(t *testing.T) {
	// Create a mock SnapshotMeta with some tables
	sm := &SnapshotMeta{
		tables:       make(map[uint32]map[uint64]*tableInfo),
		tableIDIndex: make(map[uint64]*tableInfo),
		objects:      make(map[uint64]objectIndex),
	}

	// Setup test tables
	deleteTS := types.BuildTS(6000, 0) // deleted timestamp
	sm.tables[1] = make(map[uint64]*tableInfo)
	sm.tables[1][1001] = &tableInfo{accountID: 1, dbID: 100, tid: 1001, deleteAt: deleteTS}
	sm.tables[1][1002] = &tableInfo{accountID: 1, dbID: 100, tid: 1002, deleteAt: deleteTS}
	sm.tables[1][2001] = &tableInfo{accountID: 1, dbID: 200, tid: 2001, deleteAt: deleteTS}

	sm.tableIDIndex[1001] = sm.tables[1][1001]
	sm.tableIDIndex[1002] = sm.tables[1][1002]
	sm.tableIDIndex[2001] = sm.tables[1][2001]

	t.Run("TableSnapshotProtectsAllTablesInDatabase", func(t *testing.T) {
		// Create snapshots with table snapshot that should protect the table
		snapshots := NewSnapshotInfo()
		protectTS := types.BuildTS(5000, 0) // after delete, should protect

		// Add table snapshot for table 1001
		snapshots.tables[1001] = []types.TS{protectTS}

		pitr := NewPitrInfo()

		// Before merge, all tables exist
		assert.Contains(t, sm.tables[1], uint64(1001))
		assert.Contains(t, sm.tables[1], uint64(1002))
		assert.Contains(t, sm.tables[1], uint64(2001))

		err := sm.MergeTableInfo(snapshots, pitr)
		require.NoError(t, err)

		// After merge, tables in DB 100 should be protected by table 1001's snapshot
		assert.Contains(t, sm.tables[1], uint64(1001), "Table 1001 should be protected by its own snapshot")
		assert.Contains(t, sm.tables[1], uint64(1002), "Table 1002 should be protected by table 1001's snapshot (same DB)")

		// Table in different DB should be deleted (no protection)
		assert.NotContains(t, sm.tables[1], uint64(2001), "Table 2001 should be deleted (different DB, no protection)")
	})

	t.Run("NoSnapshotAllowsDeletion", func(t *testing.T) {
		// Reset tables
		sm.tables[1] = make(map[uint64]*tableInfo)
		sm.tables[1][1001] = &tableInfo{accountID: 1, dbID: 100, tid: 1001, deleteAt: deleteTS}
		sm.tables[1][1002] = &tableInfo{accountID: 1, dbID: 100, tid: 1002, deleteAt: deleteTS}

		// Create empty snapshots and PITR
		snapshots := NewSnapshotInfo()
		pitr := NewPitrInfo()

		err := sm.MergeTableInfo(snapshots, pitr)
		require.NoError(t, err)

		// All deleted tables should be removed
		assert.NotContains(t, sm.tables[1], uint64(1001))
		assert.NotContains(t, sm.tables[1], uint64(1002))
	})

	t.Run("DatabaseSnapshotProtectsAllTablesInDatabase", func(t *testing.T) {
		// Reset tables
		sm.tables[1] = make(map[uint64]*tableInfo)
		sm.tables[1][1001] = &tableInfo{accountID: 1, dbID: 100, tid: 1001, deleteAt: deleteTS}
		sm.tables[1][1002] = &tableInfo{accountID: 1, dbID: 100, tid: 1002, deleteAt: deleteTS}
		sm.tables[1][2001] = &tableInfo{accountID: 1, dbID: 200, tid: 2001, deleteAt: deleteTS}

		// Create database snapshot
		snapshots := NewSnapshotInfo()
		protectTS := types.BuildTS(5000, 0)
		snapshots.database[100] = []types.TS{protectTS}

		pitr := NewPitrInfo()

		err := sm.MergeTableInfo(snapshots, pitr)
		require.NoError(t, err)

		// Tables in DB 100 should be protected
		assert.Contains(t, sm.tables[1], uint64(1001))
		assert.Contains(t, sm.tables[1], uint64(1002))

		// Table in different DB should be deleted
		assert.NotContains(t, sm.tables[1], uint64(2001))
	})
}

// TestSnapshotDeduplication tests that snapshots are properly deduplicated
func TestSnapshotDeduplication(t *testing.T) {
	sm := &SnapshotMeta{
		tableIDIndex: make(map[uint64]*tableInfo),
	}

	// Setup test data
	sm.tableIDIndex[1001] = &tableInfo{accountID: 1, dbID: 100, tid: 1001}
	sm.tableIDIndex[1002] = &tableInfo{accountID: 1, dbID: 100, tid: 1002}

	snapshots := NewSnapshotInfo()
	ts1 := types.BuildTS(1000, 0)
	ts2 := types.BuildTS(2000, 0)

	// Add duplicate timestamps at different levels
	snapshots.cluster = []types.TS{ts1, ts2}
	snapshots.account[1] = []types.TS{ts1, ts2} // duplicates
	snapshots.database[100] = []types.TS{ts1}   // duplicate
	snapshots.tables[1001] = []types.TS{ts2}    // duplicate

	pitr := NewPitrInfo()

	tableSnapshots, _ := sm.AccountToTableSnapshots(snapshots, pitr)

	// Verify deduplication - each table should have exactly 2 unique timestamps
	for _, tid := range []uint64{1001, 1002} {
		require.Contains(t, tableSnapshots, tid)
		snapshots := tableSnapshots[tid]

		// Count unique timestamps
		uniqueTS := make(map[types.TS]bool)
		for _, ts := range snapshots {
			uniqueTS[ts] = true
		}

		assert.Equal(t, 2, len(uniqueTS), "Table %d should have exactly 2 unique timestamps after deduplication", tid)
		assert.True(t, uniqueTS[ts1], "Table %d should have ts1", tid)
		assert.True(t, uniqueTS[ts2], "Table %d should have ts2", tid)
	}
}

// TestPitrCompatibility tests that PITR functionality still works correctly
func TestPitrCompatibility(t *testing.T) {
	t.Run("GetTSReturnsFirstTimestamp", func(t *testing.T) {
		info := NewSnapshotInfo()
		ts1 := types.BuildTS(1000, 0)
		ts2 := types.BuildTS(2000, 0)
		ts3 := types.BuildTS(3000, 0)

		// Add multiple timestamps in different orders
		info.cluster = []types.TS{ts3, ts1, ts2} // unsorted
		info.account[1] = []types.TS{ts2, ts3}
		info.database[100] = []types.TS{ts3}
		info.tables[1001] = []types.TS{ts2, ts1}

		// GetTS should return the first (earliest) timestamp for PITR compatibility
		assert.Equal(t, ts3, info.GetTS(0, 0, 0))    // cluster (first in slice, not necessarily earliest)
		assert.Equal(t, ts2, info.GetTS(1, 0, 0))    // account
		assert.Equal(t, ts3, info.GetTS(0, 100, 0))  // database
		assert.Equal(t, ts2, info.GetTS(0, 0, 1001)) // table
	})

	t.Run("PitrInfoAlias", func(t *testing.T) {
		// Test that PitrInfo is correctly aliased to SnapshotInfo
		var pitr *PitrInfo = NewPitrInfo()
		assert.NotNil(t, pitr)

		ts := types.BuildTS(1000, 0)
		pitr.cluster = []types.TS{ts}
		assert.False(t, pitr.IsEmpty())
		assert.Equal(t, ts, pitr.GetTS(0, 0, 0))
	})
}

type snapshotColumnFaultFS struct {
	fileservice.FileService
	path   string
	offset int64
	fail   func() error
}

func (fs *snapshotColumnFaultFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if v.FilePath == fs.path {
		for _, entry := range v.Entries {
			if entry.Offset == fs.offset {
				return fs.fail()
			}
		}
	}
	return fs.FileService.Read(ctx, v)
}

func TestSnapshotMetaDroppedAccountCatalog(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const owner uint32 = 42
	ts := types.BuildTS(20, 0)
	drop := types.BuildTS(30, 1)
	// Use real objects so column selection, old layouts and mixed sources
	// exercise the same path as a checkpoint scan.
	write := func(name, kind string, level types.Enum, target uint64) objectio.ObjectStats {
		t.Helper()
		cols := []uint16{ColSName, ColTS, ColLevel, ColObjId}
		if kind != "" {
			cols = append(cols, ColKind)
		}
		b := batch.NewWithSize(len(cols))
		defer b.Clean(mp)
		for i, col := range cols {
			typ := types.T_varchar.ToType()
			if int(col) < len(snapshotSchemaTypes) {
				typ = snapshotSchemaTypes[col]
			}
			b.Vecs[i] = vector.NewVec(typ)
		}
		require.NoError(t, vector.AppendBytes(b.Vecs[0], []byte(name), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[1], ts.Physical(), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[2], level, false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[3], target, false, mp))
		if kind != "" {
			require.NoError(t, vector.AppendBytes(b.Vecs[4], []byte(kind), false, mp))
		}
		b.SetRowCount(1)
		writer := ioutil.ConstructWriter(0, cols, -1, false, false, fs)
		_, err := writer.WriteBatch(b)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		return writer.GetObjectStats()
	}
	ordinary := write("same", "user", SnapshotTypeAccount, uint64(owner))
	add := func(sm *SnapshotMeta, id uint64, obj objectio.ObjectStats) {
		if sm.objects[id] == nil {
			sm.objects[id] = make(objectIndex)
		}
		sm.objects[id][*obj.ObjectName().ObjectId()] = &objectInfo{stats: obj}
	}
	makeMeta := func() *SnapshotMeta {
		sm := NewSnapshotMeta()
		sm.tables[owner] = make(map[uint64]*tableInfo)
		for i, name := range []string{catalog.MO_SNAPSHOTS, catalog.MO_USER, "mo_role"} {
			id := uint64(i + 100)
			table := &tableInfo{
				tid: id, dbID: catalog.MO_CATALOG_ID, accountID: owner,
				createAt: types.BuildTS(10, 0), deleteAt: drop,
				pk: (types.Tuple{owner, catalog.MO_CATALOG, name}).ErrString(nil),
			}
			sm.tables[owner][id] = table
			sm.tableIDIndex[id] = table
		}
		sm.snapshotTableIDs[100] = struct{}{}
		add(sm, 100, ordinary)
		return sm
	}
	scan := func(t *testing.T, sm *SnapshotMeta) *SnapshotInfo {
		t.Helper()
		result, err := sm.GetSnapshot(ctx, "test", fs, mp)
		require.NoError(t, err)
		return result
	}

	t.Run("dropped", func(t *testing.T) {
		sm := makeMeta()
		require.Empty(t, scan(t, sm).account)
	})
	t.Run("dropped catalog metadata is replaced before releasing its source", func(t *testing.T) {
		sm := makeMeta()
		require.NoError(t, sm.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
		require.Equal(t, map[uint64]bool{100: true}, sm.PendingSnapshotTables())

		// A dropped tenant's snapshot table can be the last object represented
		// in snapshot metadata. Persist an empty generation so cold replay does
		// not select an older .snap that still references the removed object.
		const name = "gc/pending-snapshot-metadata"
		size, err := sm.SaveMeta(name, fs)
		require.NoError(t, err)
		require.NotZero(t, size)
		cold := NewSnapshotMeta()
		require.NoError(t, cold.ReadMeta(ctx, name, fs))
		require.Empty(t, cold.objects)

		// The caller clears this marker only after publishing the replacement
		// snapshot and registering the scan files with WAL.
		sm.SnapshotScanCommitted()
		require.Empty(t, sm.PendingSnapshotTables())
	})
	t.Run("catalog read failure", func(t *testing.T) {
		sm := makeMeta()
		sm.tableIDIndex[200] = &tableInfo{tid: 200, accountID: catalog.System_Account}
		add(sm, 200, write("retained", "user", SnapshotTypeAccount, 77))
		loc := ordinary.ObjectLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		require.NoError(t, err)
		block := meta.MustDataMeta().GetBlockMeta(0)
		readErr := errors.New("snapshot column unavailable")
		fault := &snapshotColumnFaultFS{
			FileService: fs, path: ordinary.ObjectName().String(),
			fail: func() error { return readErr },
		}
		for _, col := range []uint16{ColSName, ColKind} {
			fault.offset = int64(block.ColumnMeta(col).Location().Offset())
			result, err := sm.GetSnapshot(ctx, "test", fault, mp)
			require.NoError(t, err)
			require.Equal(t, []types.TS{ts}, result.account[owner])
			require.Equal(t, []types.TS{ts}, result.account[77])
		}
		// A required column must still abort the scan without partial results.
		fault.offset = int64(block.ColumnMeta(ColTS).Location().Offset())
		result, err := sm.GetSnapshot(ctx, "test", fault, mp)
		require.ErrorIs(t, err, readErr)
		require.Nil(t, result)

		canceled, cancel := context.WithCancel(ctx)
		defer cancel()
		fault.offset = int64(block.ColumnMeta(ColKind).Location().Offset())
		fault.fail = func() error {
			cancel()
			return readErr
		}
		result, err = sm.GetSnapshot(canceled, "test", fault, mp)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, result)

		result = scan(t, sm)
		require.Empty(t, result.account[owner])
		require.Equal(t, []types.TS{ts}, result.account[77])
	})
	t.Run("backup before drop", func(t *testing.T) {
		result, err := makeMeta().GetSnapshot(ctx, "test", fs, mp, ts)
		require.NoError(t, err)
		require.Equal(t, []types.TS{ts}, result.cluster)
		require.Equal(t, []types.TS{ts}, result.account[owner])
	})
	t.Run("pending tombstone", func(t *testing.T) {
		sm := makeMeta()
		id := objectio.NewObjectid()
		tombstone := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		sm.tombstones[100] = objectIndex{
			*tombstone.ObjectName().ObjectId(): {stats: *tombstone},
		}
		require.Equal(t, []types.TS{ts}, scan(t, sm).account[owner])
	})
	t.Run("sys same name target and timestamp", func(t *testing.T) {
		sm := makeMeta()
		sm.tableIDIndex[200] = &tableInfo{tid: 200, accountID: catalog.System_Account}
		add(sm, 200, ordinary)
		require.Equal(t, []types.TS{ts}, scan(t, sm).account[owner])
	})
	for name, change := range map[string]func(*SnapshotMeta){
		"live":              func(sm *SnapshotMeta) { sm.tableIDIndex[100].deleteAt = types.TS{} },
		"unknown owner":     func(sm *SnapshotMeta) { delete(sm.tableIDIndex, 100) },
		"missing principal": func(sm *SnapshotMeta) { delete(sm.tables[owner], 102) },
		"unknown creation":  func(sm *SnapshotMeta) { sm.tableIDIndex[101].createAt = types.TS{} },
		"different commit":  func(sm *SnapshotMeta) { sm.tableIDIndex[101].deleteAt = types.BuildTS(30, 2) },
		"outside lifetime":  func(sm *SnapshotMeta) { sm.tableIDIndex[100].createAt = types.BuildTS(21, 0) },
		"after drop": func(sm *SnapshotMeta) {
			for _, table := range sm.tables[owner] {
				table.deleteAt = types.BuildTS(15, 0)
			}
		},
		"replacement": func(sm *SnapshotMeta) {
			replacement := *sm.tableIDIndex[100]
			replacement.tid, replacement.deleteAt = 103, types.TS{}
			sm.tables[owner][103] = &replacement
			sm.tableIDIndex[103] = &replacement
		},
	} {
		t.Run(name, func(t *testing.T) {
			sm := makeMeta()
			change(sm)
			require.Equal(t, []types.TS{ts}, scan(t, sm).account[owner])
		})
	}
	for _, tc := range []struct {
		name, kind string
		level      types.Enum
		target     uint64
	}{
		{"legacy", "", SnapshotTypeAccount, 42},
		{"ccpr_task_1", "user", SnapshotTypeAccount, 42},
		{"unknown", "other", SnapshotTypeAccount, 42},
		{"different", "user", SnapshotTypeAccount, 43},
		{"branch", "branch", SnapshotTypeTable, 555},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sm := makeMeta()
			add(sm, 100, write(tc.name, tc.kind, tc.level, tc.target))
			result := scan(t, sm)
			require.NotEmpty(t, result.account[owner])
			if tc.level == SnapshotTypeTable {
				require.Equal(t, []types.TS{ts}, result.tables[tc.target])
			} else if tc.target != uint64(owner) {
				require.Equal(t, []types.TS{ts}, result.account[uint32(tc.target)])
			} else {
				require.Len(t, result.account[owner], 2)
			}
		})
	}
}
