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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type scriptedCKPDataReader struct {
	reads  int
	failAt int
}

func (r *scriptedCKPDataReader) Read(context.Context, *batch.Batch, *mpool.MPool) (bool, error) {
	if r.reads == r.failAt {
		return false, errors.New("checkpoint reader failure")
	}
	r.reads++
	return true, nil
}

func (*scriptedCKPDataReader) Reset(context.Context) {}

func TestSnapshotMetaPropagatesCheckpointReaderErrors(t *testing.T) {
	// One catalog pass followed by special-table data and tombstones.
	for _, failAt := range []int{0, 1, 2} {
		t.Run("fail-at-"+strconv.Itoa(failAt), func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			reader := &CKPReader{
				mp:            mp,
				ckpDataReader: &scriptedCKPDataReader{failAt: failAt},
			}
			meta := NewSnapshotMeta()
			if failAt >= 1 {
				meta.snapshotTableIDs[1] = struct{}{}
			}
			err := meta.Update(
				context.Background(),
				nil,
				reader,
				types.TS{},
				types.TS{},
				"test",
			)
			require.Error(t, err)
		})
	}
}

type snapshotUpdateRetryReader struct {
	reads int
}

func (r *snapshotUpdateRetryReader) Read(_ context.Context, bat *batch.Batch, mp *mpool.MPool) (bool, error) {
	switch r.reads {
	case 0:
		r.reads++
		return true, nil
	case 1:
		r.reads++
		stats := objectio.NewObjectStats()
		if err := objectio.SetObjectStatsObjectName(stats, objectio.MockObjectName()); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_Accout_Idx], uint32(1), false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_DB_Idx], uint64(1), false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_Table_Idx], uint64(1), false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_ObjectType_Idx], ckputil.ObjectType_Data, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendBytes(bat.Vecs[ckputil.TableObjectsAttr_ID_Idx], stats[:], false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_CreateTS_Idx], types.BuildTS(1, 0), false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], types.TS{}, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[ckputil.TableObjectsAttr_PhysicalAddr_Idx], types.Rowid{}, false, mp); err != nil {
			return false, err
		}
		bat.SetRowCount(1)
		return false, nil
	default:
		return false, errors.New("checkpoint reader failure after snapshot update")
	}
}

func (*snapshotUpdateRetryReader) Reset(context.Context) {}

func TestSnapshotMetaUpdateRollsBackPartialRetryState(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	reader := &CKPReader{
		mp:            mp,
		ckpDataReader: &snapshotUpdateRetryReader{},
	}
	meta := NewSnapshotMeta()
	meta.snapshotTableIDs[1] = struct{}{}
	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(stats, objectio.MockObjectName()))
	object := &objectInfo{stats: *stats, createAt: types.BuildTS(1, 0)}
	meta.objects[1] = objectIndex{*stats.ObjectName().ObjectId(): object}
	meta.tombstones[1] = objectIndex{*stats.ObjectName().ObjectId(): object}
	meta.pitr.tid = 2
	meta.pitr.objects[*stats.ObjectName().ObjectId()] = object
	meta.iscp.tid = 3
	meta.iscp.tombstones[*stats.ObjectName().ObjectId()] = object
	table := &tableInfo{accountID: 1, dbID: 1, tid: 1, pk: "existing"}
	meta.tables[1] = map[uint64]*tableInfo{1: table}
	meta.tableIDIndex[1] = table
	meta.liveNames[table.pk] = table.tid

	err := meta.Update(
		context.Background(),
		nil,
		reader,
		types.TS{},
		types.BuildTS(2, 0),
		"retry",
	)
	require.ErrorContains(t, err, "checkpoint reader failure after snapshot update")
	require.Len(t, meta.objects, 1)
	require.Len(t, meta.tombstones, 1)
	require.Equal(t, table.tid, meta.liveNames[table.pk])
	require.Equal(t, table, meta.tables[1][1])
	require.Equal(t, table, meta.tableIDIndex[1])
	require.Equal(t, table, meta.lookupTable(meta.owner(table.pk)))
}

func TestSnapshotMetaCloneRestore(t *testing.T) {
	meta := NewSnapshotMeta()
	info := &tableInfo{accountID: 1, dbID: 2, tid: 1, pk: "pk"}
	meta.tables[1] = map[uint64]*tableInfo{1: info}
	meta.tableIDIndex[1] = info
	meta.liveNames["pk"] = info.tid
	meta.objects[1] = objectIndex{{}: {createAt: types.BuildTS(10, 0)}}
	meta.snapshotTableIDs[1] = struct{}{}
	meta.aobjDelTsMap[types.BuildTS(1, 0)] = struct{}{}
	meta.pitr.tid = 2
	snapshot := meta.Clone()

	delete(meta.snapshotTableIDs, 1)
	delete(meta.aobjDelTsMap, types.BuildTS(1, 0))
	meta.pitr.tid = 3
	meta.liveNames["pk"] = 2
	meta.tableIDIndex[1].deleteAt = types.BuildTS(20, 0)
	meta.objects[1][objectio.ObjectId{}].deleteAt = types.BuildTS(20, 0)
	meta.RestoreFrom(snapshot)

	require.Contains(t, meta.snapshotTableIDs, uint64(1))
	require.Contains(t, meta.aobjDelTsMap, types.BuildTS(1, 0))
	require.Equal(t, uint64(2), meta.pitr.tid)
	require.Equal(t, uint64(1), meta.liveNames["pk"])
	require.Empty(t, meta.tableIDIndex[1].deleteAt)
	require.Empty(t, meta.objects[1][objectio.ObjectId{}].deleteAt)
	require.Same(t, meta.tables[1][1], meta.tableIDIndex[1])
	require.Same(t, meta.tableIDIndex[1], meta.lookupTable(meta.owner("pk")))

	meta.tableIDIndex[1].deleteAt = types.BuildTS(30, 0)
	meta.objects[1][objectio.ObjectId{}].deleteAt = types.BuildTS(30, 0)
	require.Equal(t, types.BuildTS(30, 0), meta.tables[1][1].deleteAt)
	require.Empty(t, snapshot.tableIDIndex[1].deleteAt, "Clone must remain independent")
	require.Empty(t, snapshot.objects[1][objectio.ObjectId{}].deleteAt)
	require.Equal(t, uint64(1), snapshot.liveNames["pk"])
}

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

func TestSnapshotMetaGetSnapshotSkipsPersistedAborts(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	input := batch.NewWithSize(len(snapshotSchemaTypes) + 2)
	for i, typ := range snapshotSchemaTypes {
		input.Vecs[i] = vector.NewVec(typ, mp)
	}
	input.Vecs[len(snapshotSchemaTypes)] = vector.NewVec(objectio.TSType, mp)
	input.Vecs[len(snapshotSchemaTypes)+1] = vector.NewVec(types.T_bool.ToType(), mp)
	for row, ts := range []int64{100, 200} {
		require.NoError(t, vector.AppendFixed(input.Vecs[ColSnapshotId], uint64(row+1), false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[ColSName], []byte("snapshot"), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[ColTS], ts, false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[ColLevel], types.Enum(SnapshotTypeCluster), false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[ColAccountName], nil, false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[ColDatabaseName], nil, false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[ColTableName], nil, false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[ColObjId], uint64(0), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[len(snapshotSchemaTypes)], types.BuildTS(1, 0), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[len(snapshotSchemaTypes)+1], row == 0, false, mp))
	}
	input.SetRowCount(2)
	seqnums := make([]uint16, 0, len(snapshotSchemaTypes)+2)
	for i := range snapshotSchemaTypes {
		seqnums = append(seqnums, uint16(i))
	}
	seqnums = append(seqnums, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)
	writer := ioutil.ConstructWriter(0, seqnums, -1, false, false, fs)
	writer.SetAppendable()
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats(objectio.WithAppendable())
	input.Clean(mp)

	sm := NewSnapshotMeta()
	const tableID = uint64(1)
	sm.objects[tableID] = objectIndex{
		*stats.ObjectName().ObjectId(): {stats: stats},
	}
	snapshots, err := sm.GetSnapshot(ctx, "test", fs, mp)
	require.NoError(t, err)
	require.Equal(t, []types.TS{types.BuildTS(200, 0)}, snapshots.cluster)
}

func TestDatabaseSnapshotsKeepRoutineCatalogGenerations(t *testing.T) {
	const owner uint32 = 10
	const other uint32 = 11
	snapshotTS := types.BuildTS(20, 0)
	snapshots := NewSnapshotInfo()
	snapshots.database[100] = []types.TS{snapshotTS}
	snapshots.databaseCatalog[owner] = []types.TS{snapshotTS}
	pitr := NewSnapshotInfo()
	meta := NewSnapshotMeta()
	add := func(account uint32, id uint64, name string) {
		table := &tableInfo{
			accountID: account,
			dbID:      catalog.MO_CATALOG_ID,
			tid:       id,
			createAt:  types.BuildTS(10, 0),
			deleteAt:  types.BuildTS(30, 0),
			pk:        (types.Tuple{account, catalog.MO_CATALOG, name}).ErrString(nil),
		}
		if meta.tables[account] == nil {
			meta.tables[account] = make(map[uint64]*tableInfo)
		}
		meta.tables[account][id] = table
		meta.tableIDIndex[id] = table
	}
	for i, name := range []string{
		catalog.MO_STORED_PROCEDURE, "mo_user_defined_function", "mo_function_revisions",
		catalog.MO_USER, "mo_role", "mo_user_grant", catalog.MODatabaseDefaults,
	} {
		add(owner, uint64(1000+i), name)
	}
	add(other, 2000, catalog.MO_STORED_PROCEDURE)
	add(owner, 2001, "mo_sessions")
	byTable, bounds := meta.AccountToTableSnapshots(snapshots, pitr)
	for id := uint64(1000); id <= 1006; id++ {
		require.Equal(t, []types.TS{snapshotTS}, byTable[id])
		table := meta.tableIDIndex[id]
		require.True(t, ObjectIsSnapshotRefers(new(objectio.ObjectStats), bounds[id], &table.createAt, &table.deleteAt, byTable[id]))
	}
	require.Empty(t, byTable[2000])
	require.Empty(t, byTable[2001])
	require.NoError(t, meta.MergeTableInfo(snapshots, pitr))
	for id := uint64(1000); id <= 1006; id++ {
		require.Contains(t, meta.tableIDIndex, id)
	}
	require.NotContains(t, meta.tableIDIndex, uint64(2000))
	require.NotContains(t, meta.tableIDIndex, uint64(2001))

	// Catalog generation replacement must keep the same PITR bound used by
	// object GC even when PITR is registered for the user database only.
	pitr.database[100] = []types.TS{snapshotTS}
	require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), pitr))
	require.Len(t, meta.tableIDIndex, 7)
	require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), NewSnapshotInfo()))
	require.Empty(t, meta.tableIDIndex)
}

// TestAccountToTableSnapshots tests the core logic of snapshot distribution
func TestAccountToTableSnapshots(t *testing.T) {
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

	t.Run("AllMoCatalogTablesUseGlobalPitrLowerBound", func(t *testing.T) {
		const catalogTableID = uint64(5001)
		const userTableID = uint64(5002)
		const userDatabaseID = uint64(100)
		catalogMeta := &SnapshotMeta{
			tableIDIndex: map[uint64]*tableInfo{
				catalogTableID: {
					accountID: uint32(catalog.System_Account),
					dbID:      catalog.MO_CATALOG_ID,
					tid:       catalogTableID,
				},
				userTableID: {
					accountID: 7,
					dbID:      userDatabaseID,
					tid:       userTableID,
				},
			},
		}
		snapshots := NewSnapshotInfo()
		pitr := NewPitrInfo()
		globalLowerBound := types.BuildTS(1000, 0)
		legacySysLowerBound := types.BuildTS(2000, 0)
		userLowerBound := types.BuildTS(3000, 0)
		pitr.account[42] = []types.TS{globalLowerBound}
		pitr.database[catalog.MO_CATALOG_ID] = []types.TS{legacySysLowerBound}
		pitr.database[userDatabaseID] = []types.TS{userLowerBound}

		_, tablePitrs := catalogMeta.AccountToTableSnapshots(snapshots, pitr)

		require.NotNil(t, tablePitrs[catalogTableID])
		require.Equal(t, globalLowerBound, *tablePitrs[catalogTableID])
		require.NotNil(t, tablePitrs[userTableID])
		require.Equal(t, userLowerBound, *tablePitrs[userTableID])
	})

	t.Run("RestoreCatalogsRetainTenantSnapshots", func(t *testing.T) {
		const pitrTableID = uint64(5004)
		const originTableID = uint64(5001)
		const tenantTableID = uint64(5002)
		const metadataTableID = uint64(5003)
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
			pitrTableID:     catalogInfo(pitrTableID, catalog.MO_PITR),
			originTableID:   catalogInfo(originTableID, catalog.MO_BRANCH_ORIGIN),
			metadataTableID: catalogInfo(metadataTableID, catalog.MO_BRANCH_METADATA),
			tenantTableID:   {tid: tenantTableID, dbID: 42, accountID: 7},
		}}
		meta.tables = map[uint32]map[uint64]*tableInfo{catalog.System_Account: {
			pitrTableID:     meta.tableIDIndex[pitrTableID],
			originTableID:   meta.tableIDIndex[originTableID],
			metadataTableID: meta.tableIDIndex[metadataTableID],
		}}
		pitr := NewPitrInfo()
		require.NoError(t, meta.MergeTableInfo(snapshots, pitr))
		tableSnapshots, _ := meta.AccountToTableSnapshots(snapshots, pitr)
		for _, id := range []uint64{originTableID, metadataTableID, pitrTableID} {
			require.Equal(t, []types.TS{accountAt, tableAt}, tableSnapshots[id], "table %d", id)
		}
		pitr.account[7] = []types.TS{accountAt}
		require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), pitr))
		require.Contains(t, meta.tableIDIndex, originTableID)
		require.Contains(t, meta.tableIDIndex, metadataTableID)
		require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
		require.NotContains(t, meta.tableIDIndex, originTableID)
		require.NotContains(t, meta.tableIDIndex, metadataTableID)
		require.NotContains(t, meta.tableIDIndex, pitrTableID)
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

type policyReadCounter struct {
	fileservice.FileService
	name  string
	reads int
}

func (fs *policyReadCounter) Read(ctx context.Context, v *fileservice.IOVector) error {
	if v.FilePath == fs.name {
		fs.reads++
	}
	return fs.FileService.Read(ctx, v)
}

type historyCheckpoint struct {
	loc        objectio.Location
	start, end types.TS
}

func (c historyCheckpoint) GetStart() types.TS             { return c.start }
func (c historyCheckpoint) GetEnd() types.TS               { return c.end }
func (c historyCheckpoint) IsCompact() bool                { return false }
func (c historyCheckpoint) GetLocation() objectio.Location { return c.loc }
func (c historyCheckpoint) GetVersion() uint32             { return CheckpointCurrentVersion }

func writeHistoryCheckpoint(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, tid uint64, objects objectIndex) (historyCheckpoint, []string) {
	t.Helper()
	b := ckputil.NewObjectListBatch(mp)
	defer b.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	for id, obj := range objects {
		packer.Reset()
		ckputil.EncodeCluser(packer, tid, ckputil.ObjectType_Data, &id, false)
		for i, v := range []any{uint32(0), uint64(catalog.MO_CATALOG_ID), tid, ckputil.ObjectType_Data, obj.stats[:], obj.createAt, obj.deleteAt, packer.Bytes()} {
			require.NoError(t, vector.AppendAny(b.Vecs[i], v, false, mp))
		}
	}
	b.SetRowCount(len(objects))
	sinker := ckputil.NewDataSinker(mp, fs)
	defer sinker.Close()
	require.NoError(t, sinker.Write(t.Context(), b))
	loc, files, err := NewCheckpointDataWithSinker(sinker, mp).Sync(t.Context(), fs)
	require.NoError(t, err)
	return historyCheckpoint{loc: loc}, append(files, loc.Name().String())
}

func TestPitrHistorySurvivesCompactionAndReplay(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	now := time.Unix(10000, 0)
	cutoff := types.BuildTS(now.Add(-time.Hour).UnixNano(), 0)
	retired := types.BuildTS(now.Add(-time.Minute).UnixNano(), 0)
	meta := NewSnapshotMeta()
	meta.pitr.tid = 500
	// Omit names entirely. Only the visible UUID and its current
	// (shortened) range can grant retention, including after a restart.
	segment := objectio.NewSegmentid()
	write := func(policy byte, level string, id uint64, deleted types.TS, aborted bool) {
		t.Helper()
		seq := []uint16{ColPitrId, ColPitrCreateTime, ColPitrLevel, ColPitrObjId, ColPitrLength, ColPitrUnit, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT}
		input := batch.NewWithSize(len(seq))
		defer input.Clean(mp)
		for i, typ := range []types.T{types.T_uuid, types.T_int64, types.T_varchar, types.T_uint64, types.T_uint8, types.T_varchar, types.T_TS, types.T_bool} {
			input.Vecs[i] = vector.NewVec(typ.ToType(), mp)
		}
		require.NoError(t, vector.AppendFixed(input.Vecs[0], types.Uuid{policy}, false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int64(1), false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[2], []byte(level), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[3], id, false, mp))
		length := uint8(1)
		if !deleted.IsEmpty() {
			length = 2
		}
		require.NoError(t, vector.AppendFixed(input.Vecs[4], length, false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[5], []byte("h"), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[6], types.BuildTS(2, 0), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[7], aborted, false, mp))
		input.SetRowCount(1)
		writer := ioutil.ConstructWriterWithSegmentID(segment, uint16(len(meta.pitr.objects)), 0, seq, -1, false, false, fs, nil)
		writer.SetAppendable()
		_, err := writer.WriteBatch(input)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		stats := writer.GetObjectStats(objectio.WithAppendable())
		meta.pitr.objects[*stats.ObjectName().ObjectId()] = &objectInfo{stats: stats, createAt: types.BuildTS(1, 0), deleteAt: deleted}
	}
	write(1, PitrLevelTable, 11, retired, false)
	write(1, PitrLevelTable, 12, retired, false)
	write(1, PitrLevelTable, 13, types.TS{}, false)
	write(2, PitrLevelDatabase, 21, retired, false)
	write(2, PitrLevelDatabase, 22, types.TS{}, false)
	write(3, PitrLevelTable, 31, retired, false)
	write(1, PitrLevelTable, 14, retired, true)
	write(1, PitrLevelTable, 15, cutoff, false)
	_, err := meta.SaveMeta("pitr-history", fs)
	require.NoError(t, err)
	meta.indexTable(&tableInfo{tid: 500, pk: "mo_pitr"})
	_, err = meta.SaveTableInfo("pitr.acct", fs)
	require.NoError(t, err)
	// Restore onto an isolated file service with only the selected dependencies.
	dst, err := fileservice.NewMemoryFS("pitr-restore", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer dst.Close(ctx)
	copyFile := func(name string) {
		t.Helper()
		v := fileservice.IOVector{FilePath: name, Entries: []fileservice.IOEntry{{Size: -1}}}
		require.NoError(t, fs.Read(ctx, &v))
		defer v.Release()
		data := v.Entries[0].Data
		require.NoError(t, dst.Write(ctx, fileservice.IOVector{FilePath: name, Entries: []fileservice.IOEntry{{Data: data, Size: int64(len(data))}}}))
	}
	copyFile("pitr-history")
	copyFile("pitr.acct")
	locations, committed, err := LoadGCBackupLocations(ctx, "pitr-history", "pitr.acct", fs, dst, now, GCBackupHistory{})
	require.NoError(t, err)
	require.True(t, committed)

	for _, loc := range locations {
		copyFile(loc.Name().String())
	}
	restored, err := LoadScanMeta(ctx, "pitr-history", "pitr.acct", dst)
	require.NoError(t, err)
	policies, err := restored.GetPITR(ctx, "", now, dst, mp)
	require.NoError(t, err)
	require.Equal(t, map[uint64][]types.TS{11: {cutoff}, 12: {cutoff}, 13: {cutoff}}, policies.tables)
	require.Equal(t, map[uint64][]types.TS{21: {cutoff}, 22: {cutoff}}, policies.database)
	require.Len(t, locations, 7)
	writeCatalog := func(t *testing.T, appendable bool, table catalog.Table, drop types.TS) (historyCheckpoint, objectio.ObjectStats) {
		t.Helper()
		packer := types.NewPacker()
		defer packer.Close()
		row, err := catalog.GenCreateTableTuple(table, mp, packer)
		require.NoError(t, err)
		defer row.Clean(mp)
		seq := make([]uint16, len(row.Vecs), len(row.Vecs)+2)
		for i := range seq {
			seq[i] = uint16(i)
		}
		if appendable {
			commit := vector.NewVec(objectio.TSType, mp)
			abort := vector.NewVec(types.T_bool.ToType(), mp)
			row.Vecs = append(row.Vecs, commit, abort)
			require.NoError(t, vector.AppendFixed(commit, types.BuildTS(2, 0), false, mp))
			require.NoError(t, vector.AppendFixed(abort, false, false, mp))
			seq = append(seq, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)
		}
		w := ioutil.ConstructWriter(0, seq, -1, false, false, fs)
		if appendable {
			w.SetAppendable()
		}
		_, err = w.WriteBatch(row)
		require.NoError(t, err)
		_, _, err = w.Sync(ctx)
		require.NoError(t, err)
		stats := w.GetObjectStats()
		if appendable {
			stats = w.GetObjectStats(objectio.WithAppendable())
		}
		c, files := writeHistoryCheckpoint(t, fs, mp, catalog.MO_TABLES_ID, objectIndex{*stats.ObjectName().ObjectId(): {stats: stats, createAt: types.BuildTS(1, 0), deleteAt: drop}})
		for _, f := range files {
			copyFile(f)
		}
		return c, stats
	}
	child := catalog.Table{TableId: 90, DatabaseId: 50, DatabaseName: "db", TableName: "child"}
	t.Run("adding a policy does not reread earlier files", func(t *testing.T) {
		empty := NewSnapshotMeta()
		_, err := empty.SaveMeta("no-policies.snap", fs)
		require.NoError(t, err)
		var replay GCBackupHistory
		var firstReads int
		for _, num := range []uint16{2, 4} {
			id := *objectio.BuildObjectName(segment, num).ObjectId()
			entry, _ := writeHistoryCheckpoint(t, fs, mp, 500, objectIndex{id: meta.pitr.objects[id]})
			replay.Policies = append(replay.Policies, entry)
			counter := &policyReadCounter{FileService: fs, name: objectio.BuildObjectName(segment, 2).String()}
			refs, ok, err := LoadGCBackupLocations(ctx, "no-policies.snap", "pitr.acct", counter, fs, now, replay)
			require.NoError(t, err)
			require.True(t, ok)
			require.Len(t, refs, len(replay.Policies))
			if len(replay.Policies) == 1 {
				require.Positive(t, counter.reads)
				firstReads = counter.reads
			} else {
				require.Equal(t, firstReads, counter.reads)
			}
		}
	})
	t.Run("policy table created after saved scan", func(t *testing.T) {
		empty := NewSnapshotMeta()
		_, err := empty.SaveMeta("before-ddl.snap", fs)
		require.NoError(t, err)
		_, err = empty.SaveTableInfo("before-ddl.acct", fs)
		require.NoError(t, err)
		copyFile("before-ddl.snap")
		copyFile("before-ddl.acct")
		ddl, stats := writeCatalog(t, true, catalog.Table{TableId: 500, DatabaseId: catalog.MO_CATALOG_ID, DatabaseName: catalog.MO_CATALOG, TableName: catalog.MO_PITR}, types.TS{})
		ddl.end = types.BuildTS(10, 0)
		policy, files := writeHistoryCheckpoint(t, fs, mp, 500, meta.pitr.objects)
		policy.start, policy.end = ddl.end.Next(), types.BuildTS(now.UnixNano(), 0)
		for _, f := range files {
			copyFile(f)
		}
		entries := []GCBackupCheckpoint{ddl, policy}
		refs, ok, err := LoadGCBackupLocations(ctx, "before-ddl.snap", "before-ddl.acct", fs, dst, now, GCBackupHistory{Policies: entries})
		require.NoError(t, err)
		require.True(t, ok)
		require.ElementsMatch(t, locations, refs)
		copyFile(stats.ObjectName().String())
		scan, err := LoadScanMeta(ctx, "before-ddl.snap", "before-ddl.acct", dst)
		require.NoError(t, err)
		for _, entry := range entries {
			reader, err := GetCheckpointReader(ctx, "", dst, entry.GetLocation(), entry.GetVersion())
			require.NoError(t, err)
			require.NoError(t, scan.Update(ctx, dst, reader, entry.GetStart(), entry.GetEnd(), t.Name()))
		}
		got, err := scan.GetPITR(ctx, "", now, dst, mp)
		require.NoError(t, err)
		require.Equal(t, policies.tables, got.tables)
		require.Equal(t, policies.database, got.database)
	})
	t.Run("caught up ownership", func(t *testing.T) {
		c, stats := writeCatalog(t, true, child, retired)
		replay := GCBackupHistory{Parents: []GCBackupCheckpoint{c}}
		refs, ok, err := LoadGCBackupLocations(ctx, "pitr-history", "pitr.acct", fs, dst, now, replay)
		require.NoError(t, err)
		require.True(t, ok)
		require.Contains(t, refs, stats.ObjectLocation())
		recoverParents := func() error {
			reader := NewCKPReaderWithTableID_V2(c.GetVersion(), c.loc, catalog.MO_TABLES_ID, mp, dst)
			return restored.ReplayPitrParents(ctx, dst, mp, policies.MinTS(), []*CKPReader{reader})
		}
		require.ErrorContains(t, recoverParents(), stats.ObjectName().String())
		copyFile(stats.ObjectName().String())
		require.NoError(t, recoverParents())
		expired, _, err := LoadGCBackupLocations(ctx, "pitr-history", "pitr.acct", fs, dst, now.Add(time.Hour), replay)
		require.NoError(t, err)
		require.NotContains(t, expired, stats.ObjectLocation())
	})
	t.Run("policy after scan", func(t *testing.T) {
		empty := NewSnapshotMeta()
		_, err := empty.SaveMeta("before-policy", fs)
		require.NoError(t, err)
		copyFile("before-policy")
		c, files := writeHistoryCheckpoint(t, fs, mp, 500, meta.pitr.objects)
		for _, f := range files {
			copyFile(f)
		}
		parent, stats := writeCatalog(t, false, child, retired)
		replay := GCBackupHistory{Parents: []GCBackupCheckpoint{parent}, Policies: []GCBackupCheckpoint{c}}
		refs, ok, err := LoadGCBackupLocations(ctx, "before-policy", "pitr.acct", fs, dst, now, replay)
		require.NoError(t, err)
		require.True(t, ok)
		require.ElementsMatch(t, append(locations, stats.ObjectLocation()), refs)
		// A repeated checkpoint can overlap the saved scan. Each file
		// belongs in the manifest once even when both restarts need it.
		overlap, ok, err := LoadGCBackupLocations(ctx, "pitr-history", "pitr.acct", fs, dst, now, replay)
		require.NoError(t, err)
		require.True(t, ok)
		require.ElementsMatch(t, refs, overlap)
		// Retire every visible policy in the next checkpoint. Both endpoints
		// are empty, but a bounded scan can publish and reopen the first one.
		removed := make(objectIndex)
		for id, obj := range meta.pitr.objects {
			if obj.deleteAt.IsEmpty() {
				retiredObj := *obj
				retiredObj.deleteAt = types.BuildTS(now.UnixNano()+1, 0)
				removed[id] = &retiredObj
			}
		}
		// This file first appears already retired in the last checkpoint.
		// The earlier policy must not pull it into the backup retroactively.
		late := objectio.NewObjectid()
		removed[late] = &objectInfo{
			stats:    *objectio.NewObjectStatsWithObjectID(&late, true, false, false),
			createAt: types.BuildTS(now.UnixNano(), 1),
			deleteAt: types.BuildTS(now.UnixNano()+1, 0),
		}
		drop, dropFiles := writeHistoryCheckpoint(t, fs, mp, 500, removed)
		for _, f := range dropFiles {
			copyFile(f)
		}
		replay.Policies = append(replay.Policies, drop)
		partial, ok, err := LoadGCBackupLocations(ctx, "before-policy", "pitr.acct", fs, dst, now, replay)
		require.NoError(t, err)
		require.True(t, ok)
		require.ElementsMatch(t, refs, partial)
		recoverPolicies := func() error {
			scan, err := LoadScanMeta(ctx, "before-policy", "pitr.acct", dst)
			require.NoError(t, err)
			reader, err := GetCheckpointReader(ctx, "", dst, c.loc, c.GetVersion())
			require.NoError(t, err)
			require.NoError(t, scan.Update(ctx, dst, reader, types.TS{}, types.BuildTS(now.UnixNano(), 0), t.Name()))
			got, err := scan.GetPITR(ctx, "", now, dst, mp)
			if err == nil {
				require.Equal(t, policies.tables, got.tables)
				require.Equal(t, policies.database, got.database)
				_, err = scan.SaveMeta("caught-up", dst)
				require.NoError(t, err)
				_, err = scan.SaveTableInfo("caught-up.acct", dst)
				require.NoError(t, err)
			}
			return err
		}
		missing := objectio.BuildObjectName(segment, 0).String()
		require.NoError(t, dst.Delete(ctx, missing))
		require.ErrorContains(t, recoverPolicies(), missing)
		copyFile(missing)
		require.NoError(t, recoverPolicies())
		// Restart after the first increment, before consuming the retirement.
		restart := func() error {
			caughtUp, err := LoadScanMeta(ctx, "caught-up", "caught-up.acct", dst)
			require.NoError(t, err)
			active, err := caughtUp.GetPITR(ctx, "", now, dst, mp)
			require.NoError(t, err)
			require.Equal(t, cutoff, active.MinTS())
			reader := NewCKPReaderWithTableID_V2(parent.GetVersion(), parent.loc, catalog.MO_TABLES_ID, mp, dst)
			return caughtUp.ReplayPitrParents(ctx, dst, mp, active.MinTS(), []*CKPReader{reader})
		}
		require.ErrorContains(t, restart(), stats.ObjectName().String())
		copyFile(stats.ObjectName().String())
		require.NoError(t, restart())
		final, err := LoadScanMeta(ctx, "caught-up", "caught-up.acct", dst)
		require.NoError(t, err)
		dropReader, err := GetCheckpointReader(ctx, "", dst, drop.loc, drop.GetVersion())
		require.NoError(t, err)
		require.NoError(t, final.Update(ctx, dst, dropReader, types.BuildTS(now.UnixNano(), 0), types.BuildTS(now.UnixNano()+1, 0), t.Name()))
		inactive, err := final.GetPITR(ctx, "", now, dst, mp)
		require.NoError(t, err)
		require.Empty(t, inactive.tables)
		require.Empty(t, inactive.database)
		require.Equal(t, types.TS{}, inactive.MinTS())
		expired, _, err := LoadGCBackupLocations(ctx, "before-policy", "pitr.acct", fs, dst, now.Add(time.Hour), replay)
		require.NoError(t, err)
		require.Len(t, expired, 2)
		require.NotContains(t, expired, stats.ObjectLocation())
	})
	expired, committed, err := LoadGCBackupLocations(ctx, "pitr-history", "pitr.acct", fs, dst, now.Add(time.Hour), GCBackupHistory{})
	require.NoError(t, err)
	require.True(t, committed)
	require.Len(t, expired, 2, "only the live successors remain after expiry")
	replay := NewSnapshotMeta()
	replay.pitr.tid = meta.pitr.tid
	require.NoError(t, replay.ReadMeta(ctx, "pitr-history", fs))
	for _, sm := range []*SnapshotMeta{meta, replay} {
		p, err := sm.GetPITR(ctx, "", now, fs, mp)
		require.NoError(t, err)
		require.Equal(t, map[uint64][]types.TS{11: {cutoff}, 12: {cutoff}, 13: {cutoff}}, p.tables)
		require.Equal(t, map[uint64][]types.TS{21: {cutoff}, 22: {cutoff}}, p.database)
		require.NoError(t, sm.MergeTableInfo(NewSnapshotInfo(), p))
		require.Len(t, sm.pitr.objects, 7)
		p, err = sm.GetPITR(ctx, "", now.Add(time.Hour), fs, mp)
		require.NoError(t, err)
		require.Len(t, p.tables, 1)
		require.Len(t, p.database, 1)
		require.NoError(t, sm.MergeTableInfo(NewSnapshotInfo(), p))
		require.Len(t, sm.pitr.objects, 2)
	}
}

func TestPitrPhysicalDependencies(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	for i, extra := range []api.SchemaExtra{
		{FeatureFlag: features.Partition, ParentTableID: 10},
		{FeatureFlag: features.IndexTable, ParentTableID: 11},
		{ParentTableID: 10},
	} {
		buf, err := extra.Marshal()
		require.NoError(t, err)
		require.NoError(t, vector.AppendBytes(v, buf, false, mp))
		require.Zero(t, pitrLogicalID(v, i))
		parent, err := pitrParent(v, i)
		require.NoError(t, err)
		require.Equal(t, []uint64{10, 11, 0}[i], parent)
	}

	meta := NewSnapshotMeta()
	p := NewPitrInfo()
	start := types.BuildTS(100, 0)
	p.tables[10] = []types.TS{start}
	p.tables[11] = []types.TS{types.BuildTS(105, 0)}
	drop := types.BuildTS(120, 0)
	meta.tableIDIndex = map[uint64]*tableInfo{
		10: {tid: 10, dbID: 50, accountID: 1, owner: pitrOwnership{logicalID: 9}, deleteAt: drop},
		11: {tid: 11, dbID: 50, accountID: 1, owner: pitrOwnership{parentID: 10}, deleteAt: drop},
		12: {tid: 12, dbID: 50, accountID: 1, owner: pitrOwnership{parentID: 11}, deleteAt: drop},
		13: {tid: 13, dbID: 50, accountID: 1, deleteAt: drop},
		14: {tid: 14, dbID: 51, accountID: 1, owner: pitrOwnership{parentID: 10}, deleteAt: drop},
		15: {tid: 15, dbID: 50, accountID: 2, owner: pitrOwnership{parentID: 10}, deleteAt: drop},
	}
	for id, table := range meta.tableIDIndex {
		if meta.tables[table.accountID] == nil {
			meta.tables[table.accountID] = make(map[uint64]*tableInfo)
		}
		meta.tables[table.accountID][id] = table
	}
	snapshots := NewSnapshotInfo()
	_, bounds := meta.AccountToTableSnapshots(snapshots, p)
	for _, id := range []uint64{10, 11, 12} {
		require.Equal(t, start, *bounds[id])
	}
	for _, id := range []uint64{13, 14, 15} {
		require.True(t, bounds[id].IsEmpty())
	}
	// The original physical row can already be gone on upgrade.
	delete(p.tables, 10)
	p.tables[9] = []types.TS{start}
	_, bounds = meta.AccountToTableSnapshots(snapshots, p)
	for _, id := range []uint64{10, 11, 12} {
		require.Equal(t, start, *bounds[id])
	}
	require.NoError(t, meta.MergeTableInfo(snapshots, p))
	require.Len(t, meta.tableIDIndex, 3)
	require.Contains(t, meta.tableIDIndex, uint64(12))
	require.NoError(t, meta.MergeTableInfo(snapshots, NewPitrInfo()))
	require.Empty(t, meta.tableIDIndex)
}

// A checkpoint records object creation and retirement, not each append.
type catalogCheckpointReader struct {
	t               *testing.T
	data, tombstone objectio.ObjectStats
	drop            types.TS
	done            bool
}

func (r *catalogCheckpointReader) Reset(context.Context) { r.done = false }

func (r *catalogCheckpointReader) Read(_ context.Context, b *batch.Batch, mp *mpool.MPool) (bool, error) {
	if r.done {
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
		{"tables", sm.saveTableInfo},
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

func TestLegacySnapshotDoesNotCertifyCatalog(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("legacy-snapshot", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	data := batch.NewBatchWithDeletesTypes(objectInfoSchemaTypes, mp)
	defer data.Close()
	delta := batch.NewBatchWithDeletesTypes(objectInfoSchemaTypes, mp)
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
			blocks, err := reader.LoadAllBlocks(ctx, mp)
			require.NoError(t, err)
			require.Len(t, blocks, count, path)
		}
		loaded, err := LoadScanMeta(ctx, snap, acct, fs)
		require.NoError(t, err)
		require.NotNil(t, loaded)
		return loaded
	}
	empty := roundTrip("empty", 1, 1)
	require.Empty(t, empty.GetAllTableIDs())
	_, err = LoadScanMeta(ctx, "empty.snap", "missing.acct", fs)
	require.Error(t, err)

	// Interior empty blocks must not shift the delete index or special tables.
	ts := types.BuildTS(42, 0)
	sm.aobjDelTsMap[ts] = struct{}{}
	require.Contains(t, roundTrip("deletes", 1, 3).aobjDelTsMap, ts)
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
	want := make([]objectio.Location, 1, 3)
	want[0] = stats.ObjectLocation()
	for num := range uint16(2) {
		id := *objectio.BuildObjectName(segment, num).ObjectId()
		pendingStats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
		sm.pendingCatalog.objects[id] = &objectInfo{stats: *pendingStats, createAt: ts}
		want = append(want, pendingStats.ObjectLocation())
	}
	pending := roundTrip("pending", 4, 5)
	require.Equal(t, sm.pendingCatalog.objects, pending.pendingCatalog.objects)
	locations, committed, err := LoadGCBackupLocations(ctx, "pending.snap", "pending.acct", fs, fs, time.Now(), GCBackupHistory{})
	require.NoError(t, err)
	require.True(t, committed)
	require.ElementsMatch(t, want, locations)
	require.NoError(t, pending.ReadMeta(ctx, "empty.snap", fs))
	require.Empty(t, pending.pendingCatalog.objects)

}

func TestSnapshotMetaCatalogSpansCheckpoints(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	packer := types.NewPacker()
	defer packer.Close()
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	write := func(b *batch.Batch, tombstone bool, commits ...int64) objectio.ObjectStats {
		t.Helper()
		defer b.Clean(mp)
		seq := make([]uint16, len(b.Vecs), len(b.Vecs)+2)
		for i := range seq {
			seq[i] = uint16(i)
		}
		commit := vector.NewVec(objectio.TSType, mp)
		abort := vector.NewVec(types.T_bool.ToType(), mp)
		b.Vecs = append(b.Vecs, commit, abort)
		for _, n := range commits {
			require.NoError(t, vector.AppendFixed(commit, ts(n), false, mp))
			require.NoError(t, vector.AppendFixed(abort, false, false, mp))
		}
		writer := ioutil.ConstructWriter(0, append(seq, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT), -1, false, tombstone, fs)
		writer.SetAppendable()
		_, err := writer.WriteBatch(b)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		return writer.GetObjectStats(objectio.WithAppendable())
	}
	row := func(id uint64) *batch.Batch {
		b, err := catalog.GenCreateTableTuple(catalog.Table{
			TableId: id, DatabaseId: 50, DatabaseName: "db", TableName: "t",
		}, mp, packer)
		require.NoError(t, err)
		return b
	}
	data := row(100)
	next := row(101)
	_, err := data.AppendWithCopy(ctx, mp, next)
	require.NoError(t, err)
	next.Clean(mp)
	tomb := batch.NewWithSize(2)
	tomb.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	tomb.Vecs[1] = vector.NewVec(catalog.MoTablesTypes[catalog.MO_TABLES_CPKEY_IDX], mp)
	require.NoError(t, vector.AppendFixed(tomb.Vecs[0], types.Rowid{}, false, mp))
	require.NoError(t, vector.AppendBytes(tomb.Vecs[1], data.Vecs[catalog.MO_TABLES_CPKEY_IDX].GetBytesAt(0), false, mp))
	tomb.SetRowCount(1)
	carrier := &catalogCheckpointReader{t: t, data: write(data, false, 11, 20), tombstone: write(tomb, true, 20)}
	t.Run("compacted ALTER preserves pre-ALTER snapshots", func(t *testing.T) {
		// Physical order need not match commit order. The ALTER at 20
		// must survive its own delete, then the real DROP at 30 must apply.
		versions := row(100)
		earlier := row(100)
		_, err := versions.AppendWithCopy(ctx, mp, earlier)
		require.NoError(t, err)
		earlier.Clean(mp)
		deletes := batch.NewWithTypes([]types.Type{types.T_Rowid.ToType(), catalog.MoTablesTypes[catalog.MO_TABLES_CPKEY_IDX]}, mp)
		for i := range 2 {
			require.NoError(t, vector.AppendFixed(deletes.Vecs[0], types.Rowid{}, false, mp))
			require.NoError(t, vector.AppendBytes(deletes.Vecs[1], versions.Vecs[catalog.MO_TABLES_CPKEY_IDX].GetBytesAt(i), false, mp))
		}
		deletes.SetRowCount(2)
		r := &catalogCheckpointReader{t: t, data: write(versions, false, 20, 11), tombstone: write(deletes, true, 20, 30)}
		meta := NewSnapshotMeta()
		require.NoError(t, meta.UpdateCompacted(ctx, fs, &CKPReader{mp: mp, ckpDataReader: r}, ts(1), ts(30), "alter"))
		drop, ok := meta.GetTableDropAt(100)
		require.True(t, ok)
		require.Equal(t, ts(30), drop)
		snaps := NewSnapshotInfo()
		snaps.cluster = []types.TS{ts(12)}
		require.NoError(t, meta.MergeTableInfo(snaps, NewPitrInfo()))
		require.Contains(t, meta.GetAllTableIDs(), uint64(100))
		require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
		require.NotContains(t, meta.GetAllTableIDs(), uint64(100))
	})
	apply := func(sm *SnapshotMeta, from, to int64, reader ckpDataReader) {
		t.Helper()
		require.NoError(t, sm.Update(ctx, fs, &CKPReader{mp: mp, ckpDataReader: reader}, ts(from), ts(to), "catalog-span"))
	}
	meta := NewSnapshotMeta()
	apply(meta, 1, 10, carrier)
	require.Empty(t, meta.GetAllTableIDs())
	// The two kinds of appendable objects can be flushed independently.
	for _, tc := range []struct {
		name     string
		dataOnly bool
	}{
		{"data-only", true},
		{"tombstone-only", false},
	} {
		partial := meta.Clone()
		if tc.dataOnly {
			clear(partial.pendingCatalog.tombstones)
		} else {
			clear(partial.pendingCatalog.objects)
		}
		_, err = partial.SaveMeta(tc.name, fs)
		require.NoError(t, err)
		restored := NewSnapshotMeta()
		require.NoError(t, restored.ReadMeta(ctx, tc.name, fs))
		require.Equal(t, partial.pendingCatalog, restored.pendingCatalog)
	}
	_, err = meta.SaveMeta("catalog-span", fs)
	require.NoError(t, err)
	replay := NewSnapshotMeta()
	require.NoError(t, replay.ReadMeta(ctx, "catalog-span", fs))
	require.Equal(t, meta.pendingCatalog, replay.pendingCatalog)

	// Restart with one generation already indexed and both files still
	// holding changes for the next checkpoint. Replay uses the table file
	// first, then the snapshot file, just like the cleaner.
	partial := meta.Clone()
	apply(partial, 11, 15, &scriptedCKPDataReader{failAt: -1})
	require.Equal(t, map[uint64]bool{100: true}, partial.GetAllTableIDs())
	_, err = partial.SaveTableInfo("partial-tables", fs)
	require.NoError(t, err)
	_, err = partial.SaveMeta("partial-snapshot", fs)
	require.NoError(t, err)
	resumed := NewSnapshotMeta()
	require.NoError(t, resumed.ReadTableInfo(ctx, "partial-tables", fs))
	require.NoError(t, resumed.ReadMeta(ctx, "partial-snapshot", fs))
	apply(resumed, 16, 20, &scriptedCKPDataReader{failAt: -1})
	drop, found := resumed.GetTableDropAt(100)
	require.True(t, found)
	require.Equal(t, ts(20), drop)
	dbPolicy := NewPitrInfo()
	dbPolicy.database[50] = []types.TS{ts(12)}
	_, dbBounds := resumed.AccountToTableSnapshots(NewSnapshotInfo(), dbPolicy)
	require.Equal(t, ts(12), *dbBounds[100])
	require.Equal(t, ts(12), *dbBounds[101])
	// This window consumed the last pending row. The newest snapshot must
	// still exist so that replay cannot choose the previous, nonempty one.
	size, err := resumed.SaveMeta("drained", fs)
	require.NoError(t, err)
	require.NotZero(t, size)
	drained := NewSnapshotMeta()
	require.NoError(t, drained.ReadMeta(ctx, "drained", fs))
	require.Empty(t, drained.pendingCatalog.objects)
	require.Empty(t, drained.pendingCatalog.tombstones)

	// A failed scan after applying the catalog rows must roll back the
	// table index and the work still pending at the previous watermark.
	meta.SetTid(500)
	fail := &CKPReader{mp: mp, ckpDataReader: &scriptedCKPDataReader{failAt: 2}}
	require.ErrorContains(t, meta.Update(ctx, fs, fail, ts(11), ts(20), "retry"), "checkpoint reader failure")
	require.Empty(t, meta.GetAllTableIDs())
	require.Equal(t, replay.pendingCatalog, meta.pendingCatalog)

	for _, meta := range []*SnapshotMeta{meta, replay} {
		// This interval has no object events, but contains the old generation
		// and its replacement. GC must see both before evaluating retention.
		apply(meta, 11, 20, &scriptedCKPDataReader{failAt: -1})
		require.Empty(t, meta.pendingCatalog.objects)
		require.Empty(t, meta.pendingCatalog.tombstones)
		dropped, ok := meta.GetTableDropAt(100)
		require.True(t, ok)
		require.Equal(t, ts(20), dropped)
		p := NewPitrInfo()
		p.tables[100] = []types.TS{ts(12)}
		_, bounds := meta.AccountToTableSnapshots(NewSnapshotInfo(), p)
		require.Equal(t, ts(12), *bounds[100])
		require.True(t, bounds[101].IsEmpty())
		created := ts(13)
		require.True(t, ObjectIsSnapshotRefers(&carrier.data, bounds[100], &created, &dropped, nil))
		carrier.drop = ts(30)
		apply(meta, 21, 30, carrier)
		require.Equal(t, uint64(101), meta.owner(meta.GetTablePK(101)))
		require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), p))
		require.True(t, meta.GetAllTableIDs()[100])
		require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
		require.Equal(t, map[uint64]bool{101: true}, meta.GetAllTableIDs())
	}
}

func BenchmarkPendingCatalog(b *testing.B) {
	ctx := b.Context()
	fs, err := fileservice.NewMemoryFS("pending-catalog", fileservice.DisabledCacheConfig, nil)
	require.NoError(b, err)
	defer fs.Close(ctx)

	for _, size := range []int{16, 1024, 10000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			meta := NewSnapshotMeta()
			for range size {
				id := objectio.NewObjectid()
				stats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
				recordCatalogObject(meta.pendingCatalog.objects, *stats, types.BuildTS(1, 0), types.TS{})
			}
			name := strconv.Itoa(size) + ".snap"
			_, err := meta.SaveMeta(name, fs)
			require.NoError(b, err)
			b.Run("Clone", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if len(meta.Clone().pendingCatalog.objects) != size {
						b.Fatal("incomplete catalog clone")
					}
				}
			})
			b.Run("ReadMeta", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					restored := NewSnapshotMeta()
					if err := restored.ReadMeta(ctx, name, fs); err != nil {
						b.Fatal(err)
					}
					if len(restored.pendingCatalog.objects) != size {
						b.Fatal("incomplete catalog replay")
					}
				}
			})
		})
	}
}

func TestSnapshotMetaRebuildInterleavedTables(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := batch.NewBatchWithDeletesTypes(objectInfoSchemaTypes, mp)
	meta := NewSnapshotMeta()
	meta.pitr.tid, meta.iscp.tid = 1001, 1002
	segment := objectio.NewSegmentid()
	drop := types.BuildTS(20, 0)
	// File numbers identify distinct objects even within a single segment.
	// Each table reappears after another table interrupts its run.
	for num, tid := range []uint64{1001, 1001, 1002, 1003, 1004, 1003, 1002, 1001} {
		id := *objectio.BuildObjectName(segment, uint16(num)).ObjectId()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		info := &objectInfo{stats: *stats, createAt: types.BuildTS(int64(num+1), 0)}
		if num == 1 {
			info.deleteAt = drop
		}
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
	require.Equal(t, drop, meta.pitr.objects[id].deleteAt)
	b.Close()
	// Restored statistics must survive release of the source vectors.
	require.Equal(t, id, *meta.pitr.objects[id].stats.ObjectName().ObjectId())
}

func TestCatalogRowKeyMatchesStoredTuple(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	packer := types.NewPacker()
	defer packer.Close()
	const account = uint32(4294967295)
	for _, tc := range []struct{ database, name, stored string }{
		{"db", "table", "table"},
		{"中文,库", "a\x00b", "a\x00b"},
		{"db", "renamed", "original"},
		{"db", strings.Repeat("表", 128), strings.Repeat("表", 128)},
	} {
		packer.Reset()
		packer.EncodeUint32(account)
		packer.EncodeStringType([]byte(tc.database))
		packer.EncodeStringType([]byte(tc.stored))
		raw := packer.Bytes()
		tuple, _, _, err := types.DecodeTuple(raw)
		require.NoError(t, err)
		got, err := readCatalogKeyForTest(t, mp, account, tc.database, tc.name, raw)
		require.NoError(t, err)
		require.Equal(t, tuple.ErrString(nil), got)
	}
	_, err := readCatalogKeyForTest(t, mp, account, "db", "table", []byte{0xff})
	require.Error(t, err)
}

func readCatalogKeyForTest(t *testing.T, mp *mpool.MPool, account uint32, db, name string, raw []byte) (string, error) {
	t.Helper()
	var cols [6]*vector.Vector
	for idx, value := range [][]byte{[]byte(name), []byte(db), raw} {
		v := vector.NewVec(types.T_varchar.ToType(), mp)
		defer v.Free(mp)
		require.NoError(t, vector.AppendBytes(v, value, false, mp))
		cols[idx+3] = v
	}
	packer := types.NewPacker()
	defer packer.Close()
	return catalogRowKey(packer, cols[:], 0, account)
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

func TestAccountTableContinuationPages(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("account-pages", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	sm := NewSnapshotMeta()
	for id := 1; id <= 2*tablePageRows; id++ {
		sm.indexTable(&tableInfo{tid: uint64(id), pk: strconv.Itoa(id)})
		if id != tablePageRows && id != tablePageRows+1 && id != 2*tablePageRows {
			continue
		}
		if id == 2*tablePageRows {
			sm.snapshotTableIDs[1] = struct{}{}
			sm.pitr.tid = 2
			sm.iscp.tid = 3
		}
		name := strconv.Itoa(id) + ".acct"
		_, err := sm.SaveTableInfo(name, fs)
		require.NoError(t, err)
		restored := NewSnapshotMeta()
		require.NoError(t, restored.ReadTableInfo(ctx, name, fs))
		require.Len(t, restored.tableIDIndex, id)
		for tid, want := range sm.tableIDIndex {
			if got := restored.tableIDIndex[tid]; got == nil || *got != *want {
				t.Fatalf("table %d changed after restoring %s", tid, name)
			}
		}
		backup := NewSnapshotMeta()
		require.NoError(t, backup.readTableInfo(ctx, name, fs, true))
		require.Empty(t, backup.tableIDIndex)
		for _, got := range []*SnapshotMeta{restored, backup} {
			require.Equal(t, sm.snapshotTableIDs, got.snapshotTableIDs)
			require.Equal(t, sm.pitr.tid, got.pitr.tid)
			require.Equal(t, sm.iscp.tid, got.iscp.tid)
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
		_, err := next.SaveTableInfo("staged.acct", fs)
		return err
	}))
	require.Same(t, untouched, sm.lookupTable(11))
	loaded := NewSnapshotMeta()
	require.NoError(t, loaded.ReadTableInfo(ctx, "staged.acct", fs))
	require.Len(t, loaded.tableIDIndex, 2*tablePageRows+2)
	require.Equal(t, sm.liveNames, loaded.liveNames)
	require.Equal(t, sm.tableIDIndex, loaded.tableIDIndex)
	for _, meta := range []*SnapshotMeta{sm, loaded} {
		for id, record := range meta.tableIDIndex {
			require.Same(t, record, meta.tables[record.accountID][id])
			if record.deleteAt.IsEmpty() {
				require.Equal(t, id, meta.owner(record.pk))
			} else {
				require.NotEqual(t, id, meta.owner(record.pk))
			}
		}
	}
	require.Equal(t, ts(1), loaded.lookupTable(1).createAt)
	require.Equal(t, ts(8), loaded.lookupTable(1).deleteAt)
	require.Equal(t, sm.pitr.tid, loaded.pitr.tid)
	require.Equal(t, sm.iscp.tid, loaded.iscp.tid)
	require.Equal(t, sm.snapshotTableIDs, loaded.snapshotTableIDs)
	require.Equal(t, sm.aobjDelTsMap, loaded.aobjDelTsMap)

}

func TestCatalogBindingReconcilesFlushedOwnership(t *testing.T) {
	sm := NewSnapshotMeta()
	created, end := types.BuildTS(1, 0), types.BuildTS(10, 0)
	old := &tableInfo{tid: 1, pk: "t", accountID: 7, createAt: created, owner: pitrOwnership{parentID: 2, logicalID: 3}}
	sm.bindTable(old, created)
	require.NoError(t, sm.ApplyScan(false, func(next *SnapshotMeta) error {
		row := *old
		row.createAt = types.TS{}
		next.bindFlushedTable(row, end)
		require.Empty(t, next.tableIDIndex)
		changed := *old
		changed.createAt = types.TS{}
		changed.owner.parentID = 4
		next.bindFlushedTable(changed, end)
		return nil
	}))
	require.Equal(t, uint64(4), sm.lookupTable(1).owner.parentID)
	require.Equal(t, created, sm.lookupTable(1).createAt)
	require.Equal(t, uint64(2), old.owner.parentID)
}
