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
	"testing"
	"time"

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
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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
	for _, failAt := range []int{0, 1, 2} {
		t.Run("fail-at-"+strconv.Itoa(failAt), func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			reader := &CKPReader{
				mp:            mp,
				ckpDataReader: &scriptedCKPDataReader{failAt: failAt},
			}
			meta := NewSnapshotMeta()
			if failAt > 0 {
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
	case 0, 1:
		r.reads++
		return true, nil
	case 2:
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
	meta.objects[1] = map[objectio.Segmentid]*objectInfo{stats.ObjectName().SegmentId(): object}
	meta.tombstones[1] = map[objectio.Segmentid]*objectInfo{stats.ObjectName().SegmentId(): object}
	meta.pitr.tid = 2
	meta.pitr.objects[stats.ObjectName().SegmentId()] = object
	meta.iscp.tid = 3
	meta.iscp.tombstones[stats.ObjectName().SegmentId()] = object
	table := &tableInfo{accountID: 1, dbID: 1, tid: 1, pk: "existing"}
	meta.tables[1] = map[uint64]*tableInfo{1: table}
	meta.tableIDIndex[1] = table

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
	require.Equal(t, table, meta.tables[1][1])
	require.Equal(t, table, meta.tableIDIndex[1])
}

func TestSnapshotMetaCloneRestore(t *testing.T) {
	meta := NewSnapshotMeta()
	info := &tableInfo{accountID: 1, dbID: 2, tid: 1, pk: "pk"}
	meta.tables[1] = map[uint64]*tableInfo{1: info}
	meta.tableIDIndex[1] = info
	meta.objects[1] = map[objectio.Segmentid]*objectInfo{{}: {createAt: types.BuildTS(10, 0)}}
	meta.snapshotTableIDs[1] = struct{}{}
	meta.pendingSnapshotTables = map[uint64]bool{1: true}
	meta.aobjDelTsMap[types.BuildTS(1, 0)] = struct{}{}
	meta.pitr.tid = 2
	snapshot := meta.Clone()

	delete(meta.snapshotTableIDs, 1)
	meta.pendingSnapshotTables[1] = false
	meta.pendingSnapshotTables[2] = true
	delete(meta.aobjDelTsMap, types.BuildTS(1, 0))
	meta.pitr.tid = 3
	meta.tableIDIndex[1].deleteAt = types.BuildTS(20, 0)
	meta.objects[1][objectio.Segmentid{}].deleteAt = types.BuildTS(20, 0)
	meta.RestoreFrom(snapshot)

	require.Contains(t, meta.snapshotTableIDs, uint64(1))
	require.Equal(t, map[uint64]bool{1: true}, meta.pendingSnapshotTables)
	require.Contains(t, meta.aobjDelTsMap, types.BuildTS(1, 0))
	require.Equal(t, uint64(2), meta.pitr.tid)
	require.Empty(t, meta.tableIDIndex[1].deleteAt)
	require.Empty(t, meta.objects[1][objectio.Segmentid{}].deleteAt)
	require.Same(t, meta.tables[1][1], meta.tableIDIndex[1])

	meta.tableIDIndex[1].deleteAt = types.BuildTS(30, 0)
	meta.objects[1][objectio.Segmentid{}].deleteAt = types.BuildTS(30, 0)
	require.Equal(t, types.BuildTS(30, 0), meta.tables[1][1].deleteAt)
	require.Empty(t, snapshot.tableIDIndex[1].deleteAt, "Clone must remain independent")
	require.Empty(t, snapshot.objects[1][objectio.Segmentid{}].deleteAt)
	meta.pendingSnapshotTables[1] = false
	require.Equal(t, map[uint64]bool{1: true}, snapshot.pendingSnapshotTables,
		"Clone must retain an independent pending snapshot table set")
}

func TestRecordCatalogObjectKeepsAppendableCarrier(t *testing.T) {
	id := objectio.NewObjectid()
	appendable := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
	sealed := *appendable
	objectio.SetObjectStatsAppendable(&sealed, false)
	created, deleted := types.BuildTS(10, 0), types.BuildTS(20, 0)
	type observation struct {
		stats  objectio.ObjectStats
		create types.TS
		drop   types.TS
	}

	for _, tc := range []struct {
		name string
		rows []observation
	}{
		{name: "appendable_then_sealed", rows: []observation{{*appendable, created, types.TS{}}, {sealed, types.TS{}, deleted}}},
		{name: "sealed_then_appendable", rows: []observation{{sealed, types.TS{}, deleted}, {*appendable, created, types.TS{}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index := make(catalogObjectIndex)
			for _, row := range tc.rows {
				recordCatalogObject(index, row.stats, row.create, row.drop)
			}
			got := index[id]
			require.NotNil(t, got)
			require.True(t, got.stats.GetAppendable())
			require.Equal(t, created, got.createAt)
			require.Equal(t, deleted, got.deleteAt)
		})
	}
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
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	input := batch.NewWithSize(len(snapshotSchemaTypes) + 2)
	defer input.Clean(mp)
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

	sm := NewSnapshotMeta()
	const tableID = uint64(1)
	sm.objects[tableID] = map[objectio.Segmentid]*objectInfo{
		stats.ObjectName().SegmentId(): {stats: stats},
	}
	before := mp.CurrNB()
	snapshots, err := sm.GetSnapshot(ctx, "test", fs, mp)
	require.NoError(t, err)
	require.Equal(t, []types.TS{types.BuildTS(200, 0)}, snapshots.cluster)
	require.Equal(t, before, mp.CurrNB())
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

func noLiveTables(context.Context, []uint16, func(*batch.Batch, int) error) error { return nil }

func (sm *SnapshotMeta) MergeTableInfo(snapshots *SnapshotInfo, pitr *PitrInfo) error {
	return sm.TableSnapshots(snapshots, pitr, noLiveTables).PruneDroppedTables(context.Background(), types.MaxTs())
}

// AccountToTableSnapshots looks up every table.
func (sm *SnapshotMeta) AccountToTableSnapshots(snapshots *SnapshotInfo, pitr *PitrInfo) (map[uint64][]types.TS, map[uint64]*types.TS) {
	lookup := sm.TableSnapshots(snapshots, pitr, noLiveTables)
	tableSnapshots, tablePitrs := make(map[uint64][]types.TS), make(map[uint64]*types.TS)
	add := func(tid uint64) {
		sp, bound, _ := lookup.Get(context.Background(), 0, tid)
		if len(sp) > 0 {
			tableSnapshots[tid] = sp
		}
		if bound != nil {
			tablePitrs[tid] = bound
		}
	}
	for _, tid := range []uint64{catalog.MO_DATABASE_ID, catalog.MO_TABLES_ID, catalog.MO_COLUMNS_ID} {
		add(tid)
	}
	for tid := range sm.tableIDIndex {
		add(tid)
	}
	return tableSnapshots, tablePitrs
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
		const pitrTableID = uint64(5007)
		const originTableID = uint64(5001)
		const tenantTableID = uint64(5002)
		const metadataTableID = uint64(5003)
		const accountTableID = uint64(5004)
		const indexTableID = uint64(5005)
		const otherTableID = uint64(5006)
		protected := []uint64{pitrTableID, originTableID, metadataTableID, accountTableID, indexTableID}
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
			accountTableID:  catalogInfo(accountTableID, "mo_account"),
			indexTableID:    catalogInfo(indexTableID, catalog.UniqueIndexTableNamePrefix+"42"),
			otherTableID:    catalogInfo(otherTableID, "mo_account_extra"),
			tenantTableID:   {tid: tenantTableID, dbID: 42, accountID: 7},
		}}
		meta.tables = map[uint32]map[uint64]*tableInfo{catalog.System_Account: {
			accountTableID:  meta.tableIDIndex[accountTableID],
			indexTableID:    meta.tableIDIndex[indexTableID],
			otherTableID:    meta.tableIDIndex[otherTableID],
			pitrTableID:     meta.tableIDIndex[pitrTableID],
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
		objects:      make(map[uint64]map[objectio.Segmentid]*objectInfo),
	}

	// Setup test tables
	deleteTS := types.BuildTS(6000, 0) // deleted timestamp
	sm.tables[1] = make(map[uint64]*tableInfo)
	sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: 1001, deleteAt: deleteTS})
	sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: 1002, deleteAt: deleteTS})
	sm.addTableLocked(&tableInfo{accountID: 1, dbID: 200, tid: 2001, deleteAt: deleteTS})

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
		clear(sm.tableIDIndex)
		sm.tables[1] = make(map[uint64]*tableInfo)
		sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: 1001, deleteAt: deleteTS})
		sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: 1002, deleteAt: deleteTS})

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
		clear(sm.tableIDIndex)
		sm.tables[1] = make(map[uint64]*tableInfo)
		sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: 1001, deleteAt: deleteTS})
		sm.addTableLocked(&tableInfo{accountID: 1, dbID: 100, tid: 1002, deleteAt: deleteTS})
		sm.addTableLocked(&tableInfo{accountID: 1, dbID: 200, tid: 2001, deleteAt: deleteTS})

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
		writer := ioutil.ConstructWriter(0, seq, -1, false, false, fs)
		writer.SetAppendable()
		_, err := writer.WriteBatch(input)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		stats := writer.GetObjectStats(objectio.WithAppendable())
		meta.pitr.objects[stats.ObjectName().SegmentId()] = &objectInfo{stats: stats, createAt: types.BuildTS(1, 0), deleteAt: deleted}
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

func TestSnapshotMetaPersistsTableOwners(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)

	for _, tc := range []struct {
		name  string
		owner pitrOwnership
	}{
		{name: "linked", owner: pitrOwnership{parentID: 11, logicalID: 10}},
		{name: "empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := NewSnapshotMeta()
			pendingID := objectio.NewObjectid()
			pendingStats := objectio.NewObjectStatsWithObjectID(&pendingID, true, false, false)
			require.NoError(t, objectio.SetObjectStatsBlkCnt(pendingStats, 1))
			meta.pendingCatalog.objects[pendingID] = &objectInfo{stats: *pendingStats, createAt: types.BuildTS(8, 0)}
			pendingTombstoneID := objectio.NewObjectid()
			pendingTombstoneStats := objectio.NewObjectStatsWithObjectID(&pendingTombstoneID, true, false, false)
			require.NoError(t, objectio.SetObjectStatsBlkCnt(pendingTombstoneStats, 1))
			meta.pendingCatalog.tombstones[pendingTombstoneID] = &objectInfo{stats: *pendingTombstoneStats}
			meta.addTableLocked(&tableInfo{
				accountID: 1,
				dbID:      20,
				tid:       12,
				deleteAt:  types.BuildTS(30, 0),
				owner:     tc.owner,
			})
			// Ordinary live tables are dropped from the restored .acct index;
			// live snapshot tables remain and therefore keep their owner link.
			meta.addTableLocked(&tableInfo{
				accountID: 1,
				dbID:      20,
				tid:       13,
				owner:     pitrOwnership{parentID: 11, logicalID: 10},
			})
			meta.addTableLocked(&tableInfo{
				accountID: 1,
				dbID:      20,
				tid:       14,
				owner:     pitrOwnership{parentID: 11, logicalID: 10},
			})
			meta.snapshotTableIDs[14] = struct{}{}
			// The old rendered key format collides for these distinct database/table
			// pairs. The persisted owner index uses physical table IDs instead.
			keyA := (types.Tuple{uint32(7), "a,b", "c"}).ErrString(nil)
			keyB := (types.Tuple{uint32(7), "a", "b,c"}).ErrString(nil)
			require.Equal(t, keyA, keyB)
			meta.addTableLocked(&tableInfo{
				accountID: 7,
				dbID:      70,
				tid:       15,
				deleteAt:  types.BuildTS(30, 0),
				owner:     pitrOwnership{logicalID: 101},
				pk:        keyA,
			})
			meta.addTableLocked(&tableInfo{
				accountID: 7,
				dbID:      71,
				tid:       16,
				deleteAt:  types.BuildTS(30, 0),
				owner:     pitrOwnership{logicalID: 102},
				pk:        keyB,
			})

			snapName, acctName := tc.name+".snap", tc.name+".acct"
			_, err := meta.SaveMeta(snapName, fs)
			require.NoError(t, err)
			_, err = meta.SaveTableInfo(acctName, fs)
			require.NoError(t, err)

			restored := NewSnapshotMeta()
			require.NoError(t, restored.ReadTableInfo(ctx, acctName, fs))
			require.NoError(t, restored.ReadMeta(ctx, snapName, fs))
			require.Equal(t, meta.pendingCatalog.objects, restored.pendingCatalog.objects)
			require.Equal(t, meta.pendingCatalog.tombstones, restored.pendingCatalog.tombstones)
			require.Equal(t, tc.owner, restored.tableIDIndex[12].owner)
			require.NotContains(t, restored.tableIDIndex, uint64(13))
			require.Equal(t, pitrOwnership{parentID: 11, logicalID: 10}, restored.tableIDIndex[14].owner)
			require.Equal(t, pitrOwnership{logicalID: 101}, restored.tableIDIndex[15].owner)
			require.Equal(t, pitrOwnership{logicalID: 102}, restored.tableIDIndex[16].owner)
			pitr := NewPitrInfo()
			pitr.tables[101] = []types.TS{types.BuildTS(10, 0)}
			pitr.tables[102] = []types.TS{types.BuildTS(20, 0)}
			_, bounds := restored.AccountToTableSnapshots(NewSnapshotInfo(), pitr)
			require.Equal(t, types.BuildTS(10, 0), *bounds[15])
			require.Equal(t, types.BuildTS(20, 0), *bounds[16])
			if tc.owner != (pitrOwnership{}) {
				pitr := NewPitrInfo()
				pitr.tables[tc.owner.logicalID] = []types.TS{types.BuildTS(10, 0)}
				_, bounds := restored.AccountToTableSnapshots(NewSnapshotInfo(), pitr)
				require.Equal(t, types.BuildTS(10, 0), *bounds[12])
				require.NoError(t, restored.MergeTableInfo(NewSnapshotInfo(), pitr))
				require.Contains(t, restored.tableIDIndex, uint64(12))
				require.NoError(t, restored.MergeTableInfo(NewSnapshotInfo(), NewPitrInfo()))
				require.NotContains(t, restored.tableIDIndex, uint64(12))
			}
		})
	}
}

func TestSnapshotMetaReads4210TableOwnerSchema(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)

	meta := NewSnapshotMeta()
	meta.addTableLocked(&tableInfo{
		accountID: 1,
		dbID:      20,
		tid:       12,
		deleteAt:  types.BuildTS(30, 0),
	})
	meta.addTableLocked(&tableInfo{accountID: 1, dbID: 20, tid: 13})
	meta.addTableLocked(&tableInfo{
		accountID: 1,
		dbID:      20,
		tid:       14,
		owner:     pitrOwnership{parentID: 13, logicalID: 10},
	})
	meta.snapshotTableIDs[14] = struct{}{}
	_, err := meta.SaveTableInfo("4.2.acct", fs)
	require.NoError(t, err)

	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, "4.2.snap", fs)
	require.NoError(t, err)
	writeEmptyCatalog := func(w *objectio.ObjectWriter) {
		t.Helper()
		empty := batch.NewWithTypes(objectInfoSchemaTypes, engine.DebugAllocator)
		defer empty.Clean(engine.DebugAllocator)
		_, err := w.WriteWithoutSeqnum(empty)
		require.NoError(t, err)
		for range 2 {
			_, _, err = w.WriteSubBlock(empty, objectio.ConvertToSchemaType(pendingCatalogSchema))
			require.NoError(t, err)
		}
	}
	writeEmptyCatalog(writer)
	owners := batch.NewWithTypes(tableOwnerSchemaTypes, engine.DebugAllocator)
	defer owners.Clean(engine.DebugAllocator)
	for _, row := range [][3]uint64{{12, 11, 10}, {13, 11, 0}, {14, 13, 10}} {
		for i, value := range row {
			require.NoError(t, vector.AppendFixed[uint64](owners.Vecs[i], value, false, engine.DebugAllocator))
		}
	}
	owners.SetRowCount(owners.Vecs[0].Length())
	_, _, err = writer.WriteSubBlock(owners, objectio.ConvertToSchemaType(tableOwnerSchema))
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)

	// Failure after applying valid owner rows must not poison a retry on
	// the same account index.
	bad, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, "duplicate.snap", fs)
	require.NoError(t, err)
	writeEmptyCatalog(bad)
	for i, value := range [...]uint64{12, 11, 10} {
		require.NoError(t, vector.AppendFixed(owners.Vecs[i], value, false, engine.DebugAllocator))
	}
	owners.SetRowCount(owners.Vecs[0].Length())
	_, _, err = bad.WriteSubBlock(owners, objectio.ConvertToSchemaType(tableOwnerSchema))
	require.NoError(t, err)
	_, err = bad.WriteEnd(ctx)
	require.NoError(t, err)

	restored := NewSnapshotMeta()
	require.NoError(t, restored.ReadTableInfo(ctx, "4.2.acct", fs))
	require.ErrorContains(t, restored.ReadMeta(ctx, "duplicate.snap", fs), "duplicate GC ownership")
	require.NoError(t, restored.ReadMeta(ctx, "4.2.snap", fs))
	require.Equal(t, pitrOwnership{parentID: 11, logicalID: 10}, restored.tableIDIndex[12].owner)
	require.Equal(t, pitrOwnership{parentID: 13, logicalID: 10}, restored.tableIDIndex[14].owner)
	require.NotContains(t, restored.tableIDIndex, uint64(13))

	require.ErrorContains(t, NewSnapshotMeta().ReadMeta(ctx, "4.2.snap", fs), "missing GC table ownership target")

	// Main accepts only the complete 4.2.10 metadata layout.
	missingOwnerWriter, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, "4.2.pending-only.snap", fs)
	require.NoError(t, err)
	writeEmptyCatalog(missingOwnerWriter)
	_, err = missingOwnerWriter.WriteEnd(ctx)
	require.NoError(t, err)
	missingOwnerRestored := NewSnapshotMeta()
	require.NoError(t, missingOwnerRestored.ReadTableInfo(ctx, "4.2.acct", fs))
	require.ErrorContains(t, missingOwnerRestored.ReadMeta(ctx, "4.2.pending-only.snap", fs), "incomplete GC table ownership")
}

func TestSnapshotMetaReadMetaRestoresSpecialTableTombstones(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)

	meta := NewSnapshotMeta()
	meta.pitr.tid = 100
	meta.iscp.tid = 200
	for _, tc := range []struct {
		tid   uint64
		index map[objectio.Segmentid]*objectInfo
	}{
		{tid: meta.pitr.tid, index: meta.pitr.tombstones},
		{tid: meta.iscp.tid, index: meta.iscp.tombstones},
	} {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		tc.index[stats.ObjectName().SegmentId()] = &objectInfo{
			stats:    *stats,
			createAt: types.BuildTS(int64(tc.tid), 0),
		}
	}
	_, err := meta.SaveMeta("special-tombstones.snap", fs)
	require.NoError(t, err)

	restored := NewSnapshotMeta()
	restored.pitr.tid = meta.pitr.tid
	restored.iscp.tid = meta.iscp.tid
	require.NoError(t, restored.ReadMeta(ctx, "special-tombstones.snap", fs))
	require.Equal(t, meta.pitr.tombstones, restored.pitr.tombstones)
	require.Equal(t, meta.iscp.tombstones, restored.iscp.tombstones)
}

func TestReadPagedAccountMetadata(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)
	mp := engine.DebugAllocator
	empty := batch.NewWithTypes(tableInfoSchemaTypes, mp)
	defer empty.Clean(mp)
	deletes := batch.NewWithTypes(aObjectDelSchemaTypes, mp)
	defer deletes.Clean(mp)
	page := func(id uint64) *batch.Batch {
		t.Helper()
		bat := batch.NewWithTypes(tableInfoSchemaTypes, mp)
		t.Cleanup(func() { bat.Clean(mp) })
		for i, v := range []any{uint32(1), uint64(2), id, types.BuildTS(3, 0), types.BuildTS(4, 0), []byte("pk")} {
			require.NoError(t, vector.AppendAny(bat.Vecs[i], v, false, mp))
		}
		bat.SetRowCount(1)
		return bat
	}
	first := page(10)
	for _, tc := range []struct {
		name    string
		last    *batch.Batch
		wantErr string
	}{
		{"continuation", page(11), ""},
		{"duplicate", first, "duplicate GC account table"},
		{"bad-schema", deletes, "column count"},
		{"truncated", nil, "incomplete GC account metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := tc.name + ".acct"
			writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
			require.NoError(t, err)
			blocks := []*batch.Batch{first, empty, deletes, empty}
			if tc.last != nil {
				blocks = append(blocks, empty, tc.last)
			}
			for _, block := range blocks {
				_, err = writer.WriteWithoutSeqnum(block)
				require.NoError(t, err)
			}
			_, err = writer.WriteEnd(ctx)
			require.NoError(t, err)
			meta := NewSnapshotMeta()
			err = meta.ReadTableInfo(ctx, name, fs)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Empty(t, meta.tableIDIndex)
				return
			}
			require.NoError(t, err)
			for _, id := range []uint64{10, 11} {
				at, ok := meta.GetTableDropAt(id)
				require.True(t, ok)
				require.Equal(t, types.BuildTS(4, 0), at)
			}
		})
	}
}

func TestSaveTableInfoKeepsFixedBlocksPastPageBoundary(t *testing.T) {
	for _, rowCount := range []int{16_384, 16_385} {
		t.Run(strconv.Itoa(rowCount), func(t *testing.T) {
			ctx := t.Context()
			fs := testutil.NewSharedFS()
			defer fs.Close(ctx)

			meta := NewSnapshotMeta()
			for i := 1; i <= rowCount; i++ {
				meta.addTableLocked(&tableInfo{
					accountID: uint32(i),
					dbID:      1,
					tid:       uint64(i),
				})
			}
			name := "account-info.acct"
			_, err := meta.SaveTableInfo(name, fs)
			require.NoError(t, err)

			reader, err := ioutil.NewFileReaderNoCache(fs, name)
			require.NoError(t, err)
			blocks, err := reader.LoadAllBlocks(ctx, engine.DebugAllocator)
			require.NoError(t, err)
			require.Len(t, blocks, 5)
			require.Equal(t, uint32(rowCount), blocks[0].GetRows())
			for _, block := range blocks[1:] {
				require.Zero(t, block.GetRows())
			}
		})
	}
}

func TestLoadPendingCatalogLocationsReads4210Schema(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)

	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, "4.2.pending.snap", fs)
	require.NoError(t, err)
	empty := batch.NewWithTypes(objectInfoSchemaTypes, engine.DebugAllocator)
	defer empty.Clean(engine.DebugAllocator)
	_, err = writer.WriteWithoutSeqnum(empty)
	require.NoError(t, err)

	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
	pending := batch.NewWithTypes(objectInfoSchemaTypes, engine.DebugAllocator)
	defer pending.Clean(engine.DebugAllocator)
	for col, value := range []any{stats[:], types.BuildTS(10, 0), types.TS{}, []byte(nil), uint64(catalog.MO_TABLES_ID)} {
		require.NoError(t, vector.AppendAny(pending.Vecs[col], value, false, engine.DebugAllocator))
	}
	pending.SetRowCount(1)
	for _, block := range []*batch.Batch{pending, empty} {
		_, _, err = writer.WriteSubBlock(block, objectio.ConvertToSchemaType(pendingCatalogSchema))
		require.NoError(t, err)
	}
	owners := batch.NewWithTypes(tableOwnerSchemaTypes, engine.DebugAllocator)
	defer owners.Clean(engine.DebugAllocator)
	_, _, err = writer.WriteSubBlock(owners, objectio.ConvertToSchemaType(tableOwnerSchema))
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)
	reader, err := ioutil.NewFileReaderNoCache(fs, "4.2.pending.snap")
	require.NoError(t, err)
	_, err = reader.LoadAllBlocks(ctx, engine.CheckpointAllocator)
	require.NoError(t, err)
	batches, release, err := reader.LoadSubColumns(ctx, []uint16{0, 1, 2, 3, 4}, objectInfoSchemaTypes, pendingCatalogSchema, engine.CheckpointAllocator)
	if release != nil {
		defer release()
	}
	require.NoError(t, err)
	require.Len(t, batches, 2)
	readStats := objectio.ObjectStats(batches[0].Vecs[0].GetBytesAt(0))
	require.Equal(t, uint32(1), readStats.BlkCnt())

	locations, err := LoadPendingCatalogLocations(ctx, "4.2.pending.snap", fs)
	require.NoError(t, err)
	require.Equal(t, []objectio.Location{stats.ObjectLocation()}, locations)

	// A partial auxiliary layout is rejected instead of being treated as an
	// empty pending set.
	ownerOnlyWriter, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, "owner-only.snap", fs)
	require.NoError(t, err)
	_, err = ownerOnlyWriter.WriteWithoutSeqnum(empty)
	require.NoError(t, err)
	ownerOnly := batch.NewWithTypes(tableOwnerSchemaTypes, engine.DebugAllocator)
	defer ownerOnly.Clean(engine.DebugAllocator)
	for i, value := range []uint64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed[uint64](ownerOnly.Vecs[i], value, false, engine.DebugAllocator))
	}
	ownerOnly.SetRowCount(1)
	_, _, err = ownerOnlyWriter.WriteSubBlock(ownerOnly, objectio.ConvertToSchemaType(tableOwnerSchema))
	require.NoError(t, err)
	_, err = ownerOnlyWriter.WriteEnd(ctx)
	require.NoError(t, err)
	locations, err = LoadPendingCatalogLocations(ctx, "owner-only.snap", fs)
	require.ErrorContains(t, err, "incomplete pending catalog")
	require.Empty(t, locations)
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
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	defer func() {
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	}()
	const owner uint32 = 42
	ts := types.BuildTS(20, 0)
	drop := types.BuildTS(30, 1)
	// Use real objects so column selection, old layouts and mixed sources
	// exercise the same path as a checkpoint scan.
	write := func(t *testing.T, name, kind string, level types.Enum, targets ...uint64) objectio.ObjectStats {
		t.Helper()
		cols := []uint16{ColSName, ColTS, ColLevel, ColObjId}
		if kind != "" {
			cols = append(cols, ColKind)
		}
		writer := ioutil.ConstructWriter(0, cols, -1, false, false, fs)
		writeBlock := func(target uint64) {
			t.Helper()
			b := batch.NewWithSize(len(cols))
			defer b.Clean(mp)
			for i, col := range cols {
				typ := types.T_varchar.ToType()
				if int(col) < len(snapshotSchemaTypes) {
					typ = snapshotSchemaTypes[col]
				}
				b.Vecs[i] = vector.NewVec(typ, mp)
			}
			require.NoError(t, vector.AppendBytes(b.Vecs[0], []byte(name), false, mp))
			require.NoError(t, vector.AppendFixed(b.Vecs[1], ts.Physical(), false, mp))
			require.NoError(t, vector.AppendFixed(b.Vecs[2], level, false, mp))
			require.NoError(t, vector.AppendFixed(b.Vecs[3], target, false, mp))
			if kind != "" {
				require.NoError(t, vector.AppendBytes(b.Vecs[4], []byte(kind), false, mp))
			}
			b.SetRowCount(1)
			_, err := writer.WriteBatch(b)
			require.NoError(t, err)
		}
		for _, target := range targets {
			writeBlock(target)
		}
		_, _, err := writer.Sync(ctx)
		require.NoError(t, err)
		return writer.GetObjectStats()
	}
	ordinary := write(t, "same", "user", SnapshotTypeAccount, uint64(owner))
	add := func(sm *SnapshotMeta, id uint64, obj objectio.ObjectStats) {
		if sm.objects[id] == nil {
			sm.objects[id] = make(map[objectio.Segmentid]*objectInfo)
		}
		sm.objects[id][obj.ObjectName().SegmentId()] = &objectInfo{stats: obj}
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
	t.Run("mixed targets in separate blocks", func(t *testing.T) {
		sm := makeMeta()
		mixed := write(t, "mixed", "user", SnapshotTypeAccount, uint64(owner), 77)
		require.Equal(t, uint32(2), mixed.BlkCnt())
		add(sm, 100, mixed)
		result := scan(t, sm)
		require.NotEmpty(t, result.account[owner])
		require.Equal(t, []types.TS{ts}, result.account[77])
	})
	t.Run("catalog read failure", func(t *testing.T) {
		sm := makeMeta()
		sm.tableIDIndex[200] = &tableInfo{tid: 200, accountID: catalog.System_Account}
		add(sm, 200, write(t, "retained", "user", SnapshotTypeAccount, 77))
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
	t.Run("sys same name target and timestamp", func(t *testing.T) {
		sm := makeMeta()
		sm.tableIDIndex[200] = &tableInfo{tid: 200, accountID: catalog.System_Account}
		add(sm, 200, ordinary)
		require.Equal(t, []types.TS{ts}, scan(t, sm).account[owner])
	})
	for name, change := range map[string]func(*SnapshotMeta){
		"live":                  func(sm *SnapshotMeta) { sm.tableIDIndex[100].deleteAt = types.TS{} },
		"unknown owner":         func(sm *SnapshotMeta) { delete(sm.tableIDIndex, 100) },
		"missing principal":     func(sm *SnapshotMeta) { delete(sm.tables[owner], 102) },
		"missing creation time": func(sm *SnapshotMeta) { sm.tableIDIndex[101].createAt = types.TS{} },
		"different commit":      func(sm *SnapshotMeta) { sm.tableIDIndex[101].deleteAt = types.BuildTS(30, 2) },
		"outside lifetime":      func(sm *SnapshotMeta) { sm.tableIDIndex[100].createAt = types.BuildTS(21, 0) },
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
			add(sm, 100, write(t, tc.name, tc.kind, tc.level, tc.target))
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

func TestTableSnapshotAfterPhysicalReplacement(t *testing.T) {
	meta := NewSnapshotMeta()
	const logical = 1000
	// The original physical table has already been trimmed. The snapshot
	// covers its replacement and a hidden table in the same database.
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	meta.tableIDIndex = map[uint64]*tableInfo{
		1001: {tid: 1001, dbID: 50, owner: pitrOwnership{logicalID: logical}, createAt: ts(10), deleteAt: ts(30)},
		1002: {tid: 1002, dbID: 50, owner: pitrOwnership{parentID: 1001}, createAt: ts(10), deleteAt: ts(30)},
		1003: {tid: 1003, dbID: 50, owner: pitrOwnership{logicalID: logical}, createAt: ts(30), deleteAt: ts(40)},
		1004: {tid: 1004, dbID: 51, createAt: ts(10), deleteAt: ts(30)},
	}
	meta.tables[0] = make(map[uint64]*tableInfo)
	for id, table := range meta.tableIDIndex {
		meta.tables[0][id] = table
	}
	snapshots, pitrs := NewSnapshotInfo(), NewPitrInfo()
	snapshots.tables[logical] = []types.TS{ts(20), ts(10), ts(20)}
	lookup := meta.TableSnapshots(snapshots, pitrs, noLiveTables)
	for _, id := range []uint64{1001, 1002} {
		points, _, err := lookup.Get(t.Context(), 50, id)
		require.NoError(t, err)
		require.Equal(t, []types.TS{ts(10), ts(20)}, points)
	}
	points, _, err := lookup.Get(t.Context(), 51, 1004)
	require.NoError(t, err)
	require.Empty(t, points)
	require.NoError(t, meta.MergeTableInfo(snapshots, pitrs))
	require.Contains(t, meta.tableIDIndex, uint64(1001))
	require.Contains(t, meta.tableIDIndex, uint64(1002))
	require.Len(t, meta.tableIDIndex, 2)

	// The replacement can also be live. Then only mo_tables has its logical ID.
	delete(meta.tableIDIndex, 1001)
	delete(meta.tables[0], 1001)
	calls := 0
	live := scanOf(t, &calls, liveTable{id: 1003, db: 50, logicalID: logical}, liveTable{id: 1005, db: 50}, liveTable{id: 1006, db: 51})
	lookup = meta.TableSnapshots(snapshots, pitrs, live)
	for id, want := range map[uint64][]types.TS{1002: {ts(10), ts(20)}, 1003: {ts(10), ts(20)}, 1005: {ts(10), ts(20)}} {
		points, _, err := lookup.Get(t.Context(), 50, id)
		require.NoError(t, err)
		require.Equal(t, want, points, "table %d", id)
	}
	points, _, err = lookup.Get(t.Context(), 51, 1006)
	require.NoError(t, err)
	require.Empty(t, points)
	require.NoError(t, lookup.PruneDroppedTables(t.Context(), types.MaxTs()))
	require.Contains(t, meta.tableIDIndex, uint64(1002))

	require.NoError(t, meta.MergeTableInfo(NewSnapshotInfo(), pitrs))
	require.Empty(t, meta.tableIDIndex)
}
