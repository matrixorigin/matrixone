// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/stretchr/testify/require"
)

func TestRegisterCNObjectsPreservesSharedObjectTableOwnership(t *testing.T) {
	txn := &Transaction{cnObjsSummary: map[uint64]map[types.Objectid]Summary{}}
	var objectID types.Objectid

	txn.registerCNObjects(objectID, 1, 10, 100, nil, "db", "a", 0, false)
	txn.registerCNObjects(objectID, 1, 10, 200, nil, "db", "b", 0, false)

	require.Len(t, txn.cnObjsSummary, 2)
	summaries := make(map[uint64]Summary)
	for _, objects := range txn.cnObjsSummary {
		require.Len(t, objects, 1)
		for _, summary := range objects {
			summaries[summary.tableId] = summary
		}
	}
	require.Equal(t, "a", summaries[100].tbName)
	require.Equal(t, "b", summaries[200].tbName)
}

func TestCNObjectSummaryReaderSwitchesTables(t *testing.T) {
	txn := &Transaction{cnObjsSummary: map[uint64]map[types.Objectid]Summary{}}
	var objectID types.Objectid
	txn.registerCNObjects(objectID, 1, 10, 100, nil, "db", "a", 0, false)
	txn.registerCNObjects(objectID, 1, 10, 200, nil, "db", "b", 0, false)

	var summaries cnObjectSummaryReader
	require.Equal(t, "a", summaries.get(txn, 100, objectID).tbName)
	require.Equal(t, "b", summaries.get(txn, 200, objectID).tbName)
	require.Equal(t, "a", summaries.get(txn, 100, objectID).tbName)

	txn.registerCNObjects(objectID, 1, 10, 200, nil, "db", "b2", 0, false)
	require.Equal(t, "b2", summaries.get(txn, 200, objectID).tbName)
	require.Zero(t, summaries.get(txn, 300, objectID).tableId)
	require.Equal(t, "a", summaries.get(txn, 100, objectID).tbName)
}

func TestDeletedBlocksIsolateSharedBlockByTable(t *testing.T) {
	const (
		tableA uint64 = 100
		tableB uint64 = 200
	)
	rowID := types.RandomRowid()
	blockID, _ := rowID.Decode()
	deletes := &deletedBlocks{offsets: map[uint64]map[types.Blockid][]int64{}}
	deletes.addDeletedBlocks(tableA, blockID, []int64{1})
	deletes.addDeletedBlocks(tableB, blockID, []int64{2, 3})

	require.Len(t, deletes.offsets, 2)
	require.Equal(t, 2, deletes.size())
	readAll := func(tableID uint64) []int64 {
		var offsets []int64
		deletes.getDeletedRowIDs(tableID, func(row types.Rowid) {
			_, offset := row.Decode()
			offsets = append(offsets, int64(offset))
		})
		return offsets
	}
	require.ElementsMatch(t, []int64{1}, readAll(tableA))
	require.ElementsMatch(t, []int64{2, 3}, readAll(tableB))

	var scoped []int64
	deletes.getDeletedRowIDsForBlocks(tableA, []types.Blockid{*blockID}, func(row types.Rowid) {
		_, offset := row.Decode()
		scoped = append(scoped, int64(offset))
	})
	require.Equal(t, []int64{1}, scoped)

	deletes.clean()
	require.Zero(t, deletes.size())
	require.Empty(t, deletes.offsets)
}

func TestCloneDeleteOwnershipFlowsToObjectSummary(t *testing.T) {
	txn := &Transaction{cnObjsSummary: map[uint64]map[types.Objectid]Summary{}}
	var objectID types.Objectid
	txn.registerCNObjects(objectID, 1, 10, 100, nil, "db", "a", 0, false)
	txn.registerCNObjects(objectID, 1, 10, 200, nil, "db", "b", 0, false)

	rowID := types.RandomRowid()
	blockID, _ := rowID.Decode()
	*blockID.Object() = objectID
	txn.deletedBlocks = &deletedBlocks{offsets: map[uint64]map[types.Blockid][]int64{}}
	txn.deletedBlocks.addDeletedBlocks(100, blockID, []int64{0})

	var lookups int
	txn.deletedBlocks.iter(func(key deletedBlockKey, offsets []int64) bool {
		lookups++
		summary := txn.cnObjsSummary[key.tableID][*key.blockID.Object()]
		require.Equal(t, uint64(100), key.tableID)
		require.Equal(t, "a", summary.tbName)
		require.Equal(t, []int64{0}, offsets)
		return true
	})
	require.Equal(t, 1, lookups)
}

func TestAlterWorkspaceObjectTransferRollback(t *testing.T) {
	txn, engine, fs, table := newR32MaterializingFixture(t)
	ctx := t.Context()
	defer issue25590FreezeUnpublishedDrainScheduling(t, engine)()
	defer func() {
		for i := range txn.writes {
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
	}()

	record := func(stats objectio.ObjectStats) {
		t.Helper()
		name := stats.ObjectName().String()
		require.NoError(t, writeObjectToFS(ctx, fs, name))
		mp := txn.proc.Mp()
		metadata := colexec.AllocCNS3ResultBat(false, mp)
		defer metadata.Clean(mp)
		require.NoError(t, colexec.ExpandObjectStatsToBatch(mp, false, metadata, false, stats))
		require.NoError(t, txn.WriteFile(INSERT, table.accountId, table.db.databaseId, table.tableId,
			table.db.databaseName, table.tableName, name, metadata, catalog.ObjectInsertAttrs, txn.tnStores[0]))
	}

	stats := mockStatsList(t, 2)
	issue25590AdmitBoundary(t, txn, ctx)
	record(stats[0])
	txn.EndStatement()
	objectID := *stats[0].ObjectName().ObjectId()
	objects := txn.cnObjsSummary[table.tableId]
	original := objects[objectID]

	issue25590AdmitBoundary(t, txn, ctx)
	record(stats[1]) // A file first written in the rolled-back statement must still be collected.
	transfer := func(name string) {
		t.Helper()
		txn.Lock()
		err := txn.transferWorkspaceWritesForAlterLocked(table.tableId, name, nil)
		txn.Unlock()
		require.NoError(t, err)
	}
	transfer("intermediate")
	transfer("renamed")
	require.Equal(t, "renamed", objects[objectID].tbName)
	require.Same(t, txn.writes[len(txn.writes)-2].bat, objects[objectID].objBat)

	require.NoError(t, txn.RollbackLastStatement(ctx))
	txn.EndStatement()
	require.Len(t, txn.writes, 1)
	require.Same(t, original.objBat, txn.writes[0].bat)
	require.Equal(t, original, objects[objectID])
	require.Empty(t, txn.batchSelectList)
	require.Equal(t, []string{stats[1].ObjectName().String()}, issue25590QueuedNames(engine))
}
