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
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/require"
)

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

	deletes.clean()
	require.Zero(t, deletes.size())
	require.Empty(t, deletes.offsets)
}

func TestAlterWorkspaceObjectTransferRollback(t *testing.T) {
	txn, engine, fs, table := newCloneTailFixture(t)
	ctx := t.Context()
	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()
	engine.gcPool = gcPool
	txn.tableCache = new(sync.Map)
	txn.batchSelectList = make(map[*batch.Batch][]int64)
	txn.deletedBlocks = &deletedBlocks{}
	op := txn.op.(*mock_frontend.MockTxnOperator)
	op.EXPECT().EnterRollbackStmt()
	op.EXPECT().ExitRollbackStmt()

	record := func(stats objectio.ObjectStats) {
		t.Helper()
		name := stats.ObjectName().String()
		require.NoError(t, writeObjectToFS(ctx, fs, name))
		mp := txn.proc.Mp()
		metadata := colexec.AllocCNS3ResultBat(false)
		defer metadata.Clean(mp)
		require.NoError(t, colexec.ExpandObjectStatsToBatch(mp, false, metadata, false, stats))
		require.NoError(t, txn.writeFileWithAutoIncrEpoch(INSERT, table.accountId, table.db.databaseId, table.tableId,
			table.db.databaseName, table.tableName, name, metadata, txn.tnStores[0], 0))
	}

	stats := mockStatsList(t, 2)
	record(stats[0])
	txn.statementID = 1
	txn.offsets = []int{len(txn.writes)}
	objectID := *stats[0].ObjectName().ObjectId()
	objects := txn.cnObjsSummary[table.tableId]
	original := objects[objectID]

	record(stats[1]) // A file first written in the rolled-back statement must still be collected.
	transfer := func(name string, from, to uint32) {
		t.Helper()
		txn.Lock()
		err := txn.transferWorkspaceWritesForAlterLocked(table.tableId, name, nil, from, to)
		txn.Unlock()
		require.NoError(t, err)
	}
	transfer("intermediate", 0, 1)
	require.Equal(t, uint32(1), objects[objectID].autoIncrEpoch)
	transfer("second_column_name", 1, 2)
	transfer("renamed", 2, 2) // A plain table-name rename preserves the epoch.
	require.Equal(t, uint32(2), objects[objectID].autoIncrEpoch)
	require.True(t, objects[objectID].autoIncrEpochKnown)
	require.Equal(t, uint32(2), txn.writes[len(txn.writes)-2].autoIncrEpoch)
	require.True(t, txn.writes[len(txn.writes)-2].autoIncrEpochKnown)
	require.Equal(t, "renamed", objects[objectID].tbName)
	require.Same(t, txn.writes[len(txn.writes)-2].bat, objects[objectID].objBat)

	require.NoError(t, txn.RollbackLastStatement(ctx))
	require.Len(t, txn.writes, 1)
	require.Same(t, original.objBat, txn.writes[0].bat)
	require.Equal(t, uint32(0), txn.writes[0].autoIncrEpoch)
	require.True(t, txn.writes[0].autoIncrEpochKnown)
	require.Equal(t, original, objects[objectID])
	require.Empty(t, txn.batchSelectList)
	require.NoError(t, gcPool.ReleaseTimeout(5*time.Second))
	_, err = fs.StatFile(ctx, stats[0].ObjectName().String())
	require.NoError(t, err)
	_, err = fs.StatFile(ctx, stats[1].ObjectName().String())
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "rolled-back file: %v", err)
}
