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

package test

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	taeapi "github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/txnentries"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

func TestMergeBlocksWithPreSnapshotDeleteRewrittenAfterCollectTS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := catalog.MockBatch(schema, 3)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	oldTxn, oldRel := tae.GetRelation()
	oldRowIDVec := containers.MakeVector(types.T_Rowid.ToType(), common.DebugAllocator)
	defer oldRowIDVec.Close()
	oldPKVec := containers.MakeVector(schema.GetPrimaryKey().Type, common.DebugAllocator)
	defer oldPKVec.Close()
	replacementRowIDVec := containers.MakeVector(types.T_Rowid.ToType(), common.DebugAllocator)
	defer replacementRowIDVec.Close()
	replacementPKVec := containers.MakeVector(schema.GetPrimaryKey().Type, common.DebugAllocator)
	defer replacementPKVec.Close()
	var dataID *common.ID
	for i := 0; i < 2; i++ {
		pk := bat.Vecs[schema.GetSingleSortKeyIdx()].Get(i)
		id, offset, err := oldRel.GetByFilter(ctx, handle.NewEQFilter(pk))
		require.NoError(t, err)
		if i == 0 {
			dataID = id
		} else {
			require.Equal(t, dataID.BlockID, id.BlockID, "old delete and live row must share a block")
		}
		rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(*id.ObjectID(), id.BlockID.Sequence(), offset)
		replacementRowIDVec.Append(rowID, false)
		replacementPKVec.Append(pk, false)
		if i == 0 {
			oldRowIDVec.Append(rowID, false)
			oldPKVec.Append(pk, false)
		}
	}
	oldStats, err := testutil.MockCNDeleteInS3(tae.Runtime.Fs, oldRowIDVec, oldPKVec, schema, oldTxn)
	require.NoError(t, err)
	ok, err := oldRel.AddPersistedTombstoneFile(dataID, oldStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, oldTxn.Commit(ctx))

	// The merge snapshot already applies row 0's old delete, so its output
	// mapping marks that row NoTransfer while row 1 remains live.
	dataTxn, dataRel := tae.GetRelation()
	defer func() { _ = dataTxn.Rollback(context.Background()) }()
	dataObj := testutil.GetOneBlockMeta(dataRel)
	dataTask, err := jobs.NewMergeObjectsTask(nil, dataTxn, []*catalog.ObjectEntry{dataObj}, tae.Runtime, 0, false)
	require.NoError(t, err)
	require.True(t, fault.Enable())
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_DataMergeAfterCollectTS, ":::", "wait", 0, "", false))
	defer fault.RemoveFaultPoint(context.Background(), objectio.FJ_DataMergeAfterCollectTS)
	waiterProbe := t.Name() + "/waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, waiterProbe, ":::", "getwaiters", 0, objectio.FJ_DataMergeAfterCollectTS, false))
	defer fault.RemoveFaultPoint(context.Background(), waiterProbe)

	dataErrC := make(chan error, 1)
	dataDone := false
	go func() { dataErrC <- dataTask.OnExec(ctx) }()
	defer func() {
		if dataDone {
			return
		}
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_DataMergeAfterCollectTS)
		select {
		case <-dataErrC:
		case <-time.After(10 * time.Second):
			t.Errorf("data merge did not terminate during cleanup")
		}
	}()
	require.Eventually(t, func() bool {
		waiters, _, ok := fault.TriggerFault(waiterProbe)
		return ok && waiters == 1
	}, 10*time.Second, 10*time.Millisecond)

	// The replacement arrives after collectTs and repeats the pre-snapshot
	// delete (row 0), while row 1 is a genuinely new delete to transfer.
	rewriteTxn, rewriteRel := tae.GetRelation()
	source := testutil.GetOneTombstoneMeta(rewriteRel)
	sourceID := *source.ID()
	require.NoError(t, rewriteRel.SoftDeleteObjectByCN(&sourceID, true))
	replacementStats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, replacementRowIDVec, replacementPKVec, schema, rewriteTxn,
	)
	require.NoError(t, err)
	ok, err = rewriteRel.AddPersistedTombstoneFile(dataID, replacementStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, rewriteTxn.Commit(ctx))
	removed, err := fault.RemoveFaultPoint(ctx, objectio.FJ_DataMergeAfterCollectTS)
	require.NoError(t, err)
	require.True(t, removed)
	select {
	case err := <-dataErrC:
		dataDone = true
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("data merge did not finish")
	}
	require.NoError(t, dataTxn.Commit(ctx))

	verifyTxn, verifyRel := tae.GetRelation()
	newDataObj := testutil.GetOneBlockMeta(verifyRel)
	transferred, err := tables.TombstoneRangeScanByObject(
		ctx, verifyRel.GetMeta().(*catalog.TableEntry), *newDataObj.ID(), types.TS{},
		verifyTxn.GetStartTS(), common.DefaultAllocator, tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	require.NotNil(t, transferred)
	require.Equal(t, 1, transferred.Length(), "only the genuinely new delete is transferred")
	transferred.Close()
	require.NoError(t, verifyTxn.Commit(ctx))
	tae.CheckRowsByScan(1, true)
}

func TestFlushTableTailSkipsPreSnapshotDeleteMapping(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := catalog.MockBatch(schema, 3)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	oldTxn, oldRel := tae.GetRelation()
	rowIDVec := containers.MakeVector(types.T_Rowid.ToType(), common.DebugAllocator)
	defer rowIDVec.Close()
	pkVec := containers.MakeVector(schema.GetPrimaryKey().Type, common.DebugAllocator)
	defer pkVec.Close()
	var dataID *common.ID
	for i := 0; i < 2; i++ {
		pk := bat.Vecs[schema.GetSingleSortKeyIdx()].Get(i)
		id, offset, err := oldRel.GetByFilter(ctx, handle.NewEQFilter(pk))
		require.NoError(t, err)
		if i == 0 {
			dataID = id
		} else {
			require.Equal(t, dataID.BlockID, id.BlockID, "old delete and live row must share a block")
			continue
		}
		rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(*id.ObjectID(), id.BlockID.Sequence(), offset)
		rowIDVec.Append(rowID, false)
		pkVec.Append(pk, false)
	}
	oldStats, err := testutil.MockCNDeleteInS3(tae.Runtime.Fs, rowIDVec, pkVec, schema, oldTxn)
	require.NoError(t, err)
	ok, err := oldRel.AddPersistedTombstoneFile(dataID, oldStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, oldTxn.Commit(ctx))

	flushTxn, flushRel := tae.GetRelation()
	defer func() { _ = flushTxn.Rollback(context.Background()) }()
	// The rewrite is after the flush snapshot and repeats only the old delete.
	rewriteTxn, rewriteRel := tae.GetRelation()
	source := testutil.GetOneTombstoneMeta(rewriteRel)
	sourceID := *source.ID()
	require.NoError(t, rewriteRel.SoftDeleteObjectByCN(&sourceID, true))
	replacementStats, err := testutil.MockCNDeleteInS3(tae.Runtime.Fs, rowIDVec, pkVec, schema, rewriteTxn)
	require.NoError(t, err)
	ok, err = rewriteRel.AddPersistedTombstoneFile(dataID, replacementStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, rewriteTxn.Commit(ctx))

	metas := testutil.GetAllAppendableMetas(flushRel, false)
	require.Len(t, metas, 1)
	sourceHandle, err := flushRel.GetObject(metas[0].ID(), false)
	require.NoError(t, err)
	defer func() { _ = sourceHandle.Close() }()
	newObjectID := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&newObjectID, false, false, false)
	createdHandle, err := flushRel.CreateNonAppendableObject(false, &objectio.CreateObjOpt{Stats: stats})
	require.NoError(t, err)
	defer func() { _ = createdHandle.Close() }()

	// Row 0 was omitted by the snapshot merge; row 1 is live in the same
	// source block. Only an out-of-range mapping remains an error.
	mapping := taeapi.TransferMaps{
		[]taeapi.TransferDestPos{
			{ObjIdx: taeapi.NoTransfer},
			{ObjIdx: 0, BlkIdx: 0, RowIdx: 0},
		},
	}
	flushEntry, err := txnentries.NewFlushTableTailEntry(
		ctx, flushTxn, "pre-snapshot-delete-rewrite", mapping,
		flushRel.GetMeta().(*catalog.TableEntry), metas, []handle.Object{sourceHandle},
		createdHandle, "", nil, nil, nil, "", tae.Runtime, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, flushEntry)
	require.NoError(t, flushEntry.PrepareRollback())
	require.NoError(t, flushTxn.Rollback(context.Background()))
}
