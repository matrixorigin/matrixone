// Copyright 2021 - 2022 Matrix Origin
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

package rpc

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/assert"
)

func TestAutoIncrEpochFenceIsModeIndependent(t *testing.T) {
	for _, mode := range []txnpb.TxnMode{txnpb.TxnMode_Optimistic, txnpb.TxnMode_Pessimistic} {
		t.Run(mode.String(), func(t *testing.T) {
			ctx := context.Background()
			h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
			defer h.HandleClose(ctx)

			schema := catalog.MockSchemaAll(3, 1)
			schema.Name = "mode_fence"
			_, createdRel := testutil.CreateRelation(t, h.db, testutil.DefaultTestDB, schema, true)
			tableID := createdRel.ID()
			databaseID := createdRel.GetMeta().(*catalog.TableEntry).GetDB().ID

			alterTxn, alterRel := testutil.GetDefaultRelation(t, h.db, schema.Name)
			require.NoError(t, alterRel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, tableID, 10, 1)))
			require.NoError(t, alterTxn.Commit(ctx))

			insertBatch := testutils.MockSchemaBatch(schema, 1)
			defer insertBatch.Close()
			entry, err := makePBEntry(INSERT, databaseID, tableID, testutil.DefaultTestDB,
				schema.Name, "", insertBatch.AsBatch(), schema.Attrs())
			require.NoError(t, err)
			entry.AutoIncrEpoch = 0
			entry.AutoIncrEpochKnown = true
			payload, err := (&api.PrecommitWriteCmd{EntryList: []*api.Entry{entry}}).MarshalBinary()
			require.NoError(t, err)
			commitReq := &txnpb.TxnCommitRequest{Payload: []*txnpb.TxnRequest{{
				CNRequest: &txnpb.CNOpRequest{OpCode: uint32(api.OpCode_OpPreCommit), Payload: payload},
			}}}
			meta := mock1PCTxn(h.db)
			meta.Mode = mode

			_, err = h.HandleCommit(ctx, meta, nil, commitReq)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)

			// Legacy writers are accepted while the table is at epoch zero, but
			// fail closed after the first allocator reset.
			entry.AutoIncrEpochKnown = false
			payload, err = (&api.PrecommitWriteCmd{EntryList: []*api.Entry{entry}}).MarshalBinary()
			require.NoError(t, err)
			commitReq.Payload[0].CNRequest.Payload = payload
			meta = mock1PCTxn(h.db)
			meta.Mode = mode
			_, err = h.HandleCommit(ctx, meta, nil, commitReq)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
		})
	}
}

func TestHandleCommitStaleTableGenerationRequestsDefinitionRetry(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)

	schema := catalog.MockSchemaAll(3, 1)
	schema.Name = "stale_generation"
	_, oldRel := testutil.CreateRelation(t, h.db, testutil.DefaultTestDB, schema, true)
	oldTableID := oldRel.ID()
	databaseID := oldRel.GetMeta().(*catalog.TableEntry).GetDB().ID

	// Replace the physical table while preserving its logical name, as copy-based
	// ALTER TABLE does. The write below deliberately represents a plan compiled
	// against the previous generation.
	replacementSchema := schema.Clone()
	replacementSchema.Name = "stale_generation_replacement"
	replaceTxn, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	replaceDB, err := replaceTxn.GetDatabase(testutil.DefaultTestDB)
	require.NoError(t, err)
	replacement, err := replaceDB.CreateRelation(replacementSchema)
	require.NoError(t, err)
	_, err = replaceDB.DropRelationByID(oldTableID)
	require.NoError(t, err)
	require.NoError(t, replacement.AlterTable(ctx,
		api.NewRenameTableReq(0, 0, replacementSchema.Name, schema.Name)))
	require.NoError(t, replaceTxn.Commit(ctx))
	require.NotEqual(t, oldTableID, replacement.ID())

	insertBatch := testutils.MockSchemaBatch(schema, 1)
	defer insertBatch.Close()
	insertEntry, err := makePBEntry(INSERT, databaseID, oldTableID,
		testutil.DefaultTestDB, schema.Name, "", insertBatch.AsBatch(), schema.Attrs())
	require.NoError(t, err)

	softDeleteBatch := batch.NewWithSize(1)
	softDeleteBatch.Vecs[0] = vector.NewVec(types.T_binary.ToType(), h.m)
	objectID := types.NewObjectid()
	require.NoError(t, vector.AppendBytes(softDeleteBatch.Vecs[0], objectID[:], false, h.m))
	softDeleteBatch.SetRowCount(1)
	defer softDeleteBatch.Clean(h.m)
	softDeleteEntry, err := makePBEntry(DELETE, databaseID, oldTableID,
		testutil.DefaultTestDB, schema.Name, softDeleteObjectPrefix+"false", softDeleteBatch, nil)
	require.NoError(t, err)

	for _, entryCase := range []struct {
		name  string
		entry *api.Entry
	}{
		{name: "insert", entry: insertEntry},
		{name: "soft-delete-object", entry: softDeleteEntry},
	} {
		t.Run(entryCase.name, func(t *testing.T) {
			payload, err := (&api.PrecommitWriteCmd{EntryList: []*api.Entry{entryCase.entry}}).MarshalBinary()
			require.NoError(t, err)
			commitReq := &txnpb.TxnCommitRequest{Payload: []*txnpb.TxnRequest{{
				CNRequest: &txnpb.CNOpRequest{
					OpCode:  uint32(api.OpCode_OpPreCommit),
					Payload: payload,
				},
			}}}

			for _, mode := range []txnpb.TxnMode{txnpb.TxnMode_Optimistic, txnpb.TxnMode_Pessimistic} {
				t.Run(mode.String(), func(t *testing.T) {
					meta := mock1PCTxn(h.db)
					meta.Mode = mode
					_, commitErr := h.HandleCommit(ctx, meta, nil, commitReq)
					require.True(t,
						moerr.IsMoErrCode(commitErr, moerr.ErrTxnNeedRetryWithDefChanged),
						commitErr)
				})
			}
		})
	}
}

// Each kind of request finds its table in storage if it is not in the catalog,
// and leaves no pin.
func TestRequestsOpenTheirTables(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)

	schema := catalog.MockSchemaAll(3, 1)
	schema.Name = "opened"
	rows := testutils.MockSchemaBatch(schema, 20)
	defer rows.Close()
	batches := rows.Split(2)
	create, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	created, err := testutil.CreateDatabase2(ctx, create, testutil.DefaultTestDB)
	require.NoError(t, err)
	rel, err := testutil.CreateRelation2(ctx, create, created, schema)
	require.NoError(t, err)
	require.NoError(t, create.Commit(ctx))
	table := rel.GetMeta().(*catalog.TableEntry)
	db := table.GetDB()

	unload := func() {
		for range 2 {
			require.NoError(t, h.db.ForceCheckpoint(ctx, h.db.TxnMgr.Now()))
		}
		table, err := db.PinTable(table.ID)
		require.NoError(t, err)
		table.Unpin()
		require.True(t, db.UnloadTable(table), "the table is still pinned")
	}
	commit := func(entry *api.Entry) error {
		payload, err := (&api.PrecommitWriteCmd{EntryList: []*api.Entry{entry}}).MarshalBinary()
		require.NoError(t, err)
		_, err = h.HandleCommit(ctx, mock1PCTxn(h.db), nil, &txnpb.TxnCommitRequest{Payload: []*txnpb.TxnRequest{{
			CNRequest: &txnpb.CNOpRequest{OpCode: uint32(api.OpCode_OpPreCommit), Payload: payload},
		}}})
		return err
	}

	insert, err := makePBEntry(INSERT, db.ID, table.ID, testutil.DefaultTestDB, schema.Name, "", batches[0].AsBatch(), schema.Attrs())
	require.NoError(t, err)
	unload()
	require.NoError(t, commit(insert))
	unload()
	require.Error(t, commit(insert), "the loaded table does not see its rows")

	unload()
	txn, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	missing := objectio.NewObjectid()
	require.NoError(t, h.HandleSoftDeleteObject(ctx, txn, &cmd_util.WriteReq{
		DatabaseId: db.ID, TableID: table.ID, TableName: schema.Name, ObjectID: &missing,
	}))
	require.NoError(t, txn.Rollback(ctx))

	unload()
	to := h.db.TxnMgr.Now().ToTimestamp()
	var tail api.SyncLogTailResp
	closeTail, err := h.HandleGetLogTail(ctx, txnpb.TxnMeta{}, &api.SyncLogTailReq{
		CnHave: &timestamp.Timestamp{}, CnWant: &to, Table: &api.TableID{DbId: db.ID, TbId: table.ID},
	}, &tail)
	require.NoError(t, err)
	if closeTail != nil {
		closeTail()
	}

	unload()
	txn, err = h.db.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, h.HandleAlterTable(ctx, txn, api.NewUpdateCommentReq(db.ID, table.ID, "changed")))
	opened, err := db.PinTable(table.ID)
	require.NoError(t, err)
	opened.Unpin()
	require.False(t, db.UnloadTable(opened), "the transaction has no pin")
	require.NoError(t, txn.Rollback(ctx))

	unload()
	rowids, keys := vector.NewVec(types.T_Rowid.ToType(), h.m), vector.NewVec(types.T_varchar.ToType(), h.m)
	txn, err = h.db.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, h.HandleDropRelation(ctx, txn, &catalog2.DropTableReq{
		TableBat: &batch.Batch{Vecs: []*vector.Vector{rowids, keys}},
		Cmds:     []catalog2.DropTable{{IsDrop: true, Id: table.ID, Name: schema.Name, DatabaseId: db.ID, DatabaseName: testutil.DefaultTestDB}},
	}))
	require.NoError(t, txn.Commit(ctx))
	opened, err = db.GetTableEntryByID(table.ID)
	require.NoError(t, err)
	require.True(t, opened.HasDropCommitted())
}

func TestHandleSoftDeleteObjectMarksCNProvenance(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)

	schema := catalog.MockSchemaAll(1, 0)
	schema.Name = "cn_soft_delete"
	_, createdRel := testutil.CreateRelation(
		t, h.db, testutil.DefaultTestDB, schema, true,
	)
	tableEntry := createdRel.GetMeta().(*catalog.TableEntry)
	databaseID := tableEntry.GetDB().ID
	tableID := tableEntry.ID

	sourceID := objectio.NewObjectid()
	createTxn, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	createDB, err := createTxn.GetDatabaseByID(databaseID)
	require.NoError(t, err)
	createRel, err := createDB.GetRelationByID(tableID)
	require.NoError(t, err)
	obj, err := createRel.CreateNonAppendableObject(true, &objectio.CreateObjOpt{
		Stats:       objectio.NewObjectStatsWithObjectID(&sourceID, false, true, true),
		IsTombstone: true,
	})
	require.NoError(t, err)
	require.NoError(t, obj.Close())
	require.NoError(t, createTxn.Commit(ctx))

	deleteTxn, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, h.HandleSoftDeleteObject(ctx, deleteTxn, &cmd_util.WriteReq{
		DatabaseId:   databaseID,
		TableID:      tableID,
		DatabaseName: testutil.DefaultTestDB,
		TableName:    schema.Name,
		ObjectID:     &sourceID,
		IsTombstone:  true,
	}))
	require.NoError(t, deleteTxn.Commit(ctx))

	readTxn, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	readDB, err := readTxn.GetDatabaseByID(databaseID)
	require.NoError(t, err)
	readRel, err := readDB.GetRelationByID(tableID)
	require.NoError(t, err)
	it := readRel.GetMeta().(*catalog.TableEntry).MakeTombstoneObjectIt()
	marked := false
	for ok := it.Last(); ok; ok = it.Prev() {
		entry := it.Item()
		if entry.IsDEntry() && *entry.ID() == sourceID {
			marked = entry.ObjectStats.GetCNDeleted()
			break
		}
	}
	it.Release()
	require.True(t, marked)
	require.NoError(t, readTxn.Commit(ctx))
}

func TestHandleCommitImportsMultipleObjects(t *testing.T) {
	opts := config.WithLongScanAndCKPOpts(nil)
	ctx := context.Background()

	h := mockTAEHandle(ctx, t, opts)
	defer h.HandleClose(context.TODO())
	fs := h.db.Opts.Fs
	IDAlloc := catalog.NewIDAllocator()

	schema := catalog.MockSchema(2, 1)
	schema.Name = "tbtest"
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	// Exercise repeated objects and blocks, including an imported object larger
	// than the table's ObjectMaxBlocks. Bulk throughput belongs in benchmarks.
	const objects, blocksPerObject, rowsPerBlock = 3, 3, 10
	taeBat := testutils.MockSchemaBatch(schema, objects*blocksPerObject*rowsPerBlock)
	defer taeBat.Close()
	taeBats := taeBat.Split(objects * blocksPerObject)

	var stats []objectio.ObjectStats
	for i := 0; i < objects; i++ {
		noid := objectio.NewObjectid()
		name := objectio.BuildObjectNameWithObjectID(&noid)
		writer, err := ioutil.NewBlockWriterNew(fs, name, 0, nil, false)
		require.NoError(t, err)
		for j := 0; j < blocksPerObject; j++ {
			_, err = writer.WriteBatch(taeBats[i*blocksPerObject+j].AsBatch())
			require.NoError(t, err)
		}
		blocks, _, err := writer.Sync(context.Background())
		require.NoError(t, err)
		require.Len(t, blocks, blocksPerObject)

		ss := writer.GetObjectStats(objectio.WithCNCreated())
		stats = append(stats, ss)

		require.Equal(t, blocksPerObject, int(ss.BlkCnt()))
		require.Equal(t, blocksPerObject*rowsPerBlock, int(ss.Rows()))
	}

	//create dbtest and tbtest;
	dbName := "dbtest"
	ac := AccessInfo{
		accountId: 0,
		userId:    0,
		roleId:    0,
	}
	txn := mock1PCTxn(h.db)
	dbTestID := IDAlloc.NextDB()
	createDbEntries, err := makeCreateDatabaseEntries(
		"",
		ac,
		dbName,
		dbTestID,
		h.m)
	require.NoError(t, err)
	//create table from "dbtest"
	defs, err := catalog.SchemaToDefs(schema)
	require.NoError(t, err)
	for i := 0; i < len(defs); i++ {
		if attrdef, ok := defs[i].(*engine.AttributeDef); ok {
			attrdef.Attr.Default = &plan.Default{
				NullAbility: true,
				Expr: &plan.Expr{
					Expr: &plan.Expr_Lit{
						Lit: &plan.Literal{
							Isnull: false,
							Value: &plan.Literal_Sval{
								Sval: "expr" + strconv.Itoa(i),
							},
						},
					},
				},
				OriginString: "expr" + strconv.Itoa(i),
			}
		}
	}

	tbTestID := IDAlloc.NextTable()
	createTbEntries, err := makeCreateTableEntries(
		"",
		ac,
		schema.Name,
		tbTestID,
		dbTestID,
		dbName,
		schema.Constraint,
		h.m,
		defs,
	)
	require.NoError(t, err)
	entries := make([]*api.Entry, 0, len(createDbEntries)+len(createTbEntries)+len(stats))
	entries = append(entries, createDbEntries...)
	entries = append(entries, createTbEntries...)

	// Import each object through its real precommit entry.
	attrs := []string{catalog2.ObjectMeta_ObjectStats}
	vecTypes := []types.Type{types.New(types.T_varchar, types.MaxVarcharLen, 0)}
	for _, stat := range stats {
		metaLocBat := batch.NewBatchWithDeletesTypes(vecTypes, engine.DefaultAllocator)
		// The protobuf entry borrows the vector bytes through payload marshaling.
		defer metaLocBat.Close()
		metaLocBat.Vecs[0].MustAppendValue([]byte(stat[:]), false)
		metaLocMoBat := metaLocBat.AsBatch()
		addS3BlkEntry, err := makePBEntry(INSERT, dbTestID,
			tbTestID, dbName, schema.Name, stat.ObjectName().String(), metaLocMoBat, attrs)
		require.NoError(t, err)
		entries = append(entries, addS3BlkEntry)
	}
	// Create TxnCommitRequest with entries
	precommitWriteCmd := &api.PrecommitWriteCmd{
		EntryList: entries,
	}
	payload, err := precommitWriteCmd.MarshalBinary()
	require.NoError(t, err)

	commitReq := &txnpb.TxnCommitRequest{
		Payload: []*txnpb.TxnRequest{
			{
				CNRequest: &txnpb.CNOpRequest{
					OpCode:  uint32(api.OpCode_OpPreCommit),
					Payload: payload,
				},
			},
		},
	}
	_, err = h.HandleCommit(context.TODO(), txn, nil, commitReq)
	require.NoError(t, err)

	readTxn, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	defer readTxn.Rollback(ctx)
	readDB, err := readTxn.GetDatabaseByID(dbTestID)
	require.NoError(t, err)
	readRel, err := readDB.GetRelationByID(tbTestID)
	require.NoError(t, err)
	expected, actual := make(map[[2]int32]int), make(map[[2]int32]int)
	for row := 0; row < taeBat.Length(); row++ {
		expected[[2]int32{taeBat.Vecs[0].GetValue(row).(int32), taeBat.Vecs[1].GetValue(row).(int32)}]++
	}
	objectCount := 0
	testutil.ForEachObject(t, readRel, func(obj handle.Object) error {
		objectCount++
		meta := obj.GetMeta().(*catalog.ObjectEntry)
		require.Equal(t, blocksPerObject, meta.BlockCnt())
		for block := 0; block < meta.BlockCnt(); block++ {
			func() {
				var view *batch.BatchWithDeletes
				err := obj.HybridScan(ctx, &view, uint16(block), []int{0, 1}, engine.DefaultAllocator)
				if view != nil {
					defer view.Close()
				}
				require.NoError(t, err)
				require.NotNil(t, view)
				for row := 0; row < view.Length(); row++ {
					actual[[2]int32{view.Vecs[0].GetValue(row).(int32), view.Vecs[1].GetValue(row).(int32)}]++
				}
			}()
		}
		return nil
	})
	require.Equal(t, objects, objectCount)
	// Check complete rows: counts or independent column sets would miss
	// duplicated rows, corrupt values, or values paired with the wrong key.
	require.Equal(t, expected, actual)
	require.NoError(t, readTxn.Commit(ctx))
}

func TestApplyDeltaloc(t *testing.T) {
	opts := config.WithLongScanAndCKPOpts(nil)
	ctx := context.Background()

	h := mockTAEHandle(ctx, t, opts)
	defer h.HandleClose(context.TODO())
	defer opts.Fs.Close(ctx)

	schema := catalog.MockSchema(2, 1)
	schema.Name = "tbtest"
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 2
	//5 objs, one obj contains 2 blocks, one block contains 10 rows.
	rowCount := 100 * 2 * 5
	taeBat := testutils.MockSchemaBatch(schema, rowCount)
	defer taeBat.Close()
	// taeBats := taeBat.Split(rowCount)

	// create relation
	txn0, err := h.db.StartTxn(nil)
	assert.NoError(t, err)
	db, err := txn0.CreateDatabase("db", "create", "typ")
	assert.NoError(t, err)
	_, err = db.CreateRelation(schema)
	assert.NoError(t, err)
	assert.NoError(t, txn0.Commit(context.Background()))

	// append
	txn0, err = h.db.StartTxn(nil)
	assert.NoError(t, err)
	db, err = txn0.GetDatabase("db")
	dbID := db.GetID()
	assert.NoError(t, err)
	rel, err := db.GetRelationByName(schema.Name)
	assert.NoError(t, err)
	tid := rel.GetMeta().(*catalog.TableEntry).GetID()
	assert.NoError(t, rel.Append(context.Background(), taeBat))
	assert.NoError(t, txn0.Commit(context.Background()))

	// compact
	txn0, err = h.db.StartTxn(nil)
	assert.NoError(t, err)
	db, err = txn0.GetDatabase("db")
	assert.NoError(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.NoError(t, err)
	var metas []*catalog.ObjectEntry
	it := rel.MakeObjectIt(false)
	for it.Next() {
		blk := it.GetObject()
		meta := blk.GetMeta().(*catalog.ObjectEntry)
		metas = append(metas, meta)
	}
	assert.NoError(t, txn0.Commit(context.Background()))

	txn0, err = h.db.StartTxn(nil)
	assert.NoError(t, err)
	task, err := jobs.NewFlushTableTailTask(nil, txn0, metas, nil, h.db.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	assert.NoError(t, txn0.Commit(context.Background()))

	txn0, err = h.db.StartTxn(nil)
	assert.NoError(t, err)
	db, err = txn0.GetDatabase("db")
	assert.NoError(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.NoError(t, err)
	inMemoryDeleteTxns := make([]*txnpb.TxnMeta, 0)
	inMemoryDeleteReqs := make([]*txnpb.TxnCommitRequest, 0)
	makeDeleteTxnFn := func(val any) {
		filter := handle.NewEQFilter(val)
		id, offset, err := rel.GetByFilter(context.Background(), filter)
		assert.NoError(t, err)
		rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DefaultAllocator)
		rowIDVec.MustAppendValue(objectio.NewRowid(&id.BlockID, offset), false)
		pkVec := vector.NewVec(schema.GetPrimaryKey().GetType(), engine.DefaultAllocator)
		pkVec.MustAppendValue(val, false)
		bat := batch.NewBatchWithDeletes(0)
		bat.AddVector(rowIDVec)
		bat.AddVector(pkVec)
		insertEntry, err := makePBEntry(DELETE, dbID, tid, "db", schema.Name, "", bat.AsBatch(),
			[]string{objectio.TombstoneAttr_Rowid_Attr, schema.GetPrimaryKey().GetName()})
		assert.NoError(t, err)

		txn := mock1PCTxn(h.db)
		precommitWriteCmd := &api.PrecommitWriteCmd{EntryList: []*api.Entry{insertEntry}}
		payload, err := precommitWriteCmd.MarshalBinary()
		assert.NoError(t, err)
		commitReq := &txnpb.TxnCommitRequest{
			Payload: []*txnpb.TxnRequest{
				{
					CNRequest: &txnpb.CNOpRequest{
						OpCode:  uint32(api.OpCode_OpPreCommit),
						Payload: payload,
					},
				},
			},
		}
		// Store txn and commitReq for later commit
		inMemoryDeleteTxns = append(inMemoryDeleteTxns, txn)
		inMemoryDeleteReqs = append(inMemoryDeleteReqs, commitReq)
	}
	assert.NoError(t, txn0.Commit(context.Background()))

	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(pkVec)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(rowIDVec)
	for i := 0; i < rowCount; i++ {
		val := taeBat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(i)
		if i%5 == 0 {
			// try apply deltaloc
			filter := handle.NewEQFilter(val)
			id, offset, err := rel.GetByFilter(context.Background(), filter)
			assert.NoError(t, err)
			rowid := types.NewRowIDWithObjectIDBlkNumAndRowID(*id.ObjectID(), id.BlockID.Sequence(), offset)
			pkVec.MustAppendValue(val, false)
			rowIDVec.MustAppendValue(rowid, false)
		} else {
			// in memory deletes
			makeDeleteTxnFn(val)
		}
	}

	// make txn for apply deltaloc

	txn0, err = h.db.StartTxn(nil)
	assert.NoError(t, err)
	db, err = txn0.GetDatabase("db")
	assert.NoError(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.NoError(t, err)
	attrs := []string{catalog2.ObjectMeta_ObjectStats}
	vecTypes := []types.Type{types.New(types.T_varchar, types.MaxVarcharLen, 0)}

	delLocBat := batch.NewBatchWithDeletesTypes(vecTypes, engine.DefaultAllocator)
	stats, err := testutil.MockCNDeleteInS3(h.db.Runtime.Fs, rowIDVec, pkVec, schema, txn0)
	assert.NoError(t, err)
	require.False(t, stats.IsZero())
	delLocBat.Vecs[0].MustAppendValue(stats.Marshal(), false)
	deleteS3Entry, err := makePBEntry(DELETE, dbID, tid, "db", schema.Name, "file", delLocBat.AsBatch(), attrs)
	assert.NoError(t, err)
	deleteS3Txn := mock1PCTxn(h.db)
	precommitWriteCmd := &api.PrecommitWriteCmd{EntryList: []*api.Entry{deleteS3Entry}}
	payload, err := precommitWriteCmd.MarshalBinary()
	assert.NoError(t, err)
	deleteS3CommitReq := &txnpb.TxnCommitRequest{
		Payload: []*txnpb.TxnRequest{
			{
				CNRequest: &txnpb.CNOpRequest{
					OpCode:  uint32(api.OpCode_OpPreCommit),
					Payload: payload,
				},
			},
		},
	}
	// Don't commit here, will commit in goroutine below
	assert.NoError(t, txn0.Commit(context.Background()))

	var wg sync.WaitGroup
	pool, _ := ants.NewPool(80)
	defer pool.Release()

	wg.Add(1)
	pool.Submit(func() {
		defer wg.Done()
		_, err := h.HandleCommit(context.Background(), deleteS3Txn, nil, deleteS3CommitReq)
		assert.NoError(t, err)
	})

	commitMemoryFn := func(idx int) func() {
		return func() {
			defer wg.Done()
			_, err := h.HandleCommit(context.Background(), inMemoryDeleteTxns[idx], nil, inMemoryDeleteReqs[idx])
			assert.NoError(t, err)
		}
	}
	for i := range inMemoryDeleteTxns {
		wg.Add(1)
		pool.Submit(commitMemoryFn(i))
	}
	wg.Wait()

	txn0, err = h.db.StartTxn(nil)
	assert.NoError(t, err)
	db, err = txn0.GetDatabase("db")
	assert.NoError(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.NoError(t, err)
	it = rel.MakeObjectIt(false)
	for _, def := range schema.ColDefs {
		length := 0
		for it.Next() {
			blk := it.GetObject()
			meta := blk.GetMeta().(*catalog.ObjectEntry)
			for j := 0; j < blk.BlkCnt(); j++ {
				var view *batch.BatchWithDeletes
				blkID := objectio.NewBlockidWithObjectID(meta.ID(), uint16(j))
				err := tables.HybridScanByBlock(ctx, meta.GetTable(), txn0, &view, schema, []int{def.Idx}, &blkID, engine.DefaultAllocator)
				assert.NoError(t, err)
				view.Compact()
				length += view.Length()
			}
		}
		assert.Equal(t, 0, length)
	}
	assert.NoError(t, txn0.Commit(context.Background()))
}

// Exercise the TN commit consumer, including rollback of an earlier request.
func TestColumnSequenceExhaustionRollsBackEarlierDDL(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)
	schema := catalog.MockSchema(2, 0)
	schema.Name = "sequence_exhausted"
	schema.Extra.NextColSeqnum = objectio.SEQNUM_UPPER
	_, rel := testutil.CreateRelation(t, h.db, testutil.DefaultTestDB, schema, true)
	tableID := rel.ID()
	databaseID := rel.GetMeta().(*catalog.TableEntry).GetDB().ID
	const rejectedDB = "sequence_rejected_commit"
	entries, err := makeCreateDatabaseEntries("", AccessInfo{}, rejectedDB, 919192, h.m)
	require.NoError(t, err)
	add := api.NewAddColumnReq(databaseID, tableID, "extra", types.NewProtoType(types.T_int32), 2)
	encoded, err := add.Marshal()
	require.NoError(t, err)
	bat := batch.NewWithSize(1)
	batAttrs := []string{"alter_table"}
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), h.m)
	defer bat.Clean(h.m)
	require.NoError(t, vector.AppendBytes(bat.Vecs[0], encoded, false, h.m))
	bat.SetRowCount(1)
	alter, err := makePBEntry(INSERT, databaseID, tableID, testutil.DefaultTestDB, schema.Name, "", bat, batAttrs)
	require.NoError(t, err)
	alter.EntryType = api.Entry_Alter
	payload, err := (&api.PrecommitWriteCmd{EntryList: append(entries, alter)}).MarshalBinary()
	require.NoError(t, err)
	req := &txnpb.TxnCommitRequest{Payload: []*txnpb.TxnRequest{{
		CNRequest: &txnpb.CNOpRequest{OpCode: uint32(api.OpCode_OpPreCommit), Payload: payload},
	}}}
	_, err = h.HandleCommit(ctx, mock1PCTxn(h.db), nil, req)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTooManyFields), err)
	check, checkRel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	require.NotContains(t, check.DatabaseNames(), rejectedDB)
	restored := checkRel.Schema(false).(*catalog.Schema)
	require.Equal(t, schema.AllNames(), restored.AllNames())
	require.Equal(t, uint32(objectio.SEQNUM_UPPER), restored.Extra.NextColSeqnum)
	require.NoError(t, check.Commit(ctx))
}

func TestAppendDataToTableChecksColumns(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)
	schema := catalog.MockSchemaAll(3, 1)
	schema.Name = "append_columns"
	testutil.CreateRelation(t, h.db, testutil.DefaultTestDB, schema, true)
	attrs := schema.Attrs()
	for name, bad := range map[string][]string{
		"swapped":       {attrs[1], attrs[0], attrs[2]},
		"unknown":       {attrs[0], attrs[1], "no_such_column"},
		"missing names": attrs[:2],
	} {
		t.Run(name, func(t *testing.T) {
			txn, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
			bat := testutils.MockSchemaBatch(schema, 2)
			defer bat.Close()
			require.Error(t, AppendDataToTable(ctx, rel, bat.AsBatch(), bad))
			require.NoError(t, txn.Rollback(ctx))
		})
	}
	txn, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	bat := testutils.MockSchemaBatch(schema, 2)
	require.NoError(t, AppendDataToTable(ctx, rel, bat.AsBatch(), attrs))
	require.NoError(t, txn.Commit(ctx))
	testutil.CheckAllColRowsByScan(t, func() handle.Relation { _, r := testutil.GetDefaultRelation(t, h.db, schema.Name); return r }(), 2, true)
}

func TestInstantAddAdvancedRCSnapshotUsesTNWriteBinding(t *testing.T) {
	ctx := t.Context()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)
	schema := catalog.MockSchema(2, 0)
	schema.Name = "instant_add_rc_binding"
	_, rel := testutil.CreateRelation(t, h.db, testutil.DefaultTestDB, schema, true)
	table := rel.GetMeta().(*catalog.TableEntry)
	dbID := table.GetDB().ID
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	memory, err := makePBEntry(INSERT, dbID, rel.ID(), testutil.DefaultTestDB,
		schema.Name, "", bat.AsBatch(), schema.Attrs())
	require.NoError(t, err)
	objectID := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&objectID)
	writer, err := ioutil.NewBlockWriterNew(h.db.Runtime.Fs, name, 0, []uint16{0, 1}, false)
	require.NoError(t, err)
	writer.SetPrimaryKey(0)
	_, err = writer.WriteBatch(bat.AsBatch())
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	statsBatch := batch.NewWithSize(1)
	statsBatch.Vecs[0] = vector.NewVec(types.T_varbinary.ToType(), h.m)
	defer statsBatch.Clean(h.m)
	require.NoError(t, vector.AppendBytes(statsBatch.Vecs[0], stats[:], false, h.m))
	statsBatch.SetRowCount(1)
	object, err := makePBEntry(INSERT, dbID, rel.ID(), testutil.DefaultTestDB,
		schema.Name, name.String(), statsBatch, []string{catalog2.ObjectMeta_ObjectStats})
	require.NoError(t, err)

	writes := []*api.Entry{memory, object}
	bound := make([]*txnpb.TxnMeta, len(writes))
	for i := range writes {
		bound[i] = mock1PCTxn(h.db)
		tn, err := h.db.GetOrCreateTxnWithMeta(nil, bound[i].ID, types.TimestampToTS(bound[i].SnapshotTS))
		require.NoError(t, err)
		tnDB, err := tn.GetDatabaseByID(dbID)
		require.NoError(t, err)
		_, err = tnDB.GetRelationByID(rel.ID())
		require.NoError(t, err)
	}
	ddl, target := testutil.GetDefaultRelation(t, h.db, schema.Name)
	require.NoError(t, target.AlterTable(ctx, api.NewAddColumnDefReq(dbID, rel.ID(), &plan.ColDef{
		Name: "note", Seqnum: schema.Extra.NextColSeqnum, Typ: types.T_int32.ToType().PlanType(),
		Default: &plan.Default{NullAbility: true},
	}, 2)))
	require.NoError(t, ddl.Commit(ctx))

	for i, label := range []string{"memory", "object"} {
		t.Run(label, func(t *testing.T) {
			advanced := mock1PCTxn(h.db)
			advanced.Mode, advanced.Isolation = txnpb.TxnMode_Pessimistic, txnpb.TxnIsolation_RC
			bound[i].Mode, bound[i].Isolation, bound[i].SnapshotTS = advanced.Mode, advanced.Isolation, advanced.SnapshotTS
			payload, err := (&api.PrecommitWriteCmd{EntryList: []*api.Entry{writes[i]}}).MarshalBinary()
			require.NoError(t, err)
			req := &txnpb.TxnCommitRequest{Payload: []*txnpb.TxnRequest{{
				CNRequest: &txnpb.CNOpRequest{OpCode: uint32(api.OpCode_OpPreCommit), Payload: payload},
			}}}
			_, err = h.HandleCommit(ctx, bound[i], nil, req)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			_, err = h.HandleCommit(ctx, advanced, nil, req)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Zero(t, table.GetRows())
			require.Zero(t, table.ObjectCnt(false))
		})
	}
}
