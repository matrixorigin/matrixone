// Copyright 2021 Matrix Origin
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

package logtail

/*

an application on logtail mgr: build reponse to SyncLogTailRequest

More docs:
https://github.com/matrixorigin/docs/blob/main/tech-notes/dnservice/ref_logtail_impl.md


Main workflow:

          +------------------+
          | CheckpointRunner |
          +------------------+
            ^         |
            | range   | ckp & newRange
            |         v
          +------------------+  newRange  +----------------+  snapshot   +--------------+
 user ->  | HandleGetLogTail | ---------> | LogtailManager | ----------> | LogtailTable |
   ^      +------------------+            +----------------+             +--------------+
   |                                                                        |
   |           +------------------+                                         |
   +---------- |   RespBuilder    |  ------------------>+-------------------+
      return   +------------------+                     |
      entries                                           |  visit
                                                        |
                                                        v
                                  +-----------------------------------+
                                  |     txnblock2                     |
                     ...          +-----------------------------------+   ...
                                  | bornTs  | ... txn100 | txn101 |.. |
                                  +-----------------+---------+-------+
                                                    |         |
                                                    |         |
                                                    |         |
                                  +-----------------+    +----+-------+     dirty blocks
                                  |                 |    |            |
                                  v                 v    v            v
                              +-------+           +-------+       +-------+
                              | BLK-1 |           | BLK-2 |       | BLK-3 |
                              +---+---+           +---+---+       +---+---+
                                  |                   |               |
                                  v                   v               v
                            [V1@t25,disk]       [V1@t17,mem]     [V1@t17,disk]
                                  |                   |               |
                                  v                   v               v
                            [V0@t12,mem]        [V0@t10,mem]     [V0@t10,disk]
                                  |                                   |
                                  v                                   v
                            [V0@t7,mem]                           [V0@t7,mem]


*/

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/docker/go-units"
	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"go.uber.org/zap"
)

const Size90M = 90 * 1024 * 1024

type CheckpointClient interface {
	CollectCheckpointsInRange(ctx context.Context, start, end types.TS) (ckpLoc string, lastEnd types.TS, err error)
	FlushTable(ctx context.Context, accoutID uint32, dbID, tableID uint64, ts types.TS) error
}

func HandleSyncLogTailReq(
	ctx context.Context,
	ckpClient CheckpointClient,
	mgr *Manager,
	c *catalog.Catalog,
	req api.SyncLogTailReq,
	canRetry bool,
) (resp api.SyncLogTailResp, closeCB func(), err error) {
	if req.Table.Described && c.HasUnloadedTables() && !c.IsTableOpen(req.Table.DbId, req.Table.TbId) {
		// A table with changes that are not in a finished checkpoint is open. So
		// the checkpoints have everything, also if the table is opened now: later
		// changes commit after the end of the request and are published.
		start := types.BuildTS(req.CnHave.PhysicalTime, req.CnHave.LogicalTime)
		end := types.BuildTS(req.CnWant.PhysicalTime, req.CnWant.LogicalTime)
		resp.CkpLocation, _, err = ckpClient.CollectCheckpointsInRange(ctx, start, end)
		return
	}
	db, err := c.OpenDatabase(ctx, req.Table.DbId)
	if err != nil {
		return
	}
	defer db.Unpin()
	// The response is read from the newest state, so there is no older snapshot.
	table, err := c.OpenTable(ctx, db, db.GetTenantID(), req.Table.TbName, req.Table.TbId, types.TS{})
	if err != nil {
		return
	}
	resp, closeCB, err = collectTableLogtail(ctx, ckpClient, mgr, table, req, canRetry)
	if err != nil || closeCB == nil {
		table.Unpin()
		return
	}
	// The response refers to the objects of the table until it is closed.
	closeResp := closeCB
	return resp, sync.OnceFunc(func() {
		closeResp()
		table.Unpin()
	}), err
}

func collectTableLogtail(
	ctx context.Context,
	ckpClient CheckpointClient,
	mgr *Manager,
	tableEntry *catalog.TableEntry,
	req api.SyncLogTailReq,
	canRetry bool,
) (resp api.SyncLogTailResp, closeCB func(), err error) {
	now := time.Now()
	logutil.Debugf("[Logtail] begin handle %+v", req)

	var visitor *TableLogtailRespBuilder
	var operator *BoundTableOperator
	defer func() {
		if elapsed := time.Since(now); elapsed > time.Second {
			logutil.Warn(
				"LOGTAIL-SLOW-PULL",
				zap.Duration("duration", elapsed),
				zap.Any("request", req),
				zap.Bool("can-retry", canRetry),
				zap.Error(err),
				zap.String("scanReport", operator.Report()),
				zap.String("respSize", units.BytesSize(float64(resp.ProtoSize()))),
				zap.Int("entries", len(resp.Commands)),
				zap.String("ckp", resp.CkpLocation),
			)
		}
	}()
	start := types.BuildTS(req.CnHave.PhysicalTime, req.CnHave.LogicalTime)
	end := types.BuildTS(req.CnWant.PhysicalTime, req.CnWant.LogicalTime)
	did, tid := req.Table.DbId, req.Table.TbId
	dbEntry := tableEntry.GetDB()
	// fill table info, as req.Table will be used as the Table field in TableLogtail response.
	schema := tableEntry.GetLastestSchemaLocked(false)
	if isCatalogOnlyLogtailRelation(schema) {
		// No data, no primary key, no logtail. Answer as for a missing table:
		// the CN ends its wait for a subscription on this error only.
		logutil.Warn(
			"LOGTAIL-CATALOG-ONLY-RELATION",
			zap.String("kind", schema.Relkind),
			zap.String("table", schema.Name),
			zap.Uint64("db-id", did),
			zap.Uint64("table-id", tid),
		)
		err = moerr.GetOkExpectedEOB()
		return
	}
	req.Table.AccId = schema.AcInfo.TenantID
	req.Table.DbName = dbEntry.GetName()
	req.Table.TbName = schema.Name
	req.Table.PrimarySeqnum = uint32(schema.GetPrimaryKey().SeqNum)

	ckpLoc, checkpointed, err := ckpClient.CollectCheckpointsInRange(ctx, start, end)
	if err != nil {
		return
	}

	if checkpointed.GE(&end) {
		return api.SyncLogTailResp{
			CkpLocation: ckpLoc,
		}, nil, err
	} else if ckpLoc != "" {
		start = checkpointed.Next()
	}

	visitor = NewTableLogtailRespBuilder(ctx, ckpLoc, start, end, tableEntry)
	closeCB = visitor.Close

	operator = mgr.GetTableOperator(start, end, tableEntry, visitor)
	if err := operator.Run(); err != nil {
		return api.SyncLogTailResp{}, visitor.Close, err
	}
	resp, err = visitor.BuildResp()

	if canRetry { // check simple conditions first
		_, name, forceFlush := fault.TriggerFault("logtail_max_size")
		if (forceFlush && name == tableEntry.GetLastestSchemaLocked(false).Name) || resp.ProtoSize() > Size90M {
			flushErr := ckpClient.FlushTable(ctx, 0, did, tid, end)
			// try again after flushing
			closeCB()
			newResp, closeCB, err := collectTableLogtail(ctx, ckpClient, mgr, tableEntry, req, false)
			logutil.Info(
				"LOGTAIL-WITH-FLUSH",
				zap.Any("flush-err", flushErr),
				zap.Error(err),
				zap.Int("from-size", resp.ProtoSize()),
				zap.Int("to-size", newResp.ProtoSize()),
			)
			return newResp, closeCB, err
		}
	}
	return
}

// Materialized views retain the catalog view kind, but unlike ordinary views
// they own a physical table and a primary key. They must serve logtail to CNs.
func isCatalogOnlyLogtailRelation(schema *catalog.Schema) bool {
	if !pkgcatalog.IsCatalogOnlyRelation(schema.Relkind) {
		return false
	}
	if !strings.EqualFold(schema.Relkind, pkgcatalog.SystemViewRel) || !schema.HasPKOrFakePK() {
		return true
	}
	var view struct{ Stmt string }
	if json.Unmarshal([]byte(schema.View), &view) != nil {
		return true
	}
	return !strings.HasPrefix(strings.ToLower(strings.TrimSpace(view.Stmt)), "create materialized view ")
}

type TableLogtailRespBuilder struct {
	ctx context.Context
	*catalog.LoopProcessor
	start, end         types.TS
	tbl                *catalog.TableEntry
	did, tid           uint64
	dname, tname       string
	checkpoint         string
	dataMetaBatch      *batch.BatchWithDeletes
	tombstoneMetaBatch *batch.BatchWithDeletes
	dataInsBatches     map[uint32]*batch.BatchWithDeletes // schema version -> data batch
	dataDelBatches     map[uint32]*batch.BatchWithDeletes
}

func NewTableLogtailRespBuilder(ctx context.Context, ckp string, start, end types.TS, tbl *catalog.TableEntry) *TableLogtailRespBuilder {
	b := &TableLogtailRespBuilder{
		ctx:           ctx,
		LoopProcessor: new(catalog.LoopProcessor),
		start:         start,
		end:           end,
		checkpoint:    ckp,
	}
	b.ObjectFn = b.VisitObj
	b.TombstoneFn = b.VisitObj

	b.tbl = tbl
	b.did = tbl.GetDB().GetID()
	b.tid = tbl.ID
	b.dname = tbl.GetDB().GetName()
	b.tname = tbl.GetLastestSchemaLocked(false).Name

	b.dataInsBatches = make(map[uint32]*batch.BatchWithDeletes)
	b.dataDelBatches = make(map[uint32]*batch.BatchWithDeletes)
	b.dataMetaBatch = makeRespBatchFromSchema(ObjectInfoSchema, engine.LogtailAllocator)
	b.tombstoneMetaBatch = makeRespBatchFromSchema(ObjectInfoSchema, engine.LogtailAllocator)
	return b
}

func (b *TableLogtailRespBuilder) Close() {
	for _, vec := range b.dataInsBatches {
		if vec != nil {
			vec.Close()
		}
	}
	b.dataInsBatches = nil
	for _, vec := range b.dataDelBatches {
		if vec != nil {
			vec.Close()
		}
	}
	b.dataDelBatches = nil
	if b.dataMetaBatch != nil {
		b.dataMetaBatch.Close()
		b.dataMetaBatch = nil
	}
	if b.tombstoneMetaBatch != nil {
		b.tombstoneMetaBatch.Close()
		b.tombstoneMetaBatch = nil
	}
}

func (b *TableLogtailRespBuilder) VisitObj(e *catalog.ObjectEntry) error {
	if skip, err := b.visitObjMeta(e); err != nil {
		return err
	} else if skip {
		return nil
	}
	return b.visitObjData(e)
}

func (b *TableLogtailRespBuilder) visitObjMeta(e *catalog.ObjectEntry) (bool, error) {
	var destBatch *batch.BatchWithDeletes
	if e.IsTombstone {
		destBatch = b.tombstoneMetaBatch
	} else {
		destBatch = b.dataMetaBatch
	}
	if err := e.ForeachMVCCNodeInRange(b.start, b.end, func(node *txnbase.TxnMVCCNode) error {
		return visitObject(destBatch, e, node, node.End.Equal(&e.CreatedAt), false, types.TS{})
	}); err != nil {
		return false, err
	}

	if e.IsAppendable() && !e.HasDropCommitted() {
		return false, nil
	}
	return true, nil
}

func (b *TableLogtailRespBuilder) visitObjData(e *catalog.ObjectEntry) error {
	var destBatches map[uint32]*batch.BatchWithDeletes
	if e.IsTombstone {
		destBatches = b.dataDelBatches
	} else {
		destBatches = b.dataInsBatches
	}
	return tables.RangeScanInMemoryByObject(b.ctx, e, destBatches, b.start, b.end, engine.LogtailAllocator)
}

func visitObject(batch *batch.BatchWithDeletes, entry *catalog.ObjectEntry, txnMVCCNode *txnbase.TxnMVCCNode, create bool, push bool, committs types.TS) error {
	// refer to ObjectInfoAttr for batch schema
	if !push {
		committs = txnMVCCNode.End
		// createAt and deleteAt for pull
		if err := entry.EntryMVCCNode.AppendObjectTuple(
			batch.Vecs[respColumns+ObjectInfo_CreateAt_Idx], batch.Vecs[respColumns+ObjectInfo_DeleteAt_Idx], create); err != nil {
			return err
		}
	} else {
		// createAt and deleteAt for push
		if err := entry.EntryMVCCNode.AppendTupleWithCommitTS(
			batch.Vecs[respColumns+ObjectInfo_CreateAt_Idx], batch.Vecs[respColumns+ObjectInfo_DeleteAt_Idx], committs); err != nil {
			return err
		}
	}
	// two padding columns
	rowIDs := batch.Vecs[respRowID]
	if err := vector.AppendFixed(rowIDs, types.Rowid{}, false, rowIDs.MPool()); err != nil {
		return err
	}
	commitTSs := batch.Vecs[respCommitTS]
	if err := vector.AppendFixed(commitTSs, committs, false, commitTSs.MPool()); err != nil {
		return err
	}
	dbIDs := batch.Vecs[respColumns+ObjectInfo_DBID_Idx]
	if err := vector.AppendFixed(dbIDs, entry.GetTable().GetDB().ID, false, dbIDs.MPool()); err != nil {
		return err
	}
	tableIDs := batch.Vecs[respColumns+ObjectInfo_TID_Idx]
	if err := vector.AppendFixed(tableIDs, entry.GetTable().ID, false, tableIDs.MPool()); err != nil {
		return err
	}
	stats := batch.Vecs[respColumns+ObjectInfo_ObjectStats_Idx]
	if err := vector.AppendBytes(stats, entry.ObjectMVCCNode.ObjectStats[:], false, stats.MPool()); err != nil {
		return err
	}
	// start prepare and commit ts
	return txnMVCCNode.AppendTupleWithCommitTS(
		batch.Vecs[respColumns+ObjectInfo_StartTS_Idx],
		batch.Vecs[respColumns+ObjectInfo_PrepareTS_Idx],
		batch.Vecs[respColumns+ObjectInfo_CommitTS_Idx],
		committs)
}

type TableRespKind int

const (
	TableRespKind_Data TableRespKind = iota
	TableRespKind_DataMeta
	TableRespKind_TombstoneMeta
)

func (b *TableLogtailRespBuilder) BuildResp() (api.SyncLogTailResp, error) {
	entries := make([]*api.Entry, 0)
	tryAppendEntry := func(typ api.Entry_EntryType, kind TableRespKind, batch *batch.BatchWithDeletes, attrs []string, version uint32) error {
		if batch == nil || batch.Length() == 0 {
			return nil
		}
		bat, err := marshalContainersBatch(batch)
		if err != nil {
			return err
		}

		tableName := b.tname

		entry := &api.Entry{
			EntryType:    typ,
			TableId:      b.tid,
			TableName:    tableName,
			DatabaseId:   b.did,
			DatabaseName: b.dname,
			Attrs:        attrs,
			Bat:          bat,
		}
		entries = append(entries, entry)
		return nil
	}

	empty := api.SyncLogTailResp{}
	if err := tryAppendEntry(api.Entry_DataObject, TableRespKind_DataMeta, b.dataMetaBatch, respAttrs(ObjectInfoSchema), 0); err != nil {
		return empty, err
	}
	if err := tryAppendEntry(api.Entry_TombstoneObject, TableRespKind_TombstoneMeta, b.tombstoneMetaBatch, respAttrs(ObjectInfoSchema), 0); err != nil {
		return empty, err
	}
	keys := make([]uint32, 0, len(b.dataInsBatches))
	for k := range b.dataInsBatches {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		schema := b.tbl.GetVersionSchema(k)
		if schema == nil {
			return empty, moerr.NewInternalErrorNoCtxf("table %d has no schema of version %d", b.tid, k)
		}
		bat, attrs, err := DataChangeToLogtailBatch(b.dataInsBatches[k], schema)
		if err != nil {
			return empty, err
		}
		if err := tryAppendEntry(api.Entry_Insert, TableRespKind_Data, bat, attrs, k); err != nil {
			return empty, err
		}
	}
	if len(b.dataDelBatches) > 1 {
		panic(fmt.Sprintf("logic err, batch %v", b.dataDelBatches))
	}
	for _, bat := range b.dataDelBatches {
		if err := tryAppendEntry(api.Entry_Delete, TableRespKind_Data, TombstoneChangeToLogtailBatch(bat), tombstoneLogtailAttrs, 0); err != nil {
			return empty, err
		}
	}

	return api.SyncLogTailResp{
		CkpLocation: b.checkpoint,
		Commands:    entries,
	}, nil
}
