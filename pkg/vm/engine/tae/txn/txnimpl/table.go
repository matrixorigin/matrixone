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

package txnimpl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/trace"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/moprobe"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	apipb "github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/util"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index/indexwrapper"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/wal"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"go.uber.org/zap"
)

const (
	TransferSinkerMemorySizeThreshold = mpool.MB * 50
	dedupMetricFreeze                 = "freeze"
	dedupMetricPrePrepare             = "preprepare"
	dedupMetricAppend                 = "append"
	dedupMetricLookup                 = "lookup"
	dedupMetricOther                  = "other"
)

// Keep metric phases bounded even if a future caller adds a transaction phase.
func dedupMetricPhase(phase string) string {
	switch phase {
	case txnif.FreezePhase:
		return dedupMetricFreeze
	case txnif.PrePreparePhase:
		return dedupMetricPrePrepare
	default:
		return dedupMetricOther
	}
}

// debugSkipFreezePhaseTransfer is a test-only flag. When enabled,
// TransferDeletes is skipped during the Freeze phase so that the
// PrePrepare phase is the only transfer pass. This makes vector
// reallocation bugs observable in a single-pass transfer.
var debugSkipFreezePhaseTransfer atomic.Bool

func EnableDebugSkipFreezePhaseTransfer()  { debugSkipFreezePhaseTransfer.Store(true) }
func DisableDebugSkipFreezePhaseTransfer() { debugSkipFreezePhaseTransfer.Store(false) }

type txnEntries struct {
	entries []txnif.TxnEntry
	mask    *roaring.Bitmap
}

func newTxnEntries() *txnEntries {
	return &txnEntries{
		entries: make([]txnif.TxnEntry, 0),
		mask:    roaring.New(),
	}
}

func (entries *txnEntries) Len() int {
	return len(entries.entries)
}

func (entries *txnEntries) Append(entry txnif.TxnEntry) {
	entries.entries = append(entries.entries, entry)
}

func (entries *txnEntries) Delete(idx int) {
	entries.mask.Add(uint32(idx))
}

func (entries *txnEntries) IsDeleted(idx int) bool {
	return entries.mask.ContainsInt(idx)
}

func (entries *txnEntries) AnyDelete() bool {
	return !entries.mask.IsEmpty()
}

func (entries *txnEntries) Close() {
	entries.mask = nil
	entries.entries = nil
}

type txnTable struct {
	store *txnStore

	createEntry txnif.TxnEntry
	dropEntry   txnif.TxnEntry
	entry       *catalog.TableEntry
	logs        []wal.LogEntry
	txnEntries  *txnEntries
	csnStart    uint32

	dataTable       *baseTable
	tombstoneTable  *baseTable
	transferedTS    types.TS
	transferChanged bool

	// Before publication, a sink retains exact object references until delete
	// succeeds. After publication, the table retains exact object names until
	// commit succeeds. A confirmed rollback retries both owners through Close;
	// a generic Close must not delete files after an uncertain commit result.
	pendingTransferredTombstoneSinks  []*transferredTombstoneSink
	transferredTombstoneObjects       []string
	transferredTombstoneOwnership     *transferredTombstoneOwnership
	transferredTombstoneRollback      bool
	transferredTombstoneCleanupLogged bool

	idx int

	// expectedAutoIncrEpochs are the known CN allocator epochs this
	// transaction's user-table writes were planned against. A transaction can
	// legitimately use both the committed version and the version created by
	// its own ALTER TABLE.
	expectedAutoIncrEpochs map[uint32]struct{}
	autoIncrementAlter     bool
}

func (tbl *txnTable) validateAutoIncrementDMLOrder() error {
	if tbl.autoIncrementAlter {
		if tbl.entry.ShouldRetryAutoIncrementAlter(tbl.store.txn.GetStartTS()) {
			return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
		}
		return nil
	}
	if len(tbl.expectedAutoIncrEpochs) > 0 {
		tbl.entry.RecordKnownDMLPrepare(tbl.store.txn.GetPrepareTS())
	}
	return nil
}

func (tbl *txnTable) setExpectedAutoIncrEpoch(epoch uint32) error {
	if tbl.expectedAutoIncrEpochs == nil {
		tbl.expectedAutoIncrEpochs = make(map[uint32]struct{}, 2)
	}
	tbl.expectedAutoIncrEpochs[epoch] = struct{}{}
	return nil
}

func (tbl *txnTable) validateAutoIncrEpoch() error {
	if len(tbl.expectedAutoIncrEpochs) == 0 {
		return nil
	}

	prepareTS := tbl.store.txn.GetPrepareTS()
	for {
		tbl.entry.RLock()
		latest := tbl.entry.GetLatestNodeLocked()
		if latest != nil && !latest.IsSameTxn(tbl.store.txn) {
			if needWait, txnToWait := latest.NeedWaitCommitting(prepareTS); needWait {
				tbl.entry.RUnlock()
				txnToWait.GetTxnState(true)
				continue
			}
		}

		baseEpoch := uint32(0)
		localEpoch := uint32(0)
		hasLocalEpoch := false
		tbl.entry.LoopChainLocked(func(node *catalog.MVCCNode[*catalog.TableMVCCNode]) bool {
			// A same-transaction ALTER is unordered with the transaction's DML.
			// Keep scanning for the committed base version as both are valid.
			if node.IsSameTxn(tbl.store.txn) {
				localEpoch = node.BaseNode.Schema.Extra.AutoIncrEpoch
				hasLocalEpoch = true
				return true
			}
			if node.IsActive() || node.IsCommitting() || node.IsAborted() {
				return true
			}
			// A schema committed with a later prepare timestamp is ordered after
			// this DML and must not invalidate it.
			nodePrepareTS := node.GetPrepare()
			if nodePrepareTS.GT(&prepareTS) {
				return true
			}
			baseEpoch = node.BaseNode.Schema.Extra.AutoIncrEpoch
			return false
		})
		tbl.entry.RUnlock()

		for expected := range tbl.expectedAutoIncrEpochs {
			if expected != baseEpoch && (!hasLocalEpoch || expected != localEpoch) {
				return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
			}
		}
		return nil
	}
}

func newTxnTable(store *txnStore, entry *catalog.TableEntry) (*txnTable, error) {
	schema := entry.GetVisibleSchema(store.txn, false)
	if schema == nil {
		return nil, moerr.NewInternalErrorNoCtxf("No visible schema for ts %s", store.txn.GetStartTS().ToString())
	}
	tbl := &txnTable{
		store:      store,
		entry:      entry,
		logs:       make([]wal.LogEntry, 0),
		txnEntries: newTxnEntries(),
	}
	tbl.dataTable = newBaseTable(schema, false, tbl)
	if schema.HasPK() {
		tombstoneSchema := entry.GetVisibleSchema(store.txn, true)
		tbl.tombstoneTable = newBaseTable(tombstoneSchema, true, tbl)
	}
	return tbl, nil
}

func (tbl *txnTable) getBaseTable(isTombstone bool) *baseTable {
	if isTombstone {
		return tbl.tombstoneTable
	}
	return tbl.dataTable
}
func (tbl *txnTable) PrePreareTransfer(
	ctx context.Context, phase string, ts types.TS,
) (err error) {
	if debugSkipFreezePhaseTransfer.Load() && phase == txnif.FreezePhase {
		return
	}
	if phase == txnif.PrePreparePhase {
		tbl.transferChanged = false
	}
	err = tbl.TransferDeletes(ctx, ts, phase)
	tbl.transferedTS = ts
	return
}

func (tbl *txnTable) TransferDeleteIntent(
	id *model.ID,
	row uint32) (changed bool, nid *model.ID, nrow uint32, err error) {
	pinned, err := tbl.store.rt.TransferTable.Pin(*id)
	if err != nil {
		err = nil
		return
	}
	defer pinned.Close()
	entry, err := tbl.store.warChecker.CacheGet(
		tbl.entry.GetDB().ID,
		id.TableID,
		id.ObjectID(),
		true)
	if err != nil {
		panic(err)
	}
	ts := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	if err = readWriteConfilictCheck(entry, ts, false); err == nil {
		return
	}
	err = nil
	nid = &model.ID{
		TableID: id.TableID,
	}
	rowID, ok := pinned.Item().Transfer(row)
	if !ok {
		err = moerr.NewTxnWWConflictNoCtx(0, "")
		return
	}
	changed = true
	bid, nrow := rowID.Decode()
	nid.BlockID = *bid
	return
}

func (tbl *txnTable) approxSize() int {
	return tbl.dataTable.approxSize() + tbl.tombstoneTable.approxSize()
}
func (tbl *txnTable) recurTransferS3Delete(
	id *model.ID,
	rowID types.Rowid,
	memo map[types.Blockid]*refs.PinnedItem[*model.TransferHashPage],
	softDeletes map[objectio.ObjectId]struct{},
	phase string,
	from, to types.TS,
) (newID types.Rowid, err error) {
	blkID2, row := rowID.Decode()
	id.BlockID = *blkID2
	pinned, ok := memo[*blkID2]
	if !ok {
		pinned, err = tbl.store.rt.TransferTable.Pin(*id)
		// cannot find a transferred record. maybe the transferred record was TTL'ed
		// here we can convert the error back to r-w conflict
		if err != nil {
			logutil.Error(
				"TRANSFER-ERR-TO-RW",
				zap.Error(err),
				zap.String("id", id.String()),
				zap.String("txn", tbl.store.txn.String()),
				zap.String("phase", phase),
				zap.String("from", from.ToString()),
				zap.String("to", to.ToString()),
			)
			err = moerr.NewTxnRWConflictNoCtx()
			return
		}
		memo[*blkID2] = pinned
	}
	page := pinned.Item()
	newID, ok = page.Transfer(row)
	if !ok {
		err = moerr.NewTxnWWConflictNoCtx(0, "")
		msg := fmt.Sprintf("table-%d blk-%d delete row-%d",
			id.TableID,
			id.BlockID,
			row)
		logutil.Warnf("[ts=%s]TransferDeleteNode: %v",
			tbl.store.txn.GetStartTS().ToString(),
			msg)
		return
	}
	blkID, _ := newID.Decode()
	objID := blkID.Object()
	_, ok = softDeletes[*objID]
	if !ok {
		return
	}
	return tbl.recurTransferS3Delete(id, newID, memo, softDeletes, phase, from, to)
}
func (tbl *txnTable) TransferDeletes(
	ctx context.Context,
	ts types.TS,
	phase string,
) (err error) {
	if tbl.store.rt.TransferTable == nil {
		return
	}
	if tbl.tombstoneTable == nil || tbl.tombstoneTable.tableSpace == nil {
		return
	}
	id := tbl.entry.AsCommonID()
	// Transfer covers the inclusive upper fence ts, while the conflict checker
	// intentionally tests whether an object was deleted strictly before its
	// argument. Use the successor so an object deleted exactly at ts is waited
	// for and transferred as well.
	conflictTS := ts.Next()
	var softDeleteObjects []*catalog.ObjectEntry
	if len(tbl.tombstoneTable.tableSpace.stats) != 0 {
		tGetSoftdeleteObjects := time.Now()
		startTS := tbl.transferedTS.Next()
		dedupType := tbl.store.txn.GetDedupType()
		if dedupType.SkipTargetOldCommitted() {
			txnStartTS := tbl.store.txn.GetStartTS()
			if txnStartTS.GT(&startTS) {
				startTS = txnStartTS
			}
		}
		softDeleteObjects = tbl.entry.GetSoftdeleteObjects(startTS, ts)
		// Stable sort with a strict comparator: objects created at the same
		// timestamp keep their original relative order (the tie-breaker), instead
		// of sort.Slice's unspecified tie ordering.
		slices.SortStableFunc(softDeleteObjects, func(a, b *catalog.ObjectEntry) int {
			return a.CreatedAt.Compare(&b.CreatedAt)
		})
		v2.TxnS3TombstoneTransferGetSoftdeleteObjectsHistogram.Observe(time.Since(tGetSoftdeleteObjects).Seconds())
		v2.TxnS3TombstoneSoftdeleteObjectCounter.Add(float64(len(softDeleteObjects)))
		var findTombstoneDuration, readTombstoneDuration, deleteRowsDuration time.Duration
		var transferSink *transferredTombstoneSink
		defer func() {
			if transferSink != nil {
				err = transferSink.close(ctx, err)
				if transferSink.cleanupPending {
					tbl.registerPendingTransferredTombstoneSink(transferSink)
				}
			}
		}()
		// transfer deltaloc
		memo := make(map[types.Blockid]*refs.PinnedItem[*model.TransferHashPage])
		defer func() {
			for _, pinned := range memo {
				pinned.Close()
			}
		}()
		objMap := make(map[types.Objectid]struct{})
		for _, obj := range softDeleteObjects {
			objMap[*obj.ID()] = struct{}{}
		}
		processObject := func(obj *catalog.ObjectEntry) error {
			var currentTransferBatch *batch.BatchWithDeletes
			defer func() {
				if currentTransferBatch != nil {
					currentTransferBatch.Close()
				}
			}()
			tFindTombstone := time.Now()
			sel, err := ioutil.FindTombstonesOfObject(
				ctx, obj.ID(), tbl.tombstoneTable.tableSpace.stats, tbl.store.rt.Fs,
				engine.WorkspaceAllocator,
			)
			findTombstoneDuration += time.Since(tFindTombstone)
			if err != nil {
				return err
			}
			defer sel.Free()
			id := obj.AsCommonID()
			if sel.IsEmpty() {
				return nil
			}

			v2.TxnS3TombstoneTransferDataObjectCounter.Add(1)
			v2.TxnS3TombstoneTransferStatsCounter.Add(float64(sel.Count()))
			iter := sel.Iterator()
			pkType := &tbl.GetLocalSchema(false).GetPrimaryKey().Type
			transferFn := func(pkVec, rowIDVec *vector.Vector) (err error) {
				rowids := vector.MustFixedColWithTypeCheck[types.Rowid](rowIDVec)
				for i := 0; i < rowIDVec.Length(); i++ {
					rowID := rowids[i]
					blkID2, _ := rowID.Decode()
					if !blkID2.Object().EQ(obj.ID()) {
						continue
					}
					var newRowID types.Rowid
					newRowID, err = tbl.recurTransferS3Delete(
						id,
						rowID,
						memo,
						objMap,
						phase,
						startTS,
						ts,
					)
					if err != nil {
						return
					}
					pk := pkVec.GetValue(i)
					// try to transfer the delete node
					// here are some possible returns
					// nil: transferred successfully
					// ErrTxnRWConflict: the target block was also be compacted
					// ErrTxnWWConflict: w-w error
					tDeleteRows := time.Now()
					if currentTransferBatch == nil {
						currentTransferBatch = catalog.NewCNTombstoneBatchByPKType(*pkType, engine.WorkspaceAllocator)
					}
					pkCol := currentTransferBatch.Vecs[objectio.TombstoneAttr_PK_Idx]
					if err = vector.AppendAny(pkCol, pk, false, pkCol.MPool()); err != nil {
						return
					}
					rowIDCol := currentTransferBatch.Vecs[objectio.TombstoneAttr_Rowid_Idx]
					if err = vector.AppendFixed(rowIDCol, newRowID, false, rowIDCol.MPool()); err != nil {
						return
					}
					deleteRowsDuration += time.Since(tDeleteRows)
				}
				return
			}
			for iter.HasNext() {
				statsOffset := iter.Next()
				stats := tbl.tombstoneTable.tableSpace.stats[statsOffset]
				for i := 0; i < int(stats.BlkCnt()); i++ {
					tReadTombstone := time.Now()
					loc := stats.BlockLocation(uint16(i), tbl.tombstoneTable.schema.Extra.BlockMaxRows)
					vectors, closeFunc, err := ioutil.LoadColumns2(
						ctx,
						[]uint16{0, 1},
						nil,
						tbl.store.rt.Fs,
						loc,
						fileservice.Policy(0),
						false,
						nil,
					)
					readTombstoneDuration += time.Since(tReadTombstone)
					if err != nil {
						return err
					}
					err = transferFn(vectors[1], vectors[0])
					closeFunc()
					if err != nil {
						return err
					}
				}
			}
			tbl.store.warChecker.Delete(id)
			if currentTransferBatch != nil {
				if transferSink == nil {
					ownership := &transferredTombstoneOwnership{
						cleaner: tbl.store.rt.UnpublishedObjectCleaner,
						dbID:    tbl.entry.GetDB().ID,
						tableID: tbl.GetID(),
					}
					transferSink = &transferredTombstoneSink{
						ownership: ownership,
						sinker: newOwnedTransferredTombstoneSinker(
							*pkType,
							engine.WorkspaceAllocator,
							tbl.store.rt.Fs,
							ownership,
						),
					}
				}
				if err := transferSink.write(ctx, currentTransferBatch.AsBatch()); err != nil {
					return err
				}
			}
			return nil
		}
		for _, obj := range softDeleteObjects {
			if err = processObject(obj); err != nil {
				return err
			}
		}
		if transferSink != nil {
			if err = transferSink.publish(
				ctx,
				tbl.registerTransferredTombstones,
			); err != nil {
				return err
			}
			if tbl.transferredTombstoneOwnership == nil {
				tbl.transferredTombstoneOwnership = &transferredTombstoneOwnership{
					cleaner: tbl.store.rt.UnpublishedObjectCleaner,
					dbID:    tbl.entry.GetDB().ID,
					tableID: tbl.GetID(),
				}
			}
			transferSink.ownership.transferTo(tbl.transferredTombstoneOwnership)
			logutil.Info(
				"TN-TRANSFER-TOMBSTONE-FILES",
				zap.String("table", tbl.GetLocalSchema(false).Name),
				zap.String("phase", phase),
				zap.String("from", startTS.ToString()),
				zap.String("to", ts.ToString()),
				zap.Int("s-cnt", len(softDeleteObjects)),
				zap.String("txn", tbl.store.txn.String()),
			)
		}
		v2.TxnS3TombstoneTransferFindTombstonesHistogram.Observe(findTombstoneDuration.Seconds())
		v2.TxnS3TombstoneTransferReadTombstoneHistogram.Observe(readTombstoneDuration.Seconds())
		v2.TxnS3TombstoneTransferDeleteRowsHistogram.Observe(deleteRowsDuration.Seconds())
	}
	var transferd nulls.Nulls
	transferd.Init(engine.WorkspaceAllocator)
	defer transferd.Free()
	// transfer in memory deletes
	if tbl.tombstoneTable.tableSpace.node == nil {
		return
	}
	deletes := tbl.tombstoneTable.tableSpace.node.data
	pkVec := deletes.Vecs[objectio.TombstoneAttr_PK_Idx]
	rowidVec := deletes.Vecs[objectio.TombstoneAttr_Rowid_Idx]
	rowids := vector.MustFixedColNoTypeCheck[types.Rowid](
		rowidVec,
	)
	var pkType *types.Type
	for i, end := 0, len(rowids); i < end; i++ {
		rowID := &rowids[i]
		id.SetObjectID(rowID.BorrowObjectID())
		blkID, rowOffset := rowID.Decode()
		blkOffset := blkID.Sequence()
		id.SetBlockOffset(blkOffset)
		// search the read set to check wether the delete node relevant
		// block was deleted.
		// if not deleted, go to next
		// if deleted, try to transfer the delete node
		if err = tbl.store.warChecker.checkOne(
			id,
			conflictTS,
			phase == txnif.PrePreparePhase,
		); err == nil {
			continue
		}

		// if the error is not a r-w conflict. something wrong really happened
		if !moerr.IsMoErrCode(err, moerr.ErrTxnRWConflict) {
			return
		}
		transferd.Add(uint64(i))
		tbl.store.warChecker.Delete(id)
		pk := pkVec.GetValue(i)
		if pkType == nil {
			pkType = pkVec.GetType()
		}

		// try to transfer the delete node
		// here are some possible returns
		// nil: transferred successfully
		// ErrTxnRWConflict: the target block was also be compacted
		// ErrTxnWWConflict: w-w error
		if _, err = tbl.TransferDeleteRows(id, rowOffset, pk, pkType, phase, conflictTS); err != nil {
			return
		}
		// TransferDeleteRows may append to the same anode, which can
		// trigger mpool.Grow and reallocate the underlying buffer.
		// Refresh the rowids slice to avoid reading freed memory.
		rowids = vector.MustFixedColNoTypeCheck[types.Rowid](
			rowidVec,
		)
	}
	if transferd.IsEmpty() {
		return
	}
	if phase == txnif.PrePreparePhase {
		tbl.transferChanged = true
	}
	if !transferd.IsEmpty() {
		for i, vec := range deletes.Vecs {
			// Skip the rowid column.
			// The rowid column is always empty in the delete node.
			if i == objectio.TombstoneAttr_A_PhyAddr_Idx {
				continue
			}
			if err = vec.ShrinkByMask(transferd.GetBitmap(), true, 0, vec.MPool()); err != nil {
				return
			}
		}
	}
	tbl.tombstoneTable.tableSpace.node.rows = uint32(deletes.Length())
	return
}

// recurTransferDelete recursively transfer the deletes to the target block.
// memo stores the pined transfer hash page for deleted and committed blocks.
// id is the deleted and committed block to transfer
func (tbl *txnTable) recurTransferDelete(
	memo map[types.Blockid]*refs.PinnedItem[*model.TransferHashPage],
	page *model.TransferHashPage,
	id *model.ID, // the block had been deleted and committed.
	row uint32,
	pk any,
	pkType *types.Type,
	depth int,
	ts types.TS,
	phase string,
) error {

	var page2 *refs.PinnedItem[*model.TransferHashPage]

	rowID, ok := page.Transfer(row)
	if !ok {
		err := moerr.NewTxnWWConflictNoCtx(0, "")
		msg := fmt.Sprintf("table-%d blk-%d delete row-%d depth-%d",
			id.TableID,
			id.BlockID,
			row,
			depth)
		logutil.Warnf("[ts=%s]TransferDeleteNode: %v",
			tbl.store.txn.GetStartTS().ToString(),
			msg)
		return err
	}
	blockID, offset := rowID.Decode()
	newID := &model.ID{
		DbID:    id.DbID,
		TableID: id.TableID,
		BlockID: *blockID,
	}

	//check if the target block had been soft deleted and committed before ts,
	//if not, transfer the deletes to the target block,
	//otherwise recursively transfer the deletes to the next target block.
	obj, err := tbl.store.warChecker.CacheGet(newID.DbID, newID.TableID, newID.ObjectID(), false)
	if err != nil {
		return err
	}
	err = readWriteConfilictCheck(
		obj,
		ts,
		phase == txnif.PrePreparePhase,
	)
	if err == nil {
		pkVec := tbl.store.rt.VectorPool.Small.GetVector(pkType)
		defer vector.ReleaseVector(pkVec)
		if err = vector.AppendAny(pkVec, pk, false, pkVec.MPool()); err != nil {
			return err
		}
		rowIDVec := tbl.store.rt.VectorPool.Small.GetVector(&objectio.RowidType)
		defer vector.ReleaseVector(rowIDVec)
		rowID := types.NewRowid(&newID.BlockID, offset)
		if err = vector.AppendFixed(rowIDVec, rowID, false, rowIDVec.MPool()); err != nil {
			return err
		}
		//transfer the deletes to the target block.
		if err = tbl.DeleteByPhyAddrKeys(
			rowIDVec, pkVec, handle.DT_Normal); err != nil {
			return err
		}
		logutil.DoIfDebugEnabled(func() {
			logutil.Infof("depth-%d %s transfer delete from blk-%s row-%d to blk-%s row-%d, txn %x, val %v",
				depth,
				tbl.dataTable.schema.Name,
				id.BlockID.String(),
				row,
				blockID.String(),
				offset,
				tbl.store.txn.GetID(),
				pk)
		})
		return nil
	}
	tbl.store.warChecker.conflictSet[*newID.ObjectID()] = true
	//prepare for recursively transfer the deletes to the next target block.
	if page2, ok = memo[*blockID]; !ok {
		page2, err = tbl.store.rt.TransferTable.Pin(*newID)
		// A missing page means the next hop of the transfer mapping has
		// been TTL'ed: the delete cannot reach the live row through this
		// chain. Convert the internal EOB table-miss sentinel into the same
		// retryable r-w conflict reported by the first hop and by the
		// file-backed path, instead of leaking an OK-class signal through
		// commit (#32218).
		if err != nil {
			logutil.Error(
				"RECUR-TRANSFER-ERR-TO-RW",
				zap.Error(err),
				zap.String("id", newID.String()),
				zap.String("txn", tbl.store.txn.String()),
				zap.Int("depth", depth),
				zap.String("phase", phase),
			)
			return moerr.NewTxnRWConflictNoCtx()
		}
		memo[*blockID] = page2
	}
	newID = &model.ID{
		DbID:    id.DbID,
		TableID: id.TableID,
		BlockID: *blockID,
	}
	//caudal recursion
	return tbl.recurTransferDelete(
		memo,
		page2.Item(),
		newID,
		offset,
		pk,
		pkType,
		depth+1,
		ts,
		phase)
}

func (tbl *txnTable) TransferDeleteRows(
	id *model.ID,
	row uint32,
	pk any,
	pkType *types.Type,
	phase string,
	ts types.TS,
) (transferred bool, err error) {
	memo := make(map[types.Blockid]*refs.PinnedItem[*model.TransferHashPage])
	logutil.DoIfDebugEnabled(func() {
		logutil.Info("[Start]",
			zap.Any("txn-ctx", tbl.store.txn.Repr()),
			zap.String("operation", "transfer-deletes"),
			zap.Any("operand", id.BlockString()),
			zap.Any("phase", phase))
	})
	defer func() {
		logutil.DoIfDebugEnabled(func() {
			logutil.Info("[End]",
				zap.Any("txn-ctx", tbl.store.txn.Repr()),
				zap.String("operation", "transfer-deletes"),
				zap.Any("operand", id.BlockString()),
				zap.Any("phase", phase),
				zap.Error(err))
		})
		for _, m := range memo {
			m.Close()
		}
	}()

	pinned, err := tbl.store.rt.TransferTable.Pin(*id)
	// cannot find a transferred record. maybe the transferred record was TTL'ed
	// here we can convert the error back to r-w conflict
	if err != nil {
		oldErr := err
		err = moerr.NewTxnRWConflictNoCtx()
		logutil.Error(
			"TRANSFER-ERR",
			zap.Error(err),
			zap.String("old-err", oldErr.Error()),
			zap.String("id", id.String()),
			zap.String("txn", tbl.store.txn.String()),
			zap.String("phase", phase),
		)

		return
	}
	memo[id.BlockID] = pinned

	// logutil.Infof("TransferDeleteNode deletenode %s", node.DeleteNode.(*updates.DeleteNode).GeneralVerboseString())
	page := pinned.Item()
	depth := 0
	if err = tbl.recurTransferDelete(
		memo, page, id, row, pk, pkType, depth, ts, phase); err != nil {
		return
	}

	return
}

func (tbl *txnTable) WaitSynced() {
	for _, e := range tbl.logs {
		if err := e.WaitDone(); err != nil {
			panic(err)
		}
		e.Free()
	}
}

func (tbl *txnTable) CollectCmd(cmdMgr *commandManager) (err error) {
	tbl.csnStart = uint32(cmdMgr.GetCSN())
	for idx, txnEntry := range tbl.txnEntries.entries {
		if tbl.txnEntries.IsDeleted(idx) {
			continue
		}
		csn := cmdMgr.GetCSN()
		cmd, err := txnEntry.MakeCommand(csn)
		// logutil.Infof("%d-%d",csn,cmd.GetType())
		if err != nil {
			return err
		}
		if cmd == nil {
			panic(txnEntry)
		}
		cmdMgr.AddCmd(cmd)
	}
	err = tbl.dataTable.collectCmd(cmdMgr)
	if err != nil {
		return
	}
	if tbl.tombstoneTable != nil {
		err = tbl.tombstoneTable.collectCmd(cmdMgr)
	}
	return
}

func (tbl *txnTable) GetObject(id *types.Objectid, isTombstone bool) (obj handle.Object, err error) {
	meta, err := tbl.store.warChecker.CacheGet(
		tbl.entry.GetDB().ID,
		tbl.entry.ID,
		id,
		isTombstone)
	if err != nil {
		return
	}
	obj = buildObject(tbl, meta)
	return
}

func (tbl *txnTable) SoftDeleteObject(id *types.Objectid, isTombstone bool) (err error) {
	return tbl.softDeleteObject(id, isTombstone, false)
}

func (tbl *txnTable) SoftDeleteObjectByCN(id *types.Objectid, isTombstone bool) (err error) {
	return tbl.softDeleteObject(id, isTombstone, true)
}

func (tbl *txnTable) softDeleteObject(id *types.Objectid, isTombstone, byCN bool) (err error) {
	var txnEntry *catalog.ObjectEntry
	if byCN {
		txnEntry, err = tbl.entry.DropObjectEntryByCN(
			id, tbl.store.txn, isTombstone)
	} else {
		txnEntry, err = tbl.entry.DropObjectEntry(
			id, tbl.store.txn, isTombstone)
	}
	if err != nil {
		return
	}
	if err = tbl.store.IncreateWriteCnt("soft delete object"); err != nil {
		return
	}
	if txnEntry != nil {
		tbl.txnEntries.Append(txnEntry)
	}
	tbl.store.txn.GetMemo().AddObject(
		tbl.entry.GetDB().GetID(), tbl.entry.ID, id, isTombstone)
	return
}

func (tbl *txnTable) CreateObject(isTombstone bool) (obj handle.Object, err error) {
	sorted := isTombstone
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(
		&noid,
		true,
		sorted,
		false,
	)
	return tbl.createCommittedAppendableObject(
		&objectio.CreateObjOpt{Stats: stats, IsTombstone: isTombstone},
	)
}

func (tbl *txnTable) CreateObjectWithOpt(opts *objectio.CreateObjOpt) (obj handle.Object, err error) {
	return tbl.createCommittedAppendableObject(opts)
}

func (tbl *txnTable) CreateNonAppendableObject(opts *objectio.CreateObjOpt) (obj handle.Object, err error) {
	return tbl.createObject(opts)
}

func (tbl *txnTable) createCommittedAppendableObject(opts *objectio.CreateObjOpt) (obj handle.Object, err error) {
	if !opts.Stats.GetAppendable() {
		return nil, moerr.NewInternalErrorNoCtx("CreateObject outside txn only supports appendable object")
	}
	txn := tbl.store.txn
	baseTxn, ok := tbl.store.txn.GetBase().(*txnbase.Txn)
	if !ok || baseTxn.Mgr == nil {
		return nil, moerr.NewInternalErrorNoCtx("missing txn manager for appendable object create")
	}
	var factory catalog.ObjectDataFactory
	if tbl.store.catalog.DataFactory != nil {
		factory = tbl.store.catalog.DataFactory.MakeObjectFactory()
	}
	var meta *catalog.ObjectEntry
	if txn.GetTxnState(false) == txnif.TxnStatePreparing {
		// This is a deliberate exception to the normal atomic timestamp
		// allocation and catalog publication below. Flush and merge may transfer
		// deletes after the parent has entered PrepareCommit, and each new
		// appendable object is only a carrier for rows still owned by that parent
		// transaction. A fresh object timestamp would split rewritten data from
		// its tombstones. Use the parent's visibility boundary instead.
		// Correctness scan paths that cross it wait on the parent's rewritten
		// data/append MVCC before snapshotting the transfer tombstones, and WAL
		// replay reconstructs the carrier from its append at the same timestamp.
		//
		// Do not use this branch for independently committed object state: such
		// state must retain AllocateAndPublishCommitTS ordering.
		meta, err = tbl.entry.CreateCommittedObject(txn.GetPrepareTS(), opts, factory)
		if err != nil {
			return
		}
		obj = newObject(tbl, meta)
		return
	}
	_, err = baseTxn.Mgr.AllocateAndPublishCommitTS(func(createTS types.TS) error {
		meta, err = tbl.entry.CreateCommittedObject(createTS, opts, factory)
		return err
	})
	if err != nil {
		return
	}
	obj = newObject(tbl, meta)
	return
}

func (tbl *txnTable) createObject(opts *objectio.CreateObjOpt) (obj handle.Object, err error) {
	var factory catalog.ObjectDataFactory
	if tbl.store.catalog.DataFactory != nil {
		factory = tbl.store.catalog.DataFactory.MakeObjectFactory()
	}
	var meta *catalog.ObjectEntry
	if meta, err = tbl.entry.CreateObject(
		tbl.store.txn, opts, factory); err != nil {
		return
	}
	obj = newObject(tbl, meta)
	if err = tbl.store.IncreateWriteCnt("create object"); err != nil {
		return
	}
	tbl.store.txn.GetMemo().AddObject(
		tbl.entry.GetDB().ID, tbl.entry.ID, meta.ID(), opts.IsTombstone)
	tbl.txnEntries.Append(meta)
	return
}

func (tbl *txnTable) LogTxnEntry(entry txnif.TxnEntry, readedObject, readedTombstone []*model.ID) (err error) {
	if err = tbl.store.IncreateWriteCnt("log txn entry"); err != nil {
		return
	}
	tbl.txnEntries.Append(entry)
	for _, id := range readedObject {
		// warChecker skip non-block read
		if objectio.IsEmptyBlkid(&id.BlockID) {
			continue
		}

		// record block into read set
		tbl.store.warChecker.InsertByID(
			tbl.entry.GetDB().ID,
			id.TableID,
			id.ObjectID(),
			false)
	}
	for _, id := range readedTombstone {
		// warChecker skip non-block read
		if objectio.IsEmptyBlkid(&id.BlockID) {
			continue
		}

		// record block into read set
		tbl.store.warChecker.InsertByID(
			tbl.entry.GetDB().ID,
			id.TableID,
			id.ObjectID(),
			true)
	}
	return
}

func (tbl *txnTable) SetCreateEntry(e txnif.TxnEntry) (err error) {
	if tbl.createEntry != nil {
		panic("logic error")
	}
	if err = tbl.store.IncreateWriteCnt("set create entry"); err != nil {
		return
	}
	tbl.store.txn.GetMemo().AddCatalogChange()
	tbl.createEntry = e
	tbl.txnEntries.Append(e)
	return
}

func (tbl *txnTable) SetDropEntry(e txnif.TxnEntry) (err error) {
	if tbl.dropEntry != nil {
		panic("logic error")
	}
	if err = tbl.store.IncreateWriteCnt("set drop entry"); err != nil {
		return
	}
	tbl.store.txn.GetMemo().AddCatalogChange()
	tbl.dropEntry = e
	tbl.txnEntries.Append(e)
	return
}

func (tbl *txnTable) IsDeleted() bool {
	return tbl.dropEntry != nil
}

// GetLocalSchema returns the schema remains in the txn table, rather than the
// latest schema in TableEntry
func (tbl *txnTable) GetLocalSchema(isTombstone bool) *catalog.Schema {
	if isTombstone {
		if tbl.tombstoneTable == nil {
			tbl.tombstoneTable = newBaseTable(tbl.entry.GetLastestSchema(true), true, tbl)
		}
		return tbl.tombstoneTable.schema
	}
	return tbl.dataTable.schema
}

func (tbl *txnTable) GetMeta() *catalog.TableEntry {
	return tbl.entry
}

func (tbl *txnTable) GetID() uint64 {
	return tbl.entry.GetID()
}

func (tbl *txnTable) Close() error {
	var err error
	if tbl.transferredTombstoneRollback {
		cleanupErr := tbl.rollbackTransferredTombstones()
		if cleanupErr != nil {
			if tbl.abandonTransferredTombstoneCleanup() {
				cleanupErr = nil
			}
		}
		err = combineTxnLifecycleErrors(err, cleanupErr)
	}
	err = combineTxnLifecycleErrors(err, tbl.dataTable.Close())
	if tbl.tombstoneTable != nil {
		err = combineTxnLifecycleErrors(err, tbl.tombstoneTable.Close())
	}
	tbl.logs = nil
	tbl.txnEntries = nil
	return err
}

func (tbl *txnTable) abandonTransferredTombstoneCleanup() bool {
	// Prove complete durable ownership before destroying any in-memory retry
	// owner. Partial handoff would make a subsequent Close unable to retry.
	for _, sink := range tbl.pendingTransferredTombstoneSinks {
		if !sink.ownership.owns(sink.cleanupFiles) {
			return false
		}
	}
	if len(tbl.transferredTombstoneObjects) != 0 &&
		!tbl.transferredTombstoneOwnership.owns(
			tbl.transferredTombstoneObjects) {
		return false
	}
	for _, sink := range tbl.pendingTransferredTombstoneSinks {
		sink.ownership.abandon()
		sink.cleanupPending = false
		sink.cleanupFiles = nil
		if closeErr := sink.closeSinker(); closeErr != nil {
			logutil.Error(
				"failed to close abandoned transferred tombstone sink",
				zap.Error(closeErr),
			)
		}
	}
	if len(tbl.transferredTombstoneObjects) != 0 {
		tbl.transferredTombstoneOwnership.abandon()
	}
	tbl.pendingTransferredTombstoneSinks = nil
	tbl.transferredTombstoneObjects = nil
	return true
}

func (tbl *txnTable) registerTransferredTombstones(statsList ...objectio.ObjectStats) {
	for i := range statsList {
		tbl.transferredTombstoneObjects = append(
			tbl.transferredTombstoneObjects,
			statsList[i].ObjectName().String(),
		)
	}
	tbl.tombstoneTable.tableSpace.registerStats(statsList...)
}

func (tbl *txnTable) registerPendingTransferredTombstoneSink(sink *transferredTombstoneSink) {
	sink.cleanupDeadline = tbl.store.adoptTransferredTombstoneCleanupDeadline(sink.cleanupDeadline)
	tbl.pendingTransferredTombstoneSinks = append(
		tbl.pendingTransferredTombstoneSinks,
		sink,
	)
}

func (tbl *txnTable) rollbackTransferredTombstones() (cleanupErr error) {
	if len(tbl.pendingTransferredTombstoneSinks) == 0 &&
		len(tbl.transferredTombstoneObjects) == 0 {
		return nil
	}
	defer func() {
		if cleanupErr != nil && !tbl.transferredTombstoneCleanupLogged {
			tbl.transferredTombstoneCleanupLogged = true
			logutil.Error(
				"ROLLBACK-TRANSFERRED-TOMBSTONES",
				zap.Uint64("table-id", tbl.GetID()),
				zap.Int("pending-sinks", len(tbl.pendingTransferredTombstoneSinks)),
				zap.Int("published-objects", len(tbl.transferredTombstoneObjects)),
				zap.Error(cleanupErr),
			)
		}
	}()
	deadline := tbl.store.adoptTransferredTombstoneCleanupDeadline(time.Time{})
	if len(tbl.pendingTransferredTombstoneSinks) != 0 {
		pending := tbl.pendingTransferredTombstoneSinks[:0]
		for _, sink := range tbl.pendingTransferredTombstoneSinks {
			sink.cleanupDeadline = deadline
			if err := sink.retryCleanup(tbl.store.ctx); err != nil {
				pending = append(pending, sink)
				cleanupErr = combineTxnLifecycleErrors(cleanupErr, err)
			}
		}
		if len(pending) == 0 {
			tbl.pendingTransferredTombstoneSinks = nil
		} else {
			tbl.pendingTransferredTombstoneSinks = pending
		}
	}

	if len(tbl.transferredTombstoneObjects) == 0 {
		return cleanupErr
	}
	cleanupCtx, cancel := tbl.newTransferredTombstoneCleanupContext()
	defer cancel()
	count, err := ioutil.DeleteUnpublishedObjects(
		cleanupCtx,
		tbl.store.rt.Fs,
		tbl.transferredTombstoneObjects...,
	)
	if err != nil {
		err = errors.Join(
			moerr.NewInternalErrorf(
				cleanupCtx,
				"delete %d rolled-back transferred tombstone objects",
				count,
			),
			err,
		)
		return combineTxnLifecycleErrors(cleanupErr, err)
	}

	tbl.transferredTombstoneObjects = nil
	markerErr := tbl.transferredTombstoneOwnership.finish(cleanupCtx)
	if markerErr != nil {
		logutil.Warn(
			"failed to release transferred tombstone cleanup markers",
			zap.Uint64("table-id", tbl.GetID()),
			zap.Error(markerErr),
		)
	}
	return cleanupErr
}

func (tbl *txnTable) newTransferredTombstoneCleanupContext() (context.Context, context.CancelFunc) {
	deadline := tbl.store.adoptTransferredTombstoneCleanupDeadline(time.Time{})
	return context.WithDeadlineCause(
		context.WithoutCancel(tbl.store.ctx),
		deadline,
		moerr.CauseCleanUpUselessFiles,
	)
}

func (tbl *txnTable) dedup(ctx context.Context, pk *vector.Vector, isTombstone bool) (err error) {
	dedupType := tbl.store.txn.GetDedupType()
	if !dedupType.SkipWorkSpace() {
		//do PK deduplication check against txn's work space.
		if err = tbl.DedupWorkSpace(
			pk, isTombstone); err != nil {
			return
		}
	}
	if dedupType.SkipTargetAllCommitted() {
		return
	}
	// Incremental dedup requires transfer. It dedup when freeze.
	if !dedupType.SkipTargetOldCommitted() {
		if err = tbl.DedupSnapByPK(
			ctx,
			pk,
			isTombstone,
		); err != nil {
			return
		}
	}
	return
}
func (tbl *txnTable) Append(ctx context.Context, data *batch.BatchWithDeletes) (err error) {
	schema := tbl.dataTable.schema
	published := tbl.entry.GetLastestSchemaLocked(false)
	if usesEvolvedLayout(schema, published) {
		if err = validateAppendBatchSchema(schema, data); err != nil {
			return err
		}
		if err = validateBoundWriteLayout(schema, published); err != nil {
			return err
		}
	}
	if schema.HasPK() && !schema.IsSecondaryIndexTable() {
		err = tbl.dedup(ctx, data.Vecs[schema.GetSingleSortKeyIdx()], false)
		if err != nil {
			return err
		}
	}
	if tbl.dataTable.tableSpace == nil {
		tbl.dataTable.tableSpace = newTableSpace(tbl, false)
	}
	_, err = tbl.dataTable.tableSpace.Append(data)
	return
}
func usesEvolvedLayout(local, published *catalog.Schema) bool {
	return features.IsSchemaEvolved(local.Extra.FeatureFlag) ||
		(published != nil && features.IsSchemaEvolved(published.Extra.FeatureFlag))
}

// Only a complete write bound to the retained prefix of an append-only
// layout change should be retried. Invalid writes must not enter RC retry.
func validateBoundWriteLayout(bound, published *catalog.Schema) error {
	if published == nil || bound == published || sameAppendColumnLayout(bound, published) {
		return nil
	}
	conflict := func() error {
		return moerr.NewInvalidInputNoCtx("write layout conflicts with the published schema")
	}
	oldCount, newCount := len(bound.ColDefs)-1, len(published.ColDefs)-1
	if oldCount < 0 || oldCount >= newCount || bound.Extra.NextColSeqnum >= published.Extra.NextColSeqnum ||
		!bound.ColDefs[oldCount].IsPhyAddr() || !published.ColDefs[newCount].IsPhyAddr() {
		return conflict()
	}
	for i := range oldCount {
		old, current := bound.ColDefs[i], published.ColDefs[i]
		if old.SeqNum != current.SeqNum || !old.Type.Eq(current.Type) {
			return conflict()
		}
	}
	for _, col := range published.ColDefs[oldCount:newCount] {
		if col.SeqNum <= bound.MaxSeqnum() || !col.NullAbility {
			return conflict()
		}
	}
	return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
}

// isLosslessVarlenaWidening reports whether actual is a strict lossless width
// widening of expected produced by CN in-place ReplaceDef (which updates CN
// catalog width without sending ReplaceDef to TN). Only positive Width
// increases are permitted; every other semantic attribute (Oid, Size, Scale,
// Charset, CollationVersion) must remain identical.
func isLosslessVarlenaWidening(expected, actual types.Type) bool {
	switch expected.Oid {
	case types.T_varchar, types.T_char, types.T_varbinary, types.T_binary:
	default:
		return false
	}
	return actual.Oid == expected.Oid &&
		expected.Width > 0 && actual.Width > expected.Width &&
		actual.Size == expected.Size &&
		actual.Scale == expected.Scale &&
		actual.Charset == expected.Charset &&
		actual.CollationVersion == expected.CollationVersion
}

// RPC validates the declared names against the bound schema. Validate the
// physical batch here before positional dedup or append consumes any vector.
func validateAppendBatchSchema(schema *catalog.Schema, data *batch.BatchWithDeletes) error {
	if data == nil || len(data.Vecs) == 0 || len(data.Vecs) > len(schema.ColDefs) || data.Vecs[0] == nil {
		return moerr.NewInvalidInputNoCtx("invalid append batch columns")
	}
	rows := data.Length()
	for i, vec := range data.Vecs {
		col := schema.ColDefs[i]
		if vec == nil || batch.IsPlaceholder(vec) || vec.Length() != rows ||
			(!col.Type.Eq(*vec.GetType()) && !isLosslessVarlenaWidening(col.Type, *vec.GetType())) {
			return moerr.NewInvalidInputNoCtxf("invalid append batch column %q at position %d", col.Name, i)
		}
	}
	for _, col := range schema.ColDefs[len(data.Vecs):] {
		if !col.IsPhyAddr() && !col.FakePK {
			return moerr.NewInvalidInputNoCtxf("append batch is missing column %q", col.Name)
		}
	}
	return nil
}

func (tbl *txnTable) hasDataWrites() bool {
	space := tbl.dataTable.tableSpace
	return space != nil && (space.node != nil || len(space.stats) > 0)
}

func (tbl *txnTable) AddDataFiles(ctx context.Context, stats *vector.Vector) (err error) {
	return vector.ForeachBytes(stats, nil, func(v []byte, isNull bool, _ int) error {
		if isNull || len(v) != objectio.ObjectStatsLen {
			return moerr.NewInvalidInputNoCtx("invalid data object statistics")
		}
		return tbl.addObjsWithMetaLoc(ctx, objectio.ObjectStats(v), false)
	})
}
func (tbl *txnTable) addObjsWithMetaLoc(
	ctx context.Context,
	stats objectio.ObjectStats,
	isTombstone bool,
) (err error) {
	if isTombstone {
		if tbl.tombstoneTable == nil {
			tbl.tombstoneTable = newBaseTable(tbl.entry.GetLastestSchema(true), true, tbl)
		}
		return tbl.tombstoneTable.addObjsWithMetaLoc(ctx, stats)
	} else {
		return tbl.dataTable.addObjsWithMetaLoc(ctx, stats)
	}
}

func (tbl *txnTable) GetByFilter(
	ctx context.Context, filter *handle.Filter,
) (id *model.ID, offset uint32, err error) {
	if filter.Op != handle.FilterEq {
		panic("logic error")
	}
	if tbl.dataTable.tableSpace != nil {
		id, offset, err = tbl.dataTable.tableSpace.GetByFilter(filter)
		if err == nil {
			return
		}
		err = nil
	}
	pkType := &tbl.dataTable.schema.GetPrimaryKey().Type
	pks := tbl.store.rt.VectorPool.Small.GetVector(pkType)
	defer vector.ReleaseVector(pks)
	if err = vector.AppendAny(pks, filter.Val, false, pks.MPool()); err != nil {
		return
	}
	candidates, err := tbl.dataTable.getRowsByPK(ctx, pks)
	if err != nil && !moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
		return
	}
	defer candidates.Close()
	if candidates.HasCandidate() {
		err = tbl.findDeletesForCandidates(
			tbl.store.ctx,
			candidates,
			types.TS{},
			tbl.store.txn.GetStartTS(),
			dedupMetricLookup,
		)
		if err != nil && !moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
			return
		}
	}
	rowIDs, err := candidates.Merge(tbl.store.rt.VectorPool.Small)
	if err != nil {
		return
	}
	defer vector.ReleaseVector(rowIDs)
	if rowIDs.IsNull(0) {
		err = moerr.NewNotFoundNoCtx()
		return
	}
	rowID := vector.GetFixedAtNoTypeCheck[types.Rowid](rowIDs, 0)
	id = tbl.entry.AsCommonID()
	id.BlockID = *rowID.BorrowBlockID()
	offset = rowID.GetRowOffset()
	var deleted bool
	deleted, err = tbl.IsDeletedInWorkSpace(&id.BlockID, offset)
	if err != nil {
		return
	}
	if deleted {
		id = nil
		err = moerr.NewNotFoundNoCtx()
	}
	return
}

func (tbl *txnTable) waitTombstoneRowsCommittedBefore(
	ts types.TS,
	rowIDs *vector.Vector,
	rowIDsZM index.ZM,
) (waited bool) {
	// Resolve catalog-level creation/deletion first. The per-object wait below
	// handles row AppendNodes inside already visible appendable objects.
	tbl.entry.WaitTombstoneObjectCommitted(ts)
	tbl.entry.MakeTombstoneObjectSnapshot().VisitAllUnlocked(func(obj *catalog.ObjectEntry) bool {
		if obj.CreatedAt.GT(&ts) || !obj.VisibleByTS(ts) {
			return true
		}
		if !obj.IsAppendable() {
			return true
		}
		objData := obj.GetObjectData()
		if objData == nil {
			// Persisted/catalog-only entries do not have an in-memory append
			// handle to wait on. Their committed state is covered by the
			// catalog wait above; only memory objects can contribute a pending
			// append for these RowIDs.
			return true
		}
		if objData.WaitAppendCommittingBefore(ts, tbl.store.txn, rowIDs, rowIDsZM) {
			waited = true
		}
		return true
	})
	return
}

func (tbl *txnTable) GetValue(
	ctx context.Context, id *model.ID, row uint32, col uint16, skipCheckDelete bool,
) (v any, isNull bool, err error) {
	if tbl.dataTable.tableSpace != nil && id.ObjectID().EQ(tbl.dataTable.tableSpace.entry.ID()) {
		return tbl.dataTable.tableSpace.GetValue(row, col)
	}
	meta, err := tbl.store.warChecker.CacheGet(
		tbl.entry.GetDB().ID,
		id.TableID,
		id.ObjectID(), false)
	if err != nil {
		panic(err)
	}
	block := meta.GetObjectData()
	_, blkIdx := id.BlockID.Offsets()
	return block.GetValue(
		ctx,
		tbl.store.txn,
		tbl.GetLocalSchema(false),
		blkIdx,
		int(row),
		int(col),
		skipCheckDelete,
		engine.WorkspaceAllocator,
	)
}
func (tbl *txnTable) UpdateObjectStats(
	id *model.ID, stats *objectio.ObjectStats, isTombstone bool,
) error {
	meta, err := tbl.entry.GetObjectByID(id.ObjectID(), isTombstone)
	if err != nil {
		return err
	}
	isNewNode, err := meta.UpdateObjectInfo(tbl.store.txn, stats)
	if err != nil {
		return err
	}
	tbl.store.txn.GetMemo().AddObject(tbl.entry.GetDB().ID, tbl.entry.ID, meta.ID(), isTombstone)
	if isNewNode {
		tbl.txnEntries.Append(meta)
	}
	return nil
}

func (tbl *txnTable) AlterTable(ctx context.Context, req *apipb.AlterTableReq) error {
	if req.Kind == apipb.AlterKind_AddColumn && req.GetAddColumn().GetColumn().GetSeqnum() != 0 && tbl.hasDataWrites() {
		return moerr.NewNotSupportedNoCtx("ADD COLUMN after uncommitted writes in the same transaction requires ALGORITHM=COPY")
	}
	switch req.Kind {
	case apipb.AlterKind_UpdateConstraint,
		apipb.AlterKind_UpdateComment,
		apipb.AlterKind_AddColumn,
		apipb.AlterKind_DropColumn,
		apipb.AlterKind_RenameTable,
		apipb.AlterKind_UpdatePolicy,
		apipb.AlterKind_AddPartition,
		apipb.AlterKind_RenameColumn,
		apipb.AlterKind_UpdateAutoIncrement:
	case apipb.AlterKind_ReplaceDef:
		return nil
	default:
		return moerr.NewNYIf(ctx, "alter table %s", req.Kind.String())
	}
	if err := tbl.store.IncreateWriteCnt("alter table"); err != nil {
		return err
	}
	tbl.store.txn.GetMemo().AddCatalogChange()
	isNewNode, newSchema, err := tbl.entry.AlterTable(ctx, tbl.store.txn, req)
	if isNewNode {
		tbl.txnEntries.Append(tbl.entry)
	}
	if err != nil {
		return err
	}
	if req.Kind == apipb.AlterKind_RenameTable {
		rename := req.GetRenameTable()
		// udpate name index in db entry
		tenantID := newSchema.AcInfo.TenantID
		err = tbl.entry.GetDB().RenameTableInTxn(rename.OldName, rename.NewName, tbl.entry.ID, tenantID, tbl.store.txn, isNewNode)
		if err != nil {
			return err
		}
	}
	if req.Kind == apipb.AlterKind_UpdateAutoIncrement {
		tbl.autoIncrementAlter = true
	}
	if req.Kind == apipb.AlterKind_RenameColumn {
		if space := tbl.dataTable.tableSpace; space != nil && space.node != nil {
			space.node.bindAppendSchema(newSchema)
		}
	}

	tbl.dataTable.schema = newSchema // update new schema to txn local schema
	return err
}

// PrePrepareDedup performs deduplication during the shared pre-commit prepare phase.
func (tbl *txnTable) PrePrepareDedup(ctx context.Context, isTombstone bool, phase string, ts types.TS) (err error) {
	metricPhase := dedupMetricPhase(phase)
	baseTable := tbl.getBaseTable(isTombstone)
	if baseTable == nil || baseTable.tableSpace == nil || !baseTable.schema.HasPK() || baseTable.schema.IsSecondaryIndexTable() {
		return
	}
	var zm index.ZM
	dedupType := tbl.store.txn.GetDedupType()
	if !dedupType.SkipSourcePersisted() {
		for _, stats := range baseTable.tableSpace.stats {
			err = tbl.DoPrecommitDedupByNode(ctx, stats, isTombstone, metricPhase)
			if err != nil {
				return
			}
		}
	}

	// DoPrecommitDedupByPK checks for data committed by other transactions
	// between the txn start and prepare timestamp. When SkipTargetAllCommitted
	// is set (e.g. CCPR SkipAllDedup), skip this check to be consistent with
	// the write-time dedup() which also skips all committed data checks.
	if dedupType.SkipTargetAllCommitted() {
		return
	}

	if baseTable.tableSpace.node == nil {
		return
	}
	node := baseTable.tableSpace.node
	pkColPos := baseTable.schema.GetSingleSortKeyIdx()
	pkVec, err := node.WindowColumn(0, node.Rows(), pkColPos)
	if err != nil {
		return err
	}
	if zm.Valid() {
		zm.ResetMinMax()
	} else {
		pkType := pkVec.GetType()
		zm = index.NewZM(pkType.Oid, pkType.Scale)
	}
	if err = index.BatchUpdateZM(zm, pkVec); err != nil {
		vector.ReleaseVector(pkVec)
		return err
	}
	if err = tbl.DoPrecommitDedupByPK(pkVec, zm, isTombstone, phase, ts); err != nil {
		vector.ReleaseVector(pkVec)
		return err
	}
	vector.ReleaseVector(pkVec)
	baseTable.dedupTS = ts
	return
}

// DedupSnapByPK 1. checks whether these primary keys exist in the list of block
// which are visible and not dropped at txn's snapshot timestamp.
// 2. It is called when appending data into this table.
func (tbl *txnTable) DedupSnapByPK(
	ctx context.Context,
	keys *vector.Vector,
	isTombstone bool,
) (err error) {
	r := trace.StartRegion(ctx, "DedupSnapByPK")
	defer r.End()
	candidates, err := tbl.getBaseTable(isTombstone).getRowsByPK(ctx, keys)
	if candidates != nil {
		defer candidates.Close()
	}
	if err != nil {
		logutil.Errorf("getRowsByPK failed, %v", err)
		return
	}
	from, to := types.TS{}, tbl.store.txn.GetStartTS()
	if !isTombstone && candidates.HasCandidate() {
		err = tbl.findDeletesForCandidates(ctx, candidates, from, to, dedupMetricAppend)
		if err != nil {
			logutil.Errorf("getRowsByPK failed 2, %v", err)
			return
		}
	}
	rowIDs, err := candidates.Merge(tbl.store.rt.VectorPool.Small)
	if err != nil {
		return
	}
	defer vector.ReleaseVector(rowIDs)
	for i := 0; i < rowIDs.Length(); i++ {
		colName := tbl.getBaseTable(isTombstone).schema.GetPrimaryKey().Name
		if !rowIDs.IsNull(uint64(i)) {
			logutil.Error("Append Duplicate",
				zap.String("table", tbl.dataTable.schema.Name),
				zap.Bool("isTombstone", isTombstone),
				zap.String("pk", vector.MoVectorToString(keys, keys.Length())),
				zap.String("rowids", vector.MoVectorToString(rowIDs, rowIDs.Length())),
			)
			var entry string
			if strings.HasPrefix(colName, "__mo") {
				// try to unpack the key, it doesn't matter if it is not a composite key
				entry = types.TypeStringValue(*keys.GetType(), keys.GetValue(i), false, types.WithIsComposite{})
			} else {
				entry = types.TypeStringValue(*keys.GetType(), keys.GetValue(i), false)
			}
			return moerr.NewDuplicateEntryNoCtx(entry, colName)
		}
	}
	return
}

func (tbl *txnTable) findDeletesForCandidates(
	ctx context.Context,
	candidates *duplicatedRowIDs,
	from, to types.TS,
	metricPhase string,
) error {
	combined := tbl.store.rt.VectorPool.Small.GetVector(&objectio.RowidType)
	defer vector.ReleaseVector(combined)
	type candidateRef struct {
		rows  *vector.Vector
		index int
	}
	refs := make([]candidateRef, 0)
	appendCandidates := func(rows *vector.Vector, byKey [][]int) error {
		for _, indexes := range byKey {
			for _, index := range indexes {
				isNull := rows.IsNull(uint64(index))
				var rowID types.Rowid
				if !isNull {
					rowID = vector.GetFixedAtNoTypeCheck[types.Rowid](rows, index)
				}
				if err := vector.AppendFixed(combined, rowID, isNull, combined.MPool()); err != nil {
					return err
				}
				refs = append(refs, candidateRef{rows: rows, index: index})
			}
		}
		return nil
	}
	if err := appendCandidates(candidates.appendable, candidates.appendableByKey); err != nil {
		return err
	}
	if err := appendCandidates(candidates.nonAppendable, candidates.nonAppendableByKey); err != nil {
		return err
	}
	copyBack := func() error {
		for i, ref := range refs {
			if combined.IsNull(uint64(i)) {
				if err := ref.rows.TrySetNull(uint64(ref.index)); err != nil {
					return err
				}
			} else {
				if err := vector.SetFixedAtNoTypeCheck(ref.rows, ref.index, vector.GetFixedAtNoTypeCheck[types.Rowid](combined, i)); err != nil {
					return err
				}
				if ref.rows.IsNull(uint64(ref.index)) {
					ref.rows.UnsetNull(uint64(ref.index))
				}
			}
		}
		return nil
	}
	err := tbl.findDeletes(ctx, combined, from, to, metricPhase)
	// findDeletes may have completed filtering for earlier tombstones before
	// returning a WW conflict from a later one. Preserve that partial result so
	// callers that intentionally tolerate the conflict do not resurrect a stale
	// candidate from the unfiltered vectors.
	if err != nil && !moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
		return err
	}
	if copyErr := copyBack(); copyErr != nil {
		return copyErr
	}
	return err
}

/*
findDeletes set the rowIDs to null if the row is deleted, and committed in time range [from, to]

candidates:
1. NAppendable where from <= createdAt <= to
2. Appendable where x <= createdAt <= to,  where x is the first appendable entry with CreatedAt < from
*/
func (tbl *txnTable) findDeletes(
	ctx context.Context,
	rowIDs *vector.Vector,
	from, to types.TS,
	metricPhase string,
) (err error) {
	pkType := rowIDs.GetType()
	keysZM := index.NewZM(pkType.Oid, pkType.Scale)
	if err = index.BatchUpdateZM(keysZM, rowIDs); err != nil {
		return
	}
	if err = tbl.contains(ctx, rowIDs, keysZM); err != nil {
		return
	}

	// Dedup uses a PrepareTS-based upper fence. A delete that is still
	// committing conflicts with the writer regardless of whether it prepared
	// before or after the writer's StartTS, so waiting through the fence and
	// rechecking its outcome is safe. PrePrepare currently passes an rt.Now()
	// fence because the current transaction's PrepareTS is assigned immediately
	// after PrePrepare returns. The pre-WAL worker finishes PrepareCommit for one
	// transaction before starting the next; merge/flush transfer appends are
	// attached during that PrepareCommit. Therefore a queue transaction only
	// waits for predecessors that have already left this worker and can make
	// progress in the WAL/apply workers, rather than forming a same-worker cycle.
	//
	// GetByFilter passes the reader's StartTS instead: it asks whether a
	// successful delete is visible to that snapshot. After the wait, Contains
	// checks the AppendNode again. A committed delete participates in the lookup;
	// an aborted delete has IsAborted set by ApplyRollback and is ignored.
	tbl.waitTombstoneRowsCommittedBefore(to, rowIDs, keysZM)

retryScan:
	for {
		tbl.entry.WaitTombstoneObjectCommitted(to)
		snapshot := tbl.entry.MakeTombstoneObjectSnapshot()
		err = foreachIncrementalObjectInPhase(snapshot, true, from, to, metricPhase, func(obj *catalog.ObjectEntry) error {
			objData := obj.GetObjectData()
			if objData == nil {
				panic(fmt.Sprintf("logic error, object %v", obj.StringWithLevel(3)))
			}
			// PXU TODO: jxm need to double check this logic
			// if !obj.ObjectLocation().IsEmpty() {
			if obj.Rows() != 0 {
				var skip bool
				if skip, err = quickSkipThisObject(ctx, keysZM, obj); err != nil {
					return err
				} else if skip {
					return nil
				}
			}

			return objData.Contains(
				ctx,
				tbl.store.txn,
				rowIDs,
				keysZM,
				rowIDs.MPool(),
			)
		})
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) &&
				tbl.waitTombstoneRowsCommittedBefore(to, rowIDs, keysZM) {
				// A merge/flush transaction may attach transfer tombstones
				// after the pre-scan wait. It has now reached a terminal state;
				// retry to distinguish its commit from rollback. If no eligible
				// transaction was found, the WW lies beyond to and must remain.
				err = nil
				continue retryScan
			}
			return
		}
		return
	}
}

// DoPrecommitDedupByPK 1. it do deduplication by traversing all the Objects/blocks, and
// skipping over some blocks/Objects which being active or drop-committed or aborted;
//  2. it is called when txn dequeues from preparing queue.
//  3. we should make this function run quickly as soon as possible.
//     TODO::it would be used to do deduplication with the logtail.
func (tbl *txnTable) DoPrecommitDedupByPK(
	pks *vector.Vector,
	pksZM index.ZM,
	isTombstone bool,
	phase string,
	ts types.TS,
) (err error) {
	metricPhase := dedupMetricPhase(phase)
	base := tbl.getBaseTable(isTombstone)
	moprobe.WithRegion(context.Background(), moprobe.TxnTableDoPrecommitDedupByPK, func() {
		now := tbl.store.rt.Now()
		if base.dedupTS.IsEmpty() {
			base.dedupTS = tbl.store.txn.GetStartTS()
		}
		var rowIDs *vector.Vector
		rowIDs, err = base.incrementalGetRowsByPK(tbl.store.ctx, pks, base.dedupTS.Next(), ts, metricPhase)
		if err != nil {
			return
		}
		defer vector.ReleaseVector(rowIDs)
		if !isTombstone {
			err = tbl.findDeletes(tbl.store.ctx, rowIDs, base.dedupTS.Next(), now, metricPhase)
			if err != nil {
				return
			}
		}
		for i := 0; i < rowIDs.Length(); i++ {
			var colName string
			if isTombstone {
				colName = tbl.tombstoneTable.schema.GetPrimaryKey().Name
			} else {
				colName = tbl.dataTable.schema.GetPrimaryKey().Name
			}
			if !rowIDs.IsNull(uint64(i)) {
				matchedRowID := vector.GetFixedAtNoTypeCheck[types.Rowid](rowIDs, i)
				matchedObject, lookupErr := tbl.entry.GetObjectByID(matchedRowID.BorrowObjectID(), isTombstone)
				var matchedObjectState string
				if lookupErr != nil || matchedObject == nil {
					matchedObjectState = fmt.Sprintf("lookup-error=%v", lookupErr)
				} else {
					matchedObjectState = fmt.Sprintf(
						"group=%d created=%s deleted=%s appendable=%v d-entry=%v has-d-counterpart=%v",
						matchedObject.ObjectListGroup(), matchedObject.CreatedAt.ToString(),
						matchedObject.DeletedAt.ToString(), matchedObject.IsAppendable(),
						matchedObject.IsDEntry(), matchedObject.HasDCounterpart(),
					)
				}
				var workspaceDeletes []types.Rowid
				var workspaceDeleteCount int
				var workspaceDeleteStats int
				if tbl.tombstoneTable != nil && tbl.tombstoneTable.tableSpace != nil {
					workspaceDeleteStats = len(tbl.tombstoneTable.tableSpace.stats)
					if spaceNode := tbl.tombstoneTable.tableSpace.node; spaceNode != nil && spaceNode.data != nil {
						workspaceDeletes = vector.MustFixedColWithTypeCheck[types.Rowid](
							spaceNode.data.Vecs[objectio.TombstoneAttr_Rowid_Idx],
						)
						workspaceDeleteCount = len(workspaceDeletes)
						workspaceDeletes = workspaceDeletes[:min(len(workspaceDeletes), 16)]
					}
				}
				logutil.Error("Duplicate",
					zap.String("table", tbl.dataTable.schema.Name),
					zap.Bool("is tombstone", isTombstone),
					zap.String("phase", phase),
					zap.String("from", base.dedupTS.Next().ToString()),
					zap.String("to", ts.ToString()),
					zap.String("matched-rowid", matchedRowID.String()),
					zap.String("matched-object", matchedObjectState),
					zap.String("workspace-delete-rowids", fmt.Sprint(workspaceDeletes)),
					zap.Int("workspace-delete-count", workspaceDeleteCount),
					zap.Int("workspace-delete-stats", workspaceDeleteStats),
				)
				entry := types.TypeStringValue(*pks.GetType(), pks.GetValue(i), false)
				err = moerr.NewDuplicateEntryNoCtx(entry, colName)
				return
			}
		}
	})
	return
}

func (tbl *txnTable) DoPrecommitDedupByNode(ctx context.Context, stats objectio.ObjectStats, isTombstone bool, metricPhase string) (err error) {
	//loaded := false
	//TODO::load ZM/BF index first, then load PK column if necessary.

	metaLocs := make([]objectio.Location, 0)
	blkCount := stats.BlkCnt()
	totalRow := stats.Rows()
	base := tbl.getBaseTable(isTombstone)
	schema := base.schema
	blkMaxRows := schema.Extra.BlockMaxRows
	for i := uint16(0); i < uint16(blkCount); i++ {
		var blkRow uint32
		if totalRow > blkMaxRows {
			blkRow = blkMaxRows
		} else {
			blkRow = totalRow
		}
		totalRow -= blkRow
		metaloc := objectio.BuildLocation(stats.ObjectName(), stats.Extent(), blkRow, i)

		metaLocs = append(metaLocs, metaloc)
	}

	for _, loc := range metaLocs {
		var vectors []*vector.Vector
		var closeFunc func()
		vectors, closeFunc, err = ioutil.LoadColumns2(
			ctx,
			[]uint16{schema.GetSingleSortKey().SeqNum},
			nil,
			tbl.store.rt.Fs,
			loc,
			fileservice.ExactColumnsRead,
			false,
			nil,
		)
		if err != nil {
			return err
		}
		pks := vectors[0]
		defer closeFunc()
		defer vector.ReleaseVector(pks)
		var rowIDs *vector.Vector
		now := tbl.store.rt.Now()
		if base.dedupTS.IsEmpty() {
			base.dedupTS = tbl.store.txn.GetStartTS()
		}
		rowIDs, err = base.incrementalGetRowsByPK(ctx, pks, base.dedupTS.Next(), now, metricPhase)
		if err != nil {
			return
		}
		defer vector.ReleaseVector(rowIDs)
		if !isTombstone {
			err = tbl.findDeletes(ctx, rowIDs, base.dedupTS, now, metricPhase)
		}
		if err != nil {
			return
		}
		for i := 0; i < rowIDs.Length(); i++ {
			if !rowIDs.IsNull(uint64(i)) {
				colName := tbl.getSchema(false).GetPrimaryKey().Name
				entry := types.TypeStringValue(*pks.GetType(), pks.GetValue(i), false)
				err = moerr.NewDuplicateEntryNoCtx(entry, colName)
				return
			}
		}
	}
	return
}
func (tbl *txnTable) getSchema(isTombstone bool) *catalog.Schema {
	if isTombstone {
		return tbl.tombstoneTable.schema
	} else {
		return tbl.dataTable.schema
	}
}
func (tbl *txnTable) DedupWorkSpace(key *vector.Vector, isTombstone bool) (err error) {
	if tbl.getBaseTable(isTombstone) == nil {
		return nil
	}
	index := NewSimpleTableIndex()
	//Check whether primary key is duplicated.
	if err = index.BatchInsert(
		tbl.getSchema(isTombstone).GetSingleSortKey().Name,
		key,
		0,
		key.Length(),
		0,
		true); err != nil {
		return
	}

	if isTombstone {
		return tbl.tombstoneTable.DedupWorkSpace(key)
	} else {
		return tbl.dataTable.DedupWorkSpace(key)
	}
}

func (tbl *txnTable) DoBatchDedup(key *vector.Vector) (err error) {
	index := NewSimpleTableIndex()
	//Check whether primary key is duplicated.
	if err = index.BatchInsert(
		tbl.dataTable.schema.GetSingleSortKey().Name,
		key,
		0,
		key.Length(),
		0,
		true); err != nil {
		logutil.Infof("DoBatchDedup BatchInsert failed1 %v", err)
		return
	}

	err = tbl.DedupWorkSpace(key, false)
	if err != nil {
		logutil.Infof("DoBatchDedup BatchInsert failed2 %v", err)
		return
	}
	//Check whether primary key is duplicated in txn's snapshot data.
	err = tbl.DedupSnapByPK(context.Background(), key, false)
	return
}

func (tbl *txnTable) BatchDedupLocal(bat *batch.BatchWithDeletes) (err error) {
	err = tbl.dataTable.BatchDedupLocal(bat)
	return
}

func (tbl *txnTable) PrepareRollback() (err error) {
	tbl.transferredTombstoneRollback = true
	for idx, txnEntry := range tbl.txnEntries.entries {
		if tbl.txnEntries.IsDeleted(idx) {
			continue
		}
		err = combineTxnLifecycleErrors(err, txnEntry.PrepareRollback())
	}
	return combineTxnLifecycleErrors(err, tbl.rollbackTransferredTombstones())
}

func (tbl *txnTable) ApplyAppend() (err error) {
	if tbl.dataTable.tableSpace != nil {
		err = tbl.dataTable.tableSpace.ApplyAppend()
	}
	if err != nil {
		return
	}
	if tbl.tombstoneTable != nil && tbl.tombstoneTable.tableSpace != nil {
		err = tbl.tombstoneTable.tableSpace.ApplyAppend()
	}
	return
}

func (tbl *txnTable) FreezeAppend(ctx context.Context) (err error) {
	if tbl.dataTable.tableSpace != nil {
		if err = tbl.dataTable.tableSpace.FreezeApply(ctx); err != nil {
			return err
		}
	}
	if tbl.tombstoneTable != nil && tbl.tombstoneTable.tableSpace != nil {
		err = tbl.tombstoneTable.tableSpace.FreezeApply(ctx)
	}
	return err
}

func (tbl *txnTable) ReapplyTransferredTombstones() error {
	if !tbl.transferChanged || tbl.tombstoneTable == nil || tbl.tombstoneTable.tableSpace == nil {
		return nil
	}
	return tbl.tombstoneTable.tableSpace.ReapplyFrozen()
}

func (tbl *txnTable) PrePrepare(ctx context.Context) (err error) {
	err = tbl.dataTable.PrePrepare(ctx)
	if err != nil {
		return
	}
	if tbl.tombstoneTable != nil {
		err = tbl.tombstoneTable.PrePrepare(ctx)
	}
	return
}

func (tbl *txnTable) dumpCore(errMsg string) {
	var errInfo bytes.Buffer
	errInfo.WriteString(fmt.Sprintf("Table: %s", tbl.entry.String()))
	errInfo.WriteString(fmt.Sprintf("\nTxn: %s", tbl.store.txn.String()))
	errInfo.WriteString(fmt.Sprintf("\nErr: %s", errMsg))
	logutil.Error(errInfo.String())
	util.EnableCoreDump()
	util.CoreDump()
}

func (tbl *txnTable) PrepareCommit() (err error) {
	if err = tbl.validateAutoIncrEpoch(); err != nil {
		return err
	}
	if err = tbl.validateAutoIncrementDMLOrder(); err != nil {
		return err
	}
	if space := tbl.dataTable.tableSpace; space != nil {
		hasBatch := space.node != nil && space.node.data != nil
		bound := tbl.dataTable.schema
		if hasBatch || len(space.stats) > 0 {
			published := tbl.entry.GetAppendSchemaAtPrepare(tbl.store.txn)
			if usesEvolvedLayout(bound, published) {
				if err = validateBoundWriteLayout(bound, published); err != nil {
					return err
				}
			}
			if hasBatch {
				space.node.bindAppendSchema(published)
			}
		}
	}
	nodeCount := len(tbl.txnEntries.entries)
	for idx, node := range tbl.txnEntries.entries {
		if tbl.txnEntries.IsDeleted(idx) {
			continue
		}
		if isAppendableObjectCreateEntry(node) {
			panic("appendable object create entry must not be committed through txn")
		}
		if err = node.PrepareCommit(); err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrTxnNotFound) {
				var buf bytes.Buffer
				buf.WriteString(fmt.Sprintf("%d/%d No Txn, node type %T, ", idx, len(tbl.txnEntries.entries), node))
				obj, ok := node.(*catalog.ObjectEntry)
				if ok {
					buf.WriteString(fmt.Sprintf("obj %v, ", obj.StringWithLevel(3)))
				}
				for idx2, node2 := range tbl.txnEntries.entries {
					buf.WriteString(fmt.Sprintf("%d. node type %T, ", idx2, node2))
					obj, ok := node2.(*catalog.ObjectEntry)
					if ok {
						buf.WriteString(fmt.Sprintf("obj %v, ", obj.StringWithLevel(3)))
					}
				}
				tbl.dumpCore(buf.String())
			}
			return err
		}
	}
	// In flush and merge, it transfers deletes when prepare commit.
	// It may adds new txn entries.
	// Prepare commit them, if the length of tbl.txnEntries.entries changes.
	if len(tbl.txnEntries.entries) != nodeCount {
		for idx := nodeCount; idx < len(tbl.txnEntries.entries); idx++ {
			if tbl.txnEntries.IsDeleted(idx) {
				continue
			}
			if isAppendableObjectCreateEntry(tbl.txnEntries.entries[idx]) {
				panic("appendable object create entry must not be committed through txn")
			}
			if err = tbl.txnEntries.entries[idx].PrepareCommit(); err != nil {
				break
			}
		}
	}
	return
}

func (tbl *txnTable) PreApplyCommit() (err error) {
	return tbl.ApplyAppend()
}

func (tbl *txnTable) ApplyCommit() (err error) {
	defer func() {
		if err == nil {
			tbl.transferredTombstoneObjects = nil
			cleanupCtx, cancel := tbl.newTransferredTombstoneCleanupContext()
			defer cancel()
			if markerErr := tbl.transferredTombstoneOwnership.finish(
				cleanupCtx); markerErr != nil {
				logutil.Warn(
					"failed to release committed transferred tombstone cleanup markers",
					zap.Uint64("table-id", tbl.GetID()),
					zap.Error(markerErr),
				)
			}
		}
	}()
	csn := tbl.csnStart
	for idx, node := range tbl.txnEntries.entries {
		if tbl.txnEntries.IsDeleted(idx) {
			continue
		}
		if isAppendableObjectCreateEntry(node) {
			panic("appendable object create entry must not be committed through txn")
		}
		if err = node.ApplyCommit(tbl.store.txn.GetID()); err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrTxnNotFound) {
				var buf bytes.Buffer
				buf.WriteString(fmt.Sprintf("%d/%d No Txn, node type %T, ", idx, len(tbl.txnEntries.entries), node))
				obj, ok := node.(*catalog.ObjectEntry)
				if ok {
					buf.WriteString(fmt.Sprintf("obj %v, ", obj.StringWithLevel(3)))
				}
				for idx2, node2 := range tbl.txnEntries.entries {
					buf.WriteString(fmt.Sprintf("%d. node type %T, ", idx2, node2))
					obj, ok := node2.(*catalog.ObjectEntry)
					if ok {
						buf.WriteString(fmt.Sprintf("obj %v, ", obj.StringWithLevel(3)))
					}
				}
				tbl.dumpCore(buf.String())
			}
			if moerr.IsMoErrCode(err, moerr.ErrMissingTxn) {
				var buf bytes.Buffer
				buf.WriteString(fmt.Sprintf("%d/%d missing txn, node type %T, ", idx, len(tbl.txnEntries.entries), node))
				obj, ok := node.(*catalog.ObjectEntry)
				if ok {
					buf.WriteString(fmt.Sprintf("obj %v, ", obj.StringWithLevel(3)))
				}
				for idx2, node2 := range tbl.txnEntries.entries {
					buf.WriteString(fmt.Sprintf("%d. node type %T, ", idx2, node2))
					obj, ok := node2.(*catalog.ObjectEntry)
					if ok {
						buf.WriteString(fmt.Sprintf("obj %v, ", obj.StringWithLevel(3)))
					}
				}
				tbl.dumpCore(buf.String())
			}
			break
		}
		csn++
	}
	return
}

func isAppendableObjectCreateEntry(entry txnif.TxnEntry) bool {
	obj, ok := entry.(*catalog.ObjectEntry)
	return ok && obj.ObjectState == catalog.ObjectState_Create_Active && obj.IsAppendable()
}

func (tbl *txnTable) ApplyRollback() (err error) {
	tbl.transferredTombstoneRollback = true
	for idx, node := range tbl.txnEntries.entries {
		if tbl.txnEntries.IsDeleted(idx) {
			continue
		}
		if _, isCatalogTable := node.(*catalog.TableEntry); isCatalogTable {
			// PrepareRollback has already detached this MVCC version.
			continue
		}
		err = combineTxnLifecycleErrors(err, node.ApplyRollback())
	}
	return
}

func (tbl *txnTable) ApplyRollbackPendingAppends() (err error) {
	for idx, entry := range tbl.txnEntries.entries {
		if tbl.txnEntries.IsDeleted(idx) {
			continue
		}
		appendNode, ok := entry.(txnif.AppendNode)
		if !ok {
			continue
		}
		// Full ApplyRollback may already have handled this node. More
		// importantly, an earlier entry failure must not prevent a later append
		// from releasing its global MVCC state.
		if appendNode.GetTxn() == nil {
			continue
		}
		err = combineTxnLifecycleErrors(err, appendNode.ApplyRollback())
	}
	return
}

func (tbl *txnTable) CleanUp() {
	tbl.dataTable.CleanUp()
	if tbl.tombstoneTable != nil {
		tbl.tombstoneTable.CleanUp()
	}
}

func (tbl *txnTable) RangeDeleteLocalRows(start, end uint32) (err error) {
	if tbl.dataTable.tableSpace != nil {
		err = tbl.dataTable.tableSpace.RangeDelete(start, end)
	}
	return
}

// for ut
// RangeDelete delete block rows in range [start, end]
func (tbl *txnTable) RangeDelete(
	id *model.ID,
	start,
	end uint32,
	pk *vector.Vector,
	dt handle.DeleteType) (err error) {
	if tbl.dataTable.tableSpace != nil && id.ObjectID().EQ(tbl.dataTable.tableSpace.entry.ID()) {
		err = tbl.RangeDeleteLocalRows(start, end)
		return
	}
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	for i := start; i <= end; i++ {
		rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(*id.ObjectID(), id.BlockID.Sequence(), i)
		if err = vector.AppendFixed(rowIDVec, rowID, false, rowIDVec.MPool()); err != nil {
			vector.ReleaseVector(rowIDVec)
			return
		}
	}
	return tbl.DeleteByPhyAddrKeys(rowIDVec, pk, dt)
}

func (tbl *txnTable) DeleteByPhyAddrKeys(
	rowIDVec *vector.Vector,
	pk *vector.Vector,
	dt handle.DeleteType) (err error) {
	var rowIDStr string
	defer func() {
		if err == nil {
			return
		}
		// if moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
		// 	moerr.NewTxnWriteConflictNoCtx("table-%d blk-%d delete rows from %d to %d",
		// 		id.TableID,
		// 		id.BlockID,
		// 		start,
		// 		end)
		// }
		// This err also captured by txn's write conflict check.
		if moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
			err = moerr.NewTxnWWConflictNoCtx(tbl.GetID(), vector.MoVectorToString(pk, pk.Length()))
		}
		logutil.DoIfDebugEnabled(func() {
			logutil.Debugf("[ts=%s]: table-%d delete rows(%v) %v",
				tbl.store.txn.GetStartTS().ToString(),
				tbl.GetID(),
				rowIDStr,
				err)
		})

		if tbl.store.rt.Options.IncrementalDedup && moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
			logutil.Warnf("[txn%X,ts=%s]: table-%d delete rows(%v) pk %s",
				tbl.store.txn.GetID(),
				tbl.store.txn.GetStartTS().ToString(),
				tbl.GetID(),
				rowIDStr,
				vector.MoVectorToString(pk, pk.Length()),
			)
		}
	}()
	deleteBatch := tbl.createTombstoneBatch(rowIDVec, pk)
	defer func() {
		if err != nil {
			rowIDStr = vector.MoVectorToString(rowIDVec, 1)
		}
		// not close pk
		vector.ReleaseVector(deleteBatch.Vecs[objectio.TombstoneAttr_Rowid_Idx])
	}()
	if tbl.tombstoneTable == nil {
		tbl.tombstoneTable = newBaseTable(tbl.entry.GetLastestSchema(true), true, tbl)
	}
	err = tbl.dedup(tbl.store.ctx, deleteBatch.Vecs[objectio.TombstoneAttr_Rowid_Idx], true)
	if err != nil {
		return
	}
	if tbl.tombstoneTable.tableSpace == nil {
		tbl.tombstoneTable.tableSpace = newTableSpace(tbl, true)
	}
	_, err = tbl.tombstoneTable.tableSpace.Append(deleteBatch)
	if err != nil {
		return
	}
	if dt == handle.DT_MergeCompact {
		anode := tbl.tombstoneTable.tableSpace.node
		anode.isMergeCompact = true
		if tbl.store.txn.GetTxnState(false) != txnif.TxnStateActive {
			startOffset := anode.data.Length() - deleteBatch.Length()
			if err = tbl.tombstoneTable.tableSpace.prepareApplyANode(context.WithoutCancel(tbl.store.ctx), anode, uint32(startOffset)); err != nil {
				return
			}
		}
	}
	rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](rowIDVec)
	for _, rowID := range rowIDs {
		// Imported metadata is still in this table's workspace, not the
		// catalog. Deletes of these transaction-owned objects need no WAR
		// dependency; every other object still requires the catalog check.
		if space := tbl.dataTable.tableSpace; space != nil {
			if _, pending := space.statsMap[objectio.ObjectNameShort(*rowID.BorrowObjectID())]; pending {
				continue
			}
		}
		obj, err := tbl.store.warChecker.CacheGet(
			tbl.entry.GetDB().ID,
			tbl.GetID(), rowID.BorrowObjectID(),
			false)
		if err != nil {
			return err
		}
		tbl.store.warChecker.Insert(obj)
	}
	return
}
func (tbl *txnTable) contains(
	ctx context.Context,
	keys *vector.Vector,
	keysZM index.ZM,
) (err error) {
	if tbl.tombstoneTable == nil || tbl.tombstoneTable.tableSpace == nil {
		return
	}
	if tbl.tombstoneTable.tableSpace.node != nil {
		workspaceDeleteBatch := tbl.tombstoneTable.tableSpace.node.data
		keyRowids := vector.MustFixedColWithTypeCheck[types.Rowid](keys)
		workspaceRowids := vector.MustFixedColWithTypeCheck[types.Rowid](
			workspaceDeleteBatch.Vecs[objectio.TombstoneAttr_Rowid_Idx],
		)
		// Keep small probes allocation-free. For two large batches, index the
		// smaller side so a small candidate set cannot duplicate a huge workspace.
		keyCount := keys.Length()
		liveKeys := keyCount - keys.NullCount()
		var deleted map[types.Rowid]bool
		if liveKeys > 32 && len(workspaceRowids) > 32 {
			deleted = make(map[types.Rowid]bool, min(liveKeys, len(workspaceRowids)))
			if len(workspaceRowids) <= liveKeys {
				for _, rowid := range workspaceRowids {
					deleted[rowid] = true
				}
			} else {
				for j := 0; j < keyCount; j++ {
					if !keys.IsNull(uint64(j)) {
						deleted[keyRowids[j]] = false
					}
				}
				for _, rowid := range workspaceRowids {
					if _, candidate := deleted[rowid]; candidate {
						deleted[rowid] = true
					}
				}
			}
		}
		for j := 0; j < keyCount; j++ {
			if keys.IsNull(uint64(j)) {
				continue
			}
			if deleted != nil {
				if !deleted[keyRowids[j]] {
					continue
				}
			} else if !slices.Contains(workspaceRowids, keyRowids[j]) {
				continue
			}
			if err := keys.TrySetNull(uint64(j)); err != nil {
				return err
			}
		}
	}
	for _, stats := range tbl.tombstoneTable.tableSpace.stats {
		blkCount := stats.BlkCnt()
		totalRow := stats.Rows()
		blkMaxRows := tbl.tombstoneTable.schema.Extra.BlockMaxRows
		tombStoneZM := stats.SortKeyZoneMap()
		var skip bool
		if skip = !tombStoneZM.FastIntersect(keysZM); skip {
			continue
		}
		var bf objectio.BloomFilter
		bf, err = objectio.FastLoadBF(ctx, stats.ObjectLocation(), false, tbl.store.rt.Fs)
		if err != nil {
			return
		}
		idx := indexwrapper.NewImmutIndex(stats.SortKeyZoneMap(), bf, stats.ObjectLocation())
		for i := uint16(0); i < uint16(blkCount); i++ {
			sel, err := idx.BatchDedup(ctx, keys, keysZM, tbl.store.rt, true, uint32(i), engine.WorkspaceAllocator)
			if err == nil {
				sel.Free()
				continue
			}
			if !moerr.IsMoErrCode(err, moerr.OkExpectedPossibleDup) {
				// A failed probe proves nothing about the block's keys.
				sel.Free()
				return err
			}

			var blkRow uint32
			if totalRow > blkMaxRows {
				blkRow = blkMaxRows
			} else {
				blkRow = totalRow
			}
			totalRow -= blkRow
			metaloc := objectio.BuildLocation(stats.ObjectName(), stats.Extent(), blkRow, i)

			vectors, closeFunc, err := ioutil.LoadColumns2(
				ctx,
				[]uint16{uint16(tbl.tombstoneTable.schema.GetSingleSortKeyIdx())},
				nil,
				tbl.store.rt.Fs,
				metaloc,
				fileservice.Policy(0),
				false,
				nil,
			)
			if err != nil {
				sel.Free()
				return err
			}
			data := vector.MustFixedColWithTypeCheck[types.Rowid](vectors[0])
			err = vector.ForeachFixed(keys, sel,
				func(id types.Rowid, isNull bool, row int) error {
					if keys.IsNull(uint64(row)) {
						return nil
					}
					if _, existed := vector.SearchSortedFunc(data, id, types.CompareRowidRowidAligned); existed {
						return keys.TrySetNull(uint64(row))
					}
					return nil
				})
			closeFunc()
			sel.Free()
			if err != nil {
				return err
			}
		}
	}
	return nil
}
func (tbl *txnTable) createTombstoneBatch(
	rowIDs *vector.Vector,
	pk *vector.Vector) *batch.BatchWithDeletes {
	if pk.Length() != rowIDs.Length() {
		panic(fmt.Sprintf("logic err, invalid pkVec length, pk length = %d, rowid length %d", pk.Length(), rowIDs.Length()))
	}
	bat := catalog.NewTombstoneBatchWithPKVector(pk, rowIDs, engine.WorkspaceAllocator)
	return bat
}

func (tbl *txnTable) AddPersistedTombstoneFile(id *model.ID, stats objectio.ObjectStats) (ok bool, err error) {
	if tbl.tombstoneTable == nil {
		tbl.tombstoneTable = newBaseTable(tbl.entry.GetLastestSchema(true), true, tbl)
	}
	err = tbl.addObjsWithMetaLoc(tbl.store.ctx, stats, true)
	if err == nil {
		tbl.tombstoneTable.tableSpace.objs = append(tbl.tombstoneTable.tableSpace.objs, id.ObjectID())
		ok = true
	}
	return
}

func (tbl *txnTable) FillInWorkspaceDeletes(blkID types.Blockid, deletes **nulls.Nulls, deleteStartOffset uint64) error {
	if tbl.tombstoneTable == nil || tbl.tombstoneTable.tableSpace == nil {
		return nil
	}
	if tbl.tombstoneTable.tableSpace.node != nil {
		node := tbl.tombstoneTable.tableSpace.node
		rowVec := vector.MustFixedColWithTypeCheck[types.Rowid](
			node.data.Vecs[objectio.TombstoneAttr_Rowid_Idx],
		)
		for i := range rowVec {
			if *rowVec[i].BorrowBlockID() == blkID {
				row := rowVec[i].GetRowOffset()
				if *deletes == nil {
					*deletes = &nulls.Nulls{}
					(*deletes).Init(engine.WorkspaceAllocator)
				}
				(*deletes).Add(uint64(row) + deleteStartOffset)
			}
		}
	}
	for _, stats := range tbl.tombstoneTable.tableSpace.stats {
		metaLocs := make([]objectio.Location, 0)
		blkCount := stats.BlkCnt()
		totalRow := stats.Rows()
		blkMaxRows := tbl.tombstoneTable.schema.Extra.BlockMaxRows
		for i := uint16(0); i < uint16(blkCount); i++ {
			var blkRow uint32
			if totalRow > blkMaxRows {
				blkRow = blkMaxRows
			} else {
				blkRow = totalRow
			}
			totalRow -= blkRow
			metaloc := objectio.BuildLocation(stats.ObjectName(), stats.Extent(), blkRow, i)

			metaLocs = append(metaLocs, metaloc)
		}
		for _, loc := range metaLocs {
			vectors, closeFunc, err := ioutil.LoadColumns2(
				tbl.store.ctx,
				[]uint16{uint16(tbl.tombstoneTable.schema.GetSingleSortKeyIdx())},
				nil,
				tbl.store.rt.Fs,
				loc,
				fileservice.Policy(0),
				false,
				nil,
			)
			if err != nil {
				return err
			}
			rowids := vector.MustFixedColWithTypeCheck[types.Rowid](vectors[0])
			for i := 0; i < vectors[0].Length(); i++ {
				rowID := rowids[i]
				if *rowID.BorrowBlockID() == blkID {
					_, row := rowID.Decode()
					if *deletes == nil {
						*deletes = &nulls.Nulls{}
						(*deletes).Init(engine.WorkspaceAllocator)
					}
					(*deletes).Add(uint64(row) + deleteStartOffset)
				}
			}
			closeFunc()
		}
	}
	return nil
}

func (tbl *txnTable) IsDeletedInWorkSpace(blkID *objectio.Blockid, row uint32) (bool, error) {
	if tbl.tombstoneTable == nil || tbl.tombstoneTable.tableSpace == nil {
		return false, nil
	}
	if tbl.tombstoneTable.tableSpace.node != nil {
		node := tbl.tombstoneTable.tableSpace.node
		rowids := vector.MustFixedColWithTypeCheck[types.Rowid](
			node.data.Vecs[objectio.TombstoneAttr_Rowid_Idx],
		)
		for i := 0; i < node.data.Length(); i++ {
			blk, rowOffset := rowids[i].Decode()
			if blk.EQ(blkID) && row == rowOffset {
				return true, nil
			}
		}
	}

	for _, stats := range tbl.tombstoneTable.tableSpace.stats {
		metaLocs := make([]objectio.Location, 0)
		blkCount := stats.BlkCnt()
		totalRow := stats.Rows()
		blkMaxRows := tbl.tombstoneTable.schema.Extra.BlockMaxRows
		for i := uint16(0); i < uint16(blkCount); i++ {
			var blkRow uint32
			if totalRow > blkMaxRows {
				blkRow = blkMaxRows
			} else {
				blkRow = totalRow
			}
			totalRow -= blkRow
			metaloc := objectio.BuildLocation(stats.ObjectName(), stats.Extent(), blkRow, i)

			metaLocs = append(metaLocs, metaloc)
		}
		for _, loc := range metaLocs {
			vectors, closeFunc, err := ioutil.LoadColumns2(
				tbl.store.ctx,
				[]uint16{uint16(tbl.tombstoneTable.schema.GetSingleSortKeyIdx())},
				nil,
				tbl.store.rt.Fs,
				loc,
				fileservice.Policy(0),
				false,
				nil,
			)
			if err != nil {
				return false, err
			}
			defer closeFunc()
			rowids := vector.MustFixedColWithTypeCheck[types.Rowid](vectors[0])
			for i := 0; i < vectors[0].Length(); i++ {
				blk, rowOffset := rowids[i].Decode()
				if blk.EQ(blkID) && row == rowOffset {
					return true, nil
				}
			}
		}
	}
	return false, nil
}
