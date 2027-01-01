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

package tables

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/updates"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

type BlockT[T refs.IRef] interface {
	refs.IRef
	Pin() *refs.PinnedItem[T]
	GetID() *model.ID
}

type baseObject struct {
	refs.RefHelper
	*sync.RWMutex
	rt         *dbutils.Runtime
	meta       atomic.Pointer[catalog.ObjectEntry]
	appendMVCC *updates.AppendMVCCHandle // nil if the object is not appendable
	impl       data.Object

	node atomic.Pointer[Node]
}

func newBaseObject(
	impl data.Object,
	meta *catalog.ObjectEntry,
	rt *dbutils.Runtime,
) *baseObject {
	obj := &baseObject{
		impl: impl,
		rt:   rt,
	}
	obj.meta.Store(meta)
	if rt != nil && rt.Scheduler != nil {
		// Only the ID: this version of the entry has the transaction that created it.
		id := meta.AsCommonID()
		meta.SetAppendMaxBookmarkScheduler(func(fn func() error) error {
			_, err := rt.Scheduler.ScheduleScopedFn(nil, tasks.IOTask, id, fn)
			return err
		})
	}
	return obj
}

func (obj *baseObject) initAppendMVCC(meta *catalog.ObjectEntry) {
	obj.appendMVCC = updates.NewAppendMVCCHandle(meta)
	obj.appendMVCC.SetAppendListener(
		obj.OnApplyAppend)
	obj.appendMVCC.SetAppendMaxListener(func(max types.TS) {
		obj.meta.Load().UpdateAppendMaxCommit(max)
	})
	obj.appendMVCC.SetAppendMaxStateListener(func(finalized bool) {
		if !finalized {
			obj.meta.Load().MarkAppendMaxSealedWaiting()
		}
	})
	obj.RWMutex = obj.appendMVCC.RWMutex
}

func (obj *baseObject) GetMutex() *sync.RWMutex { return obj.RWMutex }
func (obj *baseObject) UpdateMeta(meta any) {
	entry := meta.(*catalog.ObjectEntry)
	obj.meta.Store(entry)
	if obj.appendMVCC != nil {
		obj.appendMVCC.SetMeta(entry)
	}
}

func (obj *baseObject) OnApplyAppend(n txnif.AppendNode) (err error) {
	if n.IsTombstone() {
		obj.meta.Load().GetTable().RemoveRows(
			uint64(n.GetMaxRow() - n.GetStartRow()),
		)
		return
	}
	obj.meta.Load().GetTable().AddRows(
		uint64(n.GetMaxRow() - n.GetStartRow()),
	)
	return
}
func (obj *baseObject) Close() {
	// TODO
}

func (obj *baseObject) GetRuntime() *dbutils.Runtime {
	return obj.rt
}

func (obj *baseObject) PinNode() *Node {
	n := obj.node.Load()
	// if ref fails, reload.
	// Note: avoid bad case where releasing happens before Ref()
	for ; !n.RefIfHasRef(); n = obj.node.Load() {
	}
	return n
}

func (obj *baseObject) Rows() (int, error) {
	node := obj.PinNode()
	defer node.Unref()
	if !node.IsPersisted() {
		obj.RLock()
		defer obj.RUnlock()
		rows, err := node.Rows()
		return int(rows), err
	} else {
		rows, err := node.Rows()
		return int(rows), err
	}
}

func (obj *baseObject) TryUpgrade() (err error) {
	// Empty appendable shells are dropped by flush without writing a snapshot
	// file. Old snapshots can still visit them, so retain their memory node
	// instead of routing those readers to an object that does not exist.
	if isUnwrittenAppendable(obj.meta.Load()) {
		return nil
	}
	node := obj.node.Load()
	if node.IsPersisted() {
		return
	}
	pnode := newPersistedNode(obj)
	nnode := NewNode(pnode)
	nnode.Ref()

	if !obj.node.CompareAndSwap(node, nnode) {
		nnode.Unref()
	} else {
		node.Unref()
	}
	return
}

func isUnwrittenAppendable(meta *catalog.ObjectEntry) bool {
	stats := meta.GetObjectStats()
	extent := stats.Extent()
	return meta.IsAppendable() && extent.Alg() == 0 && extent.Offset() == 0 &&
		extent.Length() == 0 && extent.OriginSize() == 0 &&
		stats.Rows() == 0 && stats.BlkCnt() == 0 &&
		stats.Size() == 0 && stats.OriginSize() == 0
}

func (obj *baseObject) GetMeta() any { return obj.meta.Load() }
func (obj *baseObject) CheckFlushTaskRetry(startts types.TS) bool {
	if obj.appendMVCC == nil || obj.meta.Load().HasDropCommitted() {
		return false
	}
	obj.RLock()
	defer obj.RUnlock()
	x := obj.appendMVCC.GetLatestAppendPrepareTSLocked()
	return x.GT(&startts)
}

func (obj *baseObject) WaitAppendCommittingBefore(
	ts types.TS,
	reader txnif.TxnReader,
	keys *vector.Vector,
	keysZM index.ZM,
) bool {
	// Pin the memory node before touching append MVCC. Once the object is
	// upgraded, the persisted node owns visibility and closing the old memory
	// node releases all in-memory AppendNodes.
	node := obj.PinNode()
	defer node.Unref()
	if node.IsPersisted() {
		return false
	}

	var txns map[string]txnif.TxnReader
	obj.RLock()
	err := node.MustMNode().pkIndex.ForeachRowsByKeys(
		keys, keysZM,
		func(row uint32) {
			appendNode := obj.appendMVCC.GetAppendNodeByRowLocked(row)
			if appendNode == nil || appendNode.IsAborted() {
				return
			}
			needWait, txn := appendNode.NeedWaitCommitting(ts)
			if !needWait || txn == nil {
				return
			}
			// A transaction must never wait for an AppendNode it created itself.
			if reader != nil && txn.GetID() == reader.GetID() {
				return
			}
			if txns == nil {
				txns = make(map[string]txnif.TxnReader)
			}
			txns[txn.GetID()] = txn
		},
	)
	obj.RUnlock()
	if err != nil {
		panic(err)
	}

	// Applying commit or rollback needs the object lock. Never wait while
	// holding it, otherwise this reader can block the transaction it waits for.
	for _, txn := range txns {
		txn.GetTxnState(true)
	}
	return len(txns) != 0
}

func (obj *baseObject) GetFs() fileservice.FileService { return obj.rt.Fs }
func (obj *baseObject) GetID() *model.ID               { return obj.meta.Load().AsCommonID() }

func (obj *baseObject) buildMetalocation(bid uint16) (objectio.Location, error) {
	if !obj.meta.Load().ObjectPersisted() {
		panic("logic error")
	}
	blkMaxRows := obj.meta.Load().GetSchema().Extra.BlockMaxRows
	return obj.meta.Load().BlockLocation(bid, blkMaxRows), nil
}

func (obj *baseObject) LoadPersistedCommitTS(bid uint16) (vec *vector.Vector, err error) {
	return obj.loadPersistedCommitTS(context.Background(), bid)
}

func (obj *baseObject) LoadPersistedMVCC(
	bid uint16,
) (commitTS, abort *vector.Vector, err error) {
	return obj.loadPersistedMVCC(context.Background(), bid)
}

func (obj *baseObject) loadPersistedCommitTS(
	ctx context.Context,
	bid uint16,
) (vec *vector.Vector, err error) {
	vec, abort, err := obj.loadPersistedMVCC(ctx, bid)
	if abort != nil {
		vector.ReleaseVector(abort)
	}
	return vec, err
}

func (obj *baseObject) loadPersistedMVCC(
	ctx context.Context,
	bid uint16,
) (commitTS, abort *vector.Vector, err error) {
	location, err := obj.buildMetalocation(bid)
	if err != nil {
		return
	}
	if location.IsEmpty() {
		return
	}
	// needCopy=true is the ownership boundary here: LoadColumns2 clones the
	// column into the transient pool and releases the source IOVector (including
	// its CachedData) before returning. The release callback is therefore nil;
	// the caller owns and must close the returned vector.
	vectors, _, err := ioutil.LoadColumns2(
		ctx,
		[]uint16{objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
		[]types.Type{types.T_TS.ToType(), types.T_bool.ToType()},
		obj.rt.Fs,
		location,
		fileservice.ExactColumnsRead,
		true,
		obj.rt.VectorPool.Transient,
	)
	if err != nil {
		return
	}
	if len(vectors) != 2 ||
		vectors[0] == nil || vectors[0].GetType().Oid != types.T_TS ||
		vectors[1] == nil || vectors[1].GetType().Oid != types.T_bool ||
		vectors[0].Length() != vectors[1].Length() {
		for _, vec := range vectors {
			if vec != nil {
				vector.ReleaseVector(vec)
			}
		}
		err = moerr.NewInternalErrorNoCtxf(
			"invalid persisted MVCC columns for object %s",
			obj.meta.Load().ID().String(),
		)
		return
	}
	return vectors[0], vectors[1], nil
}

func validatePersistedCommitTSVectors(
	objectID string,
	vectors []*vector.Vector,
) (*vector.Vector, error) {
	if len(vectors) == 1 &&
		vectors[0] != nil &&
		vectors[0].GetType().Oid == types.T_TS {
		return vectors[0], nil
	}
	for _, vec := range vectors {
		if vec != nil {
			vector.ReleaseVector(vec)
		}
	}
	return nil, moerr.NewInternalErrorNoCtxf(
		"%s: bad commits layout",
		objectID,
	)
}

func (obj *baseObject) Prefetch(blkID uint16) error {
	node := obj.PinNode()
	defer node.Unref()
	if !node.IsPersisted() {
		return nil
	} else {
		key, err := obj.buildMetalocation(blkID)
		if err != nil {
			return err
		}
		return ioutil.Prefetch(obj.rt.SID(), obj.rt.Fs, key)
	}
}

// ResolvePersistedColumnData reads one column of a block for a dedup probe. The
// column can be the one in the file cache, so the caller must not change it, and
// must close the batch.
func (obj *baseObject) ResolvePersistedColumnData(
	ctx context.Context,
	txn txnif.TxnReader,
	readSchema *catalog.Schema,
	blkOffset uint16,
	col int,
	mp *mpool.MPool,
) (bat *batch.BatchWithDeletes, err error) {
	// A dedup probe reads one column of the object, never the whole object.
	ctx = fileservice.WithFileServicePolicy(ctx, fileservice.GetFileServicePolicy(ctx)|fileservice.ExactColumnsRead)
	ctx = withScanBorrow(ctx)
	err = obj.Scan(
		ctx, &bat, txn, readSchema, blkOffset, []int{col}, mp)
	return
}

func (obj *baseObject) getDuplicateRowsWithLoad(
	ctx context.Context,
	txn txnif.TxnReader,
	keys *vector.Vector,
	sels *nulls.Nulls,
	rowIDs *vector.Vector,
	blkOffset uint16,
	filterByCommitTS bool,
	from, to types.TS,
	mp *mpool.MPool,
) (err error) {
	schema := obj.meta.Load().GetSchema()
	def := schema.GetSingleSortKey()
	data, err := obj.ResolvePersistedColumnData(
		ctx,
		txn,
		schema,
		blkOffset,
		def.Idx,
		mp,
	)
	if err != nil {
		return
	}
	defer data.Close()
	blkID := objectio.NewBlockidWithObjectID(obj.meta.Load().ID(), blkOffset)
	var dedupFn dedupOp
	if filterByCommitTS {
		loader := &commitTSLoader{
			load: func() (*vector.Vector, *vector.Vector, error) {
				return obj.loadPersistedMVCC(ctx, blkOffset)
			},
		}
		defer loader.close()
		dedupFn, err = makeDedupOp(
			keys.GetType().Oid,
			getRowIDAlkFunctions,
			data.Vecs[0], //
			rowIDs,
			blkID,
			loader,
			txn,
			from, to,
		)
	} else {
		dedupFn, err = makeDedupOp(
			keys.GetType().Oid,
			getDuplicatedRowIDNABlkFunctions,
			data.Vecs[0],
			rowIDs,
			blkID,
		)
	}
	if err == nil {
		err = dedupFn(keys, sels)
	}
	if err != nil {
		logutil.Info("Dedup-Err",
			zap.Any("err", err),
			zap.String("txn", txn.Repr()),
			zap.String("obj", obj.meta.Load().ID().String()),
			zap.Uint16("blk offset", blkOffset))
	}
	return
}

func (obj *baseObject) containsWithLoad(
	ctx context.Context,
	txn txnif.TxnReader,
	keys *vector.Vector,
	sels *nulls.Nulls,
	blkOffset uint16,
	isAblk bool,
	mp *mpool.MPool,
) (err error) {
	schema := obj.meta.Load().GetSchema()
	def := schema.GetSingleSortKey()
	data, err := obj.ResolvePersistedColumnData(
		ctx,
		txn,
		schema,
		blkOffset,
		def.Idx,
		mp,
	)
	if err != nil {
		return
	}
	defer data.Close()
	var dedupFn dedupOp
	if isAblk {
		dedupFn, err = makeDedupOp(
			keys.GetType().Oid, containsAlkFunctions, data.Vecs[0], keys, obj.LoadPersistedMVCC, txn,
			func(vrowID any, commitTS types.TS) (types.TS, error) {
				rowID := vrowID.(types.Rowid)
				blkID := rowID.BorrowBlockID()
				dels := obj.rt.TransferDelsMap.GetDelsForBlk(*blkID)
				if dels == nil {
					logutil.Info("Dedup-WW",
						zap.String("txn", txn.Repr()),
						zap.String("data row id", rowID.String()),
						zap.String("commit ts %v", commitTS.ToString()),
					)
					return types.TS{}, txnif.ErrTxnWWConflict
				}
				row := rowID.GetRowOffset()
				ts, ok := dels.Mapping[int(row)]
				if !ok {
					logutil.Info("Dedup-WW",
						zap.String("txn", txn.Repr()),
						zap.String("data row id", rowID.String()),
						zap.String("commit ts", commitTS.ToString()),
					)
					return types.TS{}, txnif.ErrTxnWWConflict
				}
				logutil.Info("Dedup",
					zap.String("txn", txn.Repr()),
					zap.String("data row id", rowID.String()),
					zap.String("commit ts", commitTS.ToString()),
				)
				return ts, nil
			},
		)
	} else {
		dedupFn, err = makeDedupOp(
			keys.GetType().Oid,
			containsNABlkFunctions,
			data.Vecs[0],
			keys,
		)
	}
	if err == nil {
		err = dedupFn(keys, sels)
	}
	if err != nil {
		logutil.Info("Dedup-Err",
			zap.Any("err", err),
			zap.String("txn", txn.Repr()),
			zap.String("obj", obj.meta.Load().ID().String()),
			zap.Uint16("blk offset", blkOffset))
	}
	return
}

// blocksByKeys tells which blocks of a persisted object can have one of the
// keys, by the zone maps of the blocks. Without it, a few keys would be probed
// in the bloom filters of all blocks, and the false positives load blocks.
func (obj *baseObject) blocksByKeys(
	ctx context.Context,
	keys *vector.Vector,
	keysZM index.ZM,
) (func(block int) bool, error) {
	meta := obj.meta.Load()
	if meta.BlockCnt() <= 1 || keys.GetType().IsFloat() {
		return func(int) bool { return true }, nil
	}
	if zm := meta.SortKeyZoneMap(); zm.IsInited() && !zoneMapMayHaveKeys(zm, keys, keysZM) {
		return func(int) bool { return false }, nil
	}
	location := meta.ObjectLocation()
	objectMeta, err := objectio.FastLoadObjectMeta(ctx, &location, false, obj.rt.Fs)
	if err != nil {
		return nil, err
	}
	data, ok := objectMeta.DataMeta()
	if !ok {
		return func(int) bool { return true }, nil
	}
	seqnum := meta.GetSchema().GetSingleSortKey().SeqNum
	return func(block int) bool {
		zm := data.GetBlockMeta(uint32(block)).MustGetColumn(seqnum).ZoneMap()
		return !zm.IsInited() || zoneMapMayHaveKeys(zm, keys, keysZM)
	}, nil
}

func zoneMapMayHaveKeys(zm index.ZM, keys *vector.Vector, keysZM index.ZM) bool {
	if keysZM.Valid() {
		return zm.FastIntersect(keysZM)
	}
	return zm.FastContainsAny(keys)
}

func (obj *baseObject) persistedGetDuplicatedRows(
	ctx context.Context,
	txn txnif.TxnReader,
	from, to types.TS,
	keys *vector.Vector,
	keysZM index.ZM,
	rowIDs *vector.Vector,
	filterByCommitTS bool,
	mp *mpool.MPool,
) (err error) {
	pkIndex, err := MakeImmuIndex(
		ctx,
		obj.meta.Load(),
		nil,
		obj.rt,
	)
	if err != nil {
		return
	}
	mayHaveKeys, err := obj.blocksByKeys(ctx, keys, keysZM)
	if err != nil {
		return err
	}
	for i := 0; i < obj.meta.Load().BlockCnt(); i++ {
		if !mayHaveKeys(i) {
			continue
		}
		sels, err := pkIndex.BatchDedup(
			ctx,
			keys,
			keysZM,
			obj.rt,
			obj.meta.Load().IsTombstone,
			uint32(i),
			mp,
		)
		if err == nil {
			sels.Free()
			continue
		}
		if !moerr.IsMoErrCode(err, moerr.OkExpectedPossibleDup) {
			// A failed probe (bloom filter load, candidate bitmap
			// allocation) proves nothing about the block's keys.
			sels.Free()
			return err
		}
		err = obj.getDuplicateRowsWithLoad(
			ctx, txn, keys, sels, rowIDs, uint16(i), filterByCommitTS, from, to, mp)
		sels.Free()
		if err != nil {
			return err
		}
	}
	return nil
}

func (obj *baseObject) persistedContains(
	ctx context.Context,
	txn txnif.TxnReader,
	keys *vector.Vector,
	keysZM index.ZM,
	isAblk bool,
	mp *mpool.MPool,
) (err error) {
	pkIndex, err := MakeImmuIndex(
		ctx,
		obj.meta.Load(),
		nil,
		obj.rt,
	)
	if err != nil {
		return
	}
	mayHaveKeys, err := obj.blocksByKeys(ctx, keys, keysZM)
	if err != nil {
		return err
	}
	for i := 0; i < obj.meta.Load().BlockCnt(); i++ {
		if !mayHaveKeys(i) {
			continue
		}
		sels, err := pkIndex.BatchDedup(
			ctx,
			keys,
			keysZM,
			obj.rt,
			true,
			uint32(i),
			mp,
		)
		if err == nil {
			sels.Free()
			continue
		}
		if !moerr.IsMoErrCode(err, moerr.OkExpectedPossibleDup) {
			// A failed probe (bloom filter load, candidate bitmap
			// allocation) proves nothing about the block's keys.
			sels.Free()
			return err
		}
		err = obj.containsWithLoad(
			ctx, txn, keys, sels, uint16(i), isAblk, mp)
		sels.Free()
		if err != nil {
			return err
		}
	}
	return nil
}

func (obj *baseObject) OnReplayAppend(_ txnif.AppendNode) (err error) {
	panic("not supported")
}

func (obj *baseObject) OnReplayAppendPayload(_ *batch.BatchWithDeletes, _ []string, _ uint32, _ any) (err error) {
	panic("not supported")
}

func (obj *baseObject) MakeAppender() (appender data.ObjectAppender, err error) {
	panic("not supported")
}

func (obj *baseObject) IsAppendable() bool { return false }

func (obj *baseObject) PPString(level model.PPLevel, depth int, prefix string, blkid int) string {
	rows, err := obj.Rows()
	if err != nil {
		logutil.Warnf("get object rows failed, obj: %v, err: %v", obj.meta.Load().ID().String(), err)
	}
	s := fmt.Sprintf("%s | [Rows=%d]", obj.meta.Load().PPString(level, depth, prefix), rows)
	if level >= model.PPL1 {
		obj.RLock()
		var appendstr, deletestr string
		if obj.appendMVCC != nil {
			appendstr = obj.appendMVCC.StringLocked()
		}
		obj.RUnlock()
		if appendstr != "" {
			s = fmt.Sprintf("%s\n Appends: %s", s, appendstr)
		}
		if deletestr != "" {
			s = fmt.Sprintf("%s\n Deletes: %s", s, deletestr)
		}
	}
	return s
}
func (obj *baseObject) Scan(
	ctx context.Context,
	bat **batch.BatchWithDeletes,
	txn txnif.TxnReader,
	readSchema any,
	blkID uint16,
	colIdxes []int,
	mp *mpool.MPool,
) (err error) {
	node := obj.PinNode()
	defer node.Unref()
	// A batch this call creates is closed on error, so a partly built one
	// (vectors, Deletes) does not leak. A batch the caller passed in stays
	// the caller's to close.
	created := *bat == nil
	defer func() { closeBatchOnError(err, created, bat) }()
	return node.Scan(
		ctx, bat, txn, readSchema.(*catalog.Schema), blkID, colIdxes, mp)
}

func (obj *baseObject) FillBlockTombstones(
	ctx context.Context,
	txn txnif.TxnReader,
	blkID *objectio.Blockid,
	deletes **nulls.Nulls,
	deleteStartOffset uint64,
	mp *mpool.MPool) error {
	node := obj.PinNode()
	defer node.Unref()
	if !obj.meta.Load().IsTombstone {
		panic("logic err")
	}
	return node.FillBlockTombstones(ctx, txn, blkID, deletes, deleteStartOffset, mp)
}

func (obj *baseObject) ScanInMemory(
	ctx context.Context,
	batches map[uint32]*batch.BatchWithDeletes,
	start, end types.TS,
	mp *mpool.MPool,
) (err error) {
	node := obj.PinNode()
	defer node.Unref()
	if node.IsPersisted() {
		if preservePhysicalRows(ctx) {
			// For a flush, which has nothing to do if the rows are in a file.
			return nil
		}
		return obj.collectFlushedRows(ctx, batches, start, end, mp)
	}
	mnode := node.MustMNode()
	return mnode.getDataWindowOnWriteSchema(ctx, batches, start, end, mp)
}

// collectFlushedRows adds the rows committed in [start, end] to batches, as the
// memory node does, from the file that replaced it. A flush replaces the node
// when it commits, but a reader whose range ends before that does not see the
// objects made by the flush, so it needs the rows of this one.
func (obj *baseObject) collectFlushedRows(
	ctx context.Context,
	batches map[uint32]*batch.BatchWithDeletes,
	start, end types.TS,
	mp *mpool.MPool,
) error {
	meta := obj.meta.Load()
	if !meta.IsAppendable() {
		return nil
	}
	schema := meta.GetSchema()
	colIdxes := make([]int, 0, len(schema.ColDefs)+2)
	for i := range schema.ColDefs {
		colIdxes = append(colIdxes, i)
	}
	commitTSPos, abortPos := len(colIdxes), len(colIdxes)+1
	colIdxes = append(colIdxes, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)

	id := meta.AsCommonID()
	for blk := 0; blk < meta.BlockCnt(); blk++ {
		id.SetBlockOffset(uint16(blk))
		location, err := obj.buildMetalocation(uint16(blk))
		if err != nil {
			return err
		}
		// With the end as the timestamp, the deletes are the rows that are
		// committed later or rolled back.
		vecs, deletes, _, err := LoadPersistedColumnData(
			ctx, schema, obj.rt, id, colIdxes, location, mp, &end, true)
		if err != nil {
			return err
		}
		rows := batch.NewBatchWithDeletes(len(vecs))
		rows.SetDeletes(deletes)
		for _, vec := range vecs {
			rows.AddVector(vec)
		}
		for row, ts := range vector.MustFixedColWithTypeCheck[types.TS](vecs[commitTSPos]) {
			if ts.LT(&start) {
				rows.Delete(row, mp)
			}
		}
		rows.Compact()
		if rows.Length() == 0 {
			rows.Close()
			continue
		}
		// A column that is not in the file, because it was added later, is a
		// constant. The rows of other objects cannot be appended to that.
		for i, vec := range rows.Vecs {
			if !vec.IsConst() {
				continue
			}
			flat := vector.NewVec(*vec.GetType(), mp)
			if err = flat.UnionBatch(vec, 0, vec.Length(), nil, mp); err != nil {
				vector.ReleaseVector(flat)
				rows.Close()
				return err
			}
			vector.ReleaseVector(vec)
			rows.Vecs[i] = flat
		}
		// No row that is left was rolled back. So the abort flags are only for
		// the layout, which has to be that of the rows already in the batch.
		dest, ok := batches[schema.Version]
		if !ok || len(dest.Vecs) == abortPos {
			vector.ReleaseVector(rows.Vecs[abortPos])
			rows.Vecs = rows.Vecs[:abortPos]
		}
		if !ok {
			batches[schema.Version] = rows
			continue
		}
		dest.Extend(rows)
	}
	return nil
}

func (obj *baseObject) CollectObjectTombstoneInRange(
	ctx context.Context,
	start, end types.TS,
	objID *types.Objectid,
	bat **batch.BatchWithDeletes,
	mp *mpool.MPool,
	vpool *vector.VectorPool,
) (err error) {
	if !obj.meta.Load().IsTombstone {
		panic("logic err")
	}
	node := obj.PinNode()
	defer node.Unref()
	return node.CollectObjectTombstoneInRange(ctx, start, end, objID, bat, mp, vpool)
}

// TODO: equal filter
func (obj *baseObject) GetValue(
	ctx context.Context,
	txn txnif.AsyncTxn,
	readSchema any,
	blkOffset uint16,
	row, col int,
	skipCheckDelete bool,
	mp *mpool.MPool,
) (v any, isNull bool, err error) {
	if !obj.meta.Load().IsTombstone && !skipCheckDelete {
		var bat *batch.BatchWithDeletes
		// Row is a physical RowID offset. HybridScanByBlock may compact
		// aborted rows for ordinary scans, but doing that here would shift the
		// vector and make the physical offset invalid.
		ctx = WithPreservePhysicalRows(ctx)
		blkID := objectio.NewBlockidWithObjectID(obj.meta.Load().ID(), blkOffset)
		err = HybridScanByBlock(
			ctx, obj.meta.Load().GetTable(), txn, &bat, readSchema.(*catalog.Schema), []int{col}, &blkID, mp)
		if err != nil {
			return
		}
		if bat == nil {
			err = moerr.NewNotFoundNoCtx()
			return
		}
		defer bat.Close()
		err = txn.GetStore().FillInWorkspaceDeletes(
			obj.meta.Load().AsCommonID(), &bat.Deletes, uint64(0))
		if err != nil {
			return
		}
		if bat.Deletes != nil && bat.Deletes.Contains(uint64(row)) {
			err = moerr.NewNotFoundNoCtx()
			return
		}
		isNull = bat.Vecs[0].IsNull(uint64(row))
		if !isNull {
			v = bat.Vecs[0].GetValue(row)
		}
		return
	}
	var bat *batch.BatchWithDeletes
	err = obj.Scan(
		ctx, &bat, txn, readSchema, blkOffset, []int{col}, mp)
	if err != nil {
		return
	}
	if bat == nil {
		err = moerr.NewNotFoundNoCtx()
		return
	}
	isNull = bat.Vecs[0].IsNull(uint64(row))
	if !isNull {
		v = bat.Vecs[0].GetValue(row)
	}
	bat.Close()
	return
}
