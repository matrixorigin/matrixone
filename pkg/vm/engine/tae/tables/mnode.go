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

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index/indexwrapper"
)

var _ NodeT = (*memoryNode)(nil)

type memoryNode struct {
	common.RefHelper
	object      *baseObject
	writeSchema *catalog.Schema
	data        *batch.BatchWithDeletes

	//index for primary key : Art tree + ZoneMap.
	pkIndex *indexwrapper.MutIndex
}

func newMemoryNode(object *baseObject, isTombstone bool) *memoryNode {
	impl := new(memoryNode)
	impl.object = object

	// Get the lastest schema, it will not be modified, so just keep the pointer
	schema := object.meta.Load().GetTable().GetLastestSchemaLocked(isTombstone)
	impl.writeSchema = schema
	// impl.data = containers.BuildBatchWithPool(
	// 	schema.AllNames(), schema.AllTypes(), 0, object.rt.VectorPool.Memtable,
	// )
	impl.initPKIndex(schema)
	impl.OnZeroCB = impl.close
	return impl
}

func (node *memoryNode) mustData() *batch.BatchWithDeletes {
	if node.data != nil {
		return node.data
	}
	schema := node.writeSchema
	opts := containers.Options{
		Allocator: common.MutMemAllocator,
	}
	node.data = containers.BuildBatch(schema.AllTypes(), opts)
	return node.data
}

func (node *memoryNode) initPKIndex(schema *catalog.Schema) {
	if !schema.HasPK() {
		return
	}
	pkDef := schema.GetSingleSortKey()
	node.pkIndex = indexwrapper.NewMutIndex(pkDef.Type)
}

func (node *memoryNode) close() {
	mvcc := node.object.appendMVCC
	logutil.Debugf("Releasing Memorynode BLK-%s", node.object.meta.Load().ID().String())
	if node.data != nil {
		node.data.Close()
		node.data = nil
	}
	if node.pkIndex != nil {
		node.pkIndex.Close()
		node.pkIndex = nil
	}
	node.object = nil
	mvcc.ReleaseAppends()
}

func (node *memoryNode) IsPersisted() bool { return false }

func (node *memoryNode) Contains(
	ctx context.Context,
	keys containers.Vector,
	keysZM index.ZM,
	txn txnif.TxnReader,
	mp *mpool.MPool,
) (err error) {
	node.object.RLock()
	defer node.object.RUnlock()
	blkID := objectio.NewBlockidWithObjectID(node.object.meta.Load().ID(), 0)
	return node.pkIndex.Contains(ctx, keys, keysZM, &blkID, node.checkConflictLocked(txn), mp)
}
func (node *memoryNode) getDuplicatedRowsLocked(
	ctx context.Context,
	keys containers.Vector,
	keysZM index.ZM,
	rowIDs containers.Vector,
	lower, to types.TS,
	skipFn func(uint32) error,
	mp *mpool.MPool,
) (err error) {
	blkID := objectio.NewBlockidWithObjectID(node.object.meta.Load().ID(), 0)
	// ART narrows the work to rows with matching keys. AppendNode Prepare and
	// its physical row range are stable while the caller holds object.RLock.
	rowInWindow := func(row uint32) bool {
		appendnode := node.object.appendMVCC.GetAppendNodeByRowLocked(row)
		if appendnode == nil || appendnode.IsAborted() {
			return false
		}
		return appendnode.Prepare.GT(&lower) && appendnode.Prepare.LE(&to)
	}
	return node.pkIndex.GetDuplicatedRows(
		ctx,
		keys,
		keysZM,
		&blkID,
		rowIDs,
		rowInWindow,
		skipFn,
		mp)
}

func (node *memoryNode) Rows() (uint32, error) {
	if node.data == nil {
		return 0, nil
	}
	return uint32(node.data.Length()), nil
}

func (node *memoryNode) EstimateMemSizeLocked() int {
	if node.data == nil {
		return 0
	}
	return node.data.ApproxSize()
}

func (node *memoryNode) getDataWindowOnWriteSchema(
	ctx context.Context,
	batches map[uint32]*batch.BatchWithDeletes,
	start, end types.TS, mp *mpool.MPool,
) (err error) {
	node.object.RLock()
	defer node.object.RUnlock()
	if node.data == nil {
		return nil
	}
	var selection index.RowSelection
	var commitTSVec, abort containers.Vector
	preserveOffsets := preservePhysicalRows(ctx)
	if preserveOffsets {
		selection, commitTSVec, abort, err = node.object.appendMVCC.CollectAppendSnapshotLocked(end, mp)
	} else {
		selection, commitTSVec, abort, err = node.object.appendMVCC.CollectAppendLocked(start, end, mp)
	}
	if err != nil {
		return
	}
	defer selection.Release()
	if commitTSVec == nil {
		return nil
	}
	var inner *batch.BatchWithDeletes
	if preserveOffsets {
		inner = node.data.CloneWindowWithPool(0, int(selection.MaxRow), node.object.rt.VectorPool.Transient)
	} else {
		selection.ForEachRange(func(from, to uint32) bool {
			window := node.data.CloneWindowWithPool(int(from), int(to-from), node.object.rt.VectorPool.Transient)
			if inner == nil {
				inner = window
			} else {
				inner.Extend(window)
				window.Close()
			}
			return true
		})
	}
	if inner == nil {
		containers.ReleaseVector(commitTSVec)
		containers.ReleaseVector(abort)
		return nil
	}
	dest, ok := batches[node.writeSchema.Version]
	persistAbort := node.object.rt.PersistedAObjectAbortSupported()
	if ok {
		// One range collection may visit multiple objects while the rollout gate
		// changes. Keep the schema chosen by the first batch internally stable.
		persistAbort = len(dest.Vecs) == len(inner.Vecs)+2
	}
	inner.AddVector(commitTSVec)
	if persistAbort {
		inner.AddVector(abort)
	} else {
		// Old readers interpret every non-rowid/non-TS physical column as user
		// data. Keep their commitTS-only layout, preserve the original physical
		// row coordinates, and encode rollback holes as uncommitted rows so old
		// readers filter them by commit timestamp.
		aborts := vector.MustFixedColWithTypeCheck[bool](abort)
		for row, aborted := range aborts {
			if !aborted {
				continue
			}
			if err = vector.SetFixedAtNoTypeCheck(commitTSVec, row, txnif.UncommitTS); err != nil {
				containers.ReleaseVector(abort)
				inner.Close()
				return
			}
			for _, colDef := range node.writeSchema.ColDefs {
				if colDef.IsRealPrimary() && !node.writeSchema.IsSecondaryIndexTable() {
					inner.Vecs[colDef.Idx].SetNull(uint64(row))
				}
			}
		}
		containers.ReleaseVector(abort)
	}
	if inner.Length() == 0 {
		inner.Close()
		return nil
	}
	if ok {
		dest.Extend(inner)
		inner.Close()
	} else {
		batches[node.writeSchema.Version] = inner
	}
	return
}

func (node *memoryNode) getDataWindowLocked(
	bat **batch.BatchWithDeletes,
	readSchema *catalog.Schema,
	colIdxes []int,
	from, to uint32,
	mp *mpool.MPool,
) (err error) {
	if node.data == nil {
		return
	}

	if node.data.Deletes != nil {
		panic("not expect")
		// bat.Deletes = bat.WindowDeletes(int(from), int(to-from), false)
	}
	if *bat == nil {
		*bat = batch.NewBatchWithDeletes(len(colIdxes))
		for _, colIdx := range colIdxes {
			if colIdx == objectio.SEQNUM_COMMITTS {
				typ := types.T_TS.ToType()
				vec := node.object.rt.VectorPool.Transient.GetVector(&typ)
				(*bat).AddVector(vec)
				continue
			}
			if colIdx == objectio.SEQNUM_ABORT {
				typ := types.T_bool.ToType()
				vec := node.object.rt.VectorPool.Transient.GetVector(&typ)
				(*bat).AddVector(vec)
				continue
			}
			colDef := readSchema.ColDefs[colIdx]
			idx, ok := node.writeSchema.SeqnumMap[colDef.SeqNum]
			var vec containers.Vector
			if !ok {
				vec = node.object.rt.VectorPool.Transient.GetVector(&colDef.Type) // TODO
				for i := from; i < to; i++ {
					if err = vector.AppendAny(vec, nil, true, vec.MPool()); err != nil {
						containers.ReleaseVector(vec)
						return
					}
				}
			} else {
				if vec, err = node.object.rt.VectorPool.Transient.CloneWindow(node.data.Vecs[idx], int(from), int(to-from)); err != nil {
					return
				}
			}
			(*bat).AddVector(vec)
		}
	} else {
		for pos, colIdx := range colIdxes {
			if colIdx == objectio.SEQNUM_COMMITTS || colIdx == objectio.SEQNUM_ABORT {
				continue
			}
			colDef := readSchema.ColDefs[colIdx]
			idx, ok := node.writeSchema.SeqnumMap[colDef.SeqNum]
			var vec containers.Vector
			if !ok {
				vec = vector.NewConstNull(colDef.Type, int(to-from), mp)
				dst := (*bat).Vecs[pos]
				err = dst.UnionBatch(vec, 0, vec.Length(), nil, dst.MPool()) // TODO
				vec.Free(mp)
			} else {
				src := node.data.Vecs[idx]
				dst := (*bat).Vecs[pos]
				err = dst.UnionBatch(src, 0, src.Length(), nil, dst.MPool())
			}
			if err != nil {
				return
			}
		}
	}
	return
}

func (node *memoryNode) ApplyAppendLocked(
	bat *batch.BatchWithDeletes,
) (from int, err error) {
	from = int(node.mustData().Length())
	rows := bat.Length()
	for i, src := range bat.Vecs {
		if src == nil {
			continue
		}
		destVec := node.data.Vecs[i]
		if err = destVec.UnionBatch(src, 0, src.Length(), nil, destVec.MPool()); err != nil {
			return
		}
	}
	if logicalID := node.legacyLogicalID(bat); logicalID != nil {
		destVec := node.data.Vecs[node.writeSchema.GetColIdx(pkgcatalog.SystemRelAttr_LogicalID)]
		if err = destVec.UnionBatch(logicalID, 0, logicalID.Length(), nil, destVec.MPool()); err != nil {
			return
		}
	}
	// Upgrade compat: replayed WAL batches may be encoded with an older schema
	// and omit columns introduced later. Pad those missing columns with NULLs
	// for the appended rows so every in-memory vector stays aligned.
	err = node.ReserveRowsLocked(uint32(from + rows))
	return
}

func (node *memoryNode) ApplyAppendAtLocked(bat *batch.BatchWithDeletes, offset uint32) (err error) {
	data := node.mustData()
	if err = node.ReserveRowsLocked(offset + uint32(bat.Length())); err != nil {
		return
	}
	for i, src := range bat.Vecs {
		if src == nil {
			continue
		}
		destVec := data.Vecs[i]
		for row := 0; row < bat.Length(); row++ {
			if err = destVec.Copy(src, int64(int(offset)+row), int64(row), destVec.MPool()); err != nil {
				return
			}
		}
	}
	if logicalID := node.legacyLogicalID(bat); logicalID != nil {
		destVec := data.Vecs[node.writeSchema.GetColIdx(pkgcatalog.SystemRelAttr_LogicalID)]
		for row := range bat.Length() {
			if err = destVec.Copy(logicalID, int64(int(offset)+row), int64(row), destVec.MPool()); err != nil {
				return
			}
		}
	}
	return nil
}

// legacyLogicalID preserves the pre-logical-ID mo_tables WAL contract for
// both sequential and positional installation. An explicit column, even NULL,
// is authoritative; only an absent legacy column is derived from rel_id.
func (node *memoryNode) legacyLogicalID(bat *batch.BatchWithDeletes) containers.Vector {
	idx := node.writeSchema.GetColIdx(pkgcatalog.SystemRelAttr_LogicalID)
	if idx < 0 || node.object.meta.Load().GetTable().ID != pkgcatalog.MO_TABLES_ID {
		return nil
	}
	if hasColumn(bat, idx) {
		return nil
	}
	return bat.Vecs[node.writeSchema.GetColIdx(pkgcatalog.SystemRelAttr_ID)]
}

// hasColumn reports whether bat, in schema order, has column idx.
func hasColumn(bat *batch.BatchWithDeletes, idx int) bool {
	return idx < len(bat.Vecs) && bat.Vecs[idx] != nil
}

// schemaOrder returns a view of bat, whose columns attrs names, with the
// columns in the order of schema and nil for those bat does not have. WAL
// records need it: they may have been written with an older schema.
func schemaOrder(bat *batch.BatchWithDeletes, attrs []string, schema *catalog.Schema) (*batch.BatchWithDeletes, error) {
	if len(attrs) != len(bat.Vecs) {
		return nil, moerr.NewInternalErrorNoCtxf("%d column names for %d columns", len(attrs), len(bat.Vecs))
	}
	ordered := batch.NewBatchWithDeletes(0)
	ordered.Vecs = make([]*vector.Vector, len(schema.ColDefs))
	for i, attr := range attrs {
		idx := schema.GetColIdx(attr)
		if idx < 0 {
			return nil, moerr.NewInternalErrorNoCtxf("schema %s has no column %s", schema.Name, attr)
		}
		ordered.Vecs[idx] = bat.Vecs[i]
	}
	return ordered, nil
}

// ReserveRowsLocked pads every vector with NULLs up to rows.
func (node *memoryNode) ReserveRowsLocked(rows uint32) error {
	data := node.mustData()
	for _, vec := range data.Vecs {
		missing := int(rows) - vec.Length()
		if missing == 1 {
			if err := vector.AppendAny(vec, nil, true, vec.MPool()); err != nil {
				return err
			}
		} else if missing > 1 {
			// Memory-node vectors own their mutable backing. Reuse vector's
			// bulk growth and metadata accounting without a temporary vector.
			if err := vector.AppendMultiFixed(vec, 0, true, missing, vec.MPool()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (node *memoryNode) GetDuplicatedRows(
	ctx context.Context,
	txn txnif.TxnReader,
	lower, to types.TS,
	keys containers.Vector,
	keysZM index.ZM,
	rowIDs containers.Vector,
	mp *mpool.MPool,
) (err error) {
	node.object.RLock()
	defer node.object.RUnlock()
	checkFn := node.checkConflictLocked(txn)
	err = node.getDuplicatedRowsLocked(ctx, keys, keysZM, rowIDs, lower, to, checkFn, mp)

	return
}

func (node *memoryNode) checkConflictLocked(
	txn txnif.TxnReader,
) func(row uint32) error {
	return func(row uint32) error {
		appendnode := node.object.appendMVCC.GetAppendNodeByRowLocked(row)
		if appendnode == nil {
			return index.ErrNotFound
		}
		if appendnode.IsAborted() {
			return index.ErrNotFound
		}
		// IMPORTANT: THIS RELIES ON THE PREPARE-QUEUE SERIALIZATION CONTRACT.
		//
		// PrePrepare dedup and PrepareTS assignment run in the same worker. The
		// worker finishes both for one transaction before processing the next,
		// so transactions cannot interleave between those two operations. Thus,
		// every transaction ahead of the current one in the queue must already
		// have a non-UncommitTS PrepareTS. An UncommitTS append belongs to a
		// transaction that has not reached its queue slot yet. Skip that candidate
		// entirely: merely suppressing its write-write conflict would still let it
		// participate in snapshot dedup and point lookup. If queue processing stops
		// being serial, this assumption and the dedup protocol must be revisited
		// together.
		if appendnode.GetPrepare() == txnif.UncommitTS {
			return index.ErrNotFound
		}
		// Deletes generated by merge/flush is ignored when check w-w in batchDedup
		if appendnode.IsMergeCompact() {
			return nil
		}
		if appendnode.IsActive() {
			if appendnode.IsSameTxn(txn) {
				return nil
			}
			return moerr.NewTxnWWConflictNoCtx(0, "")
		}
		return appendnode.CheckConflict(txn)
	}
}

func (node *memoryNode) Scan(
	ctx context.Context,
	bat **batch.BatchWithDeletes,
	txn txnif.TxnReader,
	readSchema *catalog.Schema,
	blkID uint16,
	colIdxes []int,
	mp *mpool.MPool,
) (err error) {
	if blkID != 0 {
		panic("logic err")
	}
	node.object.RLock()
	defer node.object.RUnlock()
	selection, visible, err := node.object.appendMVCC.GetVisibleRowLocked(ctx, txn)
	defer selection.Release()
	if !visible || err != nil {
		// blk.RUnlock()
		return
	}
	rowOffset := 0
	if *bat != nil {
		rowOffset = (*bat).Length()
	}
	err = node.getDataWindowLocked(
		bat,
		readSchema,
		colIdxes,
		0,
		selection.MaxRow,
		mp,
	)
	if err != nil {
		return
	}
	for pos, idx := range colIdxes {
		if idx == objectio.SEQNUM_COMMITTS {
			if err = node.object.appendMVCC.FillInCommitTSVecLocked(
				(*bat).Vecs[pos], selection.MaxRow, mp); err != nil {
				return
			}
		}
	}
	if selection.Holes != nil {
		selection.Holes.Foreach(func(row uint64) bool {
			(*bat).Delete(rowOffset+int(row), mp)
			return true
		})
	}
	return
}

func (node *memoryNode) CollectObjectTombstoneInRange(
	ctx context.Context,
	start, end types.TS,
	objID *types.Objectid,
	bat **batch.BatchWithDeletes,
	mp *mpool.MPool,
	vpool *containers.VectorPool,
) (err error) {
	node.object.RLock()
	defer node.object.RUnlock()
	selection, commitTSVec, abort, err :=
		node.object.appendMVCC.CollectAppendLocked(start, end, mp)
	if err != nil {
		return err
	}
	defer selection.Release()
	if commitTSVec == nil {
		return nil
	}
	defer containers.ReleaseVector(commitTSVec)
	defer containers.ReleaseVector(abort)
	rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](
		node.data.Vecs[objectio.TombstoneAttr_Rowid_Idx])
	commitTSs := vector.MustFixedColWithTypeCheck[types.TS](commitTSVec)
	aborts := vector.MustFixedColWithTypeCheck[bool](abort)
	pkVec := node.data.Vecs[objectio.TombstoneAttr_PK_Idx]
	selectedOffset := 0
	for i := selection.MinRow; i < selection.MaxRow; i++ {
		if !selection.Contains(i) {
			continue
		}
		if aborts[selectedOffset] {
			selectedOffset++
			continue
		}
		if types.PrefixCompare(rowIDs[i][:], objID[:]) == 0 {
			if *bat == nil {
				*bat = catalog.NewTombstoneBatchByPKType(*pkVec.GetType(), mp)
			}
			if err = appendTombstoneRow(*bat, rowIDs[i], pkVec, int(i), commitTSs[selectedOffset]); err != nil {
				return
			}
		}
		selectedOffset++
	}
	return
}

func (node *memoryNode) FillBlockTombstones(
	ctx context.Context,
	txn txnif.TxnReader,
	blkID *objectio.Blockid,
	deletes **nulls.Nulls,
	deleteStartOffset uint64,
	mp *mpool.MPool) error {
	node.object.RLock()
	defer node.object.RUnlock()
	selection, visible, err := node.object.appendMVCC.GetVisibleRowLocked(ctx, txn)
	defer selection.Release()
	if !visible || err != nil {
		// blk.RUnlock()
		return err
	}
	rowIDVec := node.data.Vecs[objectio.TombstoneAttr_Rowid_Idx]
	rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](rowIDVec)
	for i := 0; i < int(selection.MaxRow); i++ {
		if !selection.Contains(uint32(i)) {
			continue
		}
		rowID := rowIDs[i]
		if types.PrefixCompare(rowID[:], blkID[:]) == 0 {
			if *deletes == nil {
				*deletes = &nulls.Nulls{}
				(*deletes).Init(mp)
			}
			offset := rowID.GetRowOffset()
			(*deletes).Add(uint64(offset) + deleteStartOffset)
		}
	}
	return nil
}
