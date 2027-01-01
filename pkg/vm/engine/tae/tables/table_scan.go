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

package tables

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

type preservePhysicalRowsKey struct{}

// WithPreservePhysicalRows keeps append-abort holes in HybridScan results.
// Merge and flush need source batch offsets to remain identical to physical
// object row offsets while constructing transfer maps.
func WithPreservePhysicalRows(ctx context.Context) context.Context {
	return context.WithValue(ctx, preservePhysicalRowsKey{}, true)
}

func preservePhysicalRows(ctx context.Context) bool {
	preserve, _ := ctx.Value(preservePhysicalRowsKey{}).(bool)
	return preserve
}

// compactInvisibleAppendRows takes ownership of invisibleRows.
func compactInvisibleAppendRows(bat *batch.BatchWithDeletes, invisibleRows *nulls.Nulls, mp *mpool.MPool) error {
	if bat == nil || invisibleRows.IsEmpty() {
		invisibleRows.Free()
		return nil
	}

	invisible := invisibleRows.ToArray()
	remainingDeletes, err := nulls.NewWithSize(bat.Length()-len(invisible), mp)
	if err != nil {
		invisibleRows.Free()
		return err
	}
	invisibleIdx := 0
	for _, row := range bat.Deletes.ToArray() {
		for invisibleIdx < len(invisible) && invisible[invisibleIdx] < row {
			invisibleIdx++
		}
		if invisibleIdx < len(invisible) && invisible[invisibleIdx] == row {
			continue
		}
		remainingDeletes.Add(row - uint64(invisibleIdx))
	}

	// Compact rows hidden by append MVCC (rollback holes and commits newer than
	// the reader snapshot). Tombstone and workspace deletes remain represented
	// in the returned batch, with offsets shifted over the removed rows.
	bat.SetDeletes(invisibleRows)
	bat.Compact()
	if remainingDeletes.IsEmpty() {
		remainingDeletes.Free()
		return nil
	}
	bat.SetDeletes(remainingDeletes)
	return nil
}

// closeBatchOnError closes *bat and sets it to nil when err is set and the
// caller is responsible for the batch (own), so a partly built batch is
// neither leaked nor handed back closed.
func closeBatchOnError(err error, own bool, bat **batch.BatchWithDeletes) {
	if err != nil && own && *bat != nil {
		(*bat).Close()
		*bat = nil
	}
}

func HybridScanByBlock(
	ctx context.Context,
	tableEntry *catalog.TableEntry,
	txn txnif.TxnReader,
	bat **batch.BatchWithDeletes,
	readSchema *catalog.Schema,
	colIdxs []int,
	blkID *objectio.Blockid,
	mp *mpool.MPool,
) (err error) {
	// Once Scan has run, an error leaves *bat closed and nil, also when the
	// caller passed one in: it may hold part of this block. Errors before
	// that leave the caller's batch alone.
	scanned := false
	defer func() { closeBatchOnError(err, scanned, bat) }()
	dataObject, err := tableEntry.GetObjectByID(blkID.Object(), false)
	if err != nil {
		return err
	}
	_, offset := blkID.Offsets()
	deleteStartOffset := 0
	var deletesBeforeScan *nulls.Nulls
	filterInvisibleAppendRows := dataObject.IsAppendable() && !preservePhysicalRows(ctx)
	if *bat != nil {
		deleteStartOffset = (*bat).Length()
		if filterInvisibleAppendRows {
			if deletesBeforeScan, err = (*bat).Deletes.Clone(mp); err != nil {
				return err
			}
			defer deletesBeforeScan.Free()
		}
	}
	scanned = true
	err = dataObject.GetObjectData().Scan(
		ctx, bat, txn, readSchema, offset, colIdxs, mp)
	if err != nil {
		return err
	}
	if *bat == nil {
		return nil
	}
	var invisibleAppendRows *nulls.Nulls
	// Freed on error; compactInvisibleAppendRows takes it on success.
	defer func() { invisibleAppendRows.Free() }()
	if filterInvisibleAppendRows {
		if invisibleAppendRows, err = (*bat).Deletes.Clone(mp); err != nil {
			return err
		}
		if deletesBeforeScan != nil {
			deletesBeforeScan.Foreach(func(row uint64) bool {
				invisibleAppendRows.Del(row)
				return true
			})
		}
	}
	it := tableEntry.MakeTombstoneVisibleObjectIt(txn)
	defer it.Release()
	for it.Next() {
		tombstone := it.Item()
		err = tombstone.GetObjectData().FillBlockTombstones(ctx, txn, blkID, &(*bat).Deletes, uint64(deleteStartOffset), mp)
		if err != nil {
			return err
		}
	}
	id := dataObject.AsCommonID()
	id.BlockID = *blkID
	err = txn.GetStore().FillInWorkspaceDeletes(id, &(*bat).Deletes, uint64(deleteStartOffset))
	if err != nil {
		return err
	}
	rows := invisibleAppendRows
	invisibleAppendRows = nil
	return compactInvisibleAppendRows(*bat, rows, mp)
}

/*
TombstoneRangeScanByObject scans the an object's tombstones committed in the range [start, end] and returns a batch of data.

Since the returned batch must have accruate ts for each row, we need collect the data from appendable objects.

Targets:
 1. CNCreated entries where start <= CreatedAt <= end. These immutable source
    objects remain the unique scan owners after tombstone merges; scanning the
    TN-created copies as well would duplicate the same delete rows.
 2. Appendable entries whose catalog lifetime can overlap the range. All live
    appendable entries created before end remain candidates because their rows
    can commit out of object creation order.
*/
func TombstoneRangeScanByObject(
	ctx context.Context,
	tableEntry *catalog.TableEntry,
	objectID objectio.ObjectId,
	start, end types.TS,
	mp *mpool.MPool,
	vpool *vector.VectorPool,
) (bat *batch.BatchWithDeletes, err error) {
	tableEntry.WaitTombstoneObjectCommitted(end)
	snapshot := tableEntry.MakeTombstoneObjectSnapshot()
	// CreatedAt orders catalog publication, not the commit timestamps of rows
	// appended later. Concurrent flushes can populate multiple appendable
	// tombstone objects and commit them out of creation order, so an older
	// object can still contain deletes in [start, end]. Do not stop the scan
	// solely because an object's catalog lifetime precedes start.
	snapshot.VisitAllUnlocked(func(tombstone *catalog.ObjectEntry) bool {
		if tombstone.IsAppendable() && tombstone.IsCEntry() &&
			tombstone.HasDCounterpart() && tombstone.GetNextVersion().HasDropCommitted() {
			// The D counterpart owns the same persisted appendable data. A
			// non-appendable C entry is different: it is the immutable
			// CN-created source of a tombstone merge and remains the unique
			// range-scan owner after its drop commits.
			return true
		}

		if tombstone.IsAppendable() {
			if tombstone.CreatedAt.GT(&end) {
				// committing create object is excluded here
				return true
			}
			if tombstone.DeletedAt.Equal(&txnif.UncommitTS) {
				// Its C counterpart remains visible until the drop commits.
				return true
			}
			if tombstone.HasDropCommitted() {
				deleteAt := tombstone.GetDeleteAt()
				if tombstone.CreatedAt.GT(&end) || deleteAt.LT(&start) {
					return true
				}
			}
		} else {
			// Check only CN-created immutable source versions. Tombstone-merge
			// outputs copy these rows and are deliberately excluded below.
			if tombstone.HasDropIntent() {
				return true
			}
			// A CN-side publication rewrite retains CN provenance on its output.
			// Once the explicitly marked D counterpart commits within the scan
			// range, this C entry no longer owns the rows; its CN replacement (if
			// any) is the unique range-scan owner.
			if tombstone.IsCEntry() && tombstone.HasDCounterpart() {
				drop := tombstone.GetNextVersion()
				deleteAt := drop.GetDeleteAt()
				if drop.HasDropCommitted() && !deleteAt.GT(&end) &&
					drop.ObjectStats.GetCNDeleted() {
					return true
				}
			}
			if !tombstone.ObjectStats.GetCNCreated() {
				return true
			}
			if tombstone.CreatedAt.GT(&end) || tombstone.CreatedAt.LT(&start) {
				return true
			}
		}

		if tombstone.HasCommittedPersistedData() {
			zm := tombstone.SortKeyZoneMap()
			// A committed drop does not imply that an appendable object has
			// persisted stats. Empty appendable tombstones can be flushed without
			// producing an object file, leaving their rowid ZM uninitialized. An
			// unknown summary cannot prove the object does not contain this rowid;
			// let the object-data collector apply the normal MVCC and I/O rules.
			if zm.IsInited() && !zm.RowidPrefixEq(objectID[:]) {
				return true
			}
			// TODO: Bloomfilter
		}
		objectData := tombstone.GetObjectData()
		if objectData == nil {
			err = moerr.NewInternalErrorNoCtx("tombstone object data is unavailable")
			return false
		}
		err = objectData.CollectObjectTombstoneInRange(ctx, start, end, &objectID, &bat, mp, vpool)
		return err == nil
	})
	if err != nil {
		if bat != nil {
			bat.Close()
			bat = nil
		}
		return nil, err
	}
	return
}

func RangeScanInMemoryByObject(
	ctx context.Context,
	objEntry *catalog.ObjectEntry,
	batches map[uint32]*batch.BatchWithDeletes,
	start, end types.TS,
	mp *mpool.MPool,
) (err error) {
	err = objEntry.GetObjectData().ScanInMemory(ctx, batches, start, end, mp)
	return
}

// withoutCopy makes scans return the columns as they are in the file cache. The
// batch must not be changed, so it keeps the rows that the transaction
// cannot see, as deleted ones.
func withoutCopy(ctx context.Context) context.Context {
	return WithPreservePhysicalRows(withScanBorrow(ctx))
}

// ScanSysTable visits snapshot-visible rows one block at a time. The callback
// must copy anything it retains; the batch is released before the next block.
func ScanSysTable(ctx context.Context, entry *catalog.TableEntry, readTxn txnif.AsyncTxn, visit func(*batch.BatchWithDeletes, int) error) error {
	return ScanSysTableByKey(ctx, entry, readTxn, nil, "", nil, visit)
}

// ScanSysTableByKey is ScanSysTable for the rows with the given key in a column.
// For a column of strings the key is a prefix. It reads that column only, in the
// blocks that can have the key by their zone maps, and the other columns of the
// blocks that have it. If columns is not empty, it reads only these, and the
// other vectors that visit gets are nil.
func ScanSysTableByKey(
	ctx context.Context,
	entry *catalog.TableEntry,
	readTxn txnif.AsyncTxn,
	columns []string,
	column string,
	key []byte,
	visit func(*batch.BatchWithDeletes, int) error,
) error {
	if entry.ID > pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID {
		panic(fmt.Sprintf("unsupported sys table id %v", entry))
	}
	schema := entry.GetLastestSchema(false)
	it := entry.MakeDataVisibleObjectIt(readTxn)
	defer it.Release()
	colIdxes := make([]int, 0, len(schema.ColDefs))
	for _, col := range schema.ColDefs {
		if col.IsPhyAddr() || len(columns) > 0 && col.Name != column && !slices.Contains(columns, col.Name) {
			continue
		}
		colIdxes = append(colIdxes, col.Idx)
	}
	keyIdx := -1
	if len(key) > 0 {
		if keyIdx = schema.GetColIdx(column); keyIdx < 0 {
			return moerr.NewInternalErrorf(ctx, "system table %d has no column %s", entry.ID, column)
		}
	}
	scanCtx := withoutCopy(ctx)
	for it.Next() {
		obj := it.Item()
		var mayMatch func(block int) bool
		if keyIdx >= 0 {
			var err error
			if mayMatch, err = blocksByKey(ctx, obj, schema.ColDefs[keyIdx], key); err != nil {
				return err
			}
		}
		for blkOffset := range obj.BlockCnt() {
			if err := ctx.Err(); err != nil {
				return context.Cause(ctx)
			}
			if keyIdx >= 0 && !mayMatch(blkOffset) {
				continue
			}
			// The ID is on the heap, so not for the blocks that are skipped.
			blkid := objectio.NewBlockidWithObjectID(obj.ID(), uint16(blkOffset))
			from, to := 0, math.MaxInt
			if keyIdx >= 0 {
				// Read the other columns only if the key is there.
				sorted := schema.ColDefs[keyIdx].IsSortKey() && obj.IsSorted()
				var err error
				var found bool
				if from, to, found = inMemoryRowsWithKey(obj, readTxn, schema.ColDefs[keyIdx], key); !found {
					if from, to, err = rowsWithKey(scanCtx, entry, readTxn, schema, keyIdx, &blkid, key, sorted); err != nil {
						return err
					}
				}
				if from == to {
					continue
				}
			}
			var bat *batch.BatchWithDeletes
			err := HybridScanByBlock(scanCtx, entry, readTxn, &bat, schema, colIdxes, &blkid, engine.CheckpointAllocator)
			if err != nil {
				if bat != nil {
					bat.Close()
				}
				return err
			}
			if bat == nil {
				continue
			}
			err = func() error {
				defer bat.Close()
				// The columns stay at their positions in the schema.
				rows := bat
				if len(columns) > 0 {
					rows = &batch.BatchWithDeletes{Deletes: bat.Deletes}
					rows.Vecs = make([]*vector.Vector, len(schema.ColDefs))
					for i, idx := range colIdxes {
						rows.Vecs[idx] = bat.Vecs[i]
					}
					rows.SetRowCount(bat.Length())
				}
				for row := from; row < min(to, bat.Length()); row++ {
					if row%1024 == 0 {
						if err := ctx.Err(); err != nil {
							return context.Cause(ctx)
						}
					}
					if bat.IsDeleted(row) || keyIdx >= 0 && !bytes.HasPrefix(rows.Vecs[keyIdx].GetRawBytesAt(row), key) {
						continue
					}
					if err := visit(rows, row); err != nil {
						return err
					}
				}
				return nil
			}()
			if err != nil {
				return err
			}
		}
	}
	return context.Cause(ctx)
}

// ScanSysTableColumn visits the values of one column in all visible rows, one
// block at a time. The callback must copy anything it retains.
func ScanSysTableColumn(
	ctx context.Context,
	entry *catalog.TableEntry,
	readTxn txnif.AsyncTxn,
	column string,
	visit func(values *vector.Vector, row int) error,
) error {
	schema := entry.GetLastestSchema(false)
	idx := schema.GetColIdx(column)
	if idx < 0 {
		return moerr.NewInternalErrorf(ctx, "system table %d has no column %s", entry.ID, column)
	}
	scanBlock := func(id *objectio.Blockid) error {
		var bat *batch.BatchWithDeletes
		defer func() {
			if bat != nil {
				bat.Close()
			}
		}()
		if err := HybridScanByBlock(withoutCopy(ctx), entry, readTxn, &bat, schema, []int{idx}, id, engine.CheckpointAllocator); err != nil || bat == nil {
			return err
		}
		for row := range bat.Length() {
			if bat.IsDeleted(row) {
				continue
			}
			if err := visit(bat.Vecs[0], row); err != nil {
				return err
			}
		}
		return nil
	}
	it := entry.MakeDataVisibleObjectIt(readTxn)
	defer it.Release()
	for it.Next() {
		obj := it.Item()
		for block := range obj.BlockCnt() {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			id := objectio.NewBlockidWithObjectID(obj.ID(), uint16(block))
			if err := scanBlock(&id); err != nil {
				return err
			}
		}
	}
	return context.Cause(ctx)
}

// blocksByKey tells which blocks of an object can have the key in a column.
func blocksByKey(ctx context.Context, obj *catalog.ObjectEntry, col *catalog.ColDef, key []byte) (func(block int) bool, error) {
	mayHave := func(zm index.ZM) bool {
		if !zm.IsInited() {
			return true
		}
		if col.Type.IsVarlen() {
			return zm.PrefixEq(key)
		}
		return zm.ContainsKey(key)
	}
	if !obj.HasCommittedPersistedData() {
		return func(int) bool { return true }, nil
	}
	if col.IsSortKey() && !mayHave(obj.SortKeyZoneMap()) {
		return func(int) bool { return false }, nil
	}
	location := obj.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &location, false, obj.GetObjectData().GetFs())
	if err != nil {
		return nil, err
	}
	data := meta.MustDataMeta()
	return func(block int) bool {
		return mayHave(data.GetBlockMeta(uint32(block)).MustGetColumn(col.SeqNum).ZoneMap())
	}, nil
}

// inMemoryRowsWithKey is rowsWithKey for objects in memory that have an index on
// the column. It returns false for others.
func inMemoryRowsWithKey(obj *catalog.ObjectEntry, txn txnif.TxnReader, col *catalog.ColDef, key []byte) (from, to int, ok bool) {
	object, ok := obj.GetObjectData().(*aobject)
	if !ok {
		return 0, 0, false
	}
	node := object.PinNode()
	defer node.Unref()
	if node.IsPersisted() {
		return 0, 0, false
	}
	return node.MustMNode().rowsWithKey(txn, col, key)
}

// rowsWithKey returns a range that has all rows of the block with the key. It is
// empty if no row that is visible has the key. In a block that is sorted by the
// column, all rows of the range have the key.
func rowsWithKey(
	ctx context.Context,
	entry *catalog.TableEntry,
	readTxn txnif.AsyncTxn,
	schema *catalog.Schema,
	keyIdx int,
	blkID *objectio.Blockid,
	key []byte,
	sorted bool,
) (from, to int, err error) {
	var bat *batch.BatchWithDeletes
	if err = HybridScanByBlock(ctx, entry, readTxn, &bat, schema, []int{keyIdx}, blkID, engine.CheckpointAllocator); err != nil || bat == nil {
		return 0, 0, err
	}
	defer bat.Close()
	keys := bat.Vecs[0]
	to = bat.Length()
	var notLess func(row int) bool
	if sorted && keys.GetType().IsVarlen() {
		notLess = func(row int) bool { return bytes.Compare(keys.GetRawBytesAt(row), key) >= 0 }
	} else if sorted && keys.GetType().Oid == types.T_uint64 {
		id := types.DecodeUint64(key)
		notLess = func(row int) bool { return types.DecodeUint64(keys.GetRawBytesAt(row)) >= id }
	}
	if notLess != nil {
		from = sort.Search(to, notLess)
		to = from + sort.Search(to-from, func(i int) bool { return !bytes.HasPrefix(keys.GetRawBytesAt(from+i), key) })
	}
	hasKey := func(row int) bool {
		return !bat.IsDeleted(row) && bytes.HasPrefix(keys.GetRawBytesAt(row), key)
	}
	for from < to && !hasKey(from) {
		from++
	}
	for from < to && !hasKey(to-1) {
		to--
	}
	return from, to, nil
}

func ReadMergeSettingsBatch(ctx context.Context, entry *catalog.TableEntry, readTxn txnif.AsyncTxn) *batch.BatchWithDeletes {
	schema := entry.GetLastestSchema(false)
	it := entry.MakeDataVisibleObjectIt(readTxn)
	defer it.Release()
	colIdxes := make([]int, 0, len(schema.ColDefs))
	for _, col := range schema.ColDefs {
		if col.IsPhyAddr() {
			continue
		}
		colIdxes = append(colIdxes, col.Idx)
	}
	var bat *batch.BatchWithDeletes
	prevLen := 0
	for it.Next() {
		obj := it.Item()
		for blkOffset := range obj.BlockCnt() {
			blkid := objectio.NewBlockidWithObjectID(obj.ID(), uint16(blkOffset))
			err := HybridScanByBlock(ctx, entry, readTxn, &bat, schema, colIdxes, &blkid, engine.MergeAllocator)
			if err != nil || bat == nil || bat.Length() == prevLen {
				logutil.Error("ReadMergeSettingsBatch",
					zap.String("event", "read settings empty"),
					zap.String("obj", obj.ID().String()),
					zap.Int("blkOffset", blkOffset),
					zap.Error(err),
				)
			}
		}
	}
	if bat != nil {
		bat.Compact()
	}
	return bat
}

// SysTableColumnMax returns the maximum of an unsigned column in the objects of a
// system table, also of deleted rows. It reads no rows, so all of them must be in
// persisted objects.
func SysTableColumnMax(ctx context.Context, entry *catalog.TableEntry, readTxn txnif.AsyncTxn, column string) (value uint64, err error) {
	schema := entry.GetLastestSchema(false)
	idx := schema.GetColIdx(column)
	if idx < 0 {
		return 0, moerr.NewInternalErrorf(ctx, "system table %d has no column %s", entry.ID, column)
	}
	it := entry.MakeDataVisibleObjectIt(readTxn)
	defer it.Release()
	var lock sync.Mutex
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(16)
	for it.Next() {
		obj := it.Item()
		group.Go(func() error {
			location := obj.ObjectLocation()
			meta, err := objectio.FastLoadObjectMeta(groupCtx, &location, false, obj.GetObjectData().GetFs())
			if err != nil {
				return err
			}
			zm := meta.MustDataMeta().MustGetColumn(schema.ColDefs[idx].SeqNum).ZoneMap()
			if !zm.IsInited() || zm.GetType() != types.T_uint64 {
				return moerr.NewInternalErrorf(ctx, "object %s has no range of column %s", obj.ID().String(), column)
			}
			lock.Lock()
			defer lock.Unlock()
			value = max(value, types.DecodeUint64(zm.GetMaxBuf()))
			return nil
		})
	}
	err = group.Wait()
	return value, err
}
