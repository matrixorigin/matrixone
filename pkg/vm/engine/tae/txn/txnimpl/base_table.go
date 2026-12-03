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

	"github.com/prometheus/client_golang/prometheus"

	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

var (
	ErrDuplicateNode = moerr.NewInternalErrorNoCtx("tae: duplicate node")
)

type baseTable struct {
	txnTable    *txnTable
	schema      *catalog.Schema
	isTombstone bool

	// dedupTS covers completed incremental checks for this stream only.
	dedupTS types.TS

	tableSpace *tableSpace
}

// duplicatedRowIDs keeps candidates from appendable and non-appendable
// objects separate. A merge output can be found before the replacement row in
// an appendable object, but its row may be removed by a transferred tombstone.
// Keeping both candidates until tombstone filtering is complete lets the
// caller fall back to the live replacement row instead of treating the key as
// absent.
type duplicatedRowIDs struct {
	appendable         *vector.Vector
	nonAppendable      *vector.Vector
	appendableByKey    [][]int
	nonAppendableByKey [][]int
}

func newDuplicatedRowIDs(
	pool *vector.VectorPool,
	length int,
) (*duplicatedRowIDs, error) {
	rowIDs := &duplicatedRowIDs{
		appendable:         pool.GetVector(&objectio.RowidType),
		nonAppendable:      pool.GetVector(&objectio.RowidType),
		appendableByKey:    make([][]int, length),
		nonAppendableByKey: make([][]int, length),
	}
	return rowIDs, nil
}

func (r *duplicatedRowIDs) Close() {
	if r == nil {
		return
	}
	if r.appendable != nil {
		vector.ReleaseVector(r.appendable)
		r.appendable = nil
	}
	if r.nonAppendable != nil {
		vector.ReleaseVector(r.nonAppendable)
		r.nonAppendable = nil
	}
}

func (r *duplicatedRowIDs) add(appendable bool, key int, rowID types.Rowid) error {
	var (
		rows *vector.Vector
		keys *[][]int
	)
	if appendable {
		rows = r.appendable
		keys = &r.appendableByKey
	} else {
		rows = r.nonAppendable
		keys = &r.nonAppendableByKey
	}
	idx := rows.Length()
	if err := vector.AppendFixed(rows, rowID, false, rows.MPool()); err != nil {
		return err
	}
	(*keys)[key] = append((*keys)[key], idx)
	return nil
}

func (r *duplicatedRowIDs) HasCandidate() bool {
	for i := range r.appendableByKey {
		for _, idx := range r.appendableByKey[i] {
			if !r.appendable.IsNull(uint64(idx)) {
				return true
			}
		}
		for _, idx := range r.nonAppendableByKey[i] {
			if !r.nonAppendable.IsNull(uint64(idx)) {
				return true
			}
		}
	}
	return false
}

func (r *duplicatedRowIDs) firstLive(
	rows *vector.Vector,
	indexes []int,
) (types.Rowid, bool) {
	for _, idx := range indexes {
		if !rows.IsNull(uint64(idx)) {
			return vector.GetFixedAtNoTypeCheck[types.Rowid](rows, idx), true
		}
	}
	return types.EmptyRowid, false
}

// Merge chooses an effective row only after all object candidates have been
// checked against tombstones. Appendable rows are preferred because they are
// the replacement rows created after a merge source was written. Multiple
// candidates from the same object class are retained until that filtering is
// complete; the first surviving candidate preserves the existing object-list
// traversal order.
func (r *duplicatedRowIDs) Merge(pool *vector.VectorPool) (*vector.Vector, error) {
	rowIDs := pool.GetVector(&objectio.RowidType)
	for i := range r.appendableByKey {
		rowID, ok := r.firstLive(r.appendable, r.appendableByKey[i])
		if !ok {
			rowID, ok = r.firstLive(r.nonAppendable, r.nonAppendableByKey[i])
		}
		if err := vector.AppendFixed(rowIDs, rowID, !ok, rowIDs.MPool()); err != nil {
			vector.ReleaseVector(rowIDs)
			return nil, err
		}
	}
	return rowIDs, nil
}

func newBaseTable(schema *catalog.Schema, isTombstone bool, txnTable *txnTable) *baseTable {
	return &baseTable{
		schema:      schema,
		txnTable:    txnTable,
		isTombstone: isTombstone,
	}
}
func (tbl *baseTable) collectCmd(cmdMgr *commandManager) (err error) {
	if tbl.tableSpace != nil {
		err = tbl.tableSpace.CollectCmd(cmdMgr)
	}
	return
}
func (tbl *baseTable) Close() error {
	if tbl.tableSpace != nil {
		err := tbl.tableSpace.Close()
		if err != nil {
			return err
		}
		tbl.tableSpace = nil
	}
	return nil
}
func (tbl *baseTable) DedupWorkSpace(key *vector.Vector) (err error) {
	if tbl.tableSpace != nil {
		if err = tbl.tableSpace.BatchDedup(key); err != nil {
			return
		}
	}
	return
}
func (tbl *baseTable) approxSize() int {
	if tbl == nil || tbl.tableSpace == nil || tbl.tableSpace.node == nil {
		return 0
	}
	return tbl.tableSpace.node.data.ApproxSize()
}
func (tbl *baseTable) BatchDedupLocal(bat *batch.BatchWithDeletes) error {
	if tbl.tableSpace == nil || !tbl.schema.HasPK() {
		return nil
	}
	return tbl.DedupWorkSpace(bat.Vecs[tbl.schema.GetPrimaryKey().Idx])
}

func (tbl *baseTable) validateDataObjectLayout(
	ctx context.Context, stats objectio.ObjectStats, published *catalog.Schema,
) error {
	if stats.BlkCnt() == 0 || stats.BlkCnt() > uint32(^uint16(0)) || stats.Rows() == 0 {
		return moerr.NewInvalidInputNoCtx("invalid data object statistics")
	}
	location := stats.BlockLocation(0, tbl.schema.Extra.BlockMaxRows)
	metadata, err := objectio.FastLoadObjectMeta(ctx, &location, false, tbl.txnTable.store.rt.Fs)
	if err != nil {
		return err
	}
	blocks, ok := metadata.CheckedDataBlocks(uint16(stats.BlkCnt()))
	if !ok {
		return moerr.NewInvalidInputNoCtx("invalid data object block metadata")
	}

	historical, err := checkDataObjectLayout(tbl.schema, blocks, stats.Rows())
	if err != nil {
		return err
	}
	if historical {
		if err := tbl.validateCloneObject(ctx, stats); err != nil {
			return err
		}
	}
	return validateBoundWriteLayout(tbl.schema, published)
}

func checkDataObjectLayout(schema *catalog.Schema, blocks []objectio.BlockObject, expectedRows uint32) (bool, error) {
	maxSeq := blocks[0].GetMaxSeqnum()
	historical := maxSeq < schema.MaxSeqnum()
	spec := schema.ColumnReadSpec()
	var rows uint64
	for _, block := range blocks {
		if block.GetMaxSeqnum() != maxSeq ||
			block.GetColumnCount() != blocks[0].GetColumnCount() ||
			block.GetMetaColumnCount() != blocks[0].GetMetaColumnCount() ||
			maxSeq >= block.GetMetaColumnCount() || maxSeq > schema.MaxSeqnum() {
			return false, moerr.NewInvalidInputNoCtx("inconsistent data object block layout")
		}
		rows += uint64(block.GetRows())
		for _, col := range schema.ColDefs {
			if col.IsPhyAddr() {
				continue
			}
			if col.SeqNum <= maxSeq && block.ColumnMeta(col.SeqNum).DataType() == uint8(col.Type.Oid) {
				continue
			}
			if !historical || spec == nil || spec.Classify(col.SeqNum, maxSeq, false) != objectio.ColVirtualDefault {
				return false, moerr.NewInvalidInputNoCtxf("invalid data object column sequence %d", col.SeqNum)
			}
		}
	}
	if rows != uint64(expectedRows) {
		return false, moerr.NewInvalidInputNoCtx("data object block rows do not match its statistics")
	}
	return historical, nil
}

func (tbl *baseTable) validateCloneObject(ctx context.Context, stats objectio.ObjectStats) error {
	invalidSource := moerr.NewInvalidInputNoCtx("historical data object is missing source snapshot proof")
	source := api.GetCloneSource(ctx)
	if source == nil || tbl.txnTable.createEntry == nil {
		return invalidSource
	}
	store := tbl.txnTable.store
	snapshot := types.TimestampToTS(source.Snapshot)
	start := store.txn.GetStartTS()
	if snapshot.GT(&start) {
		return invalidSource
	}
	db, err := store.catalog.GetDatabaseByID(source.DatabaseID)
	if err != nil {
		return invalidSource
	}
	relation, err := db.GetTableEntryByID(source.TableID)
	if err != nil || relation == tbl.txnTable.entry {
		return invalidSource
	}
	schema := relation.GetCommittedSchemaAt(snapshot)
	if schema == nil || schema.ColumnReadSpec() == nil || !sameAppendColumnLayout(tbl.schema, schema) {
		return invalidSource
	}
	for i, col := range schema.ColDefs {
		if col.Name != tbl.schema.ColDefs[i].Name {
			return invalidSource
		}
	}
	name := stats.ObjectName()
	object, err := relation.GetObjectByID(name.ObjectId(), false)
	if err != nil || object.IsAppendable() || !object.CreateNode.IsCommitted() || !object.VisibleByTS(snapshot) {
		return invalidSource
	}
	if deleted := object.GetDeleteAt(); !deleted.IsEmpty() && deleted.LE(&snapshot) {
		return invalidSource
	}
	actual := object.GetObjectStats()
	if !bytes.Equal(actual.ObjectName(), name) || !bytes.Equal(actual.Extent(), stats.Extent()) {
		return invalidSource
	}
	return nil
}

func (tbl *baseTable) addObjsWithMetaLoc(ctx context.Context, stats objectio.ObjectStats) (err error) {
	var pkVecs []*vector.Vector
	var closeFuncs []func()
	defer func() {
		for _, v := range pkVecs {
			vector.ReleaseVector(v)
		}
		for _, f := range closeFuncs {
			f()
		}
	}()
	if !tbl.isTombstone {
		published := tbl.txnTable.entry.GetLastestSchema(false)
		if usesEvolvedLayout(tbl.schema, published) {
			if err := tbl.validateDataObjectLayout(ctx, stats, published); err != nil {
				return err
			}
		}
	}
	if tbl.tableSpace != nil && tbl.tableSpace.isStatsExisted(stats) {
		return nil
	}
	metaLocs := make([]objectio.Location, 0)
	blkCount := stats.BlkCnt()
	totalRow := stats.Rows()
	blkMaxRows := tbl.schema.Extra.BlockMaxRows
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
	schema := tbl.schema
	if schema.HasPK() && !tbl.schema.IsSecondaryIndexTable() {
		dedupType := tbl.txnTable.store.txn.GetDedupType()
		if !dedupType.SkipSourcePersisted() {
			for _, loc := range metaLocs {
				var vectors []*vector.Vector
				var closeFunc func()
				vectors, closeFunc, err = ioutil.LoadColumns2(
					ctx,
					[]uint16{schema.GetSingleSortKey().SeqNum},
					nil,
					tbl.txnTable.store.rt.Fs,
					loc,
					fileservice.Policy(0),
					false,
					nil,
				)
				if err != nil {
					return err
				}
				closeFuncs = append(closeFuncs, closeFunc)
				pkVecs = append(pkVecs, vectors[0])
				err = tbl.txnTable.dedup(ctx, vectors[0], tbl.isTombstone)
				if err != nil {
					return
				}
			}
		}
	}
	if tbl.tableSpace == nil {
		tbl.tableSpace = newTableSpace(tbl.txnTable, tbl.isTombstone)
	}
	return tbl.tableSpace.AddDataFiles(pkVecs, stats)
}
func (tbl *baseTable) getRowsByPK(ctx context.Context, pks *vector.Vector) (rowIDs *duplicatedRowIDs, err error) {
	var it *catalog.VisibleCommittedObjectIt
	if tbl.isTombstone {
		it = tbl.txnTable.entry.MakeTombstoneVisibleObjectIt(tbl.txnTable.store.txn)
	} else {
		it = tbl.txnTable.entry.MakeDataVisibleObjectIt(tbl.txnTable.store.txn)
	}
	defer it.Release()
	rowIDs, err = newDuplicatedRowIDs(
		tbl.txnTable.store.rt.VectorPool.Small,
		pks.Length(),
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		// GetByFilter intentionally continues with the candidates returned before
		// a WW conflict so it can still resolve the visible row after waiting.
		if err != nil && !moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
			rowIDs.Close()
			rowIDs = nil
		}
	}()
	pkType := pks.GetType()
	keysZM := index.NewZM(pkType.Oid, pkType.Scale)
	if err = index.BatchUpdateZM(keysZM, pks); err != nil {
		return
	}
	for it.Next() {
		obj := it.Item()
		if isEmptyDroppedAppendableObject(obj) {
			continue
		}
		objData := obj.GetObjectData()
		if objData == nil {
			continue
		}
		if obj.HasCommittedPersistedData() {
			var skip bool
			if skip, err = quickSkipThisObject(ctx, keysZM, obj); err != nil {
				return
			} else if skip {
				continue
			}
		}
		objectRowIDs := tbl.txnTable.store.rt.VectorPool.Small.GetVector(&objectio.RowidType)
		err = vector.AppendMultiFixed[types.Rowid](
			objectRowIDs,
			types.EmptyRowid,
			true,
			pks.Length(),
			objectRowIDs.MPool(),
		)
		if err == nil {
			err = obj.GetObjectData().GetDuplicatedRows(
				ctx,
				tbl.txnTable.store.txn,
				pks,
				nil,
				types.TS{}, types.MaxTs(),
				objectRowIDs,
				objectRowIDs.MPool(),
			)
		}
		if err == nil || moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
			for i := 0; i < pks.Length(); i++ {
				if !objectRowIDs.IsNull(uint64(i)) {
					if addErr := rowIDs.add(
						obj.IsAppendable(),
						i,
						vector.GetFixedAtNoTypeCheck[types.Rowid](objectRowIDs, i),
					); addErr != nil {
						vector.ReleaseVector(objectRowIDs)
						err = addErr
						return
					}
				}
			}
		}
		vector.ReleaseVector(objectRowIDs)
		if err != nil {
			logutil.Infof("getRowsByPK failed GetDuplicate: %v, obj %v", err, obj.ID().String())
			return
		}
	}
	return
}

/*
similar to findDeletes
*/
func foreachIncrementalObject(
	snapshot catalog.ObjectListSnapshot,
	from, to types.TS,
	fn func(*catalog.ObjectEntry) error,
) error {
	return foreachIncrementalObjectInPhase(snapshot, false, from, to, dedupMetricOther, fn)
}

func incrementalObjectGroupName(group catalog.ObjectListGroup) string {
	switch group {
	case catalog.ObjectListGroupAppendableCreate:
		return "appendable_create"
	case catalog.ObjectListGroupAppendableCreateWithDrop:
		return "appendable_create_with_drop"
	case catalog.ObjectListGroupAppendableDrop:
		return "appendable_drop"
	case catalog.ObjectListGroupNonAppendableCreate:
		return "non_appendable_create"
	case catalog.ObjectListGroupNonAppendableCreateWithDrop:
		return "non_appendable_create_with_drop"
	case catalog.ObjectListGroupNonAppendableDrop:
		return "non_appendable_drop"
	default:
		return "unknown"
	}
}

// Handles and labels are bounded at initialization; no Prometheus label lookup
// or time.Now call is performed for each visited object.
type incrementalObjectMetrics struct {
	visited, operation, maxCommitSkipped          prometheus.Counter
	bookmarkValid, bookmarkInvalid, prefixSkipped prometheus.Counter
}

var incrementalScanMetrics = func() (handles [5][2][catalog.ObjectListGroupNonAppendableDrop + 1]incrementalObjectMetrics) {
	for phaseIndex, phase := range [...]string{dedupMetricFreeze, dedupMetricPrePrepare, dedupMetricAppend, dedupMetricLookup, dedupMetricOther} {
		for kindIndex, kind := range [...]string{"data", "tombstone"} {
			for groupIndex := range handles[phaseIndex][kindIndex] {
				group := catalog.ObjectListGroup(groupIndex)
				name := incrementalObjectGroupName(group)
				h := &handles[phaseIndex][kindIndex][groupIndex]
				h.visited = v2.TxnTNPrePrepareObjectScanCounter.WithLabelValues(phase, kind, name, "visited")
				h.operation = v2.TxnTNPrePrepareObjectScanCounter.WithLabelValues(phase, kind, name, "operation")
				h.maxCommitSkipped = v2.TxnTNPrePrepareObjectScanCounter.WithLabelValues(phase, kind, name, "max_commit_skipped")
				h.bookmarkValid = v2.TxnTNPrePrepareObjectBookmarkCounter.WithLabelValues(phase, kind, name, "valid")
				h.bookmarkInvalid = v2.TxnTNPrePrepareObjectBookmarkCounter.WithLabelValues(phase, kind, name, "invalid")
				h.prefixSkipped = v2.TxnTNPrePrepareObjectBookmarkCounter.WithLabelValues(phase, kind, name, "prefix_skipped")
			}
		}
	}
	return
}()

func objectScanMetrics(phase string, tombstone bool, group catalog.ObjectListGroup) *incrementalObjectMetrics {
	phaseIndex := 4
	switch phase {
	case dedupMetricFreeze:
		phaseIndex = 0
	case dedupMetricPrePrepare:
		phaseIndex = 1
	case dedupMetricAppend:
		phaseIndex = 2
	case dedupMetricLookup:
		phaseIndex = 3
	}
	kindIndex := 0
	if tombstone {
		kindIndex = 1
	}
	return &incrementalScanMetrics[phaseIndex][kindIndex][group]
}

// A drop entry represents the old physical object.  If the drop belongs to
// the reader transaction itself, that old object is no longer a competing
// source for incremental dedup; the transaction may be publishing its
// replacement object in the same commit.  Scanning the D-entry would make the
// transaction conflict with its own rewrite.
func skipOwnDroppedObject(obj *catalog.ObjectEntry, txn txnif.TxnReader) bool {
	return obj.IsDEntry() && obj.DeleteNode.IsSameTxn(txn)
}

func foreachIncrementalObjectInPhase(
	snapshot catalog.ObjectListSnapshot,
	isTombstone bool,
	from, to types.TS,
	metricPhase string,
	fn func(*catalog.ObjectEntry) error,
) (err error) {
	shouldSkipAObject := func(obj *catalog.ObjectEntry) bool {
		if !obj.IsAppendable() {
			return false
		}
		objData := obj.GetObjectData()
		maxCommitter, ok := objData.(interface {
			GetAppendMaxCommitTS() (types.TS, bool)
		})
		if !ok {
			// An appendable catalog entry should normally be backed by an
			// aobject. Keep the conservative behavior if it is not.
			return false
		}
		maxCommit, finalized := maxCommitter.GetAppendMaxCommitTS()
		if !finalized {
			// Unsealed append history has no safe upper bound. It must not be
			// skipped, even when the currently visible rows look old.
			return false
		}
		if maxCommit.LT(&from) {
			return true
		}
		return false
	}
	visitCreateGroup := func(group catalog.ObjectListGroup, appendable bool) error {
		// An appendable object created before from can still contain an append
		// prepared in [from, to]. Do not use the lower CreatedAt bound to
		// truncate an appendable create group. The upper bound is safe because
		// the group's tree is ordered by CreatedAt.
		metrics := objectScanMetrics(metricPhase, isTombstone, group)
		var visited, operations, maxSkipped uint64
		defer func() {
			metrics.visited.Add(float64(visited))
			metrics.operation.Add(float64(operations))
			metrics.maxCommitSkipped.Add(float64(maxSkipped))
		}()
		var err error
		visitEntry := func(obj *catalog.ObjectEntry) bool {
			visited++
			createdAfterTo := obj.CreatedAt.GT(&to)
			if createdAfterTo {
				return false
			}
			// A non-appendable object's rows have no later AppendNodes. An
			// older creation cannot introduce a duplicate in [from, to], even
			// if a bookmark starts before the timestamp seek boundary.
			if !appendable && obj.CreatedAt.LT(&from) {
				return true
			}
			if shouldSkipAObject(obj) {
				maxSkipped++
				return true
			}
			// A create-only group contains serving C entries without a D
			// counterpart. With CreatedAt <= to established above,
			// VisibleByTS(to) cannot reject the entry.
			operations++
			err = fn(obj)
			return err == nil
		}
		var bookmarkStart *catalog.ObjectEntry
		var bookmarkValid bool
		var bookmarkSkipped int
		if appendable && from != txnif.UncommitTS {
			bookmarkStart, bookmarkValid, bookmarkSkipped = snapshot.CommitBookmarkStartWithCount(group, from)
			if bookmarkValid {
				metrics.bookmarkValid.Inc()
			} else {
				metrics.bookmarkInvalid.Inc()
			}
			metrics.prefixSkipped.Add(float64(bookmarkSkipped))
		}
		if bookmarkValid {
			// The prefix bookmark proves that every entry before bookmarkStart
			// has maxCommitTS < from. This is the only path that can avoid
			// rechecking those objects one by one.
			if bookmarkStart != nil {
				snapshot.ScanGroupFrom(group, bookmarkStart, visitEntry)
			}
		} else if appendable {
			snapshot.ScanGroup(group, visitEntry)
		} else {
			snapshot.AscendGroup(group, from, visitEntry)
		}
		return err
	}
	if err := visitCreateGroup(catalog.ObjectListGroupAppendableCreate, true); err != nil {
		return err
	}
	visitDropGroup := func(group catalog.ObjectListGroup) error {
		metrics := objectScanMetrics(metricPhase, isTombstone, group)
		var visited, operations, maxSkipped uint64
		defer func() {
			metrics.visited.Add(float64(visited))
			metrics.operation.Add(float64(operations))
			metrics.maxCommitSkipped.Add(float64(maxSkipped))
		}()
		var err error
		visitEntry := func(obj *catalog.ObjectEntry) bool {
			visited++
			deletedAfterFrom := obj.DeletedAt.GT(&from)
			// Ascend is inclusive. Drop processing starts strictly after from.
			if !deletedAfterFrom {
				return true
			}
			createdAfterTo := obj.CreatedAt.GT(&to)
			if createdAfterTo {
				return true
			}
			// Dropping an old non-appendable object does not make its old rows
			// new competitors. The replacement's C entry is checked separately.
			if !obj.IsAppendable() && obj.CreatedAt.LT(&from) {
				return true
			}
			visible := obj.VisibleByTS(to)
			if !visible {
				return true
			}
			if shouldSkipAObject(obj) {
				maxSkipped++
				return true
			}
			operations++
			err = fn(obj)
			return err == nil
		}
		var bookmarkStart *catalog.ObjectEntry
		var bookmarkValid bool
		if group == catalog.ObjectListGroupAppendableDrop && from != txnif.UncommitTS {
			var skipped int
			bookmarkStart, bookmarkValid, skipped = snapshot.CommitBookmarkStartWithCount(group, from)
			if bookmarkValid {
				metrics.bookmarkValid.Inc()
			} else {
				metrics.bookmarkInvalid.Inc()
			}
			metrics.prefixSkipped.Add(float64(skipped))
		}
		if bookmarkValid {
			if bookmarkStart != nil {
				snapshot.ScanGroupFrom(group, bookmarkStart, visitEntry)
			}
		} else {
			snapshot.AscendGroup(group, from, visitEntry)
		}
		return err
	}
	if err := visitDropGroup(catalog.ObjectListGroupAppendableDrop); err != nil {
		return err
	}

	if err := visitCreateGroup(catalog.ObjectListGroupNonAppendableCreate, false); err != nil {
		return err
	}
	err = visitDropGroup(catalog.ObjectListGroupNonAppendableDrop)
	return err
}

// incrementalGetRowsByPK checks the inclusive logical interval [from, to].
// Callers that hold an exclusive dedup watermark must pass watermark.Next().
func (tbl *baseTable) incrementalGetRowsByPK(ctx context.Context, pks *vector.Vector, from, to types.TS, metricPhase string) (rowIDs *vector.Vector, err error) {
	var snapshot catalog.ObjectListSnapshot
	if tbl.isTombstone {
		tbl.txnTable.entry.WaitTombstoneObjectCommitted(to)
		snapshot = tbl.txnTable.entry.MakeTombstoneObjectSnapshot()
	} else {
		tbl.txnTable.entry.WaitDataObjectCommitted(to)
		snapshot = tbl.txnTable.entry.MakeDataObjectSnapshot()
	}
	rowIDs = tbl.txnTable.store.rt.VectorPool.Small.GetVector(&objectio.RowidType)
	defer func() {
		// Ownership transfers to the caller only on success. In particular,
		// lazy commit-TS reads add cancellable I/O errors after allocation.
		if err != nil {
			vector.ReleaseVector(rowIDs)
			rowIDs = nil
		}
	}()
	vector.AppendMultiFixed[types.Rowid](
		rowIDs,
		types.EmptyRowid,
		true,
		pks.Length(),
		rowIDs.MPool(),
	)
	err = foreachIncrementalObjectInPhase(snapshot, tbl.isTombstone, from, to, metricPhase, func(obj *catalog.ObjectEntry) error {
		if isEmptyDroppedAppendableObject(obj) {
			return nil
		}
		objData := obj.GetObjectData()
		if skipOwnDroppedObject(obj, tbl.txnTable.store.txn) {
			return nil
		}
		err := objData.GetDuplicatedRows(
			ctx,
			tbl.txnTable.store.txn,
			pks,
			nil,
			from, to,
			rowIDs,
			rowIDs.MPool(),
		)
		return err
	})
	if err != nil {
		return
	}
	return
}

func isEmptyDroppedAppendableObject(obj *catalog.ObjectEntry) bool {
	stats := obj.GetObjectStats()
	if !obj.IsAppendable() || stats.Rows() != 0 || stats.BlkCnt() != 0 {
		return false
	}
	dropCommitted := obj.HasDropCommitted()
	if !dropCommitted && obj.IsCEntry() && obj.HasDCounterpart() {
		dropCommitted = obj.GetNextVersion().HasDropCommitted()
	}
	if !dropCommitted {
		return false
	}
	objData := obj.GetObjectData()
	if objData == nil {
		return false
	}
	rows, err := objData.Rows()
	if err != nil || rows != 0 {
		return false
	}
	return true
}

func (tbl *baseTable) CleanUp() {
	if tbl.tableSpace != nil {
		tbl.tableSpace.CloseAppends()
	}
}

func (tbl *baseTable) PrePrepare(ctx context.Context) error {
	if tbl.tableSpace != nil {
		return tbl.tableSpace.PrepareApply(ctx)
	}
	return nil
}

func quickSkipThisObject(
	ctx context.Context,
	keysZM index.ZM,
	meta *catalog.ObjectEntry,
) (ok bool, err error) {
	ok = !meta.SortKeyZoneMap().FastIntersect(keysZM)
	return
}
