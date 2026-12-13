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

package disttae

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"slices"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

type visibleStateSnapshotScan struct {
	attrs        []string
	types        []types.Type
	compareIdxes []int
	pkIdx        int
	rowIDIdx     int
	readers      []engine.Reader
	readerIdx    int
	blockFilter  *plan2.Expr
	sharedRows   map[objectio.Blockid]*bitmap.Bitmap
}

type visibleStateRow struct {
	pk    []byte
	rowID []byte
	row   []byte
}

type visibleStateAfterRow struct {
	spooled     []byte
	source      *batch.Batch
	row         int
	key         []byte
	beforeRowID []byte
	foundBefore bool
	changed     bool
}

const (
	visibleStateAfterWindowBytes = 64 * mpool.MB
	visibleStateSpoolMinRows     = 8 * objectio.BlockMaxRows
	// Estimate per-row descriptors and hash probes during staging, selection or comparison.
	visibleStateProbeBytes = 512
)

// VisibleStateChangesHandle reconstructs the net effect of [start, end] from
// the visible row sets at start.Prev() and end. Each boundary is read with its
// own historical schema; only columns with the same physical sequence number
// and type participate in update comparison.
type VisibleStateChangesHandle struct {
	tbl          *txnTable
	start        types.TS
	end          types.TS
	skipDeletes  bool
	coarseMaxRow uint32
	mp           *mpool.MPool
	retainRowID  bool

	beforeScan visibleStateSnapshotScan
	afterScan  visibleStateSnapshotScan

	dataScanIdxes []int
	dataAttrs     []string
	dataTypes     []types.Type
	pkType        types.Type
	rowIDType     types.Type

	beforeRows      engine.VisibleStateStore
	afterSpool      engine.VisibleStateStore
	spoolWindowRows int
	primaryKeys     map[string]struct{}
	selectRows      engine.VisibleStateRowSelector
	resources       engine.VisibleStateRecoveryResources
	batchSpillIO    bool
	pendingAfter    *batch.Batch
	pendingRow      int
	afterBatches    []*batch.Batch
	afterReserved   int64
	afterRows       []visibleStateAfterRow
}

// NewVisibleStateChangesHandle prepares the two boundary snapshots needed to
// compute the net diff. start.Prev() preserves inclusive CollectChanges
// semantics for rows committed exactly at start.
func NewVisibleStateChangesHandle(
	ctx context.Context,
	tbl *txnTable,
	start, end types.TS,
	skipDeletes bool,
	coarseMaxRow uint32,
	mp *mpool.MPool,
	resources engine.VisibleStateRecoveryResources,
	startRelation engine.Relation,
) (_ *VisibleStateChangesHandle, err error) {
	if end.IsEmpty() || (!start.IsEmpty() && start.GT(&end)) {
		return nil, moerr.NewInternalErrorNoCtx("invalid timestamp")
	}
	if tbl == nil {
		return nil, moerr.NewInternalErrorNoCtx("visible-state changes handle requires a table")
	}
	if resources == nil {
		return nil, moerr.NewInternalErrorNoCtx("visible-state changes handle requires bounded recovery resources")
	}
	effectiveMP := mp
	if effectiveMP == nil {
		if proc := tbl.proc.Load(); proc != nil {
			effectiveMP = proc.Mp()
		}
	}
	if effectiveMP == nil {
		return nil, moerr.NewInternalErrorNoCtx("visible-state changes handle requires a non-nil mpool")
	}

	h := &VisibleStateChangesHandle{
		tbl: tbl, start: start, end: end, skipDeletes: skipDeletes,
		coarseMaxRow: coarseMaxRow, mp: effectiveMP, resources: resources,
		retainRowID: engine.RetainRowIDFromContext(ctx),
		beforeScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:   visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
	}
	defer func() {
		if err != nil {
			_ = h.Close()
		}
	}()

	var beforeRel engine.Relation
	if !start.IsEmpty() {
		beforeRel = startRelation
		if beforeRel == nil {
			if beforeRel, err = h.getRelationAt(ctx, start.Prev()); err != nil {
				return nil, err
			}
		}
		if beforeRel == nil {
			return nil, moerr.NewInternalErrorNoCtxf(
				"table %d resolved to nil at snapshot %s", tbl.tableId, start.Prev().ToString())
		}
	}
	afterRel, err := h.getRelationAt(ctx, end)
	if err != nil {
		return nil, err
	}
	if afterRel == nil {
		return nil, moerr.NewInternalErrorNoCtxf(
			"table %d resolved to nil at snapshot %s", tbl.tableId, end.ToString())
	}

	var beforeDef *plan2.TableDef
	if beforeRel != nil {
		beforeDef = beforeRel.GetTableDef(ctx)
	}
	afterDef := afterRel.GetTableDef(ctx)
	if err = h.initSchema(beforeDef, afterDef); err != nil {
		return nil, err
	}
	if err = h.initPrimaryKeys(ctx); err != nil {
		return nil, err
	}
	var beforeRanges engine.RelData
	if beforeRel != nil {
		if beforeRanges, err = visibleStateSnapshotRanges(ctx, beforeRel, h.beforeScan.blockFilter); err != nil {
			return nil, err
		}
	}
	afterRanges, err := visibleStateSnapshotRanges(ctx, afterRel, h.afterScan.blockFilter)
	if err != nil {
		return nil, err
	}
	if beforeDef != nil && h.beforeScan.rowIDIdx >= 0 && h.afterScan.rowIDIdx >= 0 &&
		h.sameBlockProjection(beforeDef, afterDef) {
		beforeRanges, afterRanges, err = h.pruneSharedVisibleStateBlocks(ctx, beforeRel, afterRel, beforeRanges, afterRanges)
		if err != nil {
			return nil, err
		}
	}
	if h.beforeRows, err = resources.NewVisibleStateStore(); err != nil {
		return nil, err
	}
	if beforeRel != nil {
		if h.beforeScan.readers, err = h.buildSnapshotReaders(ctx, beforeRel, beforeRanges); err != nil {
			return nil, err
		}
		if _, err = h.loadVisibleRows(ctx, &h.beforeScan, h.beforeRows); err != nil {
			return nil, err
		}
	}
	h.batchSpillIO = h.beforeRows.Spilled()
	if h.afterScan.readers, err = h.buildSnapshotReaders(ctx, afterRel, afterRanges); err != nil {
		return nil, err
	}
	// When neither snapshot can be scoped by key, physical read order can
	// make each after batch scan most of a large before spill. Spooling the
	// after rows lets the same comparison process nearby spill buckets together.
	if h.batchSpillIO && h.beforeRows.Len() >= visibleStateSpoolMinRows &&
		h.primaryKeys == nil && h.selectRows == nil &&
		slices.Equal(h.dataScanIdxes, h.afterScan.compareIdxes) {
		if h.afterSpool, err = resources.NewVisibleStateStore(); err != nil {
			return nil, err
		}
		var maxRowBytes int
		if maxRowBytes, err = h.loadVisibleRows(ctx, &h.afterScan, h.afterSpool); err != nil {
			return nil, err
		}
		h.spoolWindowRows = min(max(1, int(h.coarseMaxRow)), objectio.BlockMaxRows,
			max(1, visibleStateAfterWindowBytes/(maxRowBytes+visibleStateProbeBytes)))
	}
	return h, nil
}

func (h *VisibleStateChangesHandle) Next(ctx context.Context, _ *mpool.MPool) (data, tombstone *batch.Batch, hint engine.ChangesHandle_Hint, err error) {
	hint = engine.ChangesHandle_Tail_done
	data = h.newDataBatch()
	if !h.skipDeletes {
		tombstone = h.newTombstoneBatch()
	}
	cleanOutput := func() {
		h.releaseAfterWindow()
		h.releasePendingAfter()
		if data != nil {
			data.Clean(h.mp)
		}
		if tombstone != nil {
			tombstone.Clean(h.mp)
		}
	}

	for {
		if len(h.afterRows) == 0 {
			h.releaseAfterWindow()
			if err = h.prepareAfterWindow(ctx, data, tombstone); err != nil {
				cleanOutput()
				return nil, nil, hint, err
			}
			if h.isBatchFull(data, tombstone) {
				data, tombstone = h.normalizeOutput(data, tombstone)
				return data, tombstone, hint, nil
			}
			if len(h.afterBatches) == 0 && len(h.afterRows) == 0 {
				if h.afterSpool != nil {
					continue
				}
				break
			}
		}
		for len(h.afterRows) > 0 {
			if err = ctx.Err(); err != nil {
				cleanOutput()
				return nil, nil, hint, err
			}
			if err = h.appendAfterChange(data, tombstone, &h.afterRows[0]); err != nil {
				cleanOutput()
				return nil, nil, hint, err
			}
			h.afterRows[0] = visibleStateAfterRow{}
			h.afterRows = h.afterRows[1:]
			if h.isBatchFull(data, tombstone) {
				if len(h.afterRows) == 0 {
					h.releaseAfterWindow()
				}
				data, tombstone = h.normalizeOutput(data, tombstone)
				return data, tombstone, hint, nil
			}
		}
	}

	if h.skipDeletes {
		if err = h.closeBeforeRows(); err != nil {
			cleanOutput()
			return nil, nil, hint, err
		}
	} else if h.beforeRows != nil && h.beforeRows.Len() > 0 {
		remaining := int(h.coarseMaxRow) - tombstone.RowCount()
		var pending []visibleStateRow
		var used, reserved int64
		defer func() {
			if reserved > 0 {
				h.resources.ReleaseBuffer(reserved)
			}
		}()
		_, err = h.beforeRows.Drain(ctx, remaining, func(key, value []byte) (bool, error) {
			row, decodeErr := decodeVisibleStateRow(key, value)
			if decodeErr != nil {
				return false, decodeErr
			}
			bytesNeeded := int64(len(key)+len(row.rowID)) + visibleStateProbeBytes
			admitted, err := h.reserveReadback(&reserved, used+bytesNeeded)
			if err != nil {
				return false, err
			}
			if !admitted {
				if len(pending) != 0 {
					return false, nil
				}
				return true, h.appendTombstoneRow(tombstone, row)
			}
			used += bytesNeeded
			pending = append(pending, visibleStateRow{pk: bytes.Clone(key), rowID: bytes.Clone(row.rowID)})
			return true, nil
		})
		if err != nil {
			cleanOutput()
			return nil, nil, hint, err
		}
		sort.Slice(pending, func(i, j int) bool {
			return bytes.Compare(pending[i].pk, pending[j].pk) < 0
		})
		for i := range pending {
			if err = h.appendTombstoneRow(tombstone, pending[i]); err != nil {
				cleanOutput()
				return nil, nil, hint, err
			}
		}
	}
	if h.beforeRows != nil && h.beforeRows.Len() == 0 {
		if err = h.closeBeforeRows(); err != nil {
			cleanOutput()
			return nil, nil, hint, err
		}
	}

	data, tombstone = h.normalizeOutput(data, tombstone)
	return data, tombstone, hint, nil
}

func (h *VisibleStateChangesHandle) appendAfterChange(
	data, tombstone *batch.Batch, change *visibleStateAfterRow,
) error {
	if !change.changed {
		return nil
	}
	if change.foundBefore && !h.skipDeletes {
		if err := h.appendTombstoneRow(tombstone, visibleStateRow{pk: change.key, rowID: change.beforeRowID}); err != nil {
			return err
		}
	}
	if change.source == nil {
		return h.appendSpooledAfterRow(data, change.spooled)
	}
	return h.appendDataRow(data, change.source, change.row)
}

func (h *VisibleStateChangesHandle) Close() error {
	if h == nil {
		return nil
	}
	h.releaseAfterWindow()
	h.releasePendingAfter()
	h.beforeScan.closeReaders()
	h.afterScan.closeReaders()
	return errors.Join(h.closeBeforeRows(), h.closeAfterSpool())
}

func (h *VisibleStateChangesHandle) closeAfterSpool() error {
	if h.afterSpool == nil {
		return nil
	}
	err := h.afterSpool.Close()
	h.afterSpool = nil
	return err
}

func (h *VisibleStateChangesHandle) releaseAfterWindow() {
	for _, src := range h.afterBatches {
		h.cleanAfterBatch(src)
	}
	h.afterBatches = nil
	h.afterRows = nil
	if h.pendingAfter != nil && h.pendingRow == h.pendingAfter.RowCount() {
		h.releasePendingAfter()
	}
	if h.afterReserved > 0 {
		h.resources.ReleaseBuffer(h.afterReserved)
		h.afterReserved = 0
	}
}

func (h *VisibleStateChangesHandle) releasePendingAfter() {
	h.cleanAfterBatch(h.pendingAfter)
	h.pendingAfter = nil
	h.pendingRow = 0
}

func (h *VisibleStateChangesHandle) cleanAfterBatch(src *batch.Batch) {
	if src == nil {
		return
	}
	if h.mp != nil {
		src.Clean(h.mp)
	} else {
		src.CleanOnlyData()
	}
}

func (h *VisibleStateChangesHandle) closeBeforeRows() error {
	if h.beforeRows == nil {
		return nil
	}
	err := h.beforeRows.Close()
	h.beforeRows = nil
	return err
}

func closeEngineReader(reader engine.Reader) {
	if !isNilEngineReader(reader) {
		_ = reader.Close()
	}
}

func (scan *visibleStateSnapshotScan) closeReaders() {
	for _, reader := range scan.readers {
		closeEngineReader(reader)
	}
	scan.readers = nil
}

func isNilEngineReader(reader engine.Reader) bool {
	if reader == nil {
		return true
	}
	value := reflect.ValueOf(reader)
	switch value.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return value.IsNil()
	default:
		return false
	}
}

func (h *VisibleStateChangesHandle) initSchema(beforeDef, afterDef *plan2.TableDef) error {
	if afterDef == nil || afterDef.Pkey == nil {
		return moerr.NewInternalErrorNoCtx("visible-state end snapshot has no primary key definition")
	}
	for _, col := range afterDef.Cols {
		colType := plan2.ExprType2Type(&col.Typ)
		idx := len(h.afterScan.attrs)
		h.afterScan.attrs = append(h.afterScan.attrs, col.Name)
		h.afterScan.types = append(h.afterScan.types, colType)
		if colType.Oid == types.T_Rowid {
			h.afterScan.rowIDIdx = idx
			h.rowIDType = colType
			continue
		}
		if col.Name == afterDef.Pkey.PkeyColName {
			h.afterScan.pkIdx = idx
			h.pkType = colType
		}
		h.dataScanIdxes = append(h.dataScanIdxes, idx)
		h.dataAttrs = append(h.dataAttrs, col.Name)
		h.dataTypes = append(h.dataTypes, colType)
	}
	if h.afterScan.pkIdx < 0 {
		return moerr.NewInternalErrorNoCtx("primary key column not found in end snapshot")
	}
	if h.retainRowID && h.afterScan.rowIDIdx < 0 {
		return moerr.NewInternalErrorNoCtx("rowid column not found in end snapshot")
	}
	if beforeDef == nil {
		h.afterScan.compareIdxes = append(h.afterScan.compareIdxes, h.dataScanIdxes...)
		return nil
	}
	if beforeDef.Pkey == nil {
		return moerr.NewInternalErrorNoCtx("visible-state start snapshot has no primary key definition")
	}
	beforeBySeqnum := make(map[uint32]int, len(beforeDef.Cols))
	beforeByColumn := make(map[*plan2.ColDef]int, len(beforeDef.Cols))
	for idx, col := range beforeDef.Cols {
		colType := plan2.ExprType2Type(&col.Typ)
		h.beforeScan.attrs = append(h.beforeScan.attrs, col.Name)
		h.beforeScan.types = append(h.beforeScan.types, colType)
		beforeBySeqnum[col.Seqnum] = idx
		beforeByColumn[col] = idx
		if colType.Oid == types.T_Rowid {
			h.beforeScan.rowIDIdx = idx
		} else if col.Name == beforeDef.Pkey.PkeyColName {
			h.beforeScan.pkIdx = idx
		}
	}
	if h.beforeScan.pkIdx < 0 {
		return moerr.NewInternalErrorNoCtx("primary key column not found in start snapshot")
	}

	sameGeneration := beforeDef.TblId == afterDef.TblId
	matchedBefore := make(map[int]struct{}, len(beforeDef.Cols))
	for _, afterIdx := range h.dataScanIdxes {
		col := afterDef.Cols[afterIdx]
		beforeIdx, found := beforeBySeqnum[col.Seqnum]
		if !sameGeneration {
			// COPY assigns new coordinates. Resolve logical columns first and
			// accept a rename identity only if the whole schema supports it.
			previous := catalog.FindLineageColumnByName(beforeDef, col)
			if previous == nil {
				previous = catalog.FindRenamedLineageColumn(beforeDef, afterDef, col)
			}
			beforeIdx, found = beforeByColumn[previous]
		}
		comparable := found && h.beforeScan.types[beforeIdx] == h.afterScan.types[afterIdx]
		if afterIdx == h.afterScan.pkIdx && (!comparable || beforeIdx != h.beforeScan.pkIdx) {
			return moerr.NewInternalErrorNoCtx("primary key lineage changed across visible-state snapshots")
		}
		if !comparable {
			continue
		}
		if _, duplicate := matchedBefore[beforeIdx]; duplicate {
			return moerr.NewInternalErrorNoCtxf("ambiguous visible-state column lineage for %s", col.Name)
		}
		matchedBefore[beforeIdx] = struct{}{}
		h.beforeScan.compareIdxes = append(h.beforeScan.compareIdxes, beforeIdx)
		h.afterScan.compareIdxes = append(h.afterScan.compareIdxes, afterIdx)
	}
	if h.retainRowID && h.beforeScan.rowIDIdx < 0 {
		return moerr.NewInternalErrorNoCtx("rowid column not found in start snapshot")
	}
	return nil
}

func (h *VisibleStateChangesHandle) initPrimaryKeys(ctx context.Context) error {
	scope := engine.VisibleStateKeyScopeFromContext(ctx)
	var keys *vector.Vector
	var err error
	if scope.LoadKeys != nil {
		if keys, err = scope.LoadKeys(ctx, h.mp); err != nil {
			return err
		}
	}
	if keys == nil {
		if scope.LoadSelector != nil && scope.ProbeType == h.pkType {
			h.selectRows, err = scope.LoadSelector(ctx)
		}
		return err
	}
	defer keys.Free(h.mp)
	keyType := keys.GetType()
	if keyType.Oid != h.pkType.Oid || keyType.Scale != h.pkType.Scale {
		return moerr.NewInternalErrorNoCtx("visible-state requested keys do not match the snapshot primary key")
	}
	h.primaryKeys = make(map[string]struct{}, keys.Length())
	for row := range keys.Length() {
		h.primaryKeys[string(keys.GetRawBytesAt(row))] = struct{}{}
	}
	// Integral primary keys have the same ordering in IN predicates and
	// their ZoneMaps. Other storage identities use the exact row filter.
	if keys.Length() > 0 && keyType.Oid.IsInteger() {
		keys.InplaceSort()
		if h.beforeScan.pkIdx >= 0 {
			h.beforeScan.blockFilter = readutil.ConstructInExpr(ctx, h.beforeScan.attrs[h.beforeScan.pkIdx], keys)
		}
		h.afterScan.blockFilter = readutil.ConstructInExpr(ctx, h.afterScan.attrs[h.afterScan.pkIdx], keys)
	}
	return nil
}

func (h *VisibleStateChangesHandle) forEachSnapshotRow(
	ctx context.Context, src *batch.Batch, scan *visibleStateSnapshotScan, visit func(row int) error,
) error {
	visitRow := visit
	if len(scan.sharedRows) != 0 {
		rowIDs := src.Vecs[scan.rowIDIdx]
		visitRow = func(row int) error {
			if !rowIDs.IsNull(uint64(row)) {
				id := vector.GetFixedAtNoTypeCheck[types.Rowid](rowIDs, row)
				block, offset := id.Decode()
				if rows := scan.sharedRows[*block]; rows != nil && !rows.Contains(uint64(offset)) {
					return nil
				}
			}
			return visit(row)
		}
	}
	pk := src.Vecs[scan.pkIdx]
	if h.selectRows != nil {
		// The selector can build its own probes with escaped keys. Charge
		// this scratch space on both snapshots, separately from any results
		// retained for comparison. Otherwise select one borrowed key at a time.
		var reserved int64
		size := int64(pk.Length())*visibleStateProbeBytes + 2*int64(len(pk.GetArea()))
		ok, err := h.tryReserveBuffer(&reserved, size)
		if err != nil {
			return err
		}
		if ok {
			defer h.resources.ReleaseBuffer(reserved)
			selected, err := h.selectRows(pk)
			if err != nil {
				return err
			}
			for _, row := range selected {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := visitRow(int(row)); err != nil {
					return err
				}
			}
			return nil
		}
	}
	for row := range src.RowCount() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if h.selectRows != nil {
			key, err := pk.Window(row, row+1)
			if err != nil {
				return err
			}
			selected, err := h.selectRows(key)
			key.Free(h.mp)
			if err != nil {
				return err
			}
			if len(selected) == 0 {
				continue
			}
		} else if h.primaryKeys != nil {
			if _, selected := h.primaryKeys[string(pk.GetRawBytesAt(row))]; !selected {
				continue
			}
		}
		if err := visitRow(row); err != nil {
			return err
		}
	}
	return nil
}

func (h *VisibleStateChangesHandle) loadVisibleRows(
	ctx context.Context, scan *visibleStateSnapshotScan, store engine.VisibleStateStore,
) (int, error) {
	defer scan.closeReaders()
	var maxRowBytes int
	for {
		readBatch, err := h.readSnapshotBatch(ctx, scan)
		if err != nil || readBatch == nil {
			return maxRowBytes, err
		}
		maxBatchRowBytes, err := h.putVisibleRows(ctx, readBatch, scan, store)
		readBatch.Clean(h.mp)
		if err != nil {
			return 0, err
		}
		maxRowBytes = max(maxRowBytes, maxBatchRowBytes)
	}
}

func (h *VisibleStateChangesHandle) putVisibleRows(
	ctx context.Context, src *batch.Batch, scan *visibleStateSnapshotScan, store engine.VisibleStateStore,
) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// The entry list and spill grouping reference the input vectors. They
	// still need space even when no payload fits in the resident store.
	var reserved int64
	count, err := h.reserveProbeRows(&reserved, min(src.RowCount(), objectio.BlockMaxRows))
	if err != nil {
		return 0, err
	}
	if reserved > 0 {
		defer h.resources.ReleaseBuffer(reserved)
	}
	entries := make([]engine.VisibleStateEntry, 0, count)
	var rowID *vector.Vector
	if h.retainRowID {
		rowID = src.Vecs[scan.rowIDIdx]
	}
	var header [5]byte
	writeValue := func(row int, dst io.Writer) error {
		var id []byte
		if rowID != nil {
			id = rowID.GetRawBytesAt(row)
		}
		binary.LittleEndian.PutUint32(header[:4], uint32(len(id)))
		if _, err := dst.Write(header[:4]); err != nil {
			return err
		}
		if id != nil {
			if _, err := dst.Write(id); err != nil {
				return err
			}
		}
		for _, idx := range scan.compareIdxes {
			fieldHeader, field := visibleStateField(src.Vecs[idx], row, &header)
			if _, err := dst.Write(fieldHeader); err != nil {
				return err
			}
			if len(field) != 0 {
				if _, err := dst.Write(field); err != nil {
					return err
				}
			}
		}
		return nil
	}
	var maxRowBytes int
	pk := src.Vecs[scan.pkIdx]
	err = h.forEachSnapshotRow(ctx, src, scan, func(row int) error {
		size := 4
		if rowID != nil {
			if rowID.IsNull(uint64(row)) {
				return moerr.NewInternalErrorNoCtx("visible-state snapshot row has null rowid")
			}
			size += len(rowID.GetRawBytesAt(row))
		}
		for _, idx := range scan.compareIdxes {
			field := src.Vecs[idx]
			if field.IsNull(uint64(row)) {
				size++
			} else {
				size += len(header) + len(field.GetRawBytesAt(row))
			}
		}
		key := visibleStateRawValue(pk, row)
		maxRowBytes = max(maxRowBytes, len(key)+size)
		entries = append(entries, engine.VisibleStateEntry{Key: key, SourceRow: row, ValueSize: size})
		if len(entries) == cap(entries) {
			if err := store.PutBatch(ctx, entries, writeValue); err != nil {
				return err
			}
			entries = entries[:0]
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return maxRowBytes, store.PutBatch(ctx, entries, writeValue)
}

func decodeVisibleStateRow(pk, encoded []byte) (visibleStateRow, error) {
	if len(encoded) < 4 {
		return visibleStateRow{}, moerr.NewInternalErrorNoCtx("visible-state row payload is truncated")
	}
	rowIDLen := int(binary.LittleEndian.Uint32(encoded[:4]))
	if rowIDLen > len(encoded)-4 {
		return visibleStateRow{}, moerr.NewInternalErrorNoCtx("visible-state rowid payload is truncated")
	}
	return visibleStateRow{pk: pk, rowID: encoded[4 : 4+rowIDLen], row: encoded[4+rowIDLen:]}, nil
}

func visibleStateSnapshotRanges(ctx context.Context, rel engine.Relation, blockFilter *plan2.Expr) (engine.RelData, error) {
	ranges := engine.DefaultRangesParam
	if blockFilter != nil {
		ranges.BlockFilters = []*plan2.Expr{blockFilter}
	}
	return rel.Ranges(ctx, ranges)
}

// A shared immutable block can be compared without loading its columns only
// when both readers resolve the comparable logical columns to the same slots.
func (h *VisibleStateChangesHandle) sameBlockProjection(before, after *plan2.TableDef) bool {
	if before.Version != after.Version {
		return false
	}
	for i, beforeIndex := range h.beforeScan.compareIdxes {
		afterIndex := h.afterScan.compareIdxes[i]
		if before.Cols[beforeIndex].Seqnum != after.Cols[afterIndex].Seqnum {
			return false
		}
	}
	return true
}

func localVisibleStateTable(rel engine.Relation) (*txnTable, engine.TombstoneApplyPolicy) {
	switch tbl := rel.(type) {
	case *txnTable:
		return tbl, engine.Policy_CheckCommittedOnly
	case *txnTableDelegate:
		if !tbl.combined.is && !tbl.shard.is && !tbl.isMock {
			// The local delegate uses CheckAll when it constructs the reader.
			return tbl.origin, engine.Policy_CheckAll
		}
	}
	return nil, 0
}

func (h *VisibleStateChangesHandle) pruneSharedVisibleStateBlocks(
	ctx context.Context,
	beforeRel, afterRel engine.Relation,
	before, after engine.RelData,
) (engine.RelData, engine.RelData, error) {
	beforeBlocks, beforeOK := before.(*readutil.BlockListRelData)
	afterBlocks, afterOK := after.(*readutil.BlockListRelData)
	beforeTable, beforePolicy := localVisibleStateTable(beforeRel)
	afterTable, afterPolicy := localVisibleStateTable(afterRel)
	if !beforeOK || !afterOK || beforeTable == nil || afterTable == nil ||
		beforeBlocks.DataCnt() == 0 || afterBlocks.DataCnt() == 0 {
		return before, after, nil
	}

	// Use the same partition state, snapshot timestamp, and tombstone policy as
	// the corresponding reader, including the visibility of persisted deletes.
	beforeSource, err := beforeTable.buildLocalDataSource(ctx, 0, before, beforePolicy, engine.GeneralLocalDataSource)
	if err != nil {
		return nil, nil, err
	}
	defer beforeSource.Close()
	afterSource, err := afterTable.buildLocalDataSource(ctx, 0, after, afterPolicy, engine.GeneralLocalDataSource)
	if err != nil {
		return nil, nil, err
	}
	defer afterSource.Close()

	shared, err := visibleStateSharedBlockRows(ctx, before.GetBlockInfoSlice(), after.GetBlockInfoSlice(), beforeSource, afterSource)
	if err != nil {
		return nil, nil, err
	}
	if len(shared) == 0 {
		return before, after, nil
	}
	filteredBefore, err := h.beforeScan.filterSharedBlocks(before, shared, true)
	if err != nil {
		return nil, nil, err
	}
	filteredAfter, err := h.afterScan.filterSharedBlocks(after, shared, false)
	if err != nil {
		return nil, nil, err
	}
	return filteredBefore, filteredAfter, nil
}

// For an identical sealed block only the row offsets visible at one boundary
// can change the diff. The same logical key can still match in a different
// block, so retained rows go through the ordinary primary-key comparison.
type visibleStateBlockRows struct {
	beforeOnly *bitmap.Bitmap
	afterOnly  *bitmap.Bitmap
}

func visibleStateSharedBlockRows(
	ctx context.Context,
	before, after objectio.BlockInfoSlice,
	beforeSource, afterSource engine.DataSource,
) (map[objectio.BlockInfo]visibleStateBlockRows, error) {
	sealed := make(map[objectio.BlockInfo]struct{}, before.Len())
	for i := range before.Len() {
		block := before.Get(i)
		if !block.IsMemBlk() && !block.IsAppendable() && !block.MetaLocation().IsEmpty() {
			sealed[*block] = struct{}{}
		}
	}
	shared := make(map[objectio.BlockInfo]visibleStateBlockRows)
	for i := range after.Len() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block := after.Get(i)
		if _, found := sealed[*block]; !found {
			continue
		}
		rows, err := visibleStateRowsAtOneBoundary(ctx, &block.BlockID, beforeSource, afterSource)
		if err != nil {
			return nil, err
		}
		shared[*block] = rows
	}
	return shared, nil
}

func visibleStateRowsAtOneBoundary(
	ctx context.Context, block *objectio.Blockid, beforeSource, afterSource engine.DataSource,
) (visibleStateBlockRows, error) {
	before, err := beforeSource.GetTombstones(ctx, block)
	if err != nil {
		return visibleStateBlockRows{}, err
	}
	defer before.Release()
	after, err := afterSource.GetTombstones(ctx, block)
	if err != nil {
		return visibleStateBlockRows{}, err
	}
	defer after.Release()
	return visibleStateBlockRows{
		beforeOnly: excludeSnapshotDeletes(after, before),
		afterOnly:  excludeSnapshotDeletes(before, after),
	}, nil
}

func excludeSnapshotDeletes(deletedAtOther, deletedHere objectio.Bitmap) *bitmap.Bitmap {
	if deletedAtOther.IsEmpty() {
		return nil
	}
	var result *bitmap.Bitmap
	for rows := deletedAtOther.Bitmap().Iterator(); rows.HasNext(); {
		offset := rows.Next()
		if deletedHere.Contains(offset) {
			continue
		}
		if result == nil {
			result = &bitmap.Bitmap{}
			result.InitWithSize(deletedAtOther.Bitmap().Len())
		}
		result.Add(offset)
	}
	return result
}

func (scan *visibleStateSnapshotScan) filterSharedBlocks(
	data engine.RelData, shared map[objectio.BlockInfo]visibleStateBlockRows, isBefore bool,
) (engine.RelData, error) {
	remaining := data.BuildEmptyRelData(data.DataCnt() - len(shared))
	if err := remaining.AttachTombstones(data.GetTombstones()); err != nil {
		return nil, err
	}
	blocks := data.GetBlockInfoSlice()
	for i := range blocks.Len() {
		block := blocks.Get(i)
		if difference, matched := shared[*block]; matched {
			rows := difference.afterOnly
			if isBefore {
				rows = difference.beforeOnly
			}
			if rows == nil {
				continue
			}
			if scan.sharedRows == nil {
				scan.sharedRows = make(map[objectio.Blockid]*bitmap.Bitmap)
			}
			scan.sharedRows[block.BlockID] = rows
		}
		remaining.AppendBlockInfo(block)
	}
	return remaining, nil
}

func (h *VisibleStateChangesHandle) buildSnapshotReaders(
	ctx context.Context, rel engine.Relation, relData engine.RelData,
) ([]engine.Reader, error) {
	readers, err := rel.BuildReaders(ctx, h.tbl.proc.Load(), nil, relData, 1, 0, false,
		engine.Policy_CheckCommittedOnly, engine.FilterHint{})
	if err != nil {
		for _, reader := range readers {
			closeEngineReader(reader)
		}
		return nil, err
	}
	return readers, nil
}

func (h *VisibleStateChangesHandle) getRelationAt(ctx context.Context, at types.TS) (engine.Relation, error) {
	_, _, rel, err := h.tbl.eng.GetRelationById(
		ctx, h.tbl.db.op.CloneSnapshotOp(at.ToTimestamp()), h.tbl.tableId)
	return rel, err
}

func (h *VisibleStateChangesHandle) readSnapshotBatch(ctx context.Context, scan *visibleStateSnapshotScan) (*batch.Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for scan.readerIdx < len(scan.readers) {
		readBatch := newVisibleStateScanBatch(scan)
		isEnd, err := scan.readers[scan.readerIdx].Read(
			ctx, scan.attrs, nil, h.mp, readBatch)
		if err != nil {
			readBatch.Clean(h.mp)
			return nil, err
		}
		if isEnd {
			readBatch.Clean(h.mp)
			scan.readerIdx++
			continue
		}
		if readBatch.RowCount() == 0 {
			readBatch.Clean(h.mp)
			continue
		}
		return readBatch, nil
	}
	return nil, nil
}

func (h *VisibleStateChangesHandle) prepareAfterWindow(ctx context.Context, data, tombstone *batch.Batch) error {
	if h.afterSpool != nil {
		return h.prepareSpooledAfterWindow(ctx, data, tombstone)
	}
	var rowCount int
	for {
		src, err := h.nextAfterBatch(ctx, data, tombstone)
		if err != nil {
			return err
		}
		if src == nil {
			break
		}
		h.afterBatches = append(h.afterBatches, src)
		rowCount += src.RowCount()
		if !h.batchSpillIO || h.pendingAfter != nil || h.afterReserved == visibleStateAfterWindowBytes {
			break
		}
	}
	if rowCount == 0 {
		return nil
	}
	keys := make([][]byte, 0, rowCount)
	changes := make([]visibleStateAfterRow, 0, rowCount)
	for _, src := range h.afterBatches {
		pk := src.Vecs[h.afterScan.pkIdx]
		err := h.forEachSnapshotRow(ctx, src, &h.afterScan, func(row int) error {
			key := visibleStateRawValue(pk, row)
			keys = append(keys, key)
			changes = append(changes, visibleStateAfterRow{
				source: src, row: row, key: key, changed: true,
			})
			return nil
		})
		if err != nil {
			return err
		}
	}
	return h.compareAfterRows(ctx, keys, changes)
}

func (h *VisibleStateChangesHandle) tryReserveBuffer(reserved *int64, size int64) (bool, error) {
	if size > visibleStateAfterWindowBytes-*reserved {
		return false, nil
	}
	if err := h.resources.ReserveBuffer(size); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity) {
			return false, nil
		}
		return false, err
	}
	*reserved += size
	return true, nil
}

// Keep batching as long as the shared allowance admits a group. A single
// borrowed row can always make progress without retaining a probe window.
func (h *VisibleStateChangesHandle) reserveProbeRows(reserved *int64, count int) (int, error) {
	for count > 1 {
		ok, err := h.tryReserveBuffer(reserved, int64(count)*visibleStateProbeBytes)
		if err != nil {
			return 0, err
		}
		if ok {
			break
		}
		count /= 2
	}
	return count, nil
}

func (h *VisibleStateChangesHandle) nextAfterBatch(ctx context.Context, data, tombstone *batch.Batch) (*batch.Batch, error) {
	for !h.isBatchFull(data, tombstone) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if h.pendingAfter == nil {
			src, err := h.readSnapshotBatch(ctx, &h.afterScan)
			if err != nil || src == nil {
				return nil, err
			}
			h.pendingAfter = src
		}
		src := h.pendingAfter
		if h.pendingRow == 0 {
			// Charge every retained batch, including the first. Probe keys
			// borrow its vectors until releaseAfterWindow.
			size := int64(src.Allocated()) + int64(src.RowCount())*visibleStateProbeBytes
			ok, err := h.tryReserveBuffer(&h.afterReserved, size)
			if err != nil {
				return nil, err
			}
			if ok {
				h.pendingAfter = nil
				return src, nil
			}
			if len(h.afterBatches) != 0 {
				// Retry the read-ahead batch after releasing this window.
				return nil, nil
			}
		}

		// Keep only the active reader batch. Borrow a slice that fits this
		// output and charge its probes. Smaller groups still share spill I/O.
		n := min(src.RowCount()-h.pendingRow, int(h.coarseMaxRow)-data.RowCount())
		count, err := h.reserveProbeRows(&h.afterReserved, n)
		if err != nil {
			return nil, err
		}
		if count > 1 {
			start := h.pendingRow
			h.pendingRow += count
			return src.Window(start, h.pendingRow)
		}
		// With no room for even two probes, compare and emit each borrowed
		// row directly, just like an unadmitted row from the spill store.
		part, err := src.Window(h.pendingRow, h.pendingRow+n)
		if err != nil {
			return nil, err
		}
		err = h.forEachSnapshotRow(ctx, part, &h.afterScan, func(row int) error {
			key := visibleStateRawValue(part.Vecs[h.afterScan.pkIdx], row)
			return h.compareBorrowedRow(ctx, data, tombstone, visibleStateAfterRow{
				source: part, row: row, key: key, changed: true,
			})
		})
		part.Clean(h.mp)
		if err != nil {
			return nil, err
		}
		h.pendingRow += n
		if h.pendingRow == src.RowCount() {
			h.releasePendingAfter()
		}
	}
	return nil, nil
}

func (h *VisibleStateChangesHandle) compareBorrowedRow(
	ctx context.Context, data, tombstone *batch.Batch, change visibleStateAfterRow,
) error {
	err := h.beforeRows.PopBatch(ctx, [][]byte{change.key}, func(_ int, before []byte) error {
		return h.matchAfterRow(&change, before)
	})
	if err != nil {
		return err
	}
	return h.appendAfterChange(data, tombstone, &change)
}

func (h *VisibleStateChangesHandle) prepareSpooledAfterWindow(ctx context.Context, data, tombstone *batch.Batch) error {
	if h.afterSpool.Len() == 0 {
		return h.closeAfterSpool()
	}
	var keys [][]byte
	var changes []visibleStateAfterRow
	var used int64
	drained, err := h.afterSpool.Drain(ctx, h.spoolWindowRows, func(key, value []byte) (bool, error) {
		if h.isBatchFull(data, tombstone) {
			return false, nil
		}
		bytesNeeded := int64(len(value)) + 2*int64(len(key)) + visibleStateProbeBytes
		admitted, err := h.reserveReadback(&h.afterReserved, used+bytesNeeded)
		if err != nil {
			return false, err
		}
		if !admitted {
			if len(changes) != 0 {
				return false, nil
			}
			// An oversized row or a full shared budget still permits a
			// borrowed row to go straight through comparison to the output.
			return true, h.compareBorrowedRow(ctx, data, tombstone, visibleStateAfterRow{
				spooled: value, key: key, changed: true,
			})
		}
		used += bytesNeeded
		key = bytes.Clone(key)
		keys = append(keys, key)
		changes = append(changes, visibleStateAfterRow{spooled: bytes.Clone(value), key: key, changed: true})
		return true, nil
	})
	if err != nil {
		return err
	}
	if drained == 0 {
		return moerr.NewInternalErrorNoCtx("visible-state spill drain did not advance")
	}
	if len(changes) == 0 {
		return nil
	}
	return h.compareAfterRows(ctx, keys, changes)
}

func (h *VisibleStateChangesHandle) reserveReadback(reserved *int64, needed int64) (bool, error) {
	if needed > visibleStateAfterWindowBytes {
		return false, nil
	}
	missing := needed - *reserved
	if missing <= 0 {
		return true, nil
	}
	// Amortize admission checks for narrow rows. Under pressure, ask for
	// only the bytes this row needs before ending the window.
	grant := min(max(missing, mpool.MB), visibleStateAfterWindowBytes-*reserved)
	ok, err := h.tryReserveBuffer(reserved, grant)
	if err == nil && !ok && grant != missing {
		return h.tryReserveBuffer(reserved, missing)
	}
	return ok, err
}

func (h *VisibleStateChangesHandle) compareAfterRows(
	ctx context.Context, keys [][]byte, changes []visibleStateAfterRow,
) error {
	err := h.beforeRows.PopBatch(ctx, keys, func(index int, value []byte) error {
		return h.matchAfterRow(&changes[index], value)
	})
	if err != nil {
		return err
	}
	h.afterRows = changes
	return nil
}

func (h *VisibleStateChangesHandle) matchAfterRow(change *visibleStateAfterRow, value []byte) error {
	before, err := decodeVisibleStateRow(change.key, value)
	if err != nil {
		return err
	}
	if change.source != nil {
		change.changed = !h.matchesSnapshotRow(before.row, change.source, change.row)
	} else {
		spooled, err := decodeVisibleStateRow(change.key, change.spooled)
		if err != nil {
			return err
		}
		change.changed = !bytes.Equal(before.row, spooled.row)
	}
	change.foundBefore = true
	if change.changed && h.retainRowID && !h.skipDeletes {
		change.beforeRowID = bytes.Clone(before.rowID)
	}
	return nil
}

// Compare the same fields that putVisibleRows streams to the store, without
// materializing another copy of the row (including its primary key).
func (h *VisibleStateChangesHandle) matchesSnapshotRow(encoded []byte, src *batch.Batch, row int) bool {
	var header [5]byte
	for _, idx := range h.afterScan.compareIdxes {
		fieldHeader, field := visibleStateField(src.Vecs[idx], row, &header)
		var ok bool
		if encoded, ok = bytes.CutPrefix(encoded, fieldHeader); !ok {
			return false
		}
		if encoded, ok = bytes.CutPrefix(encoded, field); !ok {
			return false
		}
	}
	return len(encoded) == 0
}

func visibleStateField(vec *vector.Vector, row int, header *[5]byte) ([]byte, []byte) {
	if vec.IsNull(uint64(row)) {
		header[0] = 0
		return header[:1], nil
	}
	header[0] = 1
	field := vec.GetRawBytesAt(row)
	binary.LittleEndian.PutUint32(header[1:], uint32(len(field)))
	return header[:], field
}

func visibleStateRawValue(vec *vector.Vector, row int) []byte {
	if vec.IsNull(uint64(row)) {
		return nil
	}
	return vec.GetRawBytesAt(row)
}

func (h *VisibleStateChangesHandle) appendSpooledAfterRow(dst *batch.Batch, encoded []byte) error {
	spooled, err := decodeVisibleStateRow(nil, encoded)
	if err != nil {
		return err
	}
	out := 0
	if h.retainRowID {
		if len(spooled.rowID) != types.RowidSize {
			return moerr.NewInternalErrorNoCtx("visible-state snapshot row has invalid rowid")
		}
		if err := vector.AppendFixed(dst.Vecs[0], types.DecodeFixed[types.Rowid](spooled.rowID), false, h.mp); err != nil {
			return err
		}
		out++
	}
	b := spooled.row
	for i, typ := range h.dataTypes {
		if len(b) == 0 || b[0] > 1 {
			return moerr.NewInternalErrorNoCtx("visible-state row has invalid field header")
		}
		isNull := b[0] == 0
		b = b[1:]
		var value any
		if !isNull {
			if len(b) < 4 {
				return moerr.NewInternalErrorNoCtx("visible-state row has truncated field length")
			}
			n := int(binary.LittleEndian.Uint32(b[:4]))
			b = b[4:]
			if n > len(b) || typ.IsFixedLen() && n != typ.TypeSize() {
				return moerr.NewInternalErrorNoCtx("visible-state row has invalid field length")
			}
			value = types.DecodeValue(b[:n], typ.Oid)
			b = b[n:]
		}
		if err := vector.AppendAny(dst.Vecs[out+i], value, isNull, h.mp); err != nil {
			return err
		}
	}
	if len(b) != 0 {
		return moerr.NewInternalErrorNoCtx("visible-state row has trailing fields")
	}
	if err := vector.AppendFixed(dst.Vecs[len(dst.Vecs)-1], h.end, false, h.mp); err != nil {
		return err
	}
	dst.SetRowCount(dst.Vecs[0].Length())
	return nil
}

func (h *VisibleStateChangesHandle) appendDataRow(dst, src *batch.Batch, row int) error {
	outOffset := 0
	if h.retainRowID {
		rowIDVec := src.Vecs[h.afterScan.rowIDIdx]
		if rowIDVec.IsNull(uint64(row)) {
			return moerr.NewInternalErrorNoCtx("visible-state snapshot row has null rowid")
		}
		if err := vector.AppendAny(dst.Vecs[0], vector.GetAny(rowIDVec, row, true), false, h.mp); err != nil {
			return err
		}
		outOffset = 1
	}
	for outIdx, srcIdx := range h.dataScanIdxes {
		vec := src.Vecs[srcIdx]
		var val any
		if !vec.IsNull(uint64(row)) {
			val = vector.GetAny(vec, row, true)
		}
		if err := vector.AppendAny(dst.Vecs[outIdx+outOffset], val, vec.IsNull(uint64(row)), h.mp); err != nil {
			return err
		}
	}
	if err := vector.AppendFixed(dst.Vecs[len(dst.Vecs)-1], h.end, false, h.mp); err != nil {
		return err
	}
	dst.SetRowCount(dst.Vecs[0].Length())
	return nil
}

func (h *VisibleStateChangesHandle) appendTombstoneRow(dst *batch.Batch, row visibleStateRow) error {
	if dst == nil {
		return nil
	}
	pkIdx := 0
	if h.retainRowID {
		if len(row.rowID) != types.RowidSize {
			return moerr.NewInternalErrorNoCtx("visible-state tombstone has invalid rowid")
		}
		if err := vector.AppendAny(dst.Vecs[0], types.DecodeValue(row.rowID, h.rowIDType.Oid), false, h.mp); err != nil {
			return err
		}
		pkIdx = 1
	}
	if err := vector.AppendAny(dst.Vecs[pkIdx], types.DecodeValue(row.pk, h.pkType.Oid), false, h.mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(dst.Vecs[pkIdx+1], h.end, false, h.mp); err != nil {
		return err
	}
	dst.SetRowCount(dst.Vecs[0].Length())
	return nil
}

func (h *VisibleStateChangesHandle) isBatchFull(data, tombstone *batch.Batch) bool {
	return data != nil && data.RowCount() >= int(h.coarseMaxRow) ||
		tombstone != nil && tombstone.RowCount() >= int(h.coarseMaxRow)
}

func (h *VisibleStateChangesHandle) normalizeOutput(data, tombstone *batch.Batch) (*batch.Batch, *batch.Batch) {
	if data != nil && data.RowCount() == 0 {
		data.Clean(h.mp)
		data = nil
	}
	if tombstone != nil && tombstone.RowCount() == 0 {
		tombstone.Clean(h.mp)
		tombstone = nil
	}
	return data, tombstone
}

func newVisibleStateScanBatch(scan *visibleStateSnapshotScan) *batch.Batch {
	bat := batch.NewWithSize(len(scan.attrs))
	bat.SetAttributes(scan.attrs)
	for i := range scan.attrs {
		bat.Vecs[i] = vector.NewVec(scan.types[i])
	}
	return bat
}

func (h *VisibleStateChangesHandle) newDataBatch() *batch.Batch {
	leading := 0
	attrs := make([]string, 0, len(h.dataAttrs)+2)
	if h.retainRowID {
		leading = 1
		attrs = append(attrs, catalog.Row_ID)
	}
	attrs = append(attrs, h.dataAttrs...)
	attrs = append(attrs, objectio.DefaultCommitTS_Attr)
	bat := batch.NewWithSize(len(attrs))
	bat.SetAttributes(attrs)
	if h.retainRowID {
		bat.Vecs[0] = vector.NewVec(h.rowIDType)
	}
	for i := range h.dataTypes {
		bat.Vecs[i+leading] = vector.NewVec(h.dataTypes[i])
	}
	bat.Vecs[len(bat.Vecs)-1] = vector.NewVec(types.T_TS.ToType())
	return bat
}

func (h *VisibleStateChangesHandle) newTombstoneBatch() *batch.Batch {
	attrs := []string{objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}
	if h.retainRowID {
		attrs = append([]string{catalog.Row_ID}, attrs...)
	}
	bat := batch.NewWithSize(len(attrs))
	bat.SetAttributes(attrs)
	idx := 0
	if h.retainRowID {
		bat.Vecs[0] = vector.NewVec(h.rowIDType)
		idx = 1
	}
	bat.Vecs[idx] = vector.NewVec(h.pkType)
	bat.Vecs[idx+1] = vector.NewVec(types.T_TS.ToType())
	return bat
}
