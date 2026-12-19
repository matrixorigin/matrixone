// Copyright 2021-2024 Matrix Origin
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
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"go.uber.org/zap"
)

func NewLocalDataSource(
	ctx context.Context,
	table *txnTable,
	txnOffset int,
	pState *logtailreplay.PartitionState,
	rangesSlice objectio.BlockInfoSlice,
	extraTombstones engine.Tombstoner,
	skipReadMem bool,
	policy engine.TombstoneApplyPolicy,
	category engine.DataSourceType,
) (source *LocalDisttaeDataSource, err error) {

	source = &LocalDisttaeDataSource{}
	source.category = category
	source.extraTombstones = extraTombstones
	source.fs = table.getTxn().engine.fs
	source.ctx = ctx
	source.mp = table.proc.Load().Mp()
	source.tombstonePolicy = policy

	if rangesSlice != nil && rangesSlice.Len() > 0 {
		if rangesSlice.Get(0).IsMemBlk() {
			rangesSlice = rangesSlice.Slice(1, rangesSlice.Len())
		}

		source.rangeSlice = rangesSlice
		source.rc.fewBlocks = rangesSlice.Len() < 4
	} else {
		source.rc.prefetchDisabled = true
	}

	if source.category != engine.ShardingLocalDataSource {
		source.pState = pState
	}

	source.table = table
	tableDef := table.GetTableDef(ctx)
	source.readSpec = objectio.NewColumnReadSpecFromTableDef(tableDef)
	if !skipReadMem && txnOffset > 0 && category != engine.ShardingRemoteDataSource {
		source.workspaceCols = workspaceColumnPositions(tableDef)
	}
	source.txnOffset = txnOffset
	source.snapshotTS = types.TimestampToTS(table.db.op.SnapshotTS())

	source.iteratePhase = engine.InMem
	if skipReadMem {
		source.iteratePhase = engine.Persisted
	}

	return source, nil
}

// --------------------------------------------------------------------------------
//	LocalDataSource defines and APIs
// --------------------------------------------------------------------------------

type LocalDisttaeDataSource struct {
	category        engine.DataSourceType
	extraTombstones engine.Tombstoner
	rangeSlice      objectio.BlockInfoSlice
	pState          *logtailreplay.PartitionState

	replay      replayFilter
	memPKFilter *readutil.MemPKFilter
	pStateRows  struct {
		insIter logtailreplay.RowsIter
	}

	table    *txnTable
	readSpec *objectio.ColumnReadSpec

	workspaceCols map[uint16]int // nil for dense sequence numbers
	wsCursor      int
	cachedBat     *batch.Batch
	// cachedSels holds the rows of cachedBat, an entry that filled the
	// last output batch, still to be read. It uses mp and is freed in Close.
	cachedSels bitmap.Bitmap

	txnOffset int

	// runtime config
	rc struct {
		prefetchDisabled bool
		// fewBlocks disables the whole-object prefetch of a scan of fewer than 4 blocks.
		fewBlocks           bool
		batchPrefetchCursor int
		prefetch            readutil.ScanPrefetch
		WorkspaceLocked     bool
		//SkipPStateDeletes   bool
	}

	mp  *mpool.MPool
	ctx context.Context
	fs  fileservice.FileService

	rangesCursor int
	// shared, when set, replaces rangesCursor: the scan's readers take
	// blocks from their queue sharedIdx and steal from each other's.
	shared    *sharedBlocks
	sharedIdx int
	// sharedTaken counts the blocks this reader took, which paces its prefetches.
	sharedTaken  int
	snapshotTS   types.TS
	iteratePhase engine.DataState

	//TODO:: It's so ugly, need to refactor
	//for order by
	desc       bool
	nullsLead  bool
	blockZMS   []index.ZM
	blockNulls []uint32
	sorted     bool // blks need to be sorted by zonemap
	OrderBy    []*plan.OrderBySpec
	Limit      uint64

	filterZM        objectio.ZoneMap
	tombstonePolicy engine.TombstoneApplyPolicy

	workspaceDeletes struct {
		initialized bool
		txnOffset   int
		entries     []workspaceDeleteEntry
		byBlock     map[objectio.Blockid][]workspaceDeleteEntry
		pointRows   map[objectio.Blockid][]uint64
	}

	pStateTombstoneObjects struct {
		initialized bool
		index       tombstoneObjectIndex
		candidates  []int
	}
}

type workspaceDeleteEntry struct {
	rowIds []objectio.Rowid
	sorted bool
}

const mergeWorkspaceDeleteEntriesThreshold = 1024
const indexWorkspaceDeleteEntriesForBlockThreshold = 128
const maxIndexedWorkspaceDeleteRowsPerBlock = 256

// Building the tombstone range index has a fixed per-scan cost. Benchmarks
// with the QA shape (700 tombstone objects) put its break-even point below 32
// blocks, so smaller scans retain the allocation-free linear iterator.
const tombstoneRangeIndexMinBlocks = 32

func (ls *LocalDisttaeDataSource) String() string {
	blks := make([]*objectio.BlockInfo, ls.rangeSlice.Len())
	for i := range blks {
		blks[i] = ls.rangeSlice.Get(i)
	}

	return fmt.Sprintf("snapshot: %s, phase: %v, txnOffset: %d, rangeCursor: %d, state: %p, blk list: %v",
		ls.table.db.op.Txn().DebugString(),
		ls.iteratePhase,
		ls.txnOffset,
		ls.rangesCursor,
		ls.pState,
		blks)
}

func (ls *LocalDisttaeDataSource) SetOrderBy(orderby []*plan.OrderBySpec) {
	ls.OrderBy = orderby
	ls.desc = len(orderby) > 0 && orderby[0] != nil && orderby[0].Flag&plan.OrderBySpec_DESC != 0
	ls.nullsLead = len(orderby) > 0 && orderby[0] != nil && readutil.OrderHeadNullsLead(orderby[0].Flag)
	// Ordered scans prune blocks after reading their zone maps. Prefetching the
	// original block order can read whole objects that the scan will skip.
	ls.rc.fewBlocks = ls.rangeSlice.Len() < 4
	ls.rc.prefetchDisabled = len(orderby) > 0 && ls.Limit == 0
}

func (ls *LocalDisttaeDataSource) GetOrderBy() []*plan.OrderBySpec {
	return ls.OrderBy
}

func (ls *LocalDisttaeDataSource) SetFilterZM(zm objectio.ZoneMap) {
	if len(ls.OrderBy) == 0 || ls.OrderBy[0] == nil || ls.OrderBy[0].Expr == nil ||
		!readutil.UsableOrderZoneMap(zm, ls.OrderBy[0].Expr.Typ, ls.desc) {
		return
	}
	if !ls.filterZM.IsInited() {
		ls.filterZM = zm.Clone()
		return
	}
	if ls.desc && ls.filterZM.CompareMax(zm) < 0 {
		ls.filterZM = zm.Clone()
		return
	}
	if !ls.desc && ls.filterZM.CompareMin(zm) > 0 {
		ls.filterZM = zm.Clone()
		return
	}
}

func (ls *LocalDisttaeDataSource) needReadBlkByZM(i int) bool {
	zm := ls.blockZMS[i]
	if !ls.filterZM.IsInited() || !zm.IsInited() {
		return true
	}
	keep := false
	if ls.desc {
		keep = ls.filterZM.CompareMax(zm) <= 0
	} else {
		keep = ls.filterZM.CompareMin(zm) >= 0
	}
	if keep {
		return true
	}
	// Zone maps describe non-NULL extrema only, so the interval rule above
	// says nothing about rows a NULL-carrying block keeps unless NULLs also
	// lead the requested head: those blocks must always be read. Under a
	// trailing placement every NULL ranks after all head candidates, so the
	// interval rule alone stays sound and null counts are deliberately
	// ignored.
	if ls.nullsLead && i < len(ls.blockNulls) && ls.blockNulls[i] > 0 {
		return true
	}
	return false
}

func (ls *LocalDisttaeDataSource) getBlockZMs(ctx context.Context) ([]index.ZM, []uint32, error) {
	if len(ls.OrderBy) == 0 || ls.OrderBy[0] == nil || ls.OrderBy[0].Expr == nil {
		return nil, nil, moerr.NewInternalError(ctx, "missing ORDER BY expression for ordered scan")
	}
	orderByCol, _ := ls.OrderBy[0].Expr.Expr.(*plan.Expr_Col)
	if orderByCol == nil || orderByCol.Col == nil {
		return nil, nil, moerr.NewInternalError(ctx, "invalid ORDER BY column for ordered scan")
	}

	def := ls.table.tableDef

	// Find the column by name instead of using ColPos directly.
	// In JOIN scenarios, ColPos points to the projection list position,
	// not the table column position. We need to find the column by name.
	var orderByColIDX int = -1
	orderByColName := strings.ToLower(orderByCol.Col.Name)

	// Extract column name from qualified name format (e.g., "db.table.column" -> "column")
	// Use LastIndex to handle cases where column name itself might contain dots
	if idx := strings.LastIndex(orderByColName, "."); idx >= 0 {
		orderByColName = orderByColName[idx+1:]
	}

	// Validate RelPos: In JOIN scenarios, RelPos indicates which table the column belongs to.
	// For LocalDisttaeDataSource, we typically only handle one table (RelPos=0 or -1).
	// If RelPos > 0, it might indicate the column is from a joined table, which we can't handle here.
	// However, in practice, ORDER BY columns from joined tables might still be processed,
	// so we'll proceed but log a warning if RelPos seems inconsistent.
	relPos := orderByCol.Col.RelPos
	if relPos > 0 {
		// This might be a column from a joined table, but we'll still try to find it
		// in the current table definition as the column might have been projected.
		logutil.Debug("getBlockZMs: ORDER BY column has RelPos > 0, might be from joined table",
			zap.String("column", orderByCol.Col.Name),
			zap.Int32("RelPos", relPos))
	}

	// First try to use Name2ColIndex if available (O(1) lookup)
	// Note: Name2ColIndex keys should be lowercase according to proto definition
	if def.Name2ColIndex != nil {
		if colIdx, ok := def.Name2ColIndex[orderByColName]; ok {
			if colIdx >= 0 && int(colIdx) < len(def.Cols) {
				// Verify the found column's type matches the ORDER BY expression type
				foundCol := def.Cols[colIdx]
				if foundCol.Typ.Id == ls.OrderBy[0].Expr.Typ.Id {
					orderByColIDX = int(foundCol.Seqnum)
				} else {
					logutil.Warn("getBlockZMs: type mismatch in Name2ColIndex lookup",
						zap.String("column", orderByColName),
						zap.Int32("foundType", foundCol.Typ.Id),
						zap.Int32("expectedType", ls.OrderBy[0].Expr.Typ.Id))
				}
			}
		}
	}

	// If Name2ColIndex is not available or lookup failed, search by name
	if orderByColIDX == -1 {
		for _, col := range def.Cols {
			if strings.ToLower(col.Name) == orderByColName {
				// Verify type match before using this column
				if col.Typ.Id == ls.OrderBy[0].Expr.Typ.Id {
					orderByColIDX = int(col.Seqnum)
					break
				} else {
					logutil.Debug("getBlockZMs: found column by name but type mismatch, continuing search",
						zap.String("column", orderByColName),
						zap.Int32("foundType", col.Typ.Id),
						zap.Int32("expectedType", ls.OrderBy[0].Expr.Typ.Id))
				}
			}
		}
	}

	// Fallback to ColPos only if:
	// 1. Name lookup completely failed
	// 2. RelPos is 0 or -1 (indicating it's from the current table, not a joined table)
	// 3. ColPos is within valid bounds
	// This fallback is risky in JOIN scenarios, so we add extra validation
	if orderByColIDX == -1 {
		if relPos <= 0 && orderByCol.Col.ColPos >= 0 && int(orderByCol.Col.ColPos) < len(def.Cols) {
			fallbackCol := def.Cols[int(orderByCol.Col.ColPos)]
			// Verify type match before using fallback
			if fallbackCol.Typ.Id == ls.OrderBy[0].Expr.Typ.Id {
				orderByColIDX = int(fallbackCol.Seqnum)
				logutil.Debug("getBlockZMs: using ColPos fallback",
					zap.String("column", orderByCol.Col.Name),
					zap.Int32("ColPos", orderByCol.Col.ColPos),
					zap.String("foundColumn", fallbackCol.Name))
			} else {
				logutil.Warn("getBlockZMs: ColPos fallback type mismatch",
					zap.String("column", orderByCol.Col.Name),
					zap.Int32("ColPos", orderByCol.Col.ColPos),
					zap.Int32("foundType", fallbackCol.Typ.Id),
					zap.Int32("expectedType", ls.OrderBy[0].Expr.Typ.Id))
			}
		}
	}

	// If we still haven't found the column, return a plan error.
	if orderByColIDX == -1 {
		var availableCols []string
		for _, col := range def.Cols {
			availableCols = append(availableCols, fmt.Sprintf("%s(type=%d)", col.Name, col.Typ.Id))
		}
		return nil, nil, moerr.NewInternalErrorf(ctx,
			"getBlockZMs: cannot find column for ORDER BY: name=%s, ColPos=%d, RelPos=%d, expectedType=%d, tableColsCount=%d, availableCols=%v",
			orderByCol.Col.Name, orderByCol.Col.ColPos, relPos, ls.OrderBy[0].Expr.Typ.Id, len(def.Cols), availableCols)
	}

	sliceLen := ls.rangeSlice.Len()
	blockZMS := make([]index.ZM, sliceLen)
	// Null counts ride the same immutable metadata the zone maps come from
	// (an upper bound of visible NULLs under any tombstone overlay), so the
	// reader can honor a leading NULL placement without extra object reads.
	blockNulls := make([]uint32, sliceLen)
	var objDataMeta objectio.ObjectDataMeta
	var location objectio.Location
	for i := ls.rangesCursor; i < sliceLen; i++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		block := ls.rangeSlice.Get(i)
		if block.IsAppendable() {
			continue
		}
		location = block.MetaLocation()
		if !objectio.IsSameObjectLocVsMeta(location, objDataMeta) {
			objMeta, err := objectio.FastLoadObjectMeta(ctx, &location, false, ls.fs)
			if err != nil {
				return nil, nil, err
			}
			objDataMeta = objMeta.MustDataMeta()
		}
		blkMeta := objDataMeta.GetBlockMeta(uint32(location.ID()))
		if ls.readSpec == nil && orderByColIDX > int(blkMeta.GetMaxSeqnum()) {
			continue
		}
		colMeta, err := objectio.ResolveColumnMeta(ls.readSpec, blkMeta, uint16(orderByColIDX))
		if err != nil {
			return nil, nil, err
		}
		zm := colMeta.ZoneMap()
		if readutil.UsableOrderZoneMap(zm, ls.OrderBy[0].Expr.Typ, ls.desc) {
			blockZMS[i] = zm
		}
		blockNulls[i] = colMeta.NullCnt()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return blockZMS, blockNulls, nil
}

func (ls *LocalDisttaeDataSource) sortBlockList() {
	sliceLen := ls.rangeSlice.Len()
	helper := make([]blockSortHelper, sliceLen)
	for i := range sliceLen {
		helper[i].blk = ls.rangeSlice.Get(i)
		helper[i].zm = ls.blockZMS[i]
		if i < len(ls.blockNulls) {
			helper[i].nulls = ls.blockNulls[i]
		}
	}
	ls.rangeSlice = make(objectio.BlockInfoSlice, ls.rangeSlice.Size())

	// compareInit orders uninitialized zone maps before initialized ones and
	// treats two uninitialized zone maps as equal, so the comparator is a valid
	// strict weak ordering (unlike a bare min/max compare, which is undefined for
	// uninitialized zone maps). It returns (result, done): done is false only when
	// both zone maps are initialized and the caller must compare values.
	compareInit := func(a, b blockSortHelper) (int, bool) {
		ai, bi := a.zm.IsInited(), b.zm.IsInited()
		if ai && bi {
			return 0, false
		}
		if ai == bi {
			return 0, true // both uninitialized: equal
		}
		if !ai {
			return -1, true // uninitialized sorts first
		}
		return 1, true
	}
	if ls.desc {
		slices.SortFunc(helper, func(a, b blockSortHelper) int {
			if r, done := compareInit(a, b); done {
				return r
			}
			return b.zm.CompareMax(a.zm) // descending by max
		})
	} else {
		slices.SortFunc(helper, func(a, b blockSortHelper) int {
			if r, done := compareInit(a, b); done {
				return r
			}
			return a.zm.CompareMin(b.zm) // ascending by min
		})
	}

	for i := range helper {
		ls.rangeSlice.Set(i, helper[i].blk)
		//ls.ranges[i] = helper[i].blk
		ls.blockZMS[i] = helper[i].zm
		if i < len(ls.blockNulls) {
			ls.blockNulls[i] = helper[i].nulls
		}
	}
}

func (ls *LocalDisttaeDataSource) Close() {
	ls.rc.prefetch.End()
	ls.cachedBat = nil
	ls.cachedSels.Free()
	ls.replay = replayFilter{}
	if ls.pStateRows.insIter != nil {
		ls.pStateRows.insIter.Close()
		ls.pStateRows.insIter = nil
	}
	ls.pStateTombstoneObjects.initialized = false
	ls.pStateTombstoneObjects.index = tombstoneObjectIndex{}
	ls.pStateTombstoneObjects.candidates = nil
}

func (ls *LocalDisttaeDataSource) Next(
	ctx context.Context,
	cols []string,
	types []types.Type,
	seqNums []uint16,
	pkSeqNum int32,
	filter any,
	mp *mpool.MPool,
	outBatch *batch.Batch,
) (info *objectio.BlockInfo, state engine.DataState, err error) {

	if ls.memPKFilter == nil {
		ff := filter.(*readutil.MemPKFilter)
		ls.memPKFilter = ff
	}

	if len(cols) == 0 {
		state = engine.End
		return
	}

	injected, logLevel := objectio.LogReaderInjected(
		ls.table.db.databaseName, ls.table.tableName,
	)
	if injected && logLevel > 0 {
		defer func() {
			if err != nil {
				logutil.Error(
					"LOGREADER-INJECTED-2",
					zap.String("table", ls.table.tableName),
					zap.String("txn", ls.table.db.op.Txn().DebugString()),
					zap.String("ps", fmt.Sprintf("%p", ls.pState)),
					zap.Error(err),
				)
				return
			}
			if state == engine.End {
				return
			}
			if info != nil {
				logutil.Info(
					"LOGREADER-INJECTED-2",
					zap.String("table", ls.table.tableName),
					zap.String("txn", ls.table.db.op.Txn().DebugString()),
					zap.String("ps", fmt.Sprintf("%p", ls.pState)),
					zap.String("blk", info.String()),
				)
			} else {
				maxLogCnt := 10
				if logLevel > 1 {
					maxLogCnt = outBatch.RowCount()
				}
				logutil.Info(
					"LOGREADER-INJECTED-2",
					zap.String("table", ls.table.tableName),
					zap.String("txn", ls.table.db.op.Txn().DebugString()),
					zap.String("data", batch.MoBatchToString(outBatch, maxLogCnt)),
					zap.String("ps", fmt.Sprintf("%p", ls.pState)),
				)
			}
		}()
	}

	// bathed prefetch block data and deletes
	ls.batchPrefetch(ctx, seqNums)

	for {
		switch ls.iteratePhase {
		case engine.InMem:
			outBatch.CleanOnlyData()
			if err = ls.iterateInMemData(
				ctx, cols, types, seqNums, pkSeqNum, outBatch, mp,
			); err != nil {
				state = engine.InMem
				return
			}

			if outBatch.RowCount() == 0 {
				ls.iteratePhase = engine.Persisted
				continue
			}

			state = engine.InMem
			return

		case engine.Persisted:
			// if satisfies:
			//	  1. pk equal
			//    2. already found one row
			// then skip all the following blocks
			if ok1, ok2 := ls.memPKFilter.Exact(); ok1 && ok2 {
				state = engine.End
				return
			}

			if ls.shared != nil {
				var ok bool
				if info, ok = ls.claimSharedBlock(ctx, seqNums); !ok {
					state = engine.End
					return
				}
				state = engine.Persisted
				return
			}

			if ls.rangesCursor >= ls.rangeSlice.Len() {
				state = engine.End
				return
			}

			if err = ls.handleOrderBy(ctx); err != nil {
				state = engine.Persisted
				return
			}

			if ls.rangesCursor >= ls.rangeSlice.Len() {
				state = engine.End
				return
			}

			info = ls.rangeSlice.Get(ls.rangesCursor)
			if !ls.rc.prefetchDisabled && len(ls.OrderBy) == 0 && fileservice.GetFileServicePolicy(ctx).Any(fileservice.ColumnPrefetch) {
				ls.rc.prefetch.Reach(ctx, ls.fs, info, seqNums)
			}
			ls.rangesCursor++
			state = engine.Persisted
			return

		case engine.End:
			state = ls.iteratePhase
			return
		}
	}
}

func (ls *LocalDisttaeDataSource) handleOrderBy(ctx context.Context) error {
	// for ordered scan, sort blocklist by zonemap info, and then filter by zonemap
	if len(ls.OrderBy) > 0 && ls.Limit == 0 {
		if !ls.sorted {
			ls.desc = ls.OrderBy[0].Flag&plan.OrderBySpec_DESC != 0
			ls.nullsLead = readutil.OrderHeadNullsLead(ls.OrderBy[0].Flag)
			blockZMS, blockNulls, err := ls.getBlockZMs(ctx)
			if err != nil {
				return err
			}
			ls.blockZMS = blockZMS
			ls.blockNulls = blockNulls
			ls.sortBlockList()
			ls.sorted = true
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		i := ls.rangesCursor
		sliceLen := ls.rangeSlice.Len()
		for i < sliceLen {
			if ls.needReadBlkByZM(i) {
				break
			}
			i++
		}
		ls.rangesCursor = i
	}
	return nil
}

func (ls *LocalDisttaeDataSource) iterateInMemData(
	ctx context.Context,
	cols []string,
	colTypes []types.Type,
	seqNums []uint16,
	pkSeqNums int32,
	outBatch *batch.Batch,
	mp *mpool.MPool,
) (err error) {

	outBatch.SetRowCount(0)

	if ls.category != engine.ShardingRemoteDataSource {
		if err = ls.filterInMemUnCommittedInserts(ctx, seqNums, pkSeqNums, mp, outBatch); err != nil {
			return err
		}
	}

	if ls.category != engine.ShardingLocalDataSource {
		if err = ls.filterInMemCommittedInserts(ctx, colTypes, seqNums, mp, outBatch); err != nil {
			return err
		}
	}

	return nil
}

// unionWorkspaceRows appends to outBatch the first (at most) limit rows set
// in rows of a workspace batch bat, and removes them from rows. It returns
// the number of rows appended.
func (ls *LocalDisttaeDataSource) unionWorkspaceRows(
	outBatch *batch.Batch,
	bat *batch.Batch,
	seqNums []uint16,
	rows *bitmap.Bitmap,
	limit int,
	mp *mpool.MPool,
) (int, error) {
	if rows.IsEmpty() {
		return 0, nil
	}
	head := rows
	var headBuf bitmap.Bitmap
	defer headBuf.Free()
	if rows.Count() > limit {
		if err := headBuf.InitWith(rows, ls.mp.Base()); err != nil {
			return 0, err
		}
		headBuf.KeepFirstN(limit)
		head = &headBuf
	}
	for i, destVec := range outBatch.Vecs {
		src, err := workspaceColumn(bat, ls.workspaceColumnPosition(seqNums[i]))
		if err != nil {
			return 0, err
		}
		if err := destVec.UnionByMask(src, head, mp); err != nil {
			return 0, err
		}
	}
	n := head.Count()
	if head == rows {
		rows.Clear()
	} else {
		rows.AndNot(head)
	}
	return n, nil
}

func checkWorkspaceEntryType(
	tbl *txnTable,
	entry Entry,
	isInsert bool,
) bool {
	if entry.DatabaseId() != tbl.db.databaseId || entry.TableId() != tbl.tableId {
		return false
	}

	if entry.bat == nil {
		return false
	}

	// within a txn, the later statement could delete the previous
	// inserted rows, the left rows will be recorded in `batSelectList`.
	// if no rows left, this bat can be seen deleted.
	//
	// Note that: some row have been deleted, but some left
	if isInsert {
		if entry.typ != INSERT ||
			entry.bat == nil ||
			entry.bat.IsEmpty() ||
			entry.attrs[0] == catalog.BlockMeta_BlockInfo {
			return false
		}
		if deleted, exist := tbl.getTxn().batchSelectList[entry.bat]; exist &&
			len(deleted) == entry.bat.RowCount() {
			// all rows have deleted in this bat
			return false
		}
		return true
	}

	// handle delete entry
	return (entry.typ == DELETE) && (entry.fileName == "")
}

// Workspace INSERTs store logical columns after the generated rowid.
// The table definition can synthesize that rowid with a zero sequence number.
func workspaceColumnPositions(def *plan.TableDef) map[uint16]int {
	logical := 0
	for _, col := range def.GetCols() {
		if objectio.IsPhysicalAddr(col.Name) {
			continue
		}
		if col.Seqnum != uint32(logical) {
			positions := make(map[uint16]int, len(def.Cols))
			pos := 1
			for _, col := range def.Cols {
				if !objectio.IsPhysicalAddr(col.Name) {
					positions[uint16(col.Seqnum)] = pos
					pos++
				}
			}
			return positions
		}
		logical++
	}
	return nil
}

func (ls *LocalDisttaeDataSource) workspaceColumnPosition(seq uint16) int {
	if seq == objectio.SEQNUM_ROWID {
		return 0
	}
	if ls.workspaceCols != nil {
		// Position 0 is rowid. A missing sequence must never resolve to it.
		if pos, ok := ls.workspaceCols[seq]; ok {
			return pos
		}
		return -1
	}
	return int(seq) + 1
}

func workspaceColumn(bat *batch.Batch, position int) (*vector.Vector, error) {
	if position < 0 || position >= len(bat.Vecs) || bat.Vecs[position] == nil {
		return nil, moerr.NewInternalErrorNoCtxf("invalid workspace INSERT column position %d (batch has %d vectors)", position, len(bat.Vecs))
	}
	return bat.Vecs[position], nil
}

func (ls *LocalDisttaeDataSource) filterInMemUnCommittedInserts(
	_ context.Context,
	seqNums []uint16,
	pkSeqNum int32,
	mp *mpool.MPool,
	outBatch *batch.Batch,
) error {
	if ls.wsCursor >= ls.txnOffset {
		return nil
	}
	ls.table.getTxn().Lock()
	ls.rc.WorkspaceLocked = true
	defer func() {
		ls.table.getTxn().Unlock()
		ls.rc.WorkspaceLocked = false
	}()

	rows := 0
	writes := ls.table.getTxn().writes
	//maxRows := objectio.BlockMaxRows
	if len(writes) == 0 {
		return nil
	}

	var (
		skipMask       objectio.Bitmap
		packer         *types.Packer
		hasOffsets     bool // the entry's rows are already set in entryRows
		entryRows      bitmap.Bitmap
		retainedRowIds []objectio.Rowid
	)
	defer entryRows.Free()

	enableFilter := ls.memPKFilter.Valid()
	pkPos, bfPos := -1, -1
	if enableFilter && pkSeqNum >= 0 && pkSeqNum < objectio.SEQNUM_UPPER {
		pkPos = ls.workspaceColumnPosition(uint16(pkSeqNum))
	}
	enableBF := ls.memPKFilter.HasMemberFilter()
	if enableBF {
		bfPos = ls.workspaceColumnPosition(uint16(ls.memPKFilter.BFSeqNum))
	}

	for {

		for {
			if ls.cachedBat == nil {
				break
			}

			n, err := ls.unionWorkspaceRows(outBatch, ls.cachedBat, seqNums, &ls.cachedSels, objectio.BlockMaxRows, mp)
			if err != nil {
				return err
			}
			if n == objectio.BlockMaxRows {
				outBatch.SetRowCount(outBatch.Vecs[0].Length())
				return nil
			}

			ls.cachedBat = nil
			rows += n
			ls.wsCursor++

		}

		if ls.wsCursor >= ls.txnOffset {
			break
		}

		entry := writes[ls.wsCursor]

		if ok := checkWorkspaceEntryType(ls.table, entry, true); !ok {
			ls.wsCursor++
			continue
		}

		rowIDs, err := workspaceColumn(entry.bat, 0)
		if err != nil {
			return err
		}
		retainedRowIds = vector.MustFixedColWithTypeCheck[objectio.Rowid](rowIDs)
		var pkVec, bfVec *vector.Vector
		if enableFilter {
			if pkVec, err = workspaceColumn(entry.bat, pkPos); err != nil {
				return err
			}
		}
		if enableBF {
			if bfVec, err = workspaceColumn(entry.bat, bfPos); err != nil {
				return err
			}
		}
		// Note: this implementation depends on that the offsets from rowids is a 0-based consecutive seq.
		// Refer to genBlock and genRowid method.

		// Skip whole batches whose encoded-PK envelope provably misses this
		// filter before the per-row encode+probe pass. Without this, every
		// point read re-encoded every workspace batch's primary keys, so
		// single-row UPDATE statements slowed down linearly with the number
		// of rows already modified by the transaction (issue 26796).
		if enableFilter && entry.pkRange.inited && entry.pkCheckPos == pkPos &&
			!ls.memPKFilter.MayMatchKeyRange(entry.pkRange.min, entry.pkRange.max) {
			ls.wsCursor++
			continue
		}

		// Exact single-key probes answer through the per-batch key index: the
		// definitive hit/miss avoids re-encoding the whole batch's primary
		// keys, which kept growing single-row UPDATE statement cost with the
		// transaction's size (issue 26796). The answer stays equivalent to
		// the FilterVector path only while both provisos hold:
		//
		//   - no independent membership filter is attached to this scan: a
		//     membership filter binds its own column (e.g. __mo_index_pri_col)
		//     and its set can be exact, so a primary-key hit alone never
		//     proves the row may surface;
		//   - the filter's bound column matches the column the index was
		//     built on, so index and filter encode the same key domain.
		//
		// Both fail closed to the FilterVector plus membership path below.
		if exactKey, isExact := ls.memPKFilter.ExactPointKey(); isExact &&
			entry.pkRange.inited &&
			!enableBF &&
			entry.pkCheckPos == pkPos {
			index, built := ls.table.getTxn().ensureInsertKeyOffsetsLocked(&writes[ls.wsCursor])
			if built {
				readutil.RecordIndexProbeForTest()
				rowOffs := index.offsets[string(exactKey)]
				if len(rowOffs) == 0 {
					ls.wsCursor++
					continue
				}
				if err := entryRows.InitWithSize(int64(entry.bat.RowCount()), ls.mp.Base()); err != nil {
					return err
				}
				for _, off := range rowOffs {
					entryRows.Add(uint64(off))
				}
				hasOffsets = true
				// shared tail below consumes entryRows and applies tombstones
			} else {
				hasOffsets = false
			}
		} else {
			hasOffsets = false
		}

		if !hasOffsets {
			if err := entryRows.InitWithSize(int64(entry.bat.RowCount()), ls.mp.Base()); err != nil {
				return err
			}
			func() {
				defer func() { skipMask.Release() }()
				// apply pk filter on workspace entries
				if enableFilter {
					skipMask = objectio.GetReusableBitmap()
					func() {
						put := ls.table.db.getEng().packerPool.Get(&packer)
						defer put.Put()
						ls.memPKFilter.FilterVector(pkVec, packer, &skipMask)
					}()
				}

				// apply bf filter on workspace entries
				if enableBF {
					if !skipMask.IsValid() {
						skipMask = objectio.GetReusableBitmap()
					}
					ls.memPKFilter.FilterHint.BF.TestVector(bfVec, func(exist bool, isnull bool, row int) {
						if !exist {
							skipMask.Add(uint64(row))
						}
					})
				}

				readutil.RowIdsToRows(retainedRowIds, skipMask, &entryRows)
			}()
		}

		if entryRows.IsEmpty() {
			ls.wsCursor++
			continue
		}
		//row ids in retainedRowIds come from the same block, pls ref to writeBatch().
		b := retainedRowIds[0].BorrowBlockID()
		if err := ls.ApplyTombstones(
			ls.ctx, b, &entryRows, engine.Policy_CheckUnCommittedOnly); err != nil {
			return err
		}

		count := entryRows.Count()
		if count == 0 {
			ls.wsCursor++
			continue
		}

		take := count
		if rows+count >= objectio.BlockMaxRows {
			// The entry fills the batch; the rest of its rows wait in
			// cachedSels for the next call.
			ls.cachedBat = entry.bat
			take = objectio.BlockMaxRows - rows
		}
		n, err := ls.unionWorkspaceRows(outBatch, entry.bat, seqNums, &entryRows, take, mp)
		if err != nil {
			return err
		}
		if ls.cachedBat == entry.bat {
			ls.cachedSels.Swap(&entryRows)
		}

		if rows+n == objectio.BlockMaxRows {
			break
		}

		rows += n
		ls.wsCursor++

	}

	outBatch.SetRowCount(outBatch.Vecs[0].Length())
	return nil
}

type replayFilter struct {
	pred  readutil.ReplayInt32Equal
	batch *logtailreplay.ReplayBatch
	vec   *vector.Vector
}

func (ls *LocalDisttaeDataSource) HasReplayRows() bool {
	return ls.iteratePhase == engine.InMem && ls.pState != nil && ls.pState.ApproxInMemRows() > 0
}

func (ls *LocalDisttaeDataSource) SetReplayPredicate(pred readutil.ReplayInt32Equal) {
	ls.replay = replayFilter{pred: pred}
}

// Never report a layout error here. The normal path may hide this row
// behind a workspace delete, or synthesize a historical missing column.
func (r *replayFilter) rejects(e *logtailreplay.RowEntry) bool {
	if e.Batch != r.batch {
		r.batch = e.Batch
		r.vec = e.Batch.Int32Column(r.pred.Seq, r.pred.Name)
	}
	if r.vec == nil || uint64(e.Offset) >= uint64(r.vec.Length()) {
		return false
	}
	return r.vec.IsNull(uint64(e.Offset)) || vector.GetFixedAtNoTypeCheck[int32](r.vec, int(e.Offset)) != r.pred.Value
}

// The committed iterator already resolves in-memory committed deletes.
// Check every remaining source used by ApplyTombstones for this scan.
// A zero workspace prefix alone says nothing about flushed or raw deletes.
func (ls *LocalDisttaeDataSource) hasUncommittedDeletes() bool {
	if ls.category == engine.ShardingRemoteDataSource && ls.extraTombstones != nil {
		return true
	}
	memory := ls.tombstonePolicy&engine.Policy_SkipUncommitedInMemory == 0
	files := ls.tombstonePolicy&engine.Policy_SkipUncommitedS3 == 0
	if !memory && !files {
		return false
	}
	txn := ls.table.getTxn()
	id := ls.table.tableId
	if memory && ls.txnOffset > 0 {
		txn.Lock()
		has := len(ls.workspaceDeleteEntriesLocked()) != 0
		txn.Unlock()
		if has {
			return true
		}
	}
	if files {
		t := &txn.flushedTombstones
		t.mu.RLock()
		has := len(t.tables[id]) != 0
		t.mu.RUnlock()
		if has {
			return true
		}
	}
	if memory {
		d := txn.deletedBlocks
		if d == nil {
			return false
		}
		d.RLock()
		has := len(d.offsets[id]) != 0
		d.RUnlock()
		return has
	}
	return false
}

func (ls *LocalDisttaeDataSource) filterInMemCommittedInserts(
	ctx context.Context,
	colTypes []types.Type,
	seqNums []uint16,
	mp *mpool.MPool,
	outBatch *batch.Batch,
) error {
	if outBatch.RowCount() >= objectio.BlockMaxRows {
		return nil
	}

	var (
		err error
		row bitmap.Bitmap // a one-row selection for the tombstone check
	)
	defer row.Free()

	var summaryBuf *bytes.Buffer
	if v := ctx.Value(defines.ReaderSummaryKey{}); v != nil {
		summaryBuf = v.(*bytes.Buffer)
	}
	filter := ls.replay.pred.Name != "" && summaryBuf == nil
	if ls.pStateRows.insIter == nil {
		switch {
		case ls.memPKFilter.Valid():
			ls.pStateRows.insIter = ls.pState.NewPrimaryKeyIterWithFilters(
				ls.memPKFilter.TS,
				ls.memPKFilter.Specs())
		case ls.memPKFilter.ClusterKeyValid():
			ls.pStateRows.insIter = ls.pState.NewClusterKeyIterWithFilters(
				ls.memPKFilter.ClusterKeyTS(),
				ls.memPKFilter.ClusterKeyDescriptor(),
				ls.memPKFilter.ClusterKeySpecs())
		case filter:
			ls.pStateRows.insIter = ls.pState.NewPrunedRowsIter(ls.ctx, ls.snapshotTS, ls.replay.pred)
		default:
			ls.pStateRows.insIter = ls.pState.NewRowsIter(ls.snapshotTS, nil, false)
		}
		if summaryBuf != nil {
			summaryBuf.WriteString(fmt.Sprintf("[PScan] insIter created %v\n", ls.memPKFilter.String()))
		}
	}

	var (
		physicalColumn    vector.Vector
		physicalColumnPtr *vector.Vector
		physicalColumnPos int
		// physicalMP grows the rowid column. A private rowid scratch column is
		// not output, so it is never charged to an accounted view of mp.
		physicalMP = mp
	)
	// The reader maps the physical address column to SEQNUM_ROWID.
	if physicalColumnPos = slices.Index(
		seqNums,
		objectio.SEQNUM_ROWID,
	); physicalColumnPos == -1 {
		physicalMP = mp.Base()
		physicalColumn.InitVec(objectio.RowidType, physicalMP)
		physicalColumnPtr = &physicalColumn
		defer physicalColumn.Free(physicalMP)
	} else {
		physicalColumnPtr = outBatch.Vecs[physicalColumnPos]
	}

	applyPolicy := engine.TombstoneApplyPolicy(
		engine.Policy_SkipCommittedInMemory | engine.Policy_SkipCommittedS3,
	)

	var (
		goNext      bool = true
		minTS            = types.MaxTs()
		inputRowCnt      = outBatch.RowCount()
		applyOffset      = 0
		iterKind         = "rows"
	)
	if ls.memPKFilter.Valid() {
		iterKind = "primary-key"
	} else if ls.memPKFilter.ClusterKeyValid() {
		iterKind = "cluster-key"
	}

	var (
		scan      int
		inserted  int
		bfSkipped int
		delInFile int
	)

	checkDeletes := ls.pState.ApproxInMemRows() > 0 && ls.hasUncommittedDeletes()

	for goNext && outBatch.Vecs[0].Length() < int(objectio.BlockMaxRows) {
		for outBatch.Vecs[0].Length() < int(objectio.BlockMaxRows) {
			if goNext = ls.pStateRows.insIter.Next(); !goNext {
				if filter {
					if err := ls.ctx.Err(); err != nil {
						return err
					}
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				break
			}

			entry := ls.pStateRows.insIter.Entry()
			scan++
			if filter {
				if scan%1024 == 0 && ctx.Err() != nil {
					return ctx.Err()
				}
				if ls.replay.rejects(entry) {
					continue
				}
			}
			if checkDeletes {
				b, o := entry.RowID.Decode()

				// The one-row selection reuses row's words across entries.
				if row.Len() <= int64(o) {
					if err = row.InitWithSize(max(int64(o)+1, int64(objectio.BlockMaxRows)), ls.mp.Base()); err != nil {
						return err
					}
				}
				row.Add(uint64(o))
				if err = ls.ApplyTombstones(ls.ctx, b, &row, applyPolicy); err != nil {
					return err
				}
				visible := row.Contains(uint64(o))
				row.Remove(uint64(o))
				if !visible {
					continue
				}
			}
			// apply bf filter on committed entries
			if ls.memPKFilter.HasBF && ls.memPKFilter.BFSeqNum != -1 {
				bfSeq := uint16(ls.memPKFilter.BFSeqNum)
				bfColVec, err := entry.Batch.DataColumn(bfSeq, ls.readSpec)
				if err != nil {
					return err
				}
				if bfColVec == nil || bfColVec.IsNull(uint64(entry.Offset)) ||
					!ls.memPKFilter.FilterHint.BF.Test(bfColVec.GetRawBytesAt(int(entry.Offset))) {
					bfSkipped++
					continue
				}
			}

			if minTS.GT(&entry.Time) {
				minTS = entry.Time
			}
			inserted++
			if err = vector.AppendFixed(
				physicalColumnPtr,
				entry.RowID,
				false,
				physicalMP,
			); err != nil {
				return err
			}
			for i := range outBatch.Vecs {
				if i == physicalColumnPos {
					continue
				}
				if seqNums[i] == objectio.SEQNUM_COMMITTS {
					// Replayed rows keep commit time on RowEntry, not in the
					// retained batch's zero-length timestamp vector.
					if err = vector.AppendFixed(outBatch.Vecs[i], entry.Time, false, mp); err != nil {
						return err
					}
					continue
				}

				src, err := entry.Batch.DataColumn(seqNums[i], ls.readSpec)
				if err != nil {
					return err
				}
				if src == nil {
					err = ls.readSpec.AppendMissingRows(seqNums[i], outBatch.Vecs[i], 1, mp)
				} else {
					err = outBatch.Vecs[i].UnionOne(src, entry.Offset, mp)
				}
				if err != nil {
					return err
				}
			}
		}

		deletedMask := objectio.GetReusableBitmap()

		rowIds := vector.MustFixedColNoTypeCheck[objectio.Rowid](physicalColumnPtr)
		if err = ls.batchApplyTombstoneObjects(
			minTS, rowIds[applyOffset:], &deletedMask); err != nil {
			deletedMask.Release()
			return err
		}

		if deletedMask.Count() > 0 {
			delInFile += deletedMask.Count()
			if physicalColumnPos == -1 {
				if err := physicalColumnPtr.ShrinkByMask(deletedMask.Bitmap(), true, uint64(applyOffset), physicalMP); err != nil {
					deletedMask.Release()
					return err
				}

				// negative shrink requires the bat sorted already
				if err := outBatch.ShrinkByMask(deletedMask.Bitmap(), true, uint64(applyOffset+inputRowCnt), mp); err != nil {
					deletedMask.Release()
					return err
				}
			} else {
				if err := outBatch.ShrinkByMask(deletedMask.Bitmap(), true, uint64(applyOffset), mp); err != nil {
					deletedMask.Release()
					return err
				}
			}
		}

		minTS = types.MaxTs()
		applyOffset = physicalColumnPtr.Length()

		deletedMask.Release()
	}

	outBatch.SetRowCount(outBatch.Vecs[0].Length())

	if summaryBuf != nil {
		summaryBuf.WriteString(fmt.Sprintf("[PScan] scan:%d, inserted:%d, delInFile:%d, outBatchRowCnt: %v\n", scan, inserted, delInFile, outBatch.RowCount()))
	}

	if !filter && outBatch.RowCount()-inputRowCnt == 1 {
		// found one row in InMemCommitted for the pk equal, record it
		ls.memPKFilter.RecordExactHit()
	}
	logPKFilterInMemSummary(
		ctx,
		"local-committed-inserts",
		ls.memPKFilter,
		iterKind,
		scan,
		inserted,
		bfSkipped,
		delInFile,
		outBatch.RowCount()-inputRowCnt,
	)

	return nil
}

// ApplyTombstones check if any deletes exist in
//  1. unCommittedInmemDeletes:
//     a. workspace writes
//     b. flushed to s3
//     c. raw rowId offset deletes (not flush yet)
//  3. committedInmemDeletes
//  4. committedPersistedTombstone
func (ls *LocalDisttaeDataSource) ApplyTombstones(
	ctx context.Context,
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	dynamicPolicy engine.TombstoneApplyPolicy,
) error {

	if rows == nil || rows.IsEmpty() {
		return nil
	}

	if ls.category == engine.ShardingRemoteDataSource {
		if ls.extraTombstones != nil {
			ls.extraTombstones.ApplyInMemTombstones(bid, rows, nil)
			if err := ls.extraTombstones.ApplyPersistedTombstones(ctx, ls.fs, &ls.snapshotTS, bid, rows, nil); err != nil {
				return err
			}
		}
		if rows.IsEmpty() {
			return nil
		}
	}

	if ls.tombstonePolicy&engine.Policy_SkipUncommitedInMemory == 0 &&
		dynamicPolicy&engine.Policy_SkipUncommitedInMemory == 0 {
		ls.applyWorkspaceEntryDeletes(bid, rows, nil)
	}
	if rows.IsEmpty() {
		return nil
	}
	if ls.tombstonePolicy&engine.Policy_SkipUncommitedS3 == 0 &&
		dynamicPolicy&engine.Policy_SkipUncommitedS3 == 0 {
		if err := ls.applyWorkspaceFlushedS3Deletes(bid, rows, nil); err != nil {
			return err
		}
	}
	if rows.IsEmpty() {
		return nil
	}

	if ls.tombstonePolicy&engine.Policy_SkipUncommitedInMemory == 0 &&
		dynamicPolicy&engine.Policy_SkipUncommitedInMemory == 0 {
		ls.applyWorkspaceRawRowIdDeletes(bid, rows, nil)
	}
	if rows.IsEmpty() {
		return nil
	}
	if ls.tombstonePolicy&engine.Policy_SkipCommittedInMemory == 0 &&
		dynamicPolicy&engine.Policy_SkipCommittedInMemory == 0 {
		ls.applyPStateInMemDeletes(bid, rows, nil)
	}
	if rows.IsEmpty() {
		return nil
	}
	if ls.tombstonePolicy&engine.Policy_SkipCommittedS3 == 0 &&
		dynamicPolicy&engine.Policy_SkipCommittedS3 == 0 {
		return ls.applyPStateTombstoneObjects(bid, rows, nil)
	}
	return nil
}

func (ls *LocalDisttaeDataSource) GetTombstones(
	ctx context.Context, bid *objectio.Blockid,
) (deletedRows objectio.Bitmap, err error) {

	deletedRows = objectio.GetReusableBitmap()

	if ls.category == engine.ShardingRemoteDataSource {
		if ls.extraTombstones != nil {
			ls.extraTombstones.ApplyInMemTombstones(bid, nil, &deletedRows)
			if err = ls.extraTombstones.ApplyPersistedTombstones(
				ctx, ls.fs, &ls.snapshotTS, bid, nil, &deletedRows,
			); err != nil {
				deletedRows.Release()
				return
			}
		}
	}

	if ls.tombstonePolicy&engine.Policy_SkipUncommitedInMemory == 0 {
		ls.applyWorkspaceEntryDeletes(bid, nil, &deletedRows)
	}
	if ls.tombstonePolicy&engine.Policy_SkipUncommitedS3 == 0 {
		if err = ls.applyWorkspaceFlushedS3Deletes(
			bid, nil, &deletedRows,
		); err != nil {
			deletedRows.Release()
			return
		}
	}

	if ls.tombstonePolicy&engine.Policy_SkipUncommitedInMemory == 0 {
		ls.applyWorkspaceRawRowIdDeletes(bid, nil, &deletedRows)
	}

	if ls.tombstonePolicy&engine.Policy_SkipCommittedInMemory == 0 {
		ls.applyPStateInMemDeletes(bid, nil, &deletedRows)
	}

	if err = ls.applyPStateTombstoneObjects(bid, nil, &deletedRows); err != nil {
		deletedRows.Release()
		return
	}

	return
}

// The apply functions below take a selection rows of the block's rows and
// remove the deleted ones from it in place, or, with a nil rows, add the
// block's deleted rows to deletedRows.

func (ls *LocalDisttaeDataSource) applyWorkspaceEntryDeletes(
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	deletedRows *objectio.Bitmap,
) {

	// Only the reader's writes[:txnOffset] can contribute entry deletes.
	// Raw row IDs and flushed tombstones are independent checks in the caller.
	if ls.txnOffset == 0 {
		return
	}

	// may have locked in `filterInMemUnCommittedInserts`
	if !ls.rc.WorkspaceLocked {
		ls.table.getTxn().Lock()
		defer ls.table.getTxn().Unlock()
	}

	// A bitmap or a multi-row scan can consume the existing batches directly.
	pointRead := deletedRows == nil && rows != nil && rows.Count() == 1
	blockEntries := ls.workspaceDeleteEntriesForBlockLocked(bid)
	if len(blockEntries) == 0 {
		return
	}
	if pointRead {
		offset64, _ := rows.First()
		if offset64 >= 1<<32 {
			return
		}
		offset := uint32(offset64)
		if deleted := ls.workspaceDeletes.pointRows[*bid]; deleted != nil {
			if offset64 < objectio.BlockMaxRows && deleted[offset/64]&(uint64(1)<<(offset%64)) != 0 {
				rows.Remove(offset64)
			}
			return
		}
		// Every block entry contains only Rowids for bid. Compare offsets
		// directly instead of rebuilding and comparing a full Rowid per batch.
		for _, entry := range blockEntries {
			if len(entry.rowIds) >= 32 && entry.sorted {
				_, found := slices.BinarySearchFunc(entry.rowIds, offset, func(rowID objectio.Rowid, target uint32) int {
					return cmp.Compare(rowID.GetRowOffset(), target)
				})
				if found {
					rows.Remove(offset64)
					return
				}
				continue
			}
			for _, rowID := range entry.rowIds {
				if rowID.GetRowOffset() == offset {
					rows.Remove(offset64)
					return
				}
			}
		}
		if offset64 < objectio.BlockMaxRows {
			ls.indexWorkspaceDeleteBlockAfterPointMissLocked(bid, blockEntries)
		}
		return
	}
	for _, entry := range blockEntries {
		readutil.FastApplyDeletesByRowIds(bid, rows, deletedRows, entry.rowIds, entry.sorted)

		if rows != nil && rows.IsEmpty() {
			break
		}
	}
}

func (ls *LocalDisttaeDataSource) workspaceDeleteEntriesForBlockLocked(
	bid *objectio.Blockid,
) []workspaceDeleteEntry {
	entries := ls.workspaceDeleteEntriesLocked()
	if len(entries) == 0 {
		return nil
	}
	if ls.workspaceDeletes.byBlock == nil {
		ls.workspaceDeletes.byBlock = make(map[objectio.Blockid][]workspaceDeleteEntry)
		for idx := range entries {
			ls.addWorkspaceDeleteEntryByBlock(entries[idx])
		}
	}
	blockEntries := ls.workspaceDeletes.byBlock[*bid]
	return blockEntries
}

func (ls *LocalDisttaeDataSource) indexWorkspaceDeleteBlockAfterPointMissLocked(
	bid *objectio.Blockid,
	blockEntries []workspaceDeleteEntry,
) {
	if len(blockEntries) < indexWorkspaceDeleteEntriesForBlockThreshold {
		return
	}
	_, seen := ls.workspaceDeletes.pointRows[*bid]
	if !seen {
		totalRows := 0
		for _, entry := range blockEntries {
			totalRows += len(entry.rowIds)
			if totalRows > maxIndexedWorkspaceDeleteRowsPerBlock {
				return
			}
			for _, rowID := range entry.rowIds {
				if rowID.GetRowOffset() >= objectio.BlockMaxRows {
					return
				}
			}
		}
		// A nil entry records one full miss without making that first read
		// allocate and populate an index it may never use.
		if ls.workspaceDeletes.pointRows == nil {
			ls.workspaceDeletes.pointRows = make(map[objectio.Blockid][]uint64)
		}
		ls.workspaceDeletes.pointRows[*bid] = nil
		return
	}
	// Two full misses establish reuse. A block has at most 8192 row offsets,
	// so its index uses 1 KiB and is cheaper to build than sorting Rowids.
	rows := make([]uint64, objectio.BlockMaxRows/64)
	for _, entry := range blockEntries {
		for _, rowID := range entry.rowIds {
			offset := rowID.GetRowOffset()
			rows[offset/64] |= uint64(1) << (offset % 64)
		}
	}
	ls.workspaceDeletes.pointRows[*bid] = rows
}

func (ls *LocalDisttaeDataSource) addWorkspaceDeleteEntryByBlock(entry workspaceDeleteEntry) {
	if len(entry.rowIds) == 0 {
		return
	}
	// workspaceDeleteEntriesLocked normalizes every cached entry to sorted rowids,
	// so equal block ids are contiguous and can be indexed by slicing.
	start := 0
	current := entry.rowIds[0].CloneBlockID()
	for idx := 1; idx < len(entry.rowIds); idx++ {
		blockID := entry.rowIds[idx].CloneBlockID()
		if blockID == current {
			continue
		}
		ls.workspaceDeletes.byBlock[current] = append(
			ls.workspaceDeletes.byBlock[current],
			workspaceDeleteEntry{rowIds: entry.rowIds[start:idx], sorted: true})
		start = idx
		current = blockID
	}
	ls.workspaceDeletes.byBlock[current] = append(
		ls.workspaceDeletes.byBlock[current],
		workspaceDeleteEntry{rowIds: entry.rowIds[start:], sorted: true})
}

func (ls *LocalDisttaeDataSource) workspaceDeleteEntriesLocked() []workspaceDeleteEntry {
	if ls.workspaceDeletes.initialized && ls.workspaceDeletes.txnOffset == ls.txnOffset {
		return ls.workspaceDeletes.entries
	}

	entries := ls.workspaceDeletes.entries[:0]
	writes := ls.table.getTxn().writes[:ls.txnOffset]
	for idx := range writes {
		if ok := checkWorkspaceEntryType(ls.table, writes[idx], false); !ok {
			continue
		}

		entryRowIds := vector.MustFixedColNoTypeCheck[objectio.Rowid](writes[idx].bat.Vecs[0])
		sorted := writes[idx].bat.Vecs[0].GetSorted()
		if !sorted {
			if len(entryRowIds) <= 1 {
				sorted = true
			} else {
				entryRowIds = slices.Clone(entryRowIds)
				slices.SortFunc(entryRowIds, func(a, b objectio.Rowid) int { return a.Compare(&b) })
				sorted = true
			}
		}
		entries = append(entries, workspaceDeleteEntry{
			rowIds: entryRowIds,
			sorted: sorted,
		})
	}

	if len(entries) > mergeWorkspaceDeleteEntriesThreshold {
		totalRows := 0
		for _, entry := range entries {
			totalRows += len(entry.rowIds)
		}
		rowIds := make([]objectio.Rowid, 0, totalRows)
		for _, entry := range entries {
			rowIds = append(rowIds, entry.rowIds...)
		}
		slices.SortFunc(rowIds, func(a, b objectio.Rowid) int { return a.Compare(&b) })
		entries = entries[:0]
		entries = append(entries, workspaceDeleteEntry{
			rowIds: rowIds,
			sorted: true,
		})
	}

	ls.workspaceDeletes.initialized = true
	ls.workspaceDeletes.txnOffset = ls.txnOffset
	ls.workspaceDeletes.entries = entries
	ls.workspaceDeletes.byBlock = nil
	ls.workspaceDeletes.pointRows = nil
	return entries
}

func (ls *LocalDisttaeDataSource) applyWorkspaceFlushedS3Deletes(
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	deletedRows *objectio.Bitmap,
) error {

	var tombstones []objectio.ObjectStats
	ls.table.getTxn().flushedTombstones.forEach(ls.table.tableId, func(stats objectio.ObjectStats) {
		tombstones = append(tombstones, stats)
	})

	if len(tombstones) == 0 {
		return nil
	}

	if rows != nil || deletedRows == nil {
		bm := objectio.GetReusableBitmap()
		defer bm.Release()
		deletedRows = &bm
	}

	curr := 0
	getTombstone := func() (*objectio.ObjectStats, error) {
		if curr >= len(tombstones) {
			return nil, nil
		}

		i := curr
		curr++
		return &tombstones[i], nil
	}

	if err := ioutil.GetTombstonesByBlockId(
		ls.ctx,
		&ls.snapshotTS,
		bid,
		getTombstone,
		deletedRows,
		ls.fs,
	); err != nil {
		return err
	}
	if rows != nil {
		rows.AndNot(deletedRows.Bitmap())
	}
	return nil
}

func (ls *LocalDisttaeDataSource) applyWorkspaceRawRowIdDeletes(
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	deletedRows *objectio.Bitmap,
) {
	rawRowIdDeletes := ls.table.getTxn().deletedBlocks
	rawRowIdDeletes.RWMutex.RLock()
	defer rawRowIdDeletes.RWMutex.RUnlock()

	deleted := rawRowIdDeletes.offsets[ls.table.tableId]
	readutil.FastApplyDeletesByRowOffsets(rows, deletedRows, deleted[*bid])
}

func (ls *LocalDisttaeDataSource) getInMemDelIter(
	bid *types.Blockid,
	offsetCnt int,
) (logtailreplay.RowsIter, bool) {

	inMemTombstoneCnt := ls.pState.ApproxInMemTombstones()
	if inMemTombstoneCnt == logtailreplay.IndexScaleZero {
		return nil, true
	}

	if offsetCnt <= logtailreplay.IndexScaleTiny ||
		ls.memPKFilter == nil || !ls.memPKFilter.Valid() {
		return ls.pState.NewRowsIter(ls.snapshotTS, bid, true), false
	}
	filterSpecs := ls.memPKFilter.Specs()
	if len(filterSpecs) > 1 {
		return ls.pState.NewPrimaryKeyDelIterWithFilters(
			&ls.memPKFilter.TS,
			bid,
			filterSpecs,
		), false
	}

	inValCnt, ok := ls.memPKFilter.InKind()
	if !ok {
		return ls.pState.NewPrimaryKeyDelIter(
			&ls.memPKFilter.TS,
			bid,
			ls.memPKFilter.Op(),
			ls.memPKFilter.Keys(),
		), false
	}

	if inValCnt == 0 {
		return nil, true
	}

	// special logic for in kind filter
	if ls.memPKFilter.Must() || inMemTombstoneCnt/inValCnt >= logtailreplay.MuchGreaterThanFactor {
		return ls.pState.NewPrimaryKeyDelIter(
			&ls.memPKFilter.TS,
			bid,
			ls.memPKFilter.Op(),
			ls.memPKFilter.Keys()), false
	}

	return ls.pState.NewRowsIter(ls.snapshotTS, bid, true), false
}

func (ls *LocalDisttaeDataSource) applyPStateInMemDeletes(
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	deletedRows *objectio.Bitmap,
) {
	selected := 0
	if rows != nil {
		selected = rows.Count()
	}
	if selected == logtailreplay.IndexScaleOne {
		row, _ := rows.First()
		if ls.pState.CheckRowIdDeletedInMem(ls.snapshotTS, types.NewRowid(bid, uint32(row))) {
			rows.Remove(row)
		}
		return
	}

	delIter, fastReturn := ls.getInMemDelIter(bid, selected)
	if fastReturn {
		return
	}
	defer delIter.Close()

	for delIter.Next() {
		o := uint64(delIter.Entry().RowID.GetRowOffset())
		if rows != nil {
			rows.Remove(o)
			if rows.IsEmpty() {
				break
			}
		} else if deletedRows != nil {
			deletedRows.Add(o)
		}
	}
}

func (ls *LocalDisttaeDataSource) applyPStateTombstoneObjects(
	bid *objectio.Blockid,
	rows *bitmap.Bitmap,
	deletedRows *objectio.Bitmap,
) error {
	if ls.pState.ApproxTombstoneObjectsNum() == 0 {
		return nil
	}

	var (
		getTombstone func() (*objectio.ObjectStats, error)
		closeIter    = func() {}
	)
	if ls.rangeSlice.Len() >= tombstoneRangeIndexMinBlocks {
		if err := ls.initPStateTombstoneObjectIndex(); err != nil {
			return err
		}
		candidates := ls.pStateTombstoneObjects.index.selectCandidates(
			bid, ls.pStateTombstoneObjects.candidates,
		)
		ls.pStateTombstoneObjects.candidates = candidates
		statsIter := &indexedObjectStatsIter{
			index:      &ls.pStateTombstoneObjects.index,
			candidates: candidates,
		}
		getTombstone = statsIter.next
	} else {
		iter, err := ls.pState.NewObjectsIter(
			ls.snapshotTS, true, true,
		)
		if err != nil {
			return err
		}
		closeIter = func() {
			_ = iter.Close()
		}
		statsIter := &reusableObjectStatsIter{iter: iter}
		getTombstone = statsIter.next
	}
	defer closeIter()

	// PXU TODO: handle a selection of < 10 or 20, 30 rows?
	if rows != nil && rows.Count() == 1 {
		row, _ := rows.First()
		rowid := objectio.NewRowid(bid, uint32(row))
		deleted, err := ioutil.IsRowDeleted(
			ls.ctx,
			&ls.snapshotTS,
			&rowid,
			getTombstone,
			ls.fs,
		)
		if err != nil {
			return err
		}
		if deleted {
			rows.Remove(row)
		}
		return nil
	}

	if rows != nil || deletedRows == nil {
		bm := objectio.GetReusableBitmap()
		defer bm.Release()
		deletedRows = &bm
	}

	if err := ioutil.GetTombstonesByBlockId(
		ls.ctx,
		&ls.snapshotTS,
		bid,
		getTombstone,
		deletedRows,
		ls.fs,
	); err != nil {
		return err
	}
	if rows != nil {
		rows.AndNot(deletedRows.Bitmap())
	}
	return nil
}

func (ls *LocalDisttaeDataSource) initPStateTombstoneObjectIndex() error {
	if ls.pStateTombstoneObjects.initialized {
		return nil
	}
	iter, err := ls.pState.NewObjectsIter(ls.snapshotTS, true, true)
	if err != nil {
		return err
	}
	defer iter.Close()

	objects := make(
		[]objectio.ObjectStats,
		0,
		ls.pState.ApproxTombstoneObjectsNum(),
	)
	statsIter := reusableObjectStatsIter{iter: iter}
	for {
		stats, err := statsIter.next()
		if err != nil {
			return err
		}
		if stats == nil {
			break
		}
		objects = append(objects, *stats)
	}
	ls.pStateTombstoneObjects.index = newTombstoneObjectIndex(objects)
	ls.pStateTombstoneObjects.initialized = true
	return nil
}

type reusableObjectStatsIter struct {
	iter    objectio.ObjectIter
	current objectio.ObjectStats
}

// next returns stats that remain valid until the next call.
func (i *reusableObjectStatsIter) next() (*objectio.ObjectStats, error) {
	if !i.iter.Next() {
		return nil, nil
	}
	i.current = i.iter.Entry().ObjectStats
	return &i.current, nil
}

func (ls *LocalDisttaeDataSource) batchPrefetch(ctx context.Context, seqNums []uint16) {
	if ls.shared != nil {
		return // claimSharedBlock prefetches the reader's queue
	}
	policy, ok := ls.prefetchPolicy(ctx)
	if !ok {
		return
	}
	n := ls.rangeSlice.Len()
	// The prefetches stay at least half a window ahead of the scan.
	if ls.rc.batchPrefetchCursor >= n ||
		ls.rc.batchPrefetchCursor-ls.rangesCursor >= readutil.BatchPrefetchSize/2 {
		return
	}

	begin := max(ls.rc.batchPrefetchCursor, ls.rangesCursor)
	end := min(ls.rangesCursor+readutil.BatchPrefetchSize, n)
	ls.rc.batchPrefetchCursor = ls.prefetchBlocks(
		ctx, policy, seqNums, ls.rangeSlice, n, ls.rangesCursor, ls.rangesCursor, begin, end)
}

// prefetchPolicy returns the scan's file service policy, and false when the
// scan prefetches nothing.
func (ls *LocalDisttaeDataSource) prefetchPolicy(ctx context.Context) (fileservice.Policy, bool) {
	policy := fileservice.GetFileServicePolicy(ctx)
	columns := policy.Any(fileservice.ColumnPrefetch)
	// An ordered scan prefetches no columns.
	if ls.rc.prefetchDisabled || columns && len(ls.OrderBy) > 0 || ls.rc.fewBlocks && !columns {
		return policy, false
	}
	return policy, true
}

// prefetchBlocks prefetches the objects of blocks [begin, end) of the first n
// blocks of slice, which the scan reads next from cursor, and returns the end
// of the blocks prefetched: end, or past it to the end of its last object.
// paceCursor counts the blocks the scan has read, for its pace.
func (ls *LocalDisttaeDataSource) prefetchBlocks(
	ctx context.Context,
	policy fileservice.Policy,
	seqNums []uint16,
	slice objectio.BlockInfoSlice,
	n, cursor, paceCursor, begin, end int,
) int {
	now := time.Now()
	pace := ls.rc.prefetch.Pace(now, paceCursor)

	for idx := begin; idx < end; {
		due := now.Add(time.Duration(float64(idx-cursor) / pace * float64(time.Second))).UnixNano()
		blk := slice.Get(idx)
		obj := *blk.BlockID.Object()
		first := idx
		// The object's blocks past the window are its too: the next window does not
		// prefetch it again.
		idx++
		for idx < n && slice.Get(idx).BlockID.Object().EQ(&obj) {
			idx++
		}
		end = max(end, idx)
		var size int64
		var blocks int
		if ls.pState != nil {
			if entry, ok := ls.pState.GetObject(*blk.MetaLocation().Name().Short()); ok {
				size, blocks = int64(entry.ObjectStats.Size()), int(entry.ObjectStats.BlkCnt())
			}
		}
		prefetcher, isPrefetcher := ls.fs.(fileservice.ObjectPrefetcher)
		if policy.Any(fileservice.ColumnPrefetch) {
			ls.rc.prefetch.PrefetchColumnsAhead(ctx, ls.fs, blk, seqNums, due)
			continue
		} else if ioutil.PrefetchSkipped(ctx, ls.fs, policy, blk) {
			continue
		}

		// prefetch blk data
		var err error
		if skip, needMeta := readutil.SparseDataPrefetch(ctx, blk); needMeta {
			err = ioutil.PrefetchMeta(ls.table.proc.Load().GetService(), ls.fs, blk.MetaLocation())
		} else if skip {
			continue
		} else if isPrefetcher && size > 0 {
			err = prefetcher.PrefetchObject(ctx, fileservice.ObjectPrefetch{
				FilePath: blk.MetaLocation().Name().String(),
				Size:     size, Due: due, Reads: idx - first, Blocks: blocks, Scan: ls.rc.prefetch.Scan(),
			})
		} else {
			err = ioutil.PrefetchWithPolicy(ls.table.proc.Load().GetService(), ls.fs, blk.MetaLocation(), policy&fileservice.IndexFileObject)
		}
		if err != nil {
			logutil.Errorf("pefetch block data: %s, blk:%s",
				err.Error(),
				blk.String())
		}
	}
	return max(end, begin)
}

// sharedBlocks lets the readers of one unordered scan take each other's
// blocks. Each reader starts with its static shard, which Split may have
// aligned to shuffle buckets, and reads it in order; a reader whose shard runs
// out steals the back half of the fullest remaining shard. Without stealing
// the scan ends when the slowest shard does: a reader that gets fewer cycles,
// or blocks that cost more, leaves its tail running on one core while the
// others idle.
type sharedBlocks struct {
	queues           []blockQueue
	prefetchDisabled bool // for tests without a file service
}

// blockQueue is a reader's remaining blocks, [head, tail) of blocks. The owner
// takes from the head, thieves from the tail.
type blockQueue struct {
	mu         sync.Mutex
	blocks     objectio.BlockInfoSlice
	head, tail int
	// prefetched is the end of the blocks of this queue prefetched so far.
	// Only the owner reads and writes it.
	prefetched int
}

// prefetchWindow is the blocks of a queue to prefetch before reading the next.
type prefetchWindow struct {
	blocks                objectio.BlockInfoSlice
	n, cursor, begin, end int
}

func newSharedBlocks(readers int) *sharedBlocks {
	return &sharedBlocks{queues: make([]blockQueue, readers)}
}

// attach makes the persisted blocks of source, reader i's static shard, the
// start of its queue.
func (s *sharedBlocks) attach(i int, source *LocalDisttaeDataSource) {
	q := &s.queues[i]
	q.blocks, q.head, q.tail = source.rangeSlice, 0, source.rangeSlice.Len()
	source.shared, source.sharedIdx = s, i
}

// take returns the next block of queue i and, with prefetch, the window to
// prefetch: as for a scan of one source, the prefetches stay at least half a
// window ahead of the reads.
func (q *blockQueue) take(prefetch bool) (blk *objectio.BlockInfo, ok bool, w prefetchWindow) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.head >= q.tail {
		return nil, false, w
	}
	if prefetch && q.prefetched < q.tail && q.prefetched-q.head < readutil.BatchPrefetchSize/2 {
		w = prefetchWindow{
			blocks: q.blocks, n: q.tail, cursor: q.head,
			begin: max(q.prefetched, q.head), end: min(q.head+readutil.BatchPrefetchSize, q.tail),
		}
		q.prefetched = w.end
	}
	blk = q.blocks.Get(q.head)
	q.head++
	return blk, true, w
}

// steal moves the back half of the fullest other queue into queue i, and
// reports whether there was anything to move.
func (s *sharedBlocks) steal(i int) bool {
	for {
		victim, most := -1, 0
		for j := range s.queues {
			if j == i {
				continue
			}
			q := &s.queues[j]
			q.mu.Lock()
			if n := q.tail - q.head; n > most {
				victim, most = j, n
			}
			q.mu.Unlock()
		}
		if victim < 0 {
			return false
		}
		q := &s.queues[victim]
		q.mu.Lock()
		n := q.tail - q.head
		if n == 0 {
			q.mu.Unlock()
			continue // emptied meanwhile; look again
		}
		k := (n + 1) / 2
		stolen := objectio.BlockInfoSlice(q.blocks.Slice(q.tail-k, q.tail))
		q.tail -= k
		q.mu.Unlock()

		own := &s.queues[i]
		own.mu.Lock()
		own.blocks, own.head, own.tail, own.prefetched = stolen, 0, k, 0
		own.mu.Unlock()
		return true
	}
}

// claimSharedBlock returns the next block for this reader, from its own
// queue or, once that is empty, stolen; false when every block is taken.
func (ls *LocalDisttaeDataSource) claimSharedBlock(ctx context.Context, seqNums []uint16) (*objectio.BlockInfo, bool) {
	q := &ls.shared.queues[ls.sharedIdx]
	policy, prefetch := ls.prefetchPolicy(ctx)
	prefetch = prefetch && !ls.shared.prefetchDisabled
	for {
		blk, ok, w := q.take(prefetch)
		if ok {
			if w.end > w.begin {
				end := ls.prefetchBlocks(ctx, policy, seqNums, w.blocks, w.n, w.cursor, ls.sharedTaken, w.begin, w.end)
				// Only this reader moves its own prefetched mark.
				q.mu.Lock()
				q.prefetched = max(q.prefetched, end)
				q.mu.Unlock()
			}
			if prefetch && policy.Any(fileservice.ColumnPrefetch) {
				ls.rc.prefetch.Reach(ctx, ls.fs, blk, seqNums)
			}
			ls.sharedTaken++
			return blk, true
		}
		if !ls.shared.steal(ls.sharedIdx) {
			return nil, false
		}
	}
}

func (ls *LocalDisttaeDataSource) batchApplyTombstoneObjects(
	minTS types.TS,
	rowIds []objectio.Rowid,
	deletedMask *objectio.Bitmap,
) (err error) {

	if ls.pState.ApproxTombstoneObjectsNum() == 0 {
		return nil
	}

	iter, err := ls.pState.NewObjectsIter(ls.snapshotTS, true, true)
	if err != nil {
		return err
	}
	defer iter.Close()

	var (
		location objectio.Location

		release func()
	)

	anyIf := func(check func(row objectio.Rowid) bool) bool {
		for _, r := range rowIds {
			if check(r) {
				return true
			}
		}
		return false
	}

	attrs := objectio.GetTombstoneAttrs(objectio.HiddenColumnSelection_CommitTS)
	var cacheBat batch.Batch
	cacheBat.InitVectors(len(attrs))

	for iter.Next() && deletedMask.Count() < len(rowIds) {
		obj := iter.Entry()

		if !obj.GetAppendable() {
			if obj.CreateTime.LT(&minTS) {
				continue
			}
		}

		if !obj.ZMIsEmpty() {
			objZM := obj.SortKeyZoneMap()

			if !anyIf(func(row objectio.Rowid) bool {
				return objZM.Contains(row)
			}) {
				continue
			}
		}

		for idx := 0; idx < int(obj.BlkCnt()) && len(rowIds) > deletedMask.Count(); idx++ {
			location = obj.ObjectStats.BlockLocation(uint16(idx), objectio.BlockMaxRows)

			if _, release, err = ioutil.ReadDeletes(
				ls.ctx, location, ls.fs, obj.GetCNCreated(), &cacheBat, nil,
			); err != nil {
				return err
			}

			var deletedRowIds []objectio.Rowid
			var commit ioutil.TombstoneCommitTSColumn
			var abortColumn ioutil.TombstoneAbortColumn

			deletedRowIds = vector.MustFixedColWithTypeCheck[objectio.Rowid](cacheBat.Vecs[0])
			if !obj.GetCNCreated() {
				var commitErr, abortErr error
				commit, commitErr = ioutil.ValidateTombstoneCommitTSColumn(len(deletedRowIds), cacheBat.Vecs[1])
				if commitErr != nil {
					release()
					return commitErr
				}
				abortColumn, abortErr = ioutil.ValidateTombstoneAbortColumn(len(deletedRowIds), cacheBat.Vecs[2])
				if abortErr != nil {
					release()
					return abortErr
				}
			}

			for i := 0; i < len(rowIds); i++ {
				s, e := ioutil.FindStartEndOfBlockFromSortedRowids(
					deletedRowIds, rowIds[i].BorrowBlockID())

				for j := s; j < e; j++ {
					commitVisible := true
					if commit.IsPresent() {
						commitTS := commit.At(j)
						commitVisible = commitTS.LE(&ls.snapshotTS)
					}
					if rowIds[i].EQ(&deletedRowIds[j]) &&
						(!abortColumn.IsPresent() || !abortColumn.IsAborted(j)) &&
						commitVisible {
						deletedMask.Add(uint64(i))
						break
					}
				}
			}

			release()
		}
	}

	return nil
}
