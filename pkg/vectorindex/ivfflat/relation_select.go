// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ivfflat

import (
	"context"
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
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
)

var _ sqlexec.RelationSelectExecutor = (*relationScanner)(nil)

// relationSelection reads selected rows of the persisted blocks of one SelectRelation.
type relationSelection struct {
	scanner  *relationScanner
	ctx      context.Context
	tableDef *plan.TableDef
	fs       fileservice.FileService
	ts       types.TS
	holds    []*fileservice.IndexFileHold
	once     sync.Once
	// topStats is the vector Top-N stats of ReadRows since the last recordSearch.
	topMu    sync.Mutex
	topStats objectio.IndexReaderTopStats
}

func (s *relationScanner) SelectRelation(req sqlexec.RelationSelectRequest) (_ sqlexec.RelationSelection, err error) {
	if req.Consume == nil {
		return nil, moerr.NewInternalErrorNoCtx("relation select without a consumer")
	}
	parallel := max(req.Parallel, 1)
	partitionCount, partitionIndex := max(s.partitionCount, 1), s.partitionIndex
	var statsStart time.Time
	if s.executionStats != nil {
		statsStart = time.Now()
	}
	ctx, txn, rel, tableDef, err := s.openRelation(req.ReadPolicy, req.Schema, req.Table)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewInvalidStateNoCtxf("ivfflat hidden relation %s.%s has no table definition", req.Schema, req.Table)
	}
	ctx = fileservice.WithPreloadGroup(ctx, tableDef.TblId)
	useIndexCache := !s.useTableCache && tableDef.TableType == catalog.SystemSI_IVFFLAT_TblType_Entries
	if useIndexCache {
		ctx = fileservice.WithFileServicePolicy(ctx, fileservice.GetFileServicePolicy(ctx)|fileservice.IndexFileObject)
	}
	relData, err := rel.Ranges(ctx, engine.RangesParam{
		BlockFilters: req.BlockFilters,
		TxnOffset:    s.txnOffset,
		Policy:       relationScanPolicy(partitionCount, s.ownsInMemory),
		Rsp: &engine.RangesShuffleParam{
			Node:              &plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: tableDef},
			CNCNT:             partitionCount,
			CNIDX:             partitionIndex,
			IsLocalCN:         s.ownsInMemory,
			ShuffleByObjectID: partitionCount > 1,
		},
	})
	if err != nil {
		return nil, err
	}
	fs, err := fileservice.Get[fileservice.FileService](s.proc.GetFileService(), defines.SharedFileServiceName)
	if err != nil {
		return nil, err
	}
	sel := &relationSelection{
		scanner:  s,
		ctx:      ctx,
		tableDef: tableDef,
		fs:       fs,
		ts:       types.TimestampToTS(txn.SnapshotTS()),
	}
	defer func() {
		if err != nil {
			sel.Close()
		}
	}()
	if relData == nil || relData.DataCnt() == 0 {
		return sel, nil
	}
	if useIndexCache {
		sel.holds = holdIndexObjects(s.proc.GetFileService(), indexObjectNames(relData))
	}

	persisted := relData
	var memory engine.RelData
	if first := relData.GetBlockInfo(0); first.IsMemBlk() {
		memory = relData.DataSlice(0, 1)
		persisted = relData.DataSlice(1, relData.DataCnt())
	}
	blocks := make(map[types.Blockid]*objectio.BlockInfo, persisted.DataCnt())
	for i := 0; i < persisted.DataCnt(); i++ {
		info := persisted.GetBlockInfo(i)
		blocks[info.BlockID] = &info
	}

	persistedColumns, persistedFilter, err := blockSelectColumns(req)
	if err != nil {
		return nil, err
	}
	memoryColumns := append(append(append([]string{}, req.Columns...), req.MemoryColumns...), catalog.Row_ID)

	type task struct {
		reader  engine.Reader
		columns []string
		filter  *plan.Expr
		memory  bool
	}
	var tasks []task
	closeReaders := func() {
		for _, t := range tasks {
			_ = t.reader.Close()
		}
	}
	if memory != nil {
		readers, buildErr := rel.BuildReaders(ctx, s.proc, req.Filter, memory, 1, s.txnOffset, false, engine.Policy_CheckAll, engine.FilterHint{})
		if buildErr != nil {
			return nil, buildErr
		}
		for _, reader := range readers {
			tasks = append(tasks, task{reader: reader, columns: memoryColumns, filter: req.Filter, memory: true})
		}
	}
	if persisted.DataCnt() > 0 {
		readers, buildErr := rel.BuildReaders(ctx, s.proc, persistedFilter, persisted, parallel, s.txnOffset, false, engine.Policy_CheckAll, engine.FilterHint{})
		if buildErr != nil {
			closeReaders()
			return nil, buildErr
		}
		for _, reader := range readers {
			tasks = append(tasks, task{reader: reader, columns: persistedColumns, filter: persistedFilter})
		}
	}
	defer closeReaders()
	if len(tasks) > parallel+1 {
		return nil, moerr.NewInternalErrorNoCtxf("relation select built %d readers for %d workers", len(tasks), parallel+1)
	}
	var readerTopStats []objectio.IndexReaderTopStats
	if s.executionStats != nil {
		readerTopStats = make([]objectio.IndexReaderTopStats, len(tasks))
		for i, t := range tasks {
			if provider, ok := t.reader.(engine.ExplainVectorTopStatsReader); ok {
				provider.SetExplainVectorTopStats(&readerTopStats[i])
			}
		}
	}

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		firstErr     error
		firstErrOnce sync.Once
	)
	filterRows := make([][2]uint64, len(tasks))
	var wg sync.WaitGroup
	for i := range tasks {
		wg.Add(1)
		go func(worker int, t task) {
			defer wg.Done()
			var workerErr error
			filterRows[worker][0], filterRows[worker][1], workerErr =
				s.selectReaderRows(workerCtx, tableDef, t.reader, t.columns, t.filter, t.memory, blocks, req, worker)
			if workerErr != nil {
				firstErrOnce.Do(func() {
					firstErr = workerErr
					cancel()
				})
			}
		}(i, tasks[i])
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if s.executionStats != nil {
		blocksRead := make([]objectio.IndexReaderTopStats, len(readerTopStats))
		for i := range readerTopStats {
			blocksRead[i].BlocksRead = readerTopStats[i].BlocksRead
		}
		s.recordRelationExecutionStats(tableDef.TableType, relData.DataCnt(), len(tasks), 0,
			time.Since(statsStart), blocksRead)
		for _, rows := range filterRows {
			s.executionStats.StorageFilterInputRows += rows[0]
			s.executionStats.StorageFilterOutputRows += rows[1]
			s.executionStats.SelectionRows += rows[1]
		}
		s.executionStats.SelectionFilterTimeNS += uint64(max(time.Since(statsStart).Nanoseconds(), 0))
	}
	return sel, nil
}

// blockSelectColumns returns the columns the readers of persisted blocks read, and
// req.Filter over them: req.BlockColumns (req.Columns when nil), the other columns of
// req.Columns the filter reads, then the row id.
func blockSelectColumns(req sqlexec.RelationSelectRequest) ([]string, *plan.Expr, error) {
	if req.Filter == nil {
		return nil, nil, moerr.NewInternalErrorNoCtx("relation select without a filter")
	}
	columns := req.BlockColumns
	if columns == nil {
		columns = req.Columns
	}
	columns = append([]string{}, columns...)
	referenced := make(map[int32]struct{})
	if !collectRelationFilterColumns(req.Filter, int32(len(req.Columns)), referenced) {
		return nil, nil, moerr.NewInternalErrorNoCtx("relation select filter reads an unknown column")
	}
	at := make(map[string]int32, len(columns)+len(referenced))
	for i, name := range columns {
		at[name] = int32(i)
	}
	positions := make([]int32, 0, len(referenced))
	for pos := range referenced {
		positions = append(positions, pos)
	}
	slices.Sort(positions)
	for _, pos := range positions {
		if _, ok := at[req.Columns[pos]]; !ok {
			at[req.Columns[pos]] = int32(len(columns))
			columns = append(columns, req.Columns[pos])
		}
	}
	data, err := req.Filter.Marshal()
	if err != nil {
		return nil, nil, err
	}
	filter := &plan.Expr{}
	if err = filter.Unmarshal(data); err != nil {
		return nil, nil, err
	}
	var remap func(*plan.Expr)
	remap = func(e *plan.Expr) {
		switch impl := e.GetExpr().(type) {
		case *plan.Expr_Col:
			impl.Col.ColPos = at[req.Columns[impl.Col.ColPos]]
		case *plan.Expr_F:
			for _, arg := range impl.F.Args {
				remap(arg)
			}
		case *plan.Expr_List:
			for _, item := range impl.List.List {
				remap(item)
			}
		}
	}
	remap(filter)
	return append(columns, catalog.Row_ID), filter, nil
}

// selectReaderRows reads every row of reader that passes filter, an expression over
// columns, and passes it to req.Consume, one block at a time for persisted rows. It
// returns the rows the filter read and the rows that passed.
func (s *relationScanner) selectReaderRows(
	ctx context.Context,
	tableDef *plan.TableDef,
	reader engine.Reader,
	columns []string,
	filterExpr *plan.Expr,
	memory bool,
	blocks map[types.Blockid]*objectio.BlockInfo,
	req sqlexec.RelationSelectRequest,
	worker int,
) (inputRows, outputRows uint64, err error) {
	mp := s.proc.Mp()
	proc := s.proc.NewContextChildProc(0)
	defer proc.Cancel(nil)
	if filterExpr == nil {
		return 0, 0, moerr.NewInternalErrorNoCtx("relation select without a filter")
	}
	lateReader, late := reader.(engine.LateMaterializationReader)
	early := relationPredicateColumns(columns, filterExpr)
	if len(early) == 0 {
		return 0, 0, moerr.NewInternalErrorNoCtx("relation select filter reads no column")
	}
	var offsets []uint32
	filterExecutor, err := colexec.NewExpressionExecutor(proc, filterExpr)
	if err != nil {
		return 0, 0, err
	}
	defer filterExecutor.Free()
	var keep bitmap.Bitmap
	keep.Init(mp)
	defer keep.Free()
	bat, err := makeRelationScanBatch(tableDef, columns, mp)
	if err != nil {
		return 0, 0, err
	}
	defer bat.Clean(mp)
	filter := &engine.ReaderFilterRequest{Apply: func(filtered *batch.Batch, loadedColumns []int) (engine.ReaderFilterResult, error) {
		inputRows += uint64(filtered.RowCount())
		return filterRelationBatchRows(proc, filterExecutor, filtered, loadedColumns, &keep)
	}}
	if !memory {
		filter.SelectedRows = func(read *objectio.BlockInfo, rows *bitmap.Bitmap, passing *batch.Batch) error {
			n := passing.RowCount()
			if n == 0 {
				return nil
			}
			info := blocks[read.BlockID]
			if info == nil {
				return moerr.NewInternalErrorNoCtxf("relation select row of unlisted block %s", read.BlockID.String())
			}
			if rows == nil {
				offsets = offsets[:0]
				for i := 0; i < n; i++ {
					offsets = append(offsets, uint32(i))
				}
			} else {
				offsets = bitmap.AppendRows(rows, offsets[:0])
			}
			outputRows += uint64(n)
			return req.Consume(worker, info, offsets, passing)
		}
	}
	rowIDPos := len(columns) - 1
	for {
		if err = ctx.Err(); err != nil {
			return inputRows, outputRows, err
		}
		bat.CleanOnlyData()
		var (
			end     bool
			readErr error
		)
		if late {
			end, readErr = lateReader.ReadWithFilter(ctx, columns, early, filter, mp, bat)
		} else {
			end, readErr = reader.Read(ctx, columns, filterExpr, mp, bat)
			if readErr == nil && !end && !bat.IsEmpty() {
				inputRows += uint64(bat.RowCount())
				readErr = filterRelationBatch(proc, filterExecutor, bat, &keep)
			}
		}
		if readErr != nil {
			return inputRows, outputRows, readErr
		}
		if end {
			return inputRows, outputRows, nil
		}
		rows := bat.RowCount()
		if rows == 0 {
			continue
		}
		outputRows += uint64(rows)
		if memory {
			if err = req.Consume(worker, nil, nil, bat); err != nil {
				return inputRows, outputRows, err
			}
			continue
		}
		rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](bat.Vecs[rowIDPos])
		for start := 0; start < rows; {
			blockID := rowIDs[start].BorrowBlockID()
			end := start + 1
			for end < rows && *rowIDs[end].BorrowBlockID() == *blockID {
				end++
			}
			info := blocks[*blockID]
			if info == nil {
				return inputRows, outputRows, moerr.NewInternalErrorNoCtxf("relation select row of unlisted block %s", blockID.String())
			}
			offsets = offsets[:0]
			for i := start; i < end; i++ {
				offsets = append(offsets, rowIDs[i].GetRowOffset())
			}
			part := bat
			if start != 0 || end != rows {
				if part, err = bat.Window(start, end); err != nil {
					return inputRows, outputRows, err
				}
			}
			err = req.Consume(worker, info, offsets, part)
			if part != bat {
				part.FreeWindow()
			}
			if err != nil {
				return inputRows, outputRows, err
			}
			start = end
		}
	}
}

func (sel *relationSelection) ReadRows(
	block *objectio.BlockInfo, columns []string, rows *bitmap.Bitmap, top *plan.IndexReaderParam, mp *mpool.MPool,
) (*batch.Batch, error) {
	var (
		topOp    *objectio.IndexReaderTopOp
		topStats objectio.IndexReaderTopStats
	)
	if top != nil {
		if topOp = objectio.NewVectorIndexTopOp(top, &topStats); topOp == nil {
			return nil, moerr.NewInternalErrorNoCtx("relation select read with an unsupported vector order")
		}
		defer func() {
			sel.topMu.Lock()
			sel.topStats.VectorChunksRead += topStats.VectorChunksRead
			sel.topStats.VectorChunkCacheHits += topStats.VectorChunkCacheHits
			sel.topStats.VectorCompressedBytes += topStats.VectorCompressedBytes
			sel.topStats.VectorDecodedBytes += topStats.VectorDecodedBytes
			sel.topMu.Unlock()
		}()
	}
	seqnums := make([]uint16, len(columns))
	colTypes := make([]types.Type, len(columns))
	phyAddrPos := -1
	for i, name := range columns {
		if objectio.IsPhysicalAddr(name) {
			seqnums[i], colTypes[i], phyAddrPos = objectio.SEQNUM_ROWID, objectio.RowidType, i
			continue
		}
		pos, ok := sel.tableDef.Name2ColIndex[name]
		if !ok {
			pos, ok = sel.tableDef.Name2ColIndex[strings.ToLower(name)]
		}
		if !ok || int(pos) >= len(sel.tableDef.Cols) {
			return nil, moerr.NewInternalErrorNoCtxf("relation select column %q not found in %s", name, sel.tableDef.Name)
		}
		col := sel.tableDef.Cols[pos]
		seqnums[i], colTypes[i] = uint16(col.Seqnum), types.MustTypeFromPlan(col.Typ)
	}
	out, err := makeRelationScanBatch(sel.tableDef, columns, mp)
	if err != nil {
		return nil, err
	}
	var cache batch.Batch
	err = blockio.BlockDataReadInner(sel.ctx, block, nil, seqnums, colTypes, phyAddrPos, sel.ts, rows, topOp,
		fileservice.GetFileServicePolicy(sel.ctx), out, &cache, mp, sel.fs)
	cache.Clean(mp)
	if err != nil {
		out.Clean(mp)
		return nil, err
	}
	out.SetRowCount(out.Vecs[0].Length())
	return out, nil
}

// removeSelectionRows removes rows from the selected rows of the scan's execution stats.
func (sel *relationSelection) removeSelectionRows(rows uint64) {
	if stats := sel.scanner.executionStats; stats != nil {
		stats.SelectionRows -= min(rows, stats.SelectionRows)
	}
}

// recordSearch adds one search over the selection to the scan's execution stats.
func (sel *relationSelection) recordSearch(search selectionSearch) {
	stats := sel.scanner.executionStats
	if stats == nil {
		return
	}
	listNS := uint64(max(search.listTime.Nanoseconds(), 0))
	searchNS := uint64(max(search.searchTime.Nanoseconds(), 0))
	stats.EntryBlocksRead += search.blocksRead
	stats.VectorRowsScored += search.rowsScored
	stats.TopKOutputRows += search.outputRows
	stats.EntryOutputRows += search.outputRows
	stats.EntryTimeNS += listNS + searchNS
	stats.SelectionListTimeNS += listNS
	stats.SelectionListRows += search.selectedRows
	stats.SelectionSearchTimeNS += searchNS
	sel.topMu.Lock()
	stats.VectorChunksRead += sel.topStats.VectorChunksRead
	stats.VectorChunkCacheHits += sel.topStats.VectorChunkCacheHits
	stats.VectorCompressedBytes += sel.topStats.VectorCompressedBytes
	stats.VectorDecodedBytes += sel.topStats.VectorDecodedBytes
	sel.topStats = objectio.IndexReaderTopStats{}
	sel.topMu.Unlock()
}

func (sel *relationSelection) Close() {
	sel.once.Do(func() {
		releaseIndexObjects(sel.holds)
		sel.holds = nil
	})
}
