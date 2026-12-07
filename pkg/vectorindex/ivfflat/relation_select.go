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
	"strings"
	"sync"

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
	ctx      context.Context
	tableDef *plan.TableDef
	fs       fileservice.FileService
	ts       types.TS
	holds    []*fileservice.IndexFileHold
	once     sync.Once
}

func (s *relationScanner) SelectRelation(req sqlexec.RelationSelectRequest) (_ sqlexec.RelationSelection, err error) {
	if req.Consume == nil {
		return nil, moerr.NewInternalErrorNoCtx("relation select without a consumer")
	}
	if s.partitionCount > 1 {
		return nil, moerr.NewInternalErrorNoCtx("relation select of one partition of a scan")
	}
	parallel := max(req.Parallel, 1)
	ctx, txn, rel, tableDef, err := s.openRelation(req.ReadPolicy, req.Schema, req.Table)
	if err != nil {
		return nil, err
	}
	relData, err := rel.Ranges(ctx, engine.RangesParam{
		BlockFilters: req.BlockFilters,
		TxnOffset:    s.txnOffset,
		Policy:       relationScanPolicy(1, s.ownsInMemory),
		Rsp: &engine.RangesShuffleParam{
			Node:      &plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: tableDef},
			CNCNT:     1,
			IsLocalCN: s.ownsInMemory,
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
	if tableDef.TableType == catalog.SystemSI_IVFFLAT_TblType_Entries {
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

	persistedColumns := append(append([]string{}, req.Columns...), catalog.Row_ID)
	memoryColumns := append(append(append([]string{}, req.Columns...), req.MemoryColumns...), catalog.Row_ID)

	type task struct {
		reader  engine.Reader
		columns []string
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
			tasks = append(tasks, task{reader: reader, columns: memoryColumns, memory: true})
		}
	}
	if persisted.DataCnt() > 0 {
		readers, buildErr := rel.BuildReaders(ctx, s.proc, req.Filter, persisted, parallel, s.txnOffset, false, engine.Policy_CheckAll, engine.FilterHint{})
		if buildErr != nil {
			closeReaders()
			return nil, buildErr
		}
		for _, reader := range readers {
			tasks = append(tasks, task{reader: reader, columns: persistedColumns})
		}
	}
	defer closeReaders()
	if len(tasks) > parallel+1 {
		return nil, moerr.NewInternalErrorNoCtxf("relation select built %d readers for %d workers", len(tasks), parallel+1)
	}

	errs := make([]error, len(tasks))
	var wg sync.WaitGroup
	for i := range tasks {
		wg.Add(1)
		go func(worker int, t task) {
			defer wg.Done()
			errs[worker] = s.selectReaderRows(ctx, tableDef, t.reader, t.columns, t.memory, blocks, req, worker)
		}(i, tasks[i])
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return nil, e
		}
	}
	return sel, nil
}

// selectReaderRows reads every row of reader that passes req.Filter and passes it to
// req.Consume, one block at a time for persisted rows.
func (s *relationScanner) selectReaderRows(
	ctx context.Context,
	tableDef *plan.TableDef,
	reader engine.Reader,
	columns []string,
	memory bool,
	blocks map[types.Blockid]*objectio.BlockInfo,
	req sqlexec.RelationSelectRequest,
	worker int,
) error {
	mp := s.proc.Mp()
	proc := s.proc.NewContextChildProc(0)
	defer proc.Cancel(nil)
	if req.Filter == nil {
		return moerr.NewInternalErrorNoCtx("relation select without a filter")
	}
	lateReader, late := reader.(engine.LateMaterializationReader)
	early := relationPredicateColumns(columns, req.Filter)
	if len(early) == 0 {
		return moerr.NewInternalErrorNoCtx("relation select filter reads no column")
	}
	filterExecutor, err := colexec.NewExpressionExecutor(proc, req.Filter)
	if err != nil {
		return err
	}
	defer filterExecutor.Free()
	var keep bitmap.Bitmap
	keep.Init(mp)
	defer keep.Free()
	bat, err := makeRelationScanBatch(tableDef, columns, mp)
	if err != nil {
		return err
	}
	defer bat.Clean(mp)
	filter := &engine.ReaderFilterRequest{Apply: func(filtered *batch.Batch, loadedColumns []int) (engine.ReaderFilterResult, error) {
		return filterRelationBatchRows(proc, filterExecutor, filtered, loadedColumns, &keep)
	}}
	rowIDPos := len(columns) - 1
	for {
		bat.CleanOnlyData()
		var (
			end     bool
			readErr error
		)
		if late {
			end, readErr = lateReader.ReadWithFilter(ctx, columns, early, filter, mp, bat)
		} else {
			end, readErr = reader.Read(ctx, columns, req.Filter, mp, bat)
			if readErr == nil && !end && !bat.IsEmpty() {
				readErr = filterRelationBatch(proc, filterExecutor, bat, &keep)
			}
		}
		if readErr != nil {
			return readErr
		}
		if end {
			return nil
		}
		rows := bat.RowCount()
		if rows == 0 {
			continue
		}
		if memory {
			if err = req.Consume(worker, nil, bat); err != nil {
				return err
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
				return moerr.NewInternalErrorNoCtxf("relation select row of unlisted block %s", blockID.String())
			}
			part := bat
			if start != 0 || end != rows {
				if part, err = bat.Window(start, end); err != nil {
					return err
				}
			}
			err = req.Consume(worker, info, part)
			if part != bat {
				part.FreeWindow()
			}
			if err != nil {
				return err
			}
			start = end
		}
	}
}

func (sel *relationSelection) ReadRows(
	block *objectio.BlockInfo, columns []string, rows *bitmap.Bitmap, mp *mpool.MPool,
) (*batch.Batch, error) {
	seqnums := make([]uint16, len(columns))
	colTypes := make([]types.Type, len(columns))
	phyAddrPos := -1
	for i, name := range columns {
		if objectio.IsPhysicalAddr(name) {
			seqnums[i], colTypes[i], phyAddrPos = objectio.SEQNUM_ROWID, objectio.RowidType, i
			continue
		}
		pos, ok := sel.tableDef.Name2ColIndex[strings.ToLower(name)]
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
	err = blockio.BlockDataReadInner(sel.ctx, block, nil, seqnums, colTypes, phyAddrPos, sel.ts, rows, nil,
		fileservice.GetFileServicePolicy(sel.ctx), out, &cache, mp, sel.fs)
	cache.Clean(mp)
	if err != nil {
		out.Clean(mp)
		return nil, err
	}
	out.SetRowCount(out.Vecs[0].Length())
	return out, nil
}

func (sel *relationSelection) Close() {
	sel.once.Do(func() {
		releaseIndexObjects(sel.holds)
		sel.holds = nil
	})
}
