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
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// listRange is the offsets [start, end) of a block that hold rows of one centroid.
type listRange struct {
	centroid   int64
	start, end uint32
}

// entryBlock is the entries of one persisted block that pass the filters.
type entryBlock struct {
	info  *objectio.BlockInfo
	rows  bitmap.Bitmap
	lists []listRange
}

// entryBlockBytes bounds the memory of an entryBlock without its lists: 128 bytes for
// the struct and one bit per row of a block.
const entryBlockBytes = int64(128 + objectio.BlockMaxRows/8)

// listRangeBytes is the memory of one listRange.
const listRangeBytes = int64(16)

// selectionLedger reserves with the CN memory admission the bytes a selection holds.
// Each reservation is at least vectorindex.FilterMaskAdmissionBytes and at least the
// bytes already reserved.
type selectionLedger struct {
	admission docfilter.MemoryAdmission
	mu        sync.Mutex
	used      int64
	reserved  int64
	releases  []func()
}

// charge adds bytes to the selection's memory, reserving more when it exceeds the
// reservation. A refusal is a *docfilter.MemoryAdmissionError.
func (l *selectionLedger) charge(bytes int64) error {
	if l.admission == nil || bytes <= 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used+bytes <= l.reserved {
		l.used += bytes
		return nil
	}
	ask := max(l.used+bytes-l.reserved, l.reserved, vectorindex.FilterMaskAdmissionBytes)
	release, err := docfilter.AcquireMemory(l.admission, ask)
	if err != nil {
		return err
	}
	l.used += bytes
	l.reserved += ask
	if release != nil {
		l.releases = append(l.releases, release)
	}
	return nil
}

func (l *selectionLedger) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, release := range l.releases {
		release()
	}
	l.releases, l.used, l.reserved = nil, 0, 0
}

// entrySelection is the entries of an index version that pass the filters.
// Its memory batches hold selectColumns, the entry column and the row id.
type entrySelection struct {
	reader sqlexec.RelationSelection
	mp     *mpool.MPool
	ledger selectionLedger
	blocks []*entryBlock
	memory []*batch.Batch
	count  uint64
}

// selectionSearchRecorder takes the stats of one search over a selection.
type selectionSearchRecorder interface {
	recordSearch(blocksRead, rowsScored, outputRows uint64, elapsed time.Duration)
}

// selectColumns are the columns stage 1 reads: entryScanColumns without the entry
// column, then the composite primary key.
func selectColumns(includeColumns []string) []string {
	full := entryScanColumns(includeColumns)
	columns := make([]string, 0, len(full))
	columns = append(columns, full[:3]...)
	columns = append(columns, full[4:]...)
	return append(columns, catalog.CPrimaryKeyColName)
}

func (sel *entrySelection) Close() {
	for _, block := range sel.blocks {
		block.rows.Free()
	}
	for _, bat := range sel.memory {
		bat.Clean(sel.mp)
	}
	sel.blocks, sel.memory = nil, nil
	sel.ledger.release()
	if sel.reader != nil {
		sel.reader.Close()
		sel.reader = nil
	}
}

// selectEntries evaluates filters once over the entries of version. ok is false
// when the scanner cannot select rows or a filter reads the entry column.
func (idx *IvfflatSearchIndex[T]) selectEntries(
	sqlproc *sqlexec.SqlProcess, tblcfg vectorindex.IndexTableConfig, version int64, filters []*plan.Expr,
) (_ *entrySelection, ok bool, err error) {
	selector, ok := sqlproc.RelationScanner.(sqlexec.RelationSelectExecutor)
	if !ok {
		return nil, false, nil
	}
	columns := selectColumns(tblcfg.IncludeColumns)
	selectFilters := make([]*plan.Expr, 0, len(filters)+1)
	for _, f := range filters {
		remapped, remappable, copyErr := withoutEntryColumn(f)
		if copyErr != nil {
			return nil, false, copyErr
		}
		if !remappable {
			return nil, false, nil
		}
		selectFilters = append(selectFilters, remapped)
	}
	prefixFilter, err := ivfVersionPrefixFilter(sqlproc.GetContext(), sqlproc.Proc.Mp(), version, int32(len(columns)-1))
	if err != nil {
		return nil, false, err
	}
	filter, err := ivfAndExpr(sqlproc.GetContext(), append([]*plan.Expr{prefixFilter}, selectFilters...)...)
	if err != nil {
		return nil, false, err
	}

	parallel := int(vectorindex.GetConcurrency(tblcfg.ThreadsSearch))
	mp := sqlproc.Proc.Mp()
	type part struct {
		blocks []*entryBlock
		memory []*batch.Batch
		count  uint64
	}
	parts := make([]part, parallel+1)
	sel := &entrySelection{mp: mp}
	sel.ledger.admission = docfilter.AdmissionForService(sqlproc.Proc.GetService())
	defer func() {
		if err != nil {
			for i := range parts {
				sel.blocks = append(sel.blocks, parts[i].blocks...)
				sel.memory = append(sel.memory, parts[i].memory...)
			}
			sel.Close()
		}
	}()
	centroidPos, rowIDPos := 1, len(columns)
	sel.reader, err = selector.SelectRelation(sqlexec.RelationSelectRequest{
		ReadPolicy:    fileservice.SkipFullFilePreloads,
		Schema:        tblcfg.DbName,
		Table:         tblcfg.EntriesTable,
		Columns:       columns,
		Filter:        filter,
		BlockFilters:  []*plan.Expr{prefixFilter},
		MemoryColumns: []string{catalog.SystemSI_IVFFLAT_TblCol_Entries_entry},
		Parallel:      parallel,
		Consume: func(worker int, info *objectio.BlockInfo, bat *batch.Batch) error {
			p := &parts[worker]
			rows := bat.RowCount()
			p.count += uint64(rows)
			if info == nil {
				if chargeErr := sel.ledger.charge(int64(bat.Size())); chargeErr != nil {
					return chargeErr
				}
				dup, dupErr := bat.Dup(mp)
				if dupErr != nil {
					return dupErr
				}
				p.memory = append(p.memory, dup)
				return nil
			}
			var block *entryBlock
			if n := len(p.blocks); n > 0 && p.blocks[n-1].info == info {
				block = p.blocks[n-1]
			} else {
				if chargeErr := sel.ledger.charge(entryBlockBytes); chargeErr != nil {
					return chargeErr
				}
				block = &entryBlock{info: info}
				if initErr := block.rows.InitWithSize(objectio.BlockMaxRows, mp); initErr != nil {
					return initErr
				}
				p.blocks = append(p.blocks, block)
			}
			listsBefore := cap(block.lists)
			centroids := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[centroidPos])
			rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](bat.Vecs[rowIDPos])
			for i := 0; i < rows; i++ {
				offset := rowIDs[i].GetRowOffset()
				block.rows.Add(uint64(offset))
				if n := len(block.lists); n > 0 && block.lists[n-1].centroid == centroids[i] {
					block.lists[n-1].end = offset + 1
					continue
				}
				block.lists = append(block.lists, listRange{centroid: centroids[i], start: offset, end: offset + 1})
			}
			return sel.ledger.charge(int64(cap(block.lists)-listsBefore) * listRangeBytes)
		},
	})
	if err != nil {
		return nil, false, err
	}
	for i := range parts {
		sel.blocks = append(sel.blocks, parts[i].blocks...)
		sel.memory = append(sel.memory, parts[i].memory...)
		sel.count += parts[i].count
	}
	return sel, true, nil
}

// searchSelection returns the limit nearest entries of sel in the lists centroidIDs,
// or in every list when centroidIDs is nil, as scanEntriesInDomain returns them.
func (idx *IvfflatSearchIndex[T]) searchSelection(
	sqlproc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig,
	query []T, sel *entrySelection, centroidIDs []int64, includeCols []string, limit uint,
) (executor.Result, error) {
	mp := sqlproc.Proc.Mp()
	res := executor.Result{Mp: mp}
	start := time.Now()
	queryBytes, queryType, err := idx.entryQueryBytes(idxcfg, query)
	if err != nil {
		return res, err
	}
	_, rangeEmpty, _, err := idx.storageDistanceRange(sqlproc.IndexReaderParam.GetDistRange())
	if err != nil || rangeEmpty {
		return res, err
	}
	var probed map[int64]struct{}
	if centroidIDs != nil {
		probed = make(map[int64]struct{}, len(centroidIDs))
		for _, id := range centroidIDs {
			probed[id] = struct{}{}
		}
	}
	columns := entryScanColumns(tblcfg.IncludeColumns)
	metricType := metric.MetricType(idxcfg.Ivfflat.Metric)
	desc := ivfOrderFlag(sqlproc.IndexReaderParam)&plan.OrderBySpec_DESC != 0
	score := func(proc *sqlexec.SqlProcess, bat *batch.Batch, out *executor.Result) error {
		scored := executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
		if err := appendEntryDistances(proc, &scored, queryBytes, queryType,
			metric.MetricTypeToDistFuncName[metricType]); err != nil {
			scored.Close()
			return err
		}
		if err := idx.filterEntryDistanceRange(&scored, sqlproc.IndexReaderParam.GetDistRange(),
			tblcfg.OrigFuncName, metricType, nil, mp); err != nil {
			scored.Close()
			return err
		}
		for _, b := range scored.Batches {
			entryType := *b.Vecs[3].GetType()
			b.Vecs[3].Free(mp)
			b.Vecs[3] = vector.NewVec(entryType, mp)
		}
		out.Batches = append(out.Batches, scored.Batches...)
		if resultRowCount(out.Batches) > 2*int(limit) {
			return compactRelationTop(out, int(limit), desc)
		}
		return nil
	}

	parallel := min(int(vectorindex.GetConcurrency(tblcfg.ThreadsSearch)), max(len(sel.blocks), 1))
	results := make([]executor.Result, parallel)
	errs := make([]error, parallel)
	workerStats := make([][2]uint64, parallel)
	for i := range results {
		results[i].Mp = mp
	}
	var failed atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < parallel; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			child := sqlproc.Proc.NewContextChildProc(0)
			defer child.Cancel(nil)
			workerProc := sqlexec.NewSqlProcess(child)
			var selected, lists bitmap.Bitmap
			defer selected.Free()
			defer lists.Free()
			fail := func(err error) {
				errs[w] = err
				failed.Store(true)
			}
			if probed != nil {
				if err := lists.InitWithSize(objectio.BlockMaxRows, mp); err != nil {
					fail(err)
					return
				}
			}
			for i := w; i < len(sel.blocks) && !failed.Load(); i += parallel {
				block := sel.blocks[i]
				if err := selected.InitWith(&block.rows, mp); err != nil {
					fail(err)
					return
				}
				if probed != nil {
					lists.Clear()
					for _, r := range block.lists {
						if _, ok := probed[r.centroid]; ok {
							lists.AddRange(uint64(r.start), uint64(r.end))
						}
					}
					selected.And(&lists)
				}
				if selected.IsEmpty() {
					continue
				}
				workerStats[w][0]++
				workerStats[w][1] += uint64(selected.Count())
				bat, err := sel.reader.ReadRows(block.info, columns, &selected, mp)
				if err != nil {
					fail(err)
					return
				}
				if err = score(workerProc, bat, &results[w]); err != nil {
					fail(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	for i := range results {
		if errs[i] == nil {
			res.Batches = append(res.Batches, results[i].Batches...)
		} else {
			results[i].Close()
		}
	}
	for _, e := range errs {
		if e != nil {
			res.Close()
			return executor.Result{}, e
		}
	}

	var blocksRead, rowsScored uint64
	for _, st := range workerStats {
		blocksRead += st[0]
		rowsScored += st[1]
	}
	memoryEntryPos := len(selectColumns(tblcfg.IncludeColumns))
	for _, mem := range sel.memory {
		bat, err := memoryEntryBatch(mem, columns, memoryEntryPos, probed, mp)
		if err != nil {
			res.Close()
			return executor.Result{}, err
		}
		if bat == nil {
			continue
		}
		rowsScored += uint64(bat.RowCount())
		if err = score(sqlproc, bat, &res); err != nil {
			res.Close()
			return executor.Result{}, err
		}
	}
	if err = compactRelationTop(&res, int(limit), desc); err != nil {
		res.Close()
		return executor.Result{}, err
	}
	if err = projectEntryCandidates(&res, columns, includeCols, tblcfg); err != nil {
		return executor.Result{}, err
	}
	if recorder, ok := sel.reader.(selectionSearchRecorder); ok {
		recorder.recordSearch(blocksRead, rowsScored, uint64(resultRowCount(res.Batches)), time.Since(start))
	}
	return res, nil
}

// memoryEntryBatch copies the rows of mem in the lists probed, or every row when probed
// is nil, into a batch of entryScanColumns. It returns nil when no row is copied.
func memoryEntryBatch(
	mem *batch.Batch, columns []string, entryPos int, probed map[int64]struct{}, mp *mpool.MPool,
) (*batch.Batch, error) {
	var sels []int64
	centroids := vector.MustFixedColNoTypeCheck[int64](mem.Vecs[1])
	for i := 0; i < mem.RowCount(); i++ {
		if probed != nil {
			if _, ok := probed[centroids[i]]; !ok {
				continue
			}
		}
		sels = append(sels, int64(i))
	}
	if len(sels) == 0 {
		return nil, nil
	}
	// mem holds selectColumns: entryScanColumns without the entry column, then the
	// composite primary key, the entry column and the row id.
	sources := make([]*vector.Vector, len(columns))
	for i := range columns {
		switch {
		case i < 3:
			sources[i] = mem.Vecs[i]
		case i == 3:
			sources[i] = mem.Vecs[entryPos]
		default:
			sources[i] = mem.Vecs[i-1]
		}
	}
	out := batch.NewWithSize(len(columns))
	for i, src := range sources {
		out.Vecs[i] = vector.NewVec(*src.GetType(), mp)
		if err := out.Vecs[i].Union(src, sels, mp); err != nil {
			out.Clean(mp)
			return nil, err
		}
	}
	out.SetRowCount(len(sels))
	return out, nil
}

// projectEntryCandidates turns batches of entryScanColumns and a distance into batches
// of the primary key, the distance and includeCols.
func projectEntryCandidates(
	res *executor.Result, columns []string, includeCols []string, tblcfg vectorindex.IndexTableConfig,
) error {
	for _, bat := range res.Batches {
		if len(bat.Vecs) != len(columns)+1 {
			res.Close()
			return moerr.NewInternalErrorNoCtxf(
				"ivfflat entries reader returned %d vectors, expected %d", len(bat.Vecs), len(columns)+1)
		}
		entryVec := bat.Vecs[3]
		distVec := bat.Vecs[len(columns)]
		out := make([]*vector.Vector, 2+len(includeCols))
		out[0], out[1] = bat.Vecs[2], distVec
		for i, include := range includeCols {
			for configuredPos, configured := range tblcfg.IncludeColumns {
				if include == configured {
					out[2+i] = bat.Vecs[4+configuredPos]
					break
				}
			}
			if out[2+i] == nil {
				res.Close()
				return moerr.NewInternalErrorNoCtxf("ivfflat include column %q not found in entries result", include)
			}
		}
		entryVec.Free(res.Mp)
		// Version, centroid id, and unrequested INCLUDE vectors are no longer
		// reachable from the returned candidate batch.
		for i, vec := range bat.Vecs[:len(columns)] {
			if i == 2 || i == 3 {
				continue
			}
			keep := false
			for _, kept := range out[2:] {
				if vec == kept {
					keep = true
					break
				}
			}
			if !keep {
				vec.Free(res.Mp)
			}
		}
		bat.Vecs = out
	}
	return nil
}
