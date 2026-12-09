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
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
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

// listCountBytes bounds the memory of one entry of a list-count map.
const listCountBytes = int64(48)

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

// uncharge removes bytes from the selection's memory and keeps the reservations.
func (l *selectionLedger) uncharge(bytes int64) {
	if l.admission == nil || bytes <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used = max(l.used-bytes, 0)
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
	// listCounts is the number of passing rows of each list, persisted and in memory.
	listCounts map[int64]uint64
}

// selectionSearch is the stats of one search over a selection: step 2 chooses the
// lists and the rows to read, step 3 reads and scores them.
type selectionSearch struct {
	listTime     time.Duration
	selectedRows uint64
	blocksRead   uint64
	rowsScored   uint64
	outputRows   uint64
	searchTime   time.Duration
}

// selectionRowsRecorder removes from the selected rows of the stats the rows a membership
// does not hold.
type selectionRowsRecorder interface {
	removeSelectionRows(uint64)
}

// selectionSearchRecorder takes the stats of one search over a selection.
type selectionSearchRecorder interface {
	recordSearch(selectionSearch)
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

// selectEntries evaluates filters once over the entries of version and, when membership
// is not nil, keeps only the entries whose primary key it holds. ok is false when the
// scanner cannot select rows or a filter reads the entry column.
func (idx *IvfflatSearchIndex[T]) selectEntries(
	sqlproc *sqlexec.SqlProcess, tblcfg vectorindex.IndexTableConfig, version int64, filters []*plan.Expr,
	membership docfilter.MembershipFilter,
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
		blocks     []*entryBlock
		memory     []*batch.Batch
		count      uint64
		listCounts map[int64]uint64
		membership docfilter.MembershipFilter
		kept       []int64
		// nonMembers is the rows that pass the filters and whose key membership does not hold.
		nonMembers uint64
	}
	parts := make([]part, parallel+1)
	for i := range parts {
		parts[i].listCounts = make(map[int64]uint64)
	}
	// Each worker tests the primary keys with its own share of membership.
	defer func() {
		for i := range parts {
			if parts[i].membership != nil {
				parts[i].membership.Free()
				parts[i].membership = nil
			}
		}
	}()
	if membership != nil {
		for i := range parts {
			if parts[i].membership = docfilter.TryShare(membership); parts[i].membership == nil {
				return nil, false, moerr.NewInvalidStateNoCtx("IVF membership filter was released")
			}
		}
	}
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
	// A persisted block's passing rows carry the centroid id first, the primary key next
	// when membership is set, and the row id last; unflushed rows carry columns, the entry
	// column and the row id.
	memoryCentroidPos, memoryPkPos := 1, 2
	blockColumns := []string{catalog.SystemSI_IVFFLAT_TblCol_Entries_id}
	if membership != nil {
		blockColumns = append(blockColumns, catalog.SystemSI_IVFFLAT_TblCol_Entries_pk)
	}
	sel.reader, err = selector.SelectRelation(sqlexec.RelationSelectRequest{
		ReadPolicy:    fileservice.SkipFullFilePreloads,
		Schema:        tblcfg.DbName,
		Table:         tblcfg.EntriesTable,
		Columns:       columns,
		Filter:        filter,
		BlockFilters:  []*plan.Expr{prefixFilter},
		BlockColumns:  blockColumns,
		MemoryColumns: []string{catalog.SystemSI_IVFFLAT_TblCol_Entries_entry},
		Parallel:      parallel,
		Consume: func(worker int, info *objectio.BlockInfo, offsets []uint32, bat *batch.Batch) error {
			p := &parts[worker]
			centroidPos, pkPos := 0, 1
			if info == nil {
				centroidPos, pkPos = memoryCentroidPos, memoryPkPos
			}
			rows := bat.RowCount()
			if info != nil && len(offsets) != rows {
				return moerr.NewInternalErrorNoCtxf("relation select has %d offsets for %d rows", len(offsets), rows)
			}
			// members is the rows of bat whose primary key membership holds, nil for every row.
			var members []int64
			if p.membership != nil {
				var (
					all     bool
					testErr error
				)
				if members, all, testErr = memberRows(p.membership, bat.Vecs[pkPos], p.kept[:0]); testErr != nil {
					return testErr
				}
				p.kept = members
				p.nonMembers += uint64(rows - len(members))
				if all {
					members = nil
				} else if rows = len(members); rows == 0 {
					return nil
				}
			}
			row := func(i int) int {
				if members == nil {
					return i
				}
				return int(members[i])
			}
			p.count += uint64(rows)
			centroids := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[centroidPos])
			countsBefore := len(p.listCounts)
			// Rows of one list are consecutive in a sorted block: add each run once.
			for start := 0; start < rows; {
				end := start + 1
				for end < rows && centroids[row(end)] == centroids[row(start)] {
					end++
				}
				p.listCounts[centroids[row(start)]] += uint64(end - start)
				start = end
			}
			if chargeErr := sel.ledger.charge(int64(len(p.listCounts)-countsBefore) * listCountBytes); chargeErr != nil {
				return chargeErr
			}
			if info == nil {
				if members == nil {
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
				kept, keepErr := unionRows(bat, members, mp)
				if keepErr != nil {
					return keepErr
				}
				if chargeErr := sel.ledger.charge(int64(kept.Size())); chargeErr != nil {
					kept.Clean(mp)
					return chargeErr
				}
				p.memory = append(p.memory, kept)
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
			for i := 0; i < rows; i++ {
				offset, centroid := offsets[row(i)], centroids[row(i)]
				block.rows.Add(uint64(offset))
				if n := len(block.lists); n > 0 && block.lists[n-1].centroid == centroid {
					block.lists[n-1].end = offset + 1
					continue
				}
				block.lists = append(block.lists, listRange{centroid: centroid, start: offset, end: offset + 1})
			}
			return sel.ledger.charge(int64(cap(block.lists)-listsBefore) * listRangeBytes)
		},
	})
	if err != nil {
		return nil, false, err
	}
	partCounts := 0
	nonMembers := uint64(0)
	for i := range parts {
		partCounts += len(parts[i].listCounts)
		nonMembers += parts[i].nonMembers
	}
	if recorder, ok := sel.reader.(selectionRowsRecorder); ok && nonMembers > 0 {
		recorder.removeSelectionRows(nonMembers)
	}
	if err = sel.ledger.charge(int64(partCounts) * listCountBytes); err != nil {
		return nil, false, err
	}
	sel.listCounts = make(map[int64]uint64, partCounts)
	for i := range parts {
		sel.blocks = append(sel.blocks, parts[i].blocks...)
		sel.memory = append(sel.memory, parts[i].memory...)
		sel.count += parts[i].count
		for centroid, n := range parts[i].listCounts {
			sel.listCounts[centroid] += n
		}
		parts[i].listCounts = nil
	}
	sel.ledger.uncharge(int64(partCounts) * listCountBytes)
	return sel, true, nil
}

// memberRows appends to dst the rows of keys that membership holds. all reports that it
// holds every row. keys are the primary keys of only the rows that pass the filters, so
// it tests those keys, not every key of the block.
func memberRows(membership docfilter.MembershipFilter, keys *vector.Vector, dst []int64) (rows []int64, all bool, err error) {
	mask := membership.TestVector(keys, nil)
	if len(mask) != keys.Length() {
		return nil, false, moerr.NewInternalErrorNoCtxf("membership tested %d of %d keys", len(mask), keys.Length())
	}
	rows = dst
	for i, in := range mask {
		if in != 0 {
			rows = append(rows, int64(i))
		}
	}
	return rows, len(rows) == len(mask), nil
}

// unionRows copies the rows sels of bat into a new batch.
func unionRows(bat *batch.Batch, sels []int64, mp *mpool.MPool) (*batch.Batch, error) {
	out := batch.NewWithSize(len(bat.Vecs))
	for i, src := range bat.Vecs {
		out.Vecs[i] = vector.NewVec(*src.GetType(), mp)
		if err := out.Vecs[i].Union(src, sels, mp); err != nil {
			out.Clean(mp)
			return nil, err
		}
	}
	out.SetRowCount(len(sels))
	return out, nil
}

// extendLists extends the lists of cursor's round, in rank order, until they hold at
// least need passing rows of sel, no list remains, or the rounds' lists reach maxLists
// (0 for no limit). all reports that the round covers every list.
func (sel *entrySelection) extendLists(cursor *vectorindex.IvfSearchCursor, need, maxLists uint64) (ids []int64, all bool) {
	total := uint(len(cursor.RankedCentroidIDs))
	start := cursor.NextBucketOffset
	end := min(start+cursor.CurrentBucketCount, total)
	limit := total
	if maxLists != 0 && maxLists < uint64(total) {
		limit = max(uint(maxLists), end)
	}
	var rows uint64
	for _, id := range cursor.RankedCentroidIDs[start:end] {
		rows += sel.listCounts[id]
	}
	for rows < need && end < limit {
		rows += sel.listCounts[cursor.RankedCentroidIDs[end]]
		end++
	}
	cursor.CurrentBucketCount = end - start
	cursor.Exhausted = end >= total
	return cursor.RankedCentroidIDs[start:end], start == 0 && end >= total
}

// blocksOf returns the number of blocks of sel that hold a passing row of the lists probed.
func (sel *entrySelection) blocksOf(probed map[int64]struct{}) int {
	n := 0
	for _, block := range sel.blocks {
		for _, r := range block.lists {
			if _, ok := probed[r.centroid]; ok {
				n++
				break
			}
		}
	}
	return n
}

// searchSelection returns the limit nearest entries of sel, as scanEntriesInDomain
// returns them. With exact it searches every passing entry (probed is nil). Otherwise it
// searches the lists of cursor's round, extended as req asks; it searches exactly instead
// when those lists cover every list, or when req decides exact and at most req.ExactRows
// entries pass or the passing entries read no more blocks than the lists, or than
// req.ExactBlocks. max_nprobe (req.MaxLists) bounds only the lists extended.
func (idx *IvfflatSearchIndex[T]) searchSelection(
	sqlproc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig,
	query []T, sel *entrySelection, req *vectorindex.IvfFilterSelection,
	cursor *vectorindex.IvfSearchCursor, exact bool, includeCols []string, limit uint,
) (executor.Result, error) {
	mp := sqlproc.Proc.Mp()
	res := executor.Result{Mp: mp}
	queryBytes, queryType, err := idx.entryQueryBytes(idxcfg, query)
	if err != nil {
		return res, err
	}
	storageRange, rangeEmpty, rangeSupported, err := idx.storageDistanceRange(sqlproc.IndexReaderParam.GetDistRange())
	if err != nil || rangeEmpty {
		return res, err
	}
	metricType := metric.MetricType(idxcfg.Ivfflat.Metric)
	desc := ivfOrderFlag(sqlproc.IndexReaderParam)&plan.OrderBySpec_DESC != 0
	// Block reads compute each block's nearest rows in storage when the storage
	// Top-N applies: an ascending order and a range it supports.
	var top *plan.IndexReaderParam
	if rangeSupported && !desc {
		orderExpr, exprErr := ivfFuncExpr(sqlproc.GetContext(), metric.MetricTypeToDistFuncName[metricType],
			ivfColExpr(3, queryType), &plan.Expr{Typ: queryType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_VecVal{VecVal: string(queryBytes)}}}})
		if exprErr != nil {
			return res, exprErr
		}
		top = &plan.IndexReaderParam{
			Limit:        ivfTopKLimitExpr(uint64(limit)),
			OrderBy:      []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC, Expr: orderExpr}},
			OrigFuncName: tblcfg.OrigFuncName,
			DistRange:    storageRange,
		}
	}

	// Step 2: the lists and the rows of each block to read.
	var stats selectionSearch
	listStart := time.Now()
	// probed holds the lists the round searches; nil searches every passing entry.
	var probed map[int64]struct{}
	if !exact && req.DecideExact && cursor.Round == 1 && sel.count <= req.ExactRows {
		exact = true
	}
	if !exact {
		need := uint64(0)
		if req.ExtendLists {
			factor := max(req.CandidateFactor, 1)
			if need = math.MaxUint64; uint64(limit) <= math.MaxUint64/factor {
				need = factor * uint64(limit)
			}
		}
		ids, all := sel.extendLists(cursor, need, req.MaxLists)
		if all {
			exact = true
		} else {
			probed = make(map[int64]struct{}, len(ids))
			for _, id := range ids {
				probed[id] = struct{}{}
				stats.selectedRows += sel.listCounts[id]
			}
		}
		if !exact && req.DecideExact && cursor.Round == 1 &&
			int64(len(sel.blocks)) <= max(int64(sel.blocksOf(probed)), req.ExactBlocks) {
			exact, probed = true, nil
		}
	}
	if req.DecideExact && cursor.Round == 1 {
		req.Exact = exact
	}
	if exact {
		searchAllLists(cursor)
		stats.selectedRows = sel.count
	}
	type readTask struct {
		info *objectio.BlockInfo
		rows bitmap.Bitmap
	}
	var tasks []*readTask
	const taskBytes = int64(objectio.BlockMaxRows / 8)
	defer func() {
		for _, task := range tasks {
			task.rows.Free()
		}
		sel.ledger.uncharge(int64(len(tasks)) * taskBytes)
	}()
	for _, block := range sel.blocks {
		if probed != nil {
			hit := false
			for _, r := range block.lists {
				if _, hit = probed[r.centroid]; hit {
					break
				}
			}
			if !hit {
				continue
			}
		}
		if err = sel.ledger.charge(taskBytes); err != nil {
			return res, err
		}
		task := &readTask{info: block.info}
		tasks = append(tasks, task)
		if probed == nil {
			if err = task.rows.InitWith(&block.rows, mp); err != nil {
				return res, err
			}
			continue
		}
		if err = task.rows.InitWithSize(objectio.BlockMaxRows, mp); err != nil {
			return res, err
		}
		for _, r := range block.lists {
			if _, ok := probed[r.centroid]; ok {
				task.rows.AddRange(uint64(r.start), uint64(r.end))
			}
		}
		task.rows.And(&block.rows)
	}
	stats.listTime = time.Since(listStart)

	// Step 3: read and score the rows.
	searchStart := time.Now()
	columns := entryScanColumns(tblcfg.IncludeColumns)
	// score adds the distance to a batch of columns, unless it has a storage distance as
	// its last vector, then applies the distance range.
	score := func(proc *sqlexec.SqlProcess, bat *batch.Batch, out *executor.Result) error {
		scored := executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
		var loadedColumns []int
		if len(bat.Vecs) == len(columns)+1 {
			if bat.RowCount() != 0 && bat.Vecs[3].Length() == 0 {
				loadedColumns = make([]int, 0, len(bat.Vecs)-1)
				for pos := range bat.Vecs {
					if pos != 3 {
						loadedColumns = append(loadedColumns, pos)
					}
				}
			}
		} else if err := appendEntryDistances(proc, &scored, queryBytes, queryType,
			metric.MetricTypeToDistFuncName[metricType]); err != nil {
			scored.Close()
			return err
		}
		if err := idx.filterEntryDistanceRange(&scored, sqlproc.IndexReaderParam.GetDistRange(),
			tblcfg.OrigFuncName, metricType, loadedColumns, mp); err != nil {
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

	parallel := min(int(vectorindex.GetConcurrency(tblcfg.ThreadsSearch)), max(len(tasks), 1))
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
			for i := w; i < len(tasks) && !failed.Load(); i += parallel {
				task := tasks[i]
				if task.rows.IsEmpty() {
					continue
				}
				workerStats[w][0]++
				workerStats[w][1] += uint64(task.rows.Count())
				bat, err := sel.reader.ReadRows(task.info, columns, &task.rows, top, mp)
				if err == nil {
					err = score(workerProc, bat, &results[w])
				}
				if err != nil {
					errs[w] = err
					failed.Store(true)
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

	for _, st := range workerStats {
		stats.blocksRead += st[0]
		stats.rowsScored += st[1]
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
		stats.rowsScored += uint64(bat.RowCount())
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
		stats.outputRows = uint64(resultRowCount(res.Batches))
		stats.searchTime = time.Since(searchStart)
		recorder.recordSearch(stats)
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
