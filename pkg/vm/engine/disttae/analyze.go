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
	"context"
	"errors"
	"math"
	"runtime"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	analyzestats "github.com/matrixorigin/matrixone/pkg/statistics/analyze"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

const (
	// Incidence aggregation sees every row in the selected blocks. This bound
	// can represent the worst-case all-distinct contents of the minimum spatial
	// sample while ColumnsPerPass=1 keeps the peak independent of table width.
	defaultAnalyzeDistinctValues = uint64(objectio.BlockMaxRows) * analyzestats.DefaultMinBlocks
	defaultAnalyzeColumnsPerPass = uint32(1)
	analyzeCoverageV1            = "SNAPSHOT_VISIBLE_V1"
)

type analyzeSelectedRange struct {
	block              objectio.BlockInfo
	rowThreshold       [16]byte
	rowThresholdAll    bool
	incidenceThreshold [16]byte
	incidenceAll       bool
}

// Column passes read the same snapshot but need not return rows in the same
// order. Memoize the V1 decision by physical row ID, not by batch position.
type analyzeRowDecisions struct {
	known, retained [objectio.BlockMaxRows / 64]uint64
}

// The cache may end in the middle of a persisted block shard. Cap the
// returned slice so even an append cannot write into a neighbor's bitmap.
func analyzeDecisionShard(decisions []analyzeRowDecisions, lo, hi int) []analyzeRowDecisions {
	end := min(hi, len(decisions))
	return decisions[min(lo, end):end:end]
}

func (r *analyzeSelectedRange) retainRow(seed *[32]byte, identity []byte, cache *analyzeRowDecisions) bool {
	if r.rowThresholdAll {
		return true
	}
	if cache != nil && len(identity) == types.RowidSize {
		id := (*types.Rowid)(identity)
		block, offset := id.Decode()
		if *block == r.block.BlockID && offset < objectio.BlockMaxRows {
			word, bit := offset/64, uint64(1)<<(offset%64)
			if cache.known[word]&bit == 0 {
				if analyzestats.RetainRow(*seed, identity, r.rowThreshold, false) {
					cache.retained[word] |= bit
				}
				cache.known[word] |= bit
			}
			return cache.retained[word]&bit != 0
		}
	}
	return analyzestats.RetainRow(*seed, identity, r.rowThreshold, false)
}

type analyzeColumnState struct {
	domain       *analyzestats.IntegerDomain
	distribution *analyzestats.ByteRangeSampler
	column       *plan.ColDef
	tableVersion uint32
	name         string
	seqnum       uint16
	typ          types.Type
	ndv          *analyzestats.NDVAccumulator
	sampleNulls  uint64
	sampleBytes  uint64
	canonical    []byte
	zoneMap      index.ZM
}

var _ engine.AnalyzableRelation = (*txnTable)(nil)
var _ engine.AnalyzableRelation = (*txnTableDelegate)(nil)

func (tbl *txnTableDelegate) AnalyzeTable(
	ctx context.Context,
	request engine.AnalyzeTableRequest,
) (*engine.AnalyzeTableResult, error) {
	if tbl.combined.is {
		return nil, moerr.NewNotSupported(ctx, "manual ANALYZE partition execution is not enabled")
	}
	local, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}
	if !local {
		return nil, moerr.NewNotSupported(ctx, "manual ANALYZE remote shard execution is not enabled")
	}
	return tbl.origin.AnalyzeTable(ctx, request)
}

// AnalyzeTable reads only the admitted physical ranges and computes statistics
// from visible values. It does not publish: the caller owns the all-or-nothing
// publication boundary after every selected column group succeeds.
func (tbl *txnTable) AnalyzeTable(
	ctx context.Context,
	request engine.AnalyzeTableRequest,
) (*engine.AnalyzeTableResult, error) {
	proc, ok := request.Process.(*process.Process)
	if !ok || proc == nil {
		proc = tbl.proc.Load()
	}
	if proc == nil {
		return nil, moerr.NewInternalErrorNoCtx("ANALYZE requires an execution process")
	}
	tableDef := tbl.GetTableDef(ctx)
	columns, err := resolveAnalyzeColumns(tableDef, request.Columns)
	if err != nil {
		return nil, err
	}
	applyAnalyzeDefaults(&request)

	snapshot := types.TimestampToTS(tbl.db.op.SnapshotTS())
	populationRows, err := tbl.StarCount(ctx)
	if err != nil {
		return nil, err
	}
	ranges, err := tbl.Ranges(ctx, engine.RangesParam{
		PreAllocBlocks:     int(min(request.MaxBlocks, uint64(math.MaxInt))),
		TxnOffset:          0,
		Policy:             engine.Policy_CollectAllData,
		DontSupportRelData: false,
	})
	if err != nil {
		return nil, err
	}
	selected, populationBlocks, q, qBlocks, err := selectAnalyzeRanges(
		ranges.GetBlockInfoSlice(), populationRows, request)
	if err != nil {
		return nil, err
	}

	selectedData := ranges.BuildEmptyRelData(len(selected))
	selectedBlocks := make([]objectio.Blockid, 0, len(selected))
	for i := range selected {
		selectedData.AppendBlockInfo(&selected[i].block)
		if !selected[i].block.IsMemBlk() {
			selectedBlocks = append(selectedBlocks, selected[i].block.BlockID)
		}
	}
	var tombstones engine.Tombstoner
	if request.FullScan {
		tombstones, err = tbl.CollectTombstones(ctx, 0, engine.Policy_CollectAllTombstones)
	} else {
		tombstones, err = tbl.collectTombstones(
			ctx, 0, engine.Policy_CollectAllTombstones, selectedBlocks)
	}
	if err != nil {
		return nil, err
	}
	if err = selectedData.AttachTombstones(tombstones); err != nil {
		return nil, err
	}
	scanCtx := analyzeScanReadContext(ctx, tableDef, len(columns), uint64(len(selectedBlocks)), populationBlocks)

	stats := plan2.NewStatsInfo()
	stats.TableName = tbl.tableName
	stats.TableCnt = float64(populationRows)
	stats.BlockNumber = int64(populationBlocks)
	result := &engine.AnalyzeTableResult{
		Stats:             stats,
		Mode:              "AUTO",
		Coverage:          analyzeCoverageV1,
		PopulationRows:    populationRows,
		PopulationExact:   true,
		PopulationBlocks:  populationBlocks,
		SampleBlocks:      uint64(len(selected)),
		ColumnsAnalyzed:   uint32(len(columns)),
		SampleNumerator:   q.Numerator,
		SampleDenominator: q.Denominator,
	}
	if request.FullScan {
		result.Mode = "FULLSCAN"
	}

	stringSlots := analyzeByteRangeSlots(columns, qBlocks)
	columnsPerPass := int(request.ColumnsPerPass)
	var domains []analyzeIntegerDomain
	joinDomains := selectJoinDomains(tableDef, columns, qBlocks, uint64(len(selectedBlocks)), populationBlocks)
	var memo analyzeDecisionCache
	stmt, _ := request.ResourceProcess.(*process.Process)
	useMemo := columnsPerPass < len(columns) && q.Numerator < q.Denominator
	var reserve analyzeMemoryAdmission
	if stmt != nil && stmt.Base != nil && (len(joinDomains.columns) > 0 || useMemo) {
		reserve, err = stmt.GetExecutionTransientMemoryAdmission()
		if err != nil {
			return nil, err
		}
	}
	if reserve != nil && useMemo {
		defer memo.release()
		if err := memo.allocate(len(selected), reserve); err != nil {
			return nil, err
		}
	}
	// At most one column pass owns a reservation. Release on all returns.
	var held, domainHeld *process.ExecutionTransientMemoryReservation
	defer func() {
		domainHeld.Release()
		held.Release()
	}()
	for first := 0; first < len(columns); first += columnsPerPass {
		last := min(first+columnsPerPass, len(columns))
		states := make([]analyzeColumnState, last-first)
		for i, column := range columns[first:last] {
			ndv := analyzestats.NewNDVAccumulator(request.MaxDistinctValues)
			if request.FullScan {
				ndv = analyzestats.NewFullScanNDVAccumulator()
			}
			states[i] = analyzeColumnState{
				name:   column.Name,
				seqnum: uint16(column.Seqnum),
				typ:    types.New(types.T(column.Typ.Id), column.Typ.Width, column.Typ.Scale),
				ndv:    ndv,
			}
			if stringSlots > 0 && !column.Typ.PadSpace && analyzestats.SupportsByteRange(types.NewWithCharset(types.T(column.Typ.Id), column.Typ.Width, column.Typ.Scale, uint8(column.Typ.Charset))) {
				states[i].distribution = analyzestats.NewByteRangeSampler(stringSlots)
				states[i].column = column
				states[i].tableVersion = tableDef.Version
			}
			states[i].zoneMap = index.NewZM(states[i].typ.Oid, states[i].typ.Scale)
		}
		workers, sessionDOP := 1, -1
		scanCPU := min(system.GoMaxProcs(), runtime.GOMAXPROCS(0))
		if stmt != nil && stmt.Base != nil && len(states) == 1 && analyzeParallelBatchBytes(states[0].typ) > 0 && !request.FullScan && request.MaxDistinctValues >= analyzestats.SampleSketchCapacity {
			if resolve := stmt.GetResolveVariableFunc(); resolve != nil {
				v, e := resolve("max_dop", true, false)
				if e != nil {
					return nil, e
				}
				if n, ok := v.(int64); ok && n >= 0 {
					sessionDOP = int(n)
				}
			}
			if sessionDOP >= 0 {
				reserve, e := stmt.GetExecutionTransientMemoryAdmission()
				if e != nil {
					return nil, e
				}
				blockCount := len(selected)
				if blockCount > 0 && selected[0].block.IsMemBlk() {
					blockCount--
				}
				workers, held, e = admitAnalyzeColumn(ctx, states[0].typ, scanCPU, sessionDOP, blockCount, reserve, &memo)
				if e != nil {
					return nil, e
				}
			}
		}
		if reserve != nil && len(joinDomains.columns) > 0 {
			domainHeld, err = joinDomains.admit(states, columns[first:last], workers, reserve)
			if err != nil {
				return nil, err
			}
		}
		var passRows, passBytes uint64
		if workers > 1 {
			passRows, passBytes, err = tbl.scanAnalyzeColumnParallel(scanCtx, proc, selectedData, selected, states, request.Seed, workers, memo.rows, held)
		} else {
			passRows, passBytes, _, err = tbl.scanAnalyzeColumnGroup(scanCtx, proc, selectedData, selected, states, request.Seed, memo.rows, nil, false)
		}
		if err != nil {
			return nil, err
		}
		if domainHeld != nil {
			joinDomains.finishPass(states, columns[first:last], populationRows)
			domainHeld.Release()
			domainHeld = nil
		}
		if first == 0 {
			result.SampleRows = passRows
		} else if result.SampleRows != passRows {
			return nil, moerr.NewInternalErrorNoCtxf(
				"ANALYZE snapshot changed between column groups: retained rows %d and %d",
				result.SampleRows, passRows)
		}
		if math.MaxUint64-result.SampleBytes < passBytes {
			return nil, moerr.NewInternalErrorNoCtx("ANALYZE sample byte counter overflow")
		}
		result.SampleBytes += passBytes
		if err = finalizeAnalyzeColumns(
			stats, states, populationRows, passRows, qBlocks,
			q.Numerator == q.Denominator); err != nil {
			return nil, err
		}
		for i, state := range states {
			if request.FullScan {
				break // Leave FULLSCAN's HLL result unchanged.
			}
			point := stats.NdvMap[state.name]
			if point <= integerDomainWidth(state.zoneMap) {
				continue
			}
			if q.Numerator == q.Denominator {
				stats.NdvMap[state.name] = integerDomainWidth(state.zoneMap)
			} else {
				domains = append(domains, analyzeIntegerDomain{state.name, uint16(columns[first+i].Seqnum), state.zoneMap})
			}
		}
		held.Release()
		held = nil
	}
	if len(domains) > 0 {
		fs, fsErr := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
		if fsErr == nil {
			boundAnalyzeDomains(ctx, ranges.GetBlockInfoSlice(), fs, analyzeDomainMetaBytes, domains, stats.NdvMap)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if q.Numerator == q.Denominator && result.SampleRows == populationRows && len(selected) > 0 {
		stats.JoinDistribution, err = tbl.collectExactJoinDistribution(
			scanCtx, proc, stmt, tableDef, columns, selectedData, selected, populationRows)
		if err != nil {
			return nil, err
		}
	}
	joinDomains.attach(stats, tableDef.Version, populationRows, snapshot)
	return result, nil
}

// A sparse block or column selection must not download unrelated object data.
// Preserve whole-object caching for dense scans, where later column passes
// can reuse the downloaded bytes. The decision covers all passes, not just
// the width of an individual reader.
func analyzeScanReadContext(ctx context.Context, tableDef *plan.TableDef, columns int, selectedBlocks, populationBlocks uint64) context.Context {
	if selectedBlocks == populationBlocks {
		visible := 0
		for _, col := range tableDef.Cols {
			if !col.Hidden {
				visible++
			}
		}
		if columns == visible {
			return ctx
		}
	}
	// ColumnPrefetch may fetch unselected blocks of an object's column.
	// The collector prefetches only its selected extents instead.
	policy := fileservice.GetFileServicePolicy(ctx) &^ fileservice.ColumnPrefetch
	return fileservice.WithFileServicePolicy(ctx, policy|fileservice.ExactColumnsRead)
}

// At K=32768 the incidence arrays use 1.375 MiB. Allow for the bounded
// row witness set and overlapping old/new backing storage during growth.
const analyzeSketchCharge = 4 << 20

const analyzeFixedBatchBytes = 512 << 10

// Wider strings are scanned serially: 8 workers would hold up to 8 blocks.
const analyzeParallelMaxChars = 1024

// analyzeParallelBatchBytes bounds the memory of one worker's reader batch, or
// returns 0 for a type that is scanned serially. Strings need a declared width:
// without one, a single block has no useful bound.
func analyzeParallelBatchBytes(t types.Type) uint64 {
	const minimum = analyzeFixedBatchBytes
	// typeswitch:partial wider decimals and all other types are scanned serially
	switch {
	case t.Oid.IsInteger(), t.Oid == types.T_decimal64, t.Oid.IsDateRelate():
		return minimum
	case t.Oid == types.T_char || t.Oid == types.T_varchar:
		if t.Width <= 0 || t.Width > analyzeParallelMaxChars {
			return 0
		}
		const nulls = objectio.BlockMaxRows / 8
		return max(minimum, objectio.BlockMaxRows*uint64(types.VarlenaSize+4*t.Width+types.RowidSize)+nulls)
	}
	return 0
}

type analyzeMemoryAdmission func(uint64) (*process.ExecutionTransientMemoryReservation, error)

type analyzeDecisionCache struct {
	rows []analyzeRowDecisions
	held *process.ExecutionTransientMemoryReservation
}

func (c *analyzeDecisionCache) allocate(blocks int, reserve analyzeMemoryAdmission) error {
	n := min(blocks, int(analyzestats.DefaultMaxBlocks))
	if n == 0 {
		return nil
	}
	const bytesPerBlock = 8 * (len(analyzeRowDecisions{}.known) + len(analyzeRowDecisions{}.retained))
	held, err := reserve(uint64(n) * uint64(bytesPerBlock))
	if errors.Is(err, process.ErrExecutionResourceAdmission) {
		return nil // memoization is optional
	}
	if err != nil {
		return err
	}
	c.held = held
	c.rows = make([]analyzeRowDecisions, n)
	return nil
}

func (c *analyzeDecisionCache) release() {
	c.rows = nil
	c.held.Release()
	c.held = nil
}

// analyzeNeedsReservation reports whether even one worker needs a reservation.
func analyzeNeedsReservation(typ types.Type) bool {
	return typ.Oid.IsInteger() || typ.Oid == types.T_decimal64
}

// admitAnalyzeColumn picks the number of workers for a column and halves it
// until their memory is admitted. Only integers and DECIMAL64 need a reservation
// to be scanned at all. Every other type may fall back to one worker without one,
// and keeps the row decisions that later columns use. Several workers then also
// reserve their batches: a batch of strings can take 33 MiB, and concurrent
// statements must not count on the same free memory. That is one request, because
// holding a part of a refused attempt could make another statement fail.
func admitAnalyzeColumn(ctx context.Context, typ types.Type, cpu, dop, blocks int, reserve analyzeMemoryAdmission, memo *analyzeDecisionCache) (int, *process.ExecutionTransientMemoryReservation, error) {
	required := analyzeNeedsReservation(typ)
	batch := analyzeParallelBatchBytes(typ)
	n := max(1, min(cpu, 8, blocks/16))
	if dop > 0 {
		n = min(n, dop)
	}
	for {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		if !required && n == 1 {
			return 1, nil, nil
		}
		states := n
		if n > 1 {
			states++
		} // coordinator merges while workers' sketches are live
		charge := uint64(states) * analyzeSketchCharge
		if !required {
			charge += uint64(n) * batch
		}
		r, err := reserve(charge)
		if err == nil && required {
			// Probe headroom for reader batches without holding a second charge
			// against the same buffers during execution. This isn't a hard RSS cap.
			var headroom *process.ExecutionTransientMemoryReservation
			headroom, err = reserve(uint64(n) * batch)
			headroom.Release()
		}
		if err == nil {
			return n, r, nil
		}
		r.Release()
		if !errors.Is(err, process.ErrExecutionResourceAdmission) {
			return 0, nil, err
		}
		if required && memo.held != nil {
			memo.release() // Retry the same scan without an optional cache.
			continue
		}
		if n == 1 {
			return 0, nil, err
		}
		n = max(1, n/2)
	}
}

type analyzeIntegerDomain struct {
	name string
	seq  uint16
	zm   index.ZM
}

// An unknown or lossy width must never tighten a cardinality estimate.
func integerDomainWidth(zm index.ZM) float64 {
	if !zm.IsInited() || !zm.GetType().IsInteger() {
		return math.Inf(1)
	}
	typ := zm.GetType().ToType()
	lo, loOK := tryGetMinMaxValueByFloat64(typ, zm.GetMinBuf())
	hi, hiOK := tryGetMinMaxValueByFloat64(typ, zm.GetMaxBuf())
	if !loOK || !hiOK || lo > hi || math.Abs(lo) >= 1<<52 || math.Abs(hi) >= 1<<52 {
		return math.Inf(1)
	}
	return hi - lo + 1
}

// The retained-row range is only a trigger. Union every visible object's
// bounds with ALL in-memory values (collected by scanAnalyzeColumnGroup).
// Deletes only widen this superset. Preflight the entire object list before
// any optional I/O; projecting fewer columns does not change its cost.
func boundAnalyzeDomains(ctx context.Context, blocks objectio.BlockInfoSlice, fs fileservice.FileService, budget uint64, domains []analyzeIntegerDomain, ndvs map[string]float64) {
	locs, ok := analyzeDomainLocations(ctx, blocks, budget, analyzeDomainMetaObjects)
	if !ok {
		return
	}
	for _, loc := range locs {
		if len(domains) == 0 || ctx.Err() != nil {
			return
		}
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		if err != nil {
			return
		}
		data, ok := meta.DataMeta()
		if !ok {
			return
		}
		remaining := domains[:0]
		for _, d := range domains {
			if d.seq >= data.BlockHeader().MetaColumnCount() || d.seq > data.BlockHeader().MaxSeqnum() {
				continue
			}
			z := data.MustGetColumn(d.seq).ZoneMap()
			if !z.IsInited() || z.GetType() != d.zm.GetType() {
				continue
			}
			index.MergeZM(d.zm, z)
			if integerDomainWidth(d.zm) < ndvs[d.name] {
				remaining = append(remaining, d)
			}
		}
		domains = remaining
	}
	for _, d := range domains {
		ndvs[d.name] = integerDomainWidth(d.zm)
	}
}

const (
	analyzeDomainMetaBytes   = 256 << 20
	analyzeDomainMetaObjects = 4096
)

// The locations borrow the immutable block list for the duration of this
// collection. Reject the whole list on the first excess, never its prefix.
func analyzeDomainLocations(ctx context.Context, blocks objectio.BlockInfoSlice, bytesLeft uint64, objectLimit int) ([]objectio.Location, bool) {
	seen := make(map[types.Objectid]struct{})
	var locs []objectio.Location
	for i := 0; i < blocks.Len(); i++ {
		if i%1024 == 0 && ctx.Err() != nil {
			return nil, false
		}
		block := blocks.Get(i)
		if block.IsMemBlk() {
			continue
		}
		id := *block.BlockID.Object()
		if _, ok := seen[id]; ok {
			continue
		}
		loc := block.MetaLocation()
		size := uint64(loc.Extent().Length())
		if size == 0 || size > bytesLeft || len(locs) >= objectLimit {
			return nil, false
		}
		bytesLeft -= size
		seen[id] = struct{}{}
		locs = append(locs, loc)
	}
	return locs, true
}

func applyAnalyzeDefaults(request *engine.AnalyzeTableRequest) {
	defaults := analyzestats.DefaultSampleConfig()
	if request.TargetRows == 0 {
		request.TargetRows = defaults.TargetRows
	}
	if request.MaxBlocks == 0 {
		request.MaxBlocks = defaults.MaxBlocks
	}
	if request.MinBlocks == 0 {
		request.MinBlocks = defaults.MinBlocks
	}
	if request.MaxStrata == 0 {
		request.MaxStrata = defaults.MaxStrata
	}
	if request.MaxDistinctValues == 0 {
		request.MaxDistinctValues = defaultAnalyzeDistinctValues
	}
	if request.ColumnsPerPass == 0 {
		request.ColumnsPerPass = defaultAnalyzeColumnsPerPass
	}
}

func resolveAnalyzeColumns(tableDef *plan.TableDef, requested []string) ([]*plan.ColDef, error) {
	if tableDef == nil || len(requested) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("ANALYZE requires at least one column")
	}
	columns := make([]*plan.ColDef, 0, len(requested))
	seen := make(map[uint32]struct{}, len(requested))
	for _, name := range requested {
		var matched *plan.ColDef
		for _, column := range tableDef.Cols {
			if column.Hidden {
				continue
			}
			if strings.EqualFold(column.Name, name) || strings.EqualFold(column.OriginName, name) {
				matched = column
				break
			}
		}
		if matched == nil {
			return nil, moerr.NewInvalidInputNoCtxf("column %s does not exist", name)
		}
		if _, duplicate := seen[matched.Seqnum]; duplicate {
			return nil, moerr.NewInvalidInputNoCtxf("duplicate ANALYZE column %s", name)
		}
		seen[matched.Seqnum] = struct{}{}
		columns = append(columns, matched)
	}
	return columns, nil
}

func selectAnalyzeRanges(
	all objectio.BlockInfoSlice,
	populationRows uint64,
	request engine.AnalyzeTableRequest,
) ([]analyzeSelectedRange, uint64, analyzestats.Fraction, analyzestats.Fraction, error) {
	var memory *objectio.BlockInfo
	persisted := make([]objectio.BlockInfo, 0, all.Len())
	for i := 0; i < all.Len(); i++ {
		block := *all.Get(i)
		if block.IsMemBlk() {
			if memory == nil {
				memory = &block
			}
			continue
		}
		persisted = append(persisted, block)
	}
	populationBlocks := uint64(len(persisted))
	one := analyzestats.MustFraction(1, 1)
	if populationBlocks == 0 {
		selected := make([]analyzeSelectedRange, 0, 1)
		if memory != nil {
			q := one
			if !request.FullScan && populationRows > request.TargetRows {
				q = analyzestats.MustFraction(request.TargetRows, populationRows)
			}
			rowThreshold, rowAll, err := q.Threshold128()
			if err != nil {
				return nil, 0, analyzestats.Fraction{}, analyzestats.Fraction{}, err
			}
			selected = append(selected, analyzeSelectedRange{
				block: *memory, rowThreshold: rowThreshold,
				rowThresholdAll: rowAll, incidenceAll: true,
			})
			return selected, 0, q, one, nil
		}
		return selected, 0, one, one, nil
	}

	if request.FullScan {
		selected := make([]analyzeSelectedRange, 0, len(persisted)+1)
		if memory != nil {
			selected = append(selected, analyzeSelectedRange{
				block: *memory, rowThresholdAll: true, incidenceAll: true,
			})
		}
		for i := range persisted {
			selected = append(selected, analyzeSelectedRange{
				block: persisted[i], rowThresholdAll: true, incidenceAll: true,
			})
		}
		return selected, populationBlocks, one, one, nil
	}

	samplePlan, err := analyzestats.PlanBlockSample(
		populationRows,
		populationBlocks,
		analyzestats.SampleConfig{
			TargetRows: request.TargetRows,
			MinBlocks:  request.MinBlocks,
			MaxBlocks:  request.MaxBlocks,
			MaxStrata:  request.MaxStrata,
		},
		request.Seed,
	)
	if err != nil {
		return nil, 0, analyzestats.Fraction{}, analyzestats.Fraction{}, err
	}
	selected := make([]analyzeSelectedRange, 0, len(samplePlan.Blocks)+1)
	if memory != nil {
		rowThreshold, rowAll, thresholdErr := samplePlan.Q.Threshold128()
		if thresholdErr != nil {
			return nil, 0, analyzestats.Fraction{}, analyzestats.Fraction{}, thresholdErr
		}
		incidenceThreshold, incidenceAll, thresholdErr := samplePlan.QBlocks.Threshold128()
		if thresholdErr != nil {
			return nil, 0, analyzestats.Fraction{}, analyzestats.Fraction{}, thresholdErr
		}
		selected = append(selected, analyzeSelectedRange{
			block:        *memory,
			rowThreshold: rowThreshold, rowThresholdAll: rowAll,
			incidenceThreshold: incidenceThreshold, incidenceAll: incidenceAll,
		})
	}
	for _, sampled := range samplePlan.Blocks {
		selected = append(selected, analyzeSelectedRange{
			block:              persisted[sampled.LogicalOrdinal],
			rowThreshold:       sampled.RowThreshold,
			rowThresholdAll:    sampled.RowThresholdAll,
			incidenceThreshold: sampled.IncidenceThreshold,
			incidenceAll:       sampled.IncidenceAll,
		})
	}
	return selected, populationBlocks, samplePlan.Q, samplePlan.QBlocks, nil
}

// Only disjoint persisted ranges run concurrently; the coordinator owns
// the memory range and merges partial columns only after all readers finish.
// A worker that cannot allocate a batch stops at that block. The coordinator
// then reads the blocks that are left, one at a time.
func (tbl *txnTable) scanAnalyzeColumnParallel(ctx context.Context, proc *process.Process, data engine.RelData, selected []analyzeSelectedRange, states []analyzeColumnState, seed [32]byte, n int, decisions []analyzeRowDecisions, held *process.ExecutionTransientMemoryReservation) (uint64, uint64, error) {
	var rows, bytes uint64
	var err error
	first := 0
	if selected[0].block.IsMemBlk() {
		rows, bytes, _, err = tbl.scanAnalyzeColumnGroup(ctx, proc, data.DataSlice(0, 1), selected[:1], states, seed, nil, nil, false)
		if err != nil {
			return 0, 0, err
		}
		first++
	}
	type part struct {
		s           []analyzeColumnState
		rows, bytes uint64
		next, hi    int // blocks not read yet
	}
	// Dates and strings can be scanned by one worker without a reservation, so
	// they survive a failed allocation, and start every block with an empty batch
	// to stay within their reservation. Integers and DECIMAL64 return the error.
	optional := !analyzeNeedsReservation(states[0].typ)
	parts := make([]part, n)
	var builds sync.Mutex
	g, child := errgroup.WithContext(ctx)
	for i := range parts {
		lo := first + (len(selected)-first)*i/n
		hi := first + (len(selected)-first)*(i+1)/n
		if lo == hi {
			continue
		}
		p := &parts[i]
		typ := states[0].typ
		p.s = []analyzeColumnState{{name: states[0].name, seqnum: states[0].seqnum, typ: typ, ndv: analyzestats.NewNDVAccumulator(defaultAnalyzeDistinctValues), zoneMap: index.NewZM(typ.Oid, typ.Scale)}}
		if d := states[0].distribution; d != nil {
			p.s[0].distribution = d.NewPart()
		}
		if states[0].domain != nil {
			p.s[0].domain = analyzestats.NewIntegerDomain(typ.Oid)
		}
		shard := data.DataSlice(lo, hi)
		memo := analyzeDecisionShard(decisions, lo, hi)
		g.Go(func() error {
			var e error
			var done int
			p.rows, p.bytes, done, e = tbl.scanAnalyzeColumnGroup(child, proc, shard, selected[lo:hi], p.s, seed, memo, &builds, optional)
			p.next, p.hi = lo+done, hi
			if optional && done >= 0 && moerr.IsMoErrCode(e, moerr.ErrMPoolCapacity) {
				return nil
			}
			return e
		})
	}
	if err := g.Wait(); err != nil {
		return 0, 0, err
	}
	for i, p := range parts {
		if p.s == nil {
			continue
		}
		s := p.s[0]
		if err := states[0].ndv.Merge(s.ndv); err != nil {
			return 0, 0, err
		}
		if d := states[0].distribution; d != nil {
			if err := d.Merge(s.distribution); err != nil {
				return 0, 0, err
			}
		}
		if states[0].domain != nil {
			states[0].domain.Merge(s.domain)
		}
		rows += p.rows
		bytes += p.bytes
		states[0].sampleNulls += s.sampleNulls
		states[0].sampleBytes += s.sampleBytes
		index.MergeZM(states[0].zoneMap, s.zoneMap)
		parts[i].s = nil
	}
	for _, p := range parts {
		if p.next == p.hi {
			continue
		}
		held.Release() // one worker scans the rest without a reservation
		logutil.Warn("manual-analyze-parallel-scan-out-of-memory",
			zap.String("table", tbl.tableName),
			zap.String("column", states[0].name),
			zap.Int("workers", n),
			zap.Int("blocks-left", p.hi-p.next))
		r, b, _, err := tbl.scanAnalyzeColumnGroup(ctx, proc, data.DataSlice(p.next, p.hi), selected[p.next:p.hi], states, seed, analyzeDecisionShard(decisions, p.next, p.hi), nil, true)
		if err != nil {
			return 0, 0, err
		}
		rows += r
		bytes += b
	}
	return rows, bytes, nil
}

// scanAnalyzeColumnGroup adds the selected blocks to states. A stored block
// arrives in one batch, so an error on its first read leaves nothing of it in
// states: done is then the number of blocks that are completely counted, and
// the caller may continue from there. After any other error done is -1 and the
// states are unusable.
//
// A buffer that is reused for a larger block becomes larger than needed, and
// its old and new storage are live at the same time. With freeBlocks a batch
// is freed before the next block, so the memory never depends on earlier ones.
func (tbl *txnTable) scanAnalyzeColumnGroup(
	ctx context.Context,
	proc *process.Process,
	selectedData engine.RelData,
	selected []analyzeSelectedRange,
	states []analyzeColumnState,
	seed [32]byte,
	decisions []analyzeRowDecisions,
	builds *sync.Mutex,
	freeBlocks bool,
) (retainedRows, readBytes uint64, done int, err error) {
	hasDistribution := false
	updateZM := make([]func([]byte), len(states))
	attrs := make([]string, 0, len(states)+1)
	attrTypes := make([]types.Type, 0, len(states)+1)
	for i := range states {
		hasDistribution = hasDistribution || states[i].distribution != nil
		updateZM[i] = index.ZMUpdater(states[i].zoneMap)
		attrs = append(attrs, states[i].name)
		attrTypes = append(attrTypes, states[i].typ)
	}
	attrs = append(attrs, catalog.Row_ID)
	attrTypes = append(attrTypes, objectio.RowidType)

	data := batch.NewWithTypes(attrTypes, proc.Mp())
	defer data.Clean(proc.Mp())
	fs := tbl.getTxn().engine.fs
	var prefetch fileservice.PrefetchScan
	defer prefetch.End()
	policy := fileservice.GetFileServicePolicy(ctx)
	prefetcher, canPrefetch := fs.(fileservice.ObjectPrefetcher)
	canPrefetch = canPrefetch && policy.Any(fileservice.ExactRead) && policy.SkipsFullFilePreloads() && !policy.Any(fileservice.SkipDiskCache)
	// Test a worker's read errors after it owns a real reader.
	failBlock, failure := -1, error(nil)
	if builds != nil {
		failBlock, failure = analyzeInjectedFailure(tbl.tableName, len(selected))
	}
	for rangeIndex := range selected {
		if canPrefetch && rangeIndex%readutil.BatchPrefetchSize == 0 {
			prefetchAnalyzeBlocks(ctx, fs, prefetcher, &prefetch, selected[rangeIndex:min(rangeIndex+readutil.BatchPrefetchSize, len(selected))], states)
		}
		descriptor := &selected[rangeIndex]
		var cache *analyzeRowDecisions
		if rangeIndex < len(decisions) && !descriptor.block.IsMemBlk() {
			cache = &decisions[rangeIndex]
		}
		incidence := analyzestats.RetainIncidenceBlock(
			seed,
			descriptor.block.BlockID[:],
			descriptor.incidenceThreshold,
			descriptor.incidenceAll,
		)
		if err := ctx.Err(); err != nil {
			return 0, 0, -1, err
		}
		if builds != nil {
			builds.Lock()
		}
		readers, buildErr := tbl.BuildReaders(
			ctx,
			proc,
			nil,
			selectedData.DataSlice(rangeIndex, rangeIndex+1),
			1,
			0,
			false,
			engine.Policy_CheckAll,
			engine.FilterHint{},
		)
		if builds != nil {
			builds.Unlock()
		}
		if buildErr != nil {
			return retainedRows, readBytes, rangeIndex, buildErr
		}
		if len(readers) != 1 {
			for _, opened := range readers {
				_ = opened.Close()
			}
			return 0, 0, -1, moerr.NewInternalErrorNoCtxf(
				"ANALYZE expected one reader, got %d", len(readers))
		}
		reader := readers[0]
		if freeBlocks {
			data.FreeColumns(proc.Mp())
		}
		for first := true; ; first = false {
			data.CleanOnlyData()
			end, readErr := reader.Read(ctx, attrs, nil, proc.Mp(), data)
			if rangeIndex == failBlock && readErr == nil {
				readErr = failure
			}
			if readErr != nil {
				_ = reader.Close()
				if first {
					return retainedRows, readBytes, rangeIndex, readErr
				}
				return 0, 0, -1, readErr
			}
			if first && incidence {
				for i := range states {
					if beginErr := states[i].ndv.BeginIncidenceBlock(); beginErr != nil {
						_ = reader.Close()
						return 0, 0, -1, beginErr
					}
				}
			}
			if end {
				break
			}
			if data.Size() > 0 {
				if math.MaxUint64-readBytes < uint64(data.Size()) {
					_ = reader.Close()
					return 0, 0, -1, moerr.NewInternalErrorNoCtx("ANALYZE sample byte counter overflow")
				}
				readBytes += uint64(data.Size())
			}
			rowIDs := data.Vecs[len(states)]
			for row := 0; row < data.RowCount(); row++ {
				identity := rowIDs.GetRawBytesAt(row)
				retainRow := descriptor.retainRow(&seed, identity, cache)
				if retainRow {
					retainedRows++
				}
				var distributionPriority [16]byte
				if retainRow && hasDistribution {
					distributionPriority = analyzestats.ByteRangePriority(seed, types.Rowid(identity))
				}

				for columnIndex := range states {
					valueVector := data.Vecs[columnIndex]
					isNull := valueVector.IsNull(uint64(row))
					var raw []byte
					if !isNull {
						raw = valueVector.GetRawBytesAt(row)
					}
					// The key set covers all visible rows, including those
					// excluded by ordinary row sampling.
					if domain := states[columnIndex].domain; domain != nil {
						domain.Observe(raw, isNull)
					}
					if retainRow && states[columnIndex].distribution != nil {
						if sampleErr := states[columnIndex].distribution.Observe(distributionPriority, identity, raw, isNull); sampleErr != nil {
							_ = reader.Close()
							return 0, 0, -1, sampleErr
						}
					}
					if retainRow {
						// StatsInfo.SizeMap is consumed as the uncompressed
						// vector footprint: every row owns one fixed-width slot,
						// and non-inline varlen payloads occupy the vector area.
						originWidth := analyzeValueWidth(states[columnIndex].typ, raw, isNull)
						if math.MaxUint64-states[columnIndex].sampleBytes < originWidth {
							_ = reader.Close()
							return 0, 0, -1, moerr.NewInternalErrorNoCtx("ANALYZE logical byte counter overflow")
						}
						states[columnIndex].sampleBytes += originWidth
					}
					if isNull {
						if retainRow {
							states[columnIndex].sampleNulls++
						}
						continue
					}
					canonical, reusable := keycodec.CanonicalBytesAt(
						valueVector, row, states[columnIndex].canonical[:0])
					states[columnIndex].canonical = reusable
					valueHash := analyzestats.HashTypedValue(
						uint32(states[columnIndex].typ.Oid),
						states[columnIndex].typ.Width,
						states[columnIndex].typ.Scale,
						canonical,
					)
					if incidence {
						if observeErr := states[columnIndex].ndv.ObserveIncidenceValue(valueHash); observeErr != nil &&
							!errors.Is(observeErr, analyzestats.ErrAccumulatorLimit) {
							_ = reader.Close()
							return 0, 0, -1, observeErr
						}
					}
					if retainRow || (descriptor.block.IsMemBlk() && states[columnIndex].typ.Oid.IsInteger()) {
						updateZM[columnIndex](raw)
					}
					if retainRow {
						if observeErr := states[columnIndex].ndv.ObserveSampleValue(valueHash); observeErr != nil &&
							!errors.Is(observeErr, analyzestats.ErrAccumulatorLimit) {
							_ = reader.Close()
							return 0, 0, -1, observeErr
						}
					}
				}
			}
		}
		if closeErr := reader.Close(); closeErr != nil {
			return 0, 0, -1, closeErr
		}
		if incidence {
			for i := range states {
				if endErr := states[i].ndv.EndIncidenceBlock(); endErr != nil &&
					!errors.Is(endErr, analyzestats.ErrAccumulatorLimit) {
					return 0, 0, -1, endErr
				}
			}
		}
	}
	return retainedRows, readBytes, len(selected), nil
}

// analyzeInjectedFailure returns the block at which a test wants a worker to
// fail: 0 is a read error at its first block; 1, 2 and 3 are a failed
// allocation at its first, middle and last block.
func analyzeInjectedFailure(table string, blocks int) (int, error) {
	kind, target, on := fault.TriggerFault("analyze_parallel_read_error")
	if !on || target != table {
		return -1, nil
	}
	if kind == 0 {
		return 0, moerr.NewInternalErrorNoCtx("injected parallel ANALYZE reader failure")
	}
	return []int{0, blocks / 2, blocks - 1}[(kind-1)%3], moerr.NewMPoolCapacityNoCtxf("injected parallel ANALYZE allocation failure")
}

func analyzeValueWidth(typ types.Type, raw []byte, isNull bool) uint64 {
	width := uint64(typ.TypeSize())
	if !isNull && typ.IsVarlen() && len(raw) > types.VarlenaInlineSize {
		width += uint64(len(raw))
	}
	return width
}

// Distribute the budget across the entire selected schema before splitting it
// into column passes. A sample of the blocks is kept too, marked as such: it is
// not a uniform sample of the rows.
func analyzeByteRangeSlots(columns []*plan.ColDef, blocks analyzestats.Fraction) int {
	if blocks.Denominator == 0 {
		return 0
	}
	eligible := 0
	for _, col := range columns {
		if !col.Typ.PadSpace && analyzestats.SupportsByteRange(types.NewWithCharset(types.T(col.Typ.Id), col.Typ.Width, col.Typ.Scale, uint8(col.Typ.Charset))) {
			eligible++
		}
	}
	return analyzestats.ByteRangeSampleCapacity(eligible)
}

func finalizeAnalyzeColumns(
	stats *pbstats.StatsInfo,
	states []analyzeColumnState,
	populationRows uint64,
	sampleRows uint64,
	blockSample analyzestats.Fraction,
	fullCoverage bool,
) error {
	if populationRows > 0 && sampleRows == 0 {
		return moerr.NewInternalErrorNoCtx("ANALYZE retained no visible sample rows")
	}
	for i := range states {
		state := &states[i]
		if incidenceErr := state.ndv.IncidenceStateError(); incidenceErr != nil {
			return incidenceErr
		}
		nullCount := scaleSampleRatio(state.sampleNulls, sampleRows, populationRows)
		populationNonNull := populationRows - min(nullCount, populationRows)
		estimate, err := state.ndv.Estimate(float64(populationNonNull), blockSample)
		if err != nil {
			return err
		}
		logutil.Info("manual-analyze-column-stats",
			zap.String("column", state.name),
			zap.Float64("ndv", estimate.Point),
			zap.Float64("observed-ndv", estimate.ObservedLower),
			zap.Float64("duj1", estimate.Duj1),
			zap.Bool("has-duj1", estimate.HasDuj1),
			zap.Float64("collapsed-duj1", estimate.CollapsedDuj1),
			zap.Bool("has-collapsed-duj1", estimate.HasCollapsedDuj1),
			zap.Uint64("sample-rows", sampleRows),
			zap.Uint64("population-rows", populationRows))
		stats.NdvMap[state.name] = estimate.Point
		stats.NullCntMap[state.name] = nullCount
		stats.SizeMap[state.name] = scaleSampleRatio(state.sampleBytes, sampleRows, populationRows)
		stats.DataTypeMap[state.name] = uint64(state.typ.Oid)
		if d := state.distribution.Distribution(populationRows); d != nil {
			d.TypeId = uint32(state.typ.Oid)
			d.Charset = state.column.Typ.Charset
			d.CollationVersion = state.column.Typ.CollationVersion
			d.ColumnSeqnum = uint32(state.column.Seqnum)
			d.TableVersion = state.tableVersion
			d.BlockSample = blockSample.Numerator != blockSample.Denominator
			if stats.ByteRangeMap == nil {
				stats.ByteRangeMap = make(map[string]*pbstats.ByteRangeDistribution)
			}
			stats.ByteRangeMap[state.name] = d
		}
		if fullCoverage && state.zoneMap != nil && state.zoneMap.IsInited() {
			minValue, minOK := tryGetMinMaxValueByFloat64(state.typ, state.zoneMap.GetMinBuf())
			maxValue, maxOK := tryGetMinMaxValueByFloat64(state.typ, state.zoneMap.GetMaxBuf())
			if minOK && maxOK {
				stats.MinValMap[state.name] = minValue
				stats.MaxValMap[state.name] = maxValue
			}
		}
	}
	return nil
}

func scaleSampleRatio(sampleValue, sampleRows, populationRows uint64) uint64 {
	if sampleValue == 0 || sampleRows == 0 || populationRows == 0 {
		return 0
	}
	value := float64(sampleValue) / float64(sampleRows) * float64(populationRows)
	if value >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(math.Round(value))
}
