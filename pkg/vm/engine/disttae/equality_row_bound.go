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

package disttae

import (
	"context"
	"slices"
	"sort"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	equalityBoundObjects  = 128
	equalityBoundBlocks   = 512
	equalityDomainObjects = 32 // caps data/tombstone range comparisons
)

// BoundEqualityRows counts physical rows and those potentially matching in
// one already subscribed snapshot, or a tighter primary-key domain. Zero totals
// mean the observation was unavailable.
func (e *Engine) BoundEqualityRows(
	ctx context.Context, op client.TxnOperator, proc *process.Process, table *plan.TableDef, column *plan.ColDef, filter *plan.Expr, probeLimit uint64,
) (candidates, total uint64) {
	if context.Cause(ctx) != nil || op == nil || proc == nil || table.DbId == 0 || table.TblId == 0 ||
		column.Primary || column.Seqnum >= objectio.SEQNUM_UPPER || op.IsSnapOp() {
		return 0, 0
	}
	snapshot := op.SnapshotTS()
	txn, ok := op.GetWorkspace().(*Transaction)
	if !ok || txn.engine != e || !txn.ReadOnly() || txn.haveDDL.Load() || snapshot.IsEmpty() {
		return 0, 0
	}
	push := e.PushClient()
	if push == nil || push.subscriber == nil {
		return 0, 0
	}
	generation := push.replayVersion.Load()
	state, sub, ok := push.pointSamplePartition(table.DbId, table.TblId, snapshot)
	if !ok || generation == 0 {
		return 0, 0
	}
	dataObjects := state.ApproxDataObjectsNum()
	if dataObjects > equalityBoundObjects {
		return 0, 0
	}
	matcher, ok := equalityBlockMatcher(proc, table, column, filter)
	if !ok {
		return 0, 0
	}
	ts := types.TimestampToTS(snapshot)
	iter, err := state.NewObjectsIter(ts, false, false)
	if err != nil {
		return 0, 0
	}
	defer iter.Close()

	// This count includes old versions and can overcount persisted rows.
	memoryRows := uint64(state.ApproxInMemRows())
	bound := memoryRows
	snapshotRows := bound
	objects, blocks := 0, 0
	tombstones := state.ApproxTombstoneObjectsNum()
	memDeletes := uint64(state.ApproxInMemTombstones())
	value, integer := int32EqualityValue(column, filter)
	// Without deletes, block nonmatches can be charged directly. With
	// historical versions they must first survive the live-key discounts.
	direct := integer && tombstones == 0 && memDeletes == 0
	useDomain := integer && canBoundLiveKeys(table, dataObjects, tombstones)
	domain := equalityDomain{value: value}
	var cold objectio.ObjectStats
	var excluded uint64
	match := matcher
	if direct || useDomain {
		// Only look inside candidate blocks. Whole-block exclusions are
		// already counted by MatchingBlockRows.
		match = func(i int, block objectio.BlockObject) (bool, bool, error) {
			stop, mayMatch, err := matcher(i, block)
			if mayMatch && err == nil {
				meta := objectio.GetColumnMeta(uint16(column.Seqnum), block)
				excluded += domain.nonMatches(meta, block.GetRows())
			}
			return stop, mayMatch, err
		}
	}
	observe := func(ctx context.Context, fs fileservice.FileService, stats *objectio.ObjectStats) (uint64, uint64, bool) {
		excluded = 0
		candidate, ok := objectio.MatchingBlockRows(
			ctx, fs, stats.ObjectLocation(), uint16(column.Seqnum), types.T(column.Typ.Id), int(stats.BlkCnt()), stats.Rows(), match,
		)
		if !ok {
			return uint64(stats.Rows()), 0, false
		}
		if direct {
			return candidate - excluded, 0, true
		}
		return candidate, uint64(stats.Rows()) - candidate + excluded, true
	}
	for iter.Next() {
		objects++
		if objects > equalityBoundObjects || context.Cause(ctx) != nil {
			return 0, 0
		}
		obj := iter.Entry()
		if !obj.Visible(ts) {
			continue
		}
		rows := uint64(obj.Rows())
		if rows == 0 {
			return 0, 0
		}
		snapshotRows += rows
		var known uint64
		count := int(obj.BlkCnt())
		if !obj.GetAppendable() && count <= equalityBoundBlocks-blocks {
			blocks += count
			var observed bool
			rows, known, observed = observe(ctx, nil, &obj.ObjectStats)
			if !observed && useDomain && probeLimit > 0 && obj.Rows() > cold.Rows() {
				cold = obj.ObjectStats
			}
		}
		bound += rows
		if useDomain && !domain.add(obj, known) {
			useDomain = false
			match = matcher
		}
	}
	if useDomain && bound > 0 {
		if domain.prepareDiscounts(bound, memoryRows, memDeletes) &&
			state.VisitVisibleTombstoneObjects(ctx, ts, domain.discount) == nil {
			matches, width := domain.estimate(memoryRows, memDeletes)
			if cold.Rows() > 0 && e.fs != nil && ctx.Err() == nil {
				limit := min(probeLimit, uint64(float64(width)*plan2.InFilterSelectivityLimit))
				if target := domain.probeTarget(&cold, matches, limit); target != nil {
					probeCtx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
					_, known, _ := observe(probeCtx, e.fs, &cold)
					cancel()
					target.rows += int64(known)
					matches, width = domain.estimate(memoryRows, memDeletes)
				}
			}
			// Costing charges at least one row, even for a zero bound.
			if matches < width && matches <= bound &&
				float64(max(matches, 1))*float64(snapshotRows) < float64(bound)*float64(width) {
				bound, snapshotRows = matches, width
			}
		}
	}
	latest, latestSub, valid := push.pointSamplePartition(table.DbId, table.TblId, snapshot)
	if !valid || latest != state || latestSub != sub || generation != push.replayVersion.Load() ||
		!op.SnapshotTS().Equal(snapshot) || op.GetWorkspace() != txn || !txn.ReadOnly() || txn.haveDDL.Load() || context.Cause(ctx) != nil {
		return 0, 0
	}
	return bound, snapshotRows
}

func equalityBlockMatcher(proc *process.Process, table *plan.TableDef, column *plan.ColDef, filter *plan.Expr) (func(int, objectio.BlockObject) (bool, bool, error), bool) {
	pos, exists := table.Name2ColIndex[column.Name]
	if !exists || pos < 0 || int(pos) >= len(table.Cols) || table.Cols[pos] != column {
		return nil, false
	}
	expr := plan2.DeepCopyExpr(filter)
	var executors []colexec.ExpressionExecutor
	defer func() {
		for _, executor := range executors {
			executor.Free()
		}
	}()
	if _, err := plan2.ReplaceFoldExpr(proc, expr, &executors); err != nil {
		return nil, false
	}
	if err := plan2.EvalFoldExpr(proc, expr, &executors); err != nil {
		return nil, false
	}
	_, _, _, match, _, ok, _ := readutil.CompileFilterExpr(expr, table, nil)
	if !ok || match == nil {
		return nil, false
	}
	return func(i int, b objectio.BlockObject) (bool, bool, error) {
		return match(i, b, nil)
	}, true
}

// A unique integer key interval can hold at most one live row per key.
// Count guaranteed nonmatches occupying that space, even when historical
// versions make every physical block look like a candidate. Costing only.
type equalityDomain struct {
	value   int64
	lo, hi  int64
	objects [equalityDomainObjects]domainNonMatches
	n       int
}

type domainNonMatches struct {
	id   types.Objectid
	rows int64 // proven nonmatches minus possible deletes, including on cold objects
}

func int32EqualityValue(column *plan.ColDef, filter *plan.Expr) (int64, bool) {
	if types.T(column.Typ.Id) != types.T_int32 {
		return 0, false
	}
	for _, a := range filter.GetF().GetArgs() {
		if lit := a.GetLit(); lit != nil && !lit.Isnull {
			if v, ok := lit.Value.(*plan.Literal_I32Val); ok {
				return int64(v.I32Val), true
			}
		}
	}
	return 0, false
}

func canBoundLiveKeys(table *plan.TableDef, data, tombstones int) bool {
	if data < 1 || data > equalityDomainObjects || tombstones < 1 || tombstones > equalityDomainObjects ||
		table.Pkey == nil || table.ClusterBy != nil || len(table.Pkey.Names) != 1 {
		return false
	}
	pos, ok := table.Name2ColIndex[table.Pkey.PkeyColName]
	return ok && pos >= 0 && int(pos) < len(table.Cols) && table.Cols[pos] != nil && types.T(table.Cols[pos].Typ.Id) == types.T_int32
}

// Each match above the minimum consumes at least (value-min) of the
// block sum above its floor. The symmetric bound applies below the max.
// INT sums over a block fit in int64. Absent sums give no evidence.
func (d *equalityDomain) nonMatches(meta objectio.ColumnMeta, rows uint32) uint64 {
	zm := meta.ZoneMap()
	if !zm.IsInited() || zm.GetType() != types.T_int32 || meta.NullCnt() >= rows {
		return 0
	}
	lo, hi := int64(types.DecodeInt32(zm.GetMinBuf())), int64(types.DecodeInt32(zm.GetMaxBuf()))
	n, sum := int64(rows-meta.NullCnt()), types.DecodeInt64(zm.GetSumBuf())
	if lo >= hi || sum == 0 || sum < n*lo || sum > n*hi {
		return 0
	}
	matches := n
	if d.value > lo {
		matches = min(matches, (sum-n*lo)/(d.value-lo))
	}
	if d.value < hi {
		matches = min(matches, (n*hi-sum)/(hi-d.value))
	}
	return uint64(int64(rows) - matches)
}

func (d *equalityDomain) add(obj objectio.ObjectEntry, known uint64) bool {
	zm := obj.SortKeyZoneMap()
	if d.n == len(d.objects) || obj.GetAppendable() || known > uint64(obj.Rows()) ||
		!zm.IsInited() || zm.GetType() != types.T_int32 {
		return false
	}
	lo, hi := int64(types.DecodeInt32(zm.GetMinBuf())), int64(types.DecodeInt32(zm.GetMaxBuf()))
	if lo > hi {
		return false
	}
	if d.n == 0 {
		d.lo, d.hi = lo, hi
	}
	d.lo, d.hi = min(d.lo, lo), max(d.hi, hi)
	d.objects[d.n] = domainNonMatches{*obj.ObjectName().ObjectId(), int64(known)}
	d.n++
	return true
}

func (d *equalityDomain) keySpan() uint64 {
	return uint64(d.hi - d.lo + 1)
}

func (d *equalityDomain) knownRows() uint64 {
	var known uint64
	for _, obj := range d.objects[:d.n] {
		known += uint64(max(0, obj.rows))
	}
	return known
}

// Even before discounting persisted deletes, a cold cache or a wide key
// interval can leave too little evidence to beat the physical bound.
func (d *equalityDomain) prepareDiscounts(bound, memRows, memDeletes uint64) bool {
	known := d.knownRows()
	if known <= memDeletes || d.keySpan()+memRows > bound+(known-memDeletes) {
		return false
	}
	// Object names are byte-ordered. Row IDs compare file numbers numerically.
	slices.SortFunc(d.objects[:d.n], func(a, b domainNonMatches) int { return a.id.Compare(&b.id) })
	return true
}

// Debit every possible target for the entire tombstone count. Overlap,
// duplicates and invisible deletes can only weaken the observation.
func (d *equalityDomain) discount(t objectio.ObjectEntry) {
	lo, hi, ok := tombstoneObjectBlockRange(&t.ObjectStats)
	if !ok || t.Rows() == 0 || lo.GT(&hi) {
		d.n = 0
		return
	}
	first, last := lo.Object(), hi.Object()
	start := sort.Search(d.n, func(i int) bool { return d.objects[i].id.GE(first) })
	for i := start; i < d.n && d.objects[i].id.LE(last); i++ {
		o := &d.objects[i]
		o.rows -= int64(t.Rows())
	}
}

func (d *equalityDomain) estimate(memRows, memDeletes uint64) (uint64, uint64) {
	known := d.knownRows()
	// Unflushed rows can introduce keys outside the persisted interval.
	// Include every entry as a potential match, even superseded versions.
	width := d.keySpan()
	if known <= memDeletes || known-memDeletes > width {
		return 0, 0
	}
	width += memRows
	return width - (known - memDeletes), width
}

// A single metadata read is worthwhile only if this object's surviving
// rows could move the estimate across the index admission threshold.
func (d *equalityDomain) probeTarget(cold *objectio.ObjectStats, matches, limit uint64) *domainNonMatches {
	const maxMetaBytes = 64 << 10
	if limit == 0 || matches < limit {
		return nil
	}
	ext := cold.Extent()
	if ext.OriginSize() == 0 || ext.OriginSize() > maxMetaBytes || ext.Length() == 0 || ext.Length() > maxMetaBytes {
		return nil
	}
	id := cold.ObjectName().ObjectId()
	for i := range d.objects[:d.n] {
		o := &d.objects[i]
		if o.id == *id && int64(cold.Rows())+o.rows > int64(matches-limit) {
			return o
		}
	}
	return nil
}
