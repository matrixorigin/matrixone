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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	equalityBoundObjects = 128
	equalityBoundBlocks  = 512
)

// BoundEqualityRows counts physical rows and those potentially matching in
// one already subscribed snapshot, or a tighter primary-key domain. Zero totals
// mean the observation was unavailable.
func (e *Engine) BoundEqualityRows(
	ctx context.Context, op client.TxnOperator, proc *process.Process, table *plan.TableDef, column *plan.ColDef, filter *plan.Expr,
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
	if !ok || generation == 0 || state.ApproxDataObjectsNum() > equalityBoundObjects {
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
	domain, useDomain := newEqualityDomain(table, column, filter, state.ApproxDataObjectsNum(), state.ApproxTombstoneObjectsNum())
	var excluded uint64
	if useDomain {
		baseMatch := matcher
		matcher = func(i int, block objectio.BlockObject) (bool, bool, error) {
			stop, mayMatch, err := baseMatch(i, block)
			if mayMatch && err == nil {
				meta := objectio.GetColumnMeta(uint16(column.Seqnum), block)
				excluded += domain.nonMatches(meta, block.GetRows())
			}
			return stop, mayMatch, err
		}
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
		excluded = 0
		var known uint64
		count := int(obj.BlkCnt())
		if !obj.GetAppendable() && count <= equalityBoundBlocks-blocks {
			blocks += count
			if candidate, observed := objectio.CachedMatchingBlockRows(
				ctx, obj.Location(), uint16(column.Seqnum), types.T(column.Typ.Id), count, obj.Rows(), matcher,
			); observed {
				rows = candidate
				known = uint64(obj.Rows()) - candidate + excluded
			}
		}
		bound += rows
		if useDomain {
			useDomain = domain.add(obj, known)
		}
	}
	if useDomain && bound > 0 {
		err := state.VisitVisibleTombstoneObjects(ctx, ts, domain.discount)
		if err == nil {
			if matches, width := domain.estimate(memoryRows, uint64(state.ApproxInMemTombstones())); matches < width && matches <= bound &&
				float64(matches)*float64(snapshotRows) < float64(bound)*float64(width) {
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
	objects []domainNonMatches
}

type domainNonMatches struct {
	id   types.Objectid
	rows uint64
}

func newEqualityDomain(table *plan.TableDef, column *plan.ColDef, filter *plan.Expr, data, tombstones int) (equalityDomain, bool) {
	const limit = 32 // bound the object/tombstone range comparisons
	var empty equalityDomain
	if data < 1 || data > limit || tombstones < 1 || tombstones > limit || table.Pkey == nil ||
		table.ClusterBy != nil || len(table.Pkey.Names) != 1 || types.T(column.Typ.Id) != types.T_int32 {
		return empty, false
	}
	pos, ok := table.Name2ColIndex[table.Pkey.PkeyColName]
	if !ok || pos < 0 || int(pos) >= len(table.Cols) || table.Cols[pos] == nil || types.T(table.Cols[pos].Typ.Id) != types.T_int32 {
		return empty, false
	}
	for _, a := range filter.GetF().GetArgs() {
		if lit := a.GetLit(); lit != nil && !lit.Isnull {
			if v, ok := lit.Value.(*plan.Literal_I32Val); ok {
				return equalityDomain{value: int64(v.I32Val), objects: make([]domainNonMatches, 0, data)}, true
			}
		}
	}
	return empty, false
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
	if obj.GetAppendable() || !zm.IsInited() || zm.GetType() != types.T_int32 || known > uint64(obj.Rows()) {
		return false
	}
	lo, hi := int64(types.DecodeInt32(zm.GetMinBuf())), int64(types.DecodeInt32(zm.GetMaxBuf()))
	if lo > hi {
		return false
	}
	if len(d.objects) == 0 {
		d.lo, d.hi = lo, hi
	}
	d.lo, d.hi = min(d.lo, lo), max(d.hi, hi)
	d.objects = append(d.objects, domainNonMatches{*obj.ObjectName().ObjectId(), known})
	return true
}

// Debit every possible target for the entire tombstone count. Overlap,
// duplicates and invisible deletes can only weaken the observation.
func (d *equalityDomain) discount(t objectio.ObjectEntry) {
	lo, hi, ok := tombstoneObjectBlockRange(&t.ObjectStats)
	for i := range d.objects {
		o := &d.objects[i]
		if !ok || t.Rows() == 0 || lo.GT(&hi) {
			o.rows = 0
			continue
		}
		if lo.Object().LE(&o.id) && hi.Object().GE(&o.id) {
			o.rows -= min(o.rows, uint64(t.Rows()))
		}
	}
}

func (d *equalityDomain) estimate(memRows, memDeletes uint64) (uint64, uint64) {
	var known uint64
	for _, obj := range d.objects {
		known += obj.rows
	}
	// Unflushed rows can introduce keys outside the persisted interval.
	// Include every entry as a potential match, even superseded versions.
	width := uint64(d.hi - d.lo + 1)
	if known <= memDeletes || known-memDeletes > width {
		return 0, 0
	}
	width += memRows
	return width - (known - memDeletes), width
}
