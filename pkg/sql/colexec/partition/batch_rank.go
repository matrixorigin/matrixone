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

package partition

import (
	"bytes"
	"errors"

	"os"
	"slices"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partitionhash"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// BatchRankSpec is immutable after compiling the worker scopes. MaxBytes is an
// per-lane share of one upper bound, not a grant or preallocation.
type BatchRankSpec struct {
	GroupCol, OrderCol int
	ComparisonCharCast bool
	MaxBytes           int
}

// Holds the previously published view until the consumer returns. No witnesses persist across calls.
type batchRankState struct {
	// Batches with no eliminations pay for a sort but save no downstream
	// work. Retry at widening intervals; reset immediately on a useful sort.
	delay, skip uint8
	limit       int
	idx         []int64
	out, view   *batch.Batch
	pool        *mpool.MPool
	live        atomic.Int64
	meta        *process.ExecutionTransientMemoryReservation
}

// A conservative allowance for vector/view headers and their validity metadata,
// above the separately charged physical backing. Bound columns before multiplying.
func batchRankColumnAllowance(n int) int { return os.Getpagesize() + n }

func (e *batchRankState) acquire(proc *process.Process, n, columns int) (bool, error) {
	gen, err := proc.GetExecutionResourceBudget()
	if err != nil {
		return false, err
	}
	if gen == nil {
		return false, nil
	}
	// Prior shape checks bounded the number of columns and max indexes.
	// Account only this batch's headers and max view bitmaps, not the whole
	// permitted quota. On original-batch passthrough these charges must be zero.
	e.meta, err = gen.ReserveTransientMemory(uint64(columns * batchRankColumnAllowance(n)))
	if err != nil {
		if errors.Is(err, process.ErrExecutionResourceAdmission) {
			return false, nil
		}
		return false, err
	}
	physical := func(size uint64) (func(), error) {
		if err := gen.AcquireAllocationCapacity(size); err != nil {
			return nil, err
		}
		return func() { gen.ReleaseAllocationCapacity(size) }, nil
	}
	// The allocator bills rounded physical capacity, not only requested length.
	idx, err := mpool.MakeSliceAdmitted[int64](n, proc.Mp(), func(size uint64) (func(), error) {
		if size > uint64(e.limit/4) {
			return nil, mpool.ErrAllocationAccountCapacity
		}
		return physical(size)
	})
	if err != nil {
		e.meta.Release()
		e.meta = nil
		if errors.Is(err, mpool.ErrAllocationAccountCapacity) || mpool.IsMPoolCapacityFailure(err) {
			return false, nil
		}
		return false, err
	}
	e.idx = idx
	// Existing hard physical-byte admittance, including overlap during growth.
	e.pool, err = proc.Mp().WithAdmission(func(n uint64) (func(), error) {
		if n > uint64(e.limit/2) {
			return nil, mpool.ErrAllocationAccountCapacity
		}
		now := e.live.Add(int64(n))
		if now > int64(e.limit/2) {
			e.live.Add(-int64(n))
			return nil, mpool.ErrAllocationAccountCapacity
		}
		release, err := physical(n)
		if err != nil {
			e.live.Add(-int64(n))
			return nil, err
		}
		return func() { release(); e.live.Add(-int64(n)) }, nil
	})
	return err == nil, err
}

func (e *batchRankState) release(proc *process.Process) {
	if e.view != nil {
		e.view.FreeWindow()
		e.view = nil
	}
	if e.out != nil {
		e.out.Clean(e.pool)
		e.out = nil
	}
	mpool.FreeSlice(proc.Mp(), e.idx)
	e.idx = nil
	if e.meta != nil {
		e.meta.Release()
		e.meta = nil
	}
	e.pool = nil
}

func (e *batchRankState) call(proc *process.Process, p *Partition) (result vm.CallResult, callErr error) {
	// The previous result has been consumed. Return its backing *before* the
	// child tries to acquire capacity for this input. Never reserve across a
	// no-benefit batch, cancellation or EOF.
	e.release(proc)
	defer func() {
		if callErr != nil || e.view == nil || result.Batch != e.view {
			e.release(proc)
		} else {
			mpool.FreeSlice(proc.Mp(), e.idx)
			e.idx = nil
		}
	}()
	if err, c := vm.CancelCheck(proc); c {
		return vm.CancelResult, err
	}
	r, err := vm.ChildrenCall(p.GetChildren(0), proc, p.OpAnalyzer)
	if err != nil || r.Status != vm.ExecNext || r.Batch == nil || r.Batch.IsEmpty() {
		return r, err
	}
	b := r.Batch
	n := b.RowCount()
	k := p.Limit.GetLit().GetU64Val()
	if k == 0 || uint64(n) <= k || n > min(colexec.DefaultBatchSize, (e.limit/4)/types.T_int64.TypeLen()) || !p.PreReduce || !p.WithTies || len(p.OrderBySpecs) != 2 || p.PartitionByCount != 1 ||
		p.BatchRank.GroupCol < 0 || p.BatchRank.GroupCol >= len(b.Vecs) || p.BatchRank.OrderCol < 0 || p.BatchRank.OrderCol >= len(b.Vecs) ||
		len(b.Vecs) > (e.limit/4)/batchRankColumnAllowance(n) || b.HasSelection() || b.Recursive != 0 || len(b.ExtraBuf()) > 0 {
		return r, nil
	}
	if e.skip > 0 {
		e.skip--
		return r, nil
	}
	group, order := p.batchRankComparators(b)
	if group == nil {
		return r, nil
	}
	// A physically flat vector can also be all peers. No partition can lose
	// a row in that case; the normal input short-circuits on its first variation.
	allPeers := true
	for i := 1; i < n; i++ {
		if order(0, int64(i)) != 0 {
			allPeers = false
			break
		}
	}
	if allPeers {
		return r, nil
	}
	admitted, err := e.acquire(proc, n, len(b.Vecs))
	if err != nil {
		return vm.CancelResult, err
	}
	if !admitted {
		return r, nil
	}
	idx := e.idx[:n]
	kept := rankBatchCandidates(idx, int(k), group, order)
	if kept == n {
		e.delay = uint8(min(255, 2*int(e.delay)+1))
		e.skip = e.delay
		return r, nil
	}
	e.skip, e.delay = 0, 0
	if err, c := vm.CancelCheck(proc); c {
		return vm.CancelResult, err
	}
	sels := idx[:kept]
	slices.Sort(sels) // Preserve source order, without touching input.
	e.out = batch.NewWithSize(len(b.Vecs))
	for j, v := range b.Vecs {
		e.out.Vecs[j] = vector.NewVec(*v.GetType(), e.pool)
	}
	if err = e.out.Union(b, sels, e.pool); err != nil {
		if errors.Is(err, mpool.ErrAllocationAccountCapacity) || mpool.IsMPoolCapacityFailure(err) {
			return r, nil
		}
		return vm.CancelResult, err
	}
	for i, v := range b.Vecs {
		e.out.Vecs[i].SetSorted(v.GetSorted())
	}
	// Publish an ordinary borrowed view, not the producer's private account.
	e.view, err = e.out.Window(0, kept)
	if err != nil {
		return vm.CancelResult, err
	}
	e.view.ShuffleIDX = b.ShuffleIDX
	r.Batch = e.view
	return r, nil
}

// Returns nil when the concrete batch cannot preserve group/order or payload semantics.
func (partition *Partition) batchRankComparators(b *batch.Batch) (func(int64, int64) int, func(int64, int64) int) {
	n := b.RowCount()
	for _, v := range b.Vecs {
		if v == nil {
			return nil, nil
		}
	}
	g, v := b.Vecs[partition.BatchRank.GroupCol], b.Vecs[partition.BatchRank.OrderCol]
	gt := types.MustTypeFromPlan(partition.OrderBySpecs[0].Expr.Typ)
	ot := types.MustTypeFromPlan(partition.OrderBySpecs[1].Expr.Typ)
	// Exclude collation keys that can allocate per comparison and order
	// domains that require unbudgeted scratch. The global exact operator is unchanged.
	textWitness := gt.Oid == types.T_varchar
	admissibleCharset := func(c uint8) bool { return c == types.CharsetLegacy || textWitness && c == types.CharsetUTF8 }
	if !partitionhash.Compatible(gt.Oid) || !admissibleCharset(gt.Charset) || !admissibleCharset(g.GetType().Charset) || g.GetType().CollationVersion != 0 ||
		partition.OrderBySpecs[0].Expr.Typ.CollationMergeConflict || partition.OrderBySpecs[0].Expr.Typ.CollationVersion != 0 ||
		!(ot.Oid.IsInteger() || ot.IsDecimal() || ot.IsTemporal()) || ot.Oid != v.GetType().Oid {
		return nil, nil
	}
	if (partition.BatchRank.ComparisonCharCast && (gt.Oid != types.T_varchar || g.GetType().Oid != types.T_char || gt.Width <= 0)) ||
		(!partition.BatchRank.ComparisonCharCast && gt.Oid != g.GetType().Oid) {
		return nil, nil
	}
	if textWitness {
		// Source and comparison metadata must agree. No transcoding is inferred.
		source := partition.OrderBySpecs[0].Expr.Typ
		if f := partition.OrderBySpecs[0].Expr.GetF(); f != nil && partition.BatchRank.ComparisonCharCast {
			source = f.Args[0].Typ
		}
		if uint32(g.GetType().Charset) != source.Charset || source.CollationVersion != 0 || source.CollationMergeConflict {
			return nil, nil
		}
	}
	byteGroup := textWitness && (gt.Charset != types.CharsetLegacy || g.GetType().Charset != types.CharsetLegacy)
	if partition.BatchRank.ComparisonCharCast {
		rows := n
		if g.IsConst() {
			rows = 1
		}
		for j := 0; j < rows; j++ {
			if !g.IsNull(uint64(j)) && len(bytes.TrimRight(g.GetBytesAt(j), " ")) > int(gt.Width) {
				return nil, nil
			}
		}
	}
	// Every peer shares the same ordering key: no row in the batch can lose.
	if v.IsConst() {
		return nil, nil
	}
	desc := partition.OrderBySpecs[1].Flag&plan.OrderBySpec_DESC != 0
	last := desc
	if partition.OrderBySpecs[1].Flag&plan.OrderBySpec_NULLS_FIRST != 0 {
		last = false
	} else if partition.OrderBySpecs[1].Flag&plan.OrderBySpec_NULLS_LAST != 0 {
		last = true
	}
	oc, err := vector.NewSQLCompare(ot, desc, last)
	if err != nil {
		return nil, nil
	}
	orders := vector.NewSQLColumn(v)
	order := func(i, j int64) int { return oc(orders, i, orders, j) }
	if g.IsConst() {
		return func(i, j int64) int { return 0 }, order
	}
	if !partition.BatchRank.ComparisonCharCast && !byteGroup {
		gc, err := vector.NewSQLIdentityCompare(gt, false, false)
		if err != nil {
			return nil, nil
		}
		groups := vector.NewSQLColumn(g)
		return func(i, j int64) int { return gc(groups, i, groups, j) }, order
	}
	group := func(i, j int64) int {
		ni, nj := g.IsNull(uint64(i)), g.IsNull(uint64(j))
		if ni && nj {
			return 0
		}
		if ni {
			return -1
		}
		if nj {
			return 1
		}
		if byteGroup {
			// These are witnesses, not a replacement for the global partition.
			// Keep differing byte strings separate even when global CHAR/collation
			// compares them equal. Numeric order is evaluated without approximation.
			return bytes.Compare(g.GetBytesAt(int(i)), g.GetBytesAt(int(j)))
		}
		return bytes.Compare(bytes.TrimRight(g.GetBytesAt(int(i)), " "), bytes.TrimRight(g.GetBytesAt(int(j)), " "))
	}
	return group, order
}

// rankBatchCandidates retains ties at each Kth boundary, compacting the row-index array in place.
func rankBatchCandidates(idx []int64, k int, group, order func(int64, int64) int) int {
	n := len(idx)
	for i := range idx {
		idx[i] = int64(i)
	}
	cmp := func(i, j int64) int {
		if c := group(i, j); c != 0 {
			return c
		}
		return order(i, j)
	}
	if !slices.IsSortedFunc(idx, cmp) {
		slices.SortFunc(idx, cmp)
	}
	// The kth boundary is from the *unmodified* run. Compact indices only
	// after determining the whole run; keep every row tied at the boundary.
	kept := 0
	for start := 0; start < n; {
		end := start + 1
		for end < n && group(idx[start], idx[end]) == 0 {
			end++
		}
		cut := end
		if end-start > k {
			cut = start + k
			for cut < end && order(idx[cut-1], idx[cut]) == 0 {
				cut++
			}
		}
		kept += copy(idx[kept:], idx[start:cut])
		start = end
	}
	return kept
}
