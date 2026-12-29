// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"context"
	"math/bits"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// ExactScanOp contains only total, same-type comparisons; NULL never passes WHERE.
type ExactScanOp uint8

const (
	ExactScanEQ ExactScanOp = iota
	ExactScanNE
	ExactScanLT
	ExactScanLE
	ExactScanGT
	ExactScanGE
	// ExactScanIn is membership of a CHAR or VARCHAR column in Values.
	ExactScanIn
)

// ExactScanPredicate uses the bound execution type, not the stored vector's
// historical width/scale. Value stores the exact scalar's physical bits.
// With Compare set, the predicate compares Column with the column Against,
// of the same Type (Column Op Against), and Value is unused. ExactScanIn
// takes its members from Values, compared byte for byte, after trailing
// spaces are removed from both sides when PadSpace is set (CHAR).
type ExactScanPredicate struct {
	Column   int
	Type     types.Type
	Op       ExactScanOp
	Value    uint64
	Compare  bool
	Against  int
	Values   [][]byte
	PadSpace bool
	members  *exactStringSet
}

// ExactScanFilter is immutable after admission and owns its scalar descriptors.
type ExactScanFilter struct {
	predicates []ExactScanPredicate
	steps      []exactStep
}

// exactStep is what runs in one pass over the rows: one predicate, or several
// that compare the same column with constants.
type exactStep struct {
	ps []ExactScanPredicate
	// The values that pass all of ps, if they have no gap: from lo to lo+span, as
	// bits of the column's type.
	isRange, none bool
	lo, span      uint64
}

func NewExactScanFilter(predicates []ExactScanPredicate) *ExactScanFilter {
	if len(predicates) == 0 {
		return nil
	}
	predicates = slices.Clone(predicates)
	for i := range predicates {
		p := &predicates[i]
		if p.Column < 0 || p.Op > ExactScanIn || p.Compare && (p.Against < 0 || p.Against == p.Column) {
			return nil
		}
		if p.Op == ExactScanIn {
			if p.Compare || len(p.Values) == 0 || (p.Type.Oid != types.T_char && p.Type.Oid != types.T_varchar) {
				return nil
			}
			p.members = newExactStringSet(p.Values, p.PadSpace)
			p.Values = nil
			continue
		}
		switch p.Type.Oid {
		case types.T_int8, types.T_int16, types.T_int32, types.T_int64, types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_date, types.T_decimal64:
		default:
			return nil
		}
	}
	return &ExactScanFilter{predicates: predicates, steps: exactSteps(predicates)}
}

// exactSteps splits ps into the steps of a filter. Neighbors that compare a
// column with constants are one step.
func exactSteps(ps []ExactScanPredicate) []exactStep {
	var steps []exactStep
	var seen uint64 // the columns with bounds, modulo 64
	again := false
	for rest := ps; len(rest) > 0; {
		step := exactStep{ps: exactConstRun(rest)}
		rest = rest[len(step.ps):]
		if step.isBounds() {
			column := uint64(1) << (uint(step.ps[0].Column) % 64)
			again = again || seen&column != 0
			seen |= column
		}
		steps = append(steps, step)
	}
	if again {
		steps = joinExactBounds(steps)
	}
	for i := range steps {
		if len(steps[i].ps) > 1 {
			steps[i].setRange()
		}
	}
	return steps
}

// joinExactBounds joins a step of bounds to the first one of its column, whose
// pass over the rows runs anyway. Only whole steps join, so no other step gains or
// loses a predicate. It reuses steps.
func joinExactBounds(steps []exactStep) []exactStep {
	firstOf := make(map[int]int) // column -> its first step of bounds in joined
	joined := steps[:0]
	for _, step := range steps {
		if step.isBounds() {
			p := &step.ps[0]
			first, ok := firstOf[p.Column]
			if ok && joined[first].ps[0].Type.Oid == p.Type.Oid {
				joined[first].ps = append(joined[first].ps, step.ps...)
				continue
			}
			if !ok {
				firstOf[p.Column] = len(joined)
			}
		}
		joined = append(joined, step)
	}
	return joined
}

// ExactScanStats is metadata only. InputBytes describes visible fixed-width
// values, not allocated cache backing.
type ExactScanStats struct {
	Applied    bool
	InputRows  int
	InputBytes int64
	OutputRows int
	// Published reports that the destinations hold the block's physical
	// rows (ExactScanOutput.Publish). Selection then marks the kept ones, or
	// is nil when every row is kept. It is a read-only view of the state's
	// scratch, valid until the state is next used.
	Published bool
	Selection *bitmap.Bitmap
}

// ExactScanOutput tells MaterializeExactScan what its caller reads. Nil
// materializes every column's kept rows.
type ExactScanOutput struct {
	// Skip marks the columns the caller does not read once the filter has
	// run here (Applied): they are left empty.
	Skip []bool
	// Publish lets the result keep the block's physical rows when the kept
	// rows are dense (batch.KeepSelection) or are every row, instead of being
	// compacted. Each column Borrow allows then references the cache, pinned
	// by Pins; the others are copied whole.
	Publish bool
	Pins    *CachePins
	Borrow  []bool
}

func (o *ExactScanOutput) skips(i int) bool {
	return o != nil && i < len(o.Skip) && o.Skip[i]
}

func (o *ExactScanOutput) borrows(i int) bool {
	return o != nil && o.Pins != nil && i < len(o.Borrow) && o.Borrow[i]
}

// ExactScanState is owned by one sequential reader/filter execution.
// Bound views are cleared before every return. Only row scratch, scalar
// predicates and timing samples persist.
type ExactScanState struct {
	filter *ExactScanFilter
	order  exactRangeOrder
	views  []vector.Vector
	// sel holds one bit per row. kept views the words read-only.
	sel  []uint64
	kept bitmap.Bitmap
}

func NewExactScanState(filter *ExactScanFilter) *ExactScanState {
	if filter == nil {
		return nil
	}
	return &ExactScanState{filter: filter}
}
func (s *ExactScanState) Close() {
	if s == nil {
		return
	}
	s.clearViews()
	s.kept.Free()
	s.order = exactRangeOrder{}
	s.sel = nil
	s.views = nil
}
func (s *ExactScanState) clearViews() {
	for i := range s.views {
		s.views[i].Free(nil)
		s.views[i] = vector.Vector{}
	}
}

// MaterializeExactScan runs while the caller owns all entry leases. Source
// vectors never escape this package. An unsupported representation is copied
// with the original selection and Applied=false for the generic evaluator.
// selection is the storage selection (nil: every row). The predicates narrow
// it as a bitmap over the block's rows. Kept rows are compacted into the
// destinations, or, when out allows it and they are dense, published with
// the block's physical rows (stats.Published).
func MaterializeExactScan(ctx context.Context, entries []fileservice.IOEntry,
	typs []types.Type, destinations []*vector.Vector, selection *bitmap.Bitmap,
	state *ExactScanState, out *ExactScanOutput, mp *mpool.MPool) (stats ExactScanStats, err error) {
	if state == nil || state.filter == nil || mp == nil || len(entries) == 0 || len(entries) != len(typs) || len(entries) != len(destinations) {
		return stats, moerr.NewInvalidInputNoCtx("invalid exact scan materialization request")
	}
	if len(state.views) < len(entries) {
		state.views = make([]vector.Vector, len(entries))
	}
	state.views = state.views[:len(entries)]
	defer state.clearViews()
	eligible := true
	n := -1
	for i := range entries {
		if destinations[i] == nil || destinations[i].GetType().Oid != typs[i].Oid {
			return stats, moerr.NewInvalidInputNoCtx("invalid exact scan destination type")
		}
		if err = bindCachedVectorForScope(&state.views[i], entries[i].CachedData); err != nil {
			return stats, err
		}
		v := &state.views[i]
		if v.GetType().Oid != typs[i].Oid {
			return stats, moerr.NewInvalidInputNoCtx("exact scan source type differs from destination")
		}
		if n < 0 {
			n = v.Length()
		} else if n != v.Length() {
			return stats, moerr.NewInvalidInputNoCtx("exact scan column lengths differ")
		}
	}
	if selection != nil {
		if last := selection.Len(); last > int64(n) && selection.CountRange(uint64(n), uint64(last)) > 0 {
			return stats, moerr.NewInvalidInputNoCtx("invalid exact scan input selection")
		}
	}
	for i := range state.filter.predicates {
		p := &state.filter.predicates[i]
		if p.Column >= len(typs) || typs[p.Column].Oid != p.Type.Oid || typs[p.Column].Scale != p.Type.Scale {
			eligible = false
			break
		}
		if p.Compare {
			// Column comparisons read both columns' plain values. A block
			// with a coded or constant one takes the generic path.
			if p.Against >= len(typs) || typs[p.Against].Oid != p.Type.Oid || typs[p.Against].Scale != p.Type.Scale ||
				exactCompareNeedsGeneric(&state.views[p.Column]) || exactCompareNeedsGeneric(&state.views[p.Against]) {
				eligible = false
				break
			}
		}
	}
	if n > int(BlockMaxRows) {
		eligible = false
	}
	stats.InputRows = n
	if selection != nil {
		stats.InputRows = selection.Count()
	}
	for i, typ := range typs {
		stats.InputBytes += int64(typ.TypeSize()) * int64(stats.InputRows)
		if typ.IsVarlen() && n > 0 {
			// Out-of-line string bytes, the input rows' share of them.
			stats.InputBytes += int64(len(state.views[i].GetArea())) * int64(stats.InputRows) / int64(n)
		}
	}
	// kept is nil when every row is kept.
	kept, count := selection, stats.InputRows
	if eligible {
		if err = ctx.Err(); err != nil {
			return stats, err
		}
		kept, count = state.selectRows(selection, n)
		stats.Applied = true
	}
	if kept != nil && count == n {
		kept = nil
	}
	stats.OutputRows = count

	if stats.Applied && out != nil && out.Publish && count > 0 && (kept == nil || batch.KeepSelection(count, n)) {
		for i := range destinations {
			if out.skips(i) {
				continue
			}
			if err = ctx.Err(); err != nil {
				return stats, err
			}
			if err = publishExactColumn(destinations[i], &state.views[i], entries[i].CachedData, n, out, i, mp); err != nil {
				return stats, err
			}
		}
		stats.Published = true
		stats.Selection = kept
		return stats, nil
	}
	keepDict := DictOutput(ctx)
	for i := range destinations {
		if stats.Applied && out.skips(i) {
			continue
		}
		if err = ctx.Err(); err != nil {
			return stats, err
		}
		dm := exactDestinationMP(destinations[i], mp)
		view := &state.views[i]
		// Under WithDictOutput a DICT column keeps its codes: the 1-byte
		// codes are compacted and the dictionary is copied.
		coded := keepDict && count > 0 && view.IsDict() && destinations[i].Length() == 0
		switch {
		case count == 0:
		case coded && kept == nil:
			_, err = vector.CopyDict(destinations[i], view, dm)
		case coded:
			_, err = vector.CopyDictByMask(destinations[i], view, kept, dm)
		case kept == nil:
			err = destinations[i].UnionBatch(view, 0, n, nil, dm)
		default:
			err = destinations[i].UnionByMask(view, kept, dm)
		}
		if err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// publishExactColumn fills dst with all n rows of the column: a reference to
// the cache when out allows it, else a copy.
func publishExactColumn(dst, view *vector.Vector, data fscache.Data, n int, out *ExactScanOutput, i int, mp *mpool.MPool) error {
	dm := exactDestinationMP(dst, mp)
	if out.borrows(i) {
		if dst.Length() == 0 && dst.Allocated() != 0 {
			// Storage kept from an earlier block would make the borrow
			// decline; a reference needs none of it.
			typ := *dst.GetType()
			dst.Free(dm)
			dst.InitVec(typ, dm)
		}
		borrowed, err := TryBorrowCachedVector(dst, data, dm, out.Pins)
		if err != nil || borrowed {
			return err
		}
	}
	return dst.UnionBatch(view, 0, n, nil, dm)
}

// exactDestinationMP returns the pool a copy into vec must use: vec's own. An
// empty read-only vec, a column borrowed for an earlier block, first becomes
// an owned vector of mp.
func exactDestinationMP(vec *vector.Vector, mp *mpool.MPool) *mpool.MPool {
	if vec.IsReadOnly() && vec.Length() == 0 {
		typ := *vec.GetType()
		vec.Free(nil)
		vec.InitVec(typ, mp)
	}
	if own := vec.MPool(); own != nil {
		return own
	}
	return mp
}

// SelectRows evaluates the filter over the first n rows of columns, which the
// caller has read, and leaves them as they are. It returns the kept rows, a
// read-only view valid until the state is next used, and their count. ok is
// false, and nothing is evaluated, when the filter does not fit the columns.
func (s *ExactScanState) SelectRows(columns []*vector.Vector, n int) (kept *bitmap.Bitmap, count int, ok bool) {
	for i := range s.filter.predicates {
		p := &s.filter.predicates[i]
		if p.Compare || p.Column >= len(columns) || columns[p.Column] == nil || columns[p.Column].Length() != n ||
			columns[p.Column].GetType().Oid != p.Type.Oid || columns[p.Column].GetType().Scale != p.Type.Scale {
			return nil, 0, false
		}
	}
	kept, count = s.selectRowsOf(func(column int) *vector.Vector { return columns[column] }, nil, n)
	return kept, count, true
}

// A flat 32-bit range can use SIMD to make the following dictionary
// lookup sparse. Only try that order when the cheaper range comes second.
// Both steps must be complete, independent ranges of constants.
func tryExactRangeFirst(steps []exactStep, column func(int) *vector.Vector) bool {
	if len(steps) < 2 || !steps[0].isRange || steps[0].none || !steps[1].isRange || steps[1].none {
		return false
	}
	first, second := &steps[0].ps[0], &steps[1].ps[0]
	if second.Type.Oid != types.T_date && second.Type.Oid != types.T_int32 ||
		first.Column == second.Column || !column(first.Column).IsDict() {
		return false
	}
	v := column(second.Column)
	return !v.IsConst() && !v.IsDict()
}

// exactRangeOrder samples both orders on successive equal-sized blocks,
// one evaluation per block. The reader owns only the decision and timings,
// never a reference to the columns or a change to the shared filter.
type exactRangeOrder struct {
	rows    int
	round   uint8
	reverse bool
	samples [2][4]time.Duration
}

func (o *exactRangeOrder) next(rows int) (reverse, measure bool) {
	i := o.round
	if i == 0 {
		*o = exactRangeOrder{rows: rows}
	}
	o.round = (i + 1) % 64
	if o.rows != rows {
		// Skip the rest of a mixed-size cycle. Restarting immediately
		// could time every block if the size keeps changing.
		*o = exactRangeOrder{round: o.round}
		return false, false
	}
	if i >= 8 {
		return o.reverse, false
	}
	// ABBA twice balances alternating blocks and first-use costs.
	return (i^(i>>1))&1 != 0, true
}

func (o *exactRangeOrder) observe(reverse bool, elapsed time.Duration) {
	side := 0
	if reverse {
		side = 1
	}
	o.samples[side][(o.round-1)/2] = elapsed
	if o.round == 8 {
		// Compare the second fastest times to discount a single unusually
		// fast block and scheduling delays. Require a saving above 10%.
		a, b := &o.samples[0], &o.samples[1]
		slices.Sort(a[:])
		slices.Sort(b[:])
		o.reverse = a[0] > 0 && b[0] > 0 && b[1] < a[1]-a[1]/10
	}
}

// selectRows evaluates every predicate over the block's n rows, starting from
// selection (nil: every row), into the state's bitmap. It returns the kept
// rows, a read-only view valid until the state is next used, and their count.
func (s *ExactScanState) selectRows(selection *bitmap.Bitmap, n int) (*bitmap.Bitmap, int) {
	return s.selectRowsOf(func(column int) *vector.Vector { return &s.views[column] }, selection, n)
}

func (s *ExactScanState) selectRowsOf(column func(int) *vector.Vector, selection *bitmap.Bitmap, n int) (*bitmap.Bitmap, int) {
	nw := (n + 63) / 64
	if cap(s.sel) < nw {
		s.sel = make([]uint64, nw)
	}
	words := s.sel[:nw]
	if selection != nil {
		if src := selection.OwnedWords(); len(src) >= nw {
			copy(words, src)
		} else {
			for i := range words {
				words[i] = selection.Word(i)
			}
		}
	} else if nw == 1 {
		words[0] = ^uint64(0) >> uint(64-n)
	} else {
		for i := range words {
			words[i] = ^uint64(0)
		}
		if tail := n % 64; tail != 0 {
			words[nw-1] = 1<<uint(tail) - 1
		}
	}
	steps := s.filter.steps
	var reverse, measure bool
	var started time.Time
	if exactSIMD32[int32]() && n >= 4096 && selection == nil && tryExactRangeFirst(steps, column) {
		reverse, measure = s.order.next(n)
		if measure {
			started = time.Now()
		}
	}
	for i := range steps {
		step := &steps[i]
		if reverse && i < 2 {
			step = &steps[1-i]
		}
		p := &step.ps[0]
		v := column(p.Column)
		if p.Compare {
			andExactColumnsOf(v, column(p.Against), p, words, n)
			continue
		}
		if p.Op == ExactScanIn {
			andExactStringIn(v, p.members, words, n)
			continue
		}
		// typeswitch:partial the filter admits no other types (NewExactScanFilter)
		switch p.Type.Oid {
		case types.T_int8:
			andExactOrdered[int8, int8, uint8](v, step, words, n)
		case types.T_int16:
			andExactOrdered[int16, int16, uint16](v, step, words, n)
		case types.T_int32:
			andExactOrdered[int32, int32, uint32](v, step, words, n)
		case types.T_date:
			andExactOrdered[types.Date, int32, uint32](v, step, words, n)
		case types.T_int64:
			andExactOrdered[int64, int64, uint64](v, step, words, n)
		case types.T_decimal64:
			// Keep the physical slice typed Decimal64; compare its signed coefficients.
			andExactOrdered[types.Decimal64, int64, uint64](v, step, words, n)
		case types.T_uint8:
			andExactOrdered[uint8, uint8, uint8](v, step, words, n)
		case types.T_uint16:
			andExactOrdered[uint16, uint16, uint16](v, step, words, n)
		case types.T_uint32:
			andExactOrdered[uint32, uint32, uint32](v, step, words, n)
		case types.T_uint64:
			andExactOrdered[uint64, uint64, uint64](v, step, words, n)
		default:
			panic(moerr.NewInternalErrorNoCtx("unadmitted exact scan type"))
		}
	}
	if measure {
		s.order.observe(reverse, time.Since(started))
	}
	s.kept.InitReadOnlyWords(words, int64(n))
	return &s.kept, s.kept.Count()
}

// exactConstRun returns the first of ps and, if it is a comparison with a constant,
// those right after it that compare the same column with a constant too. Appending
// to the result copies it.
func exactConstRun(ps []ExactScanPredicate) []ExactScanPredicate {
	n := 1
	if ps[0].Compare || ps[0].Op == ExactScanIn {
		return ps[:n:n]
	}
	for n < len(ps) && ps[n].Column == ps[0].Column && ps[n].Type.Oid == ps[0].Type.Oid &&
		!ps[n].Compare && ps[n].Op != ExactScanIn {
		n++
	}
	return ps[:n:n]
}

// isBounds reports whether the step only compares a column with constants, and
// the values that pass have no gap.
func (step *exactStep) isBounds() bool {
	for i := range step.ps {
		if p := &step.ps[i]; p.Compare || p.Op == ExactScanIn || p.Op == ExactScanNE {
			return false
		}
	}
	return true
}

type exactOrdered interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

type exactUnsigned interface {
	~uint8 | ~uint16 | ~uint32 | ~uint64
}

// andExactOrdered clears in words, the kept rows of the block's n rows, every
// row where v fails one of the step's predicates. NULL never passes. C is the type T compares as, U
// the unsigned type of the same width.
func andExactOrdered[T, C exactOrdered, U exactUnsigned](v *vector.Vector, step *exactStep, words []uint64, n int) {
	ps := step.ps
	if v.IsConstNull() {
		clear(words)
		return
	}
	if v.IsDict() {
		andExactDict[T, C](v, ps, words, n)
		return
	}
	values := vector.MustFixedColNoTypeCheck[T](v)
	if v.IsConst() {
		for i := range ps {
			if !exactCompare(C(values[0]), C(ps[i].Value), ps[i].Op) {
				clear(words)
				return
			}
		}
		return
	}
	values = values[:n]
	switch {
	case step.none:
		clear(words)
		return
	case step.isRange:
		andExactRange(values, U(step.lo), U(step.span), words)
		andNotNull(v, words)
	default:
		for i := range ps {
			andExactCompare[T, C](values, C(ps[i].Value), ps[i].Op, words)
			if i == 0 {
				andNotNull(v, words) // now, so that the others need not test these rows
			}
		}
	}
}

func andNotNull(v *vector.Vector, words []uint64) {
	if nulls := v.GetNulls(); !nulls.IsEmpty() {
		nb := nulls.GetBitmap()
		if src := nb.DirectWords(); len(src) >= len(words) {
			for i := range words {
				words[i] &^= src[i]
			}
			return
		}
		for i := range words {
			words[i] &^= nb.Word(i)
		}
	}
}

// setRange looks for the range of values that pass all comparisons of the step.
func (step *exactStep) setRange() {
	// typeswitch:partial the filter admits no other types (NewExactScanFilter)
	switch step.ps[0].Type.Oid {
	case types.T_int8:
		setExactRange[int8](step)
	case types.T_int16:
		setExactRange[int16](step)
	case types.T_int32, types.T_date:
		setExactRange[int32](step)
	case types.T_int64, types.T_decimal64:
		setExactRange[int64](step)
	case types.T_uint8:
		setExactRange[uint8](step)
	case types.T_uint16:
		setExactRange[uint16](step)
	case types.T_uint32:
		setExactRange[uint32](step)
	case types.T_uint64:
		setExactRange[uint64](step)
	}
}

func setExactRange[C exactOrdered](step *exactStep) {
	lo, hi, ok := exactRange[C](step.ps)
	step.isRange, step.none = ok, ok && lo > hi
	step.lo, step.span = uint64(lo), uint64(hi)-uint64(lo)
}

// exactRange returns the smallest and the largest value that pass all of ps, lo >
// hi if none does. It reports false if the values that pass have a gap.
func exactRange[C exactOrdered](ps []ExactScanPredicate) (lo, hi C, ok bool) {
	least, most := exactLimits[C]()
	lo, hi = least, most
	for i := range ps {
		bound := C(ps[i].Value)
		switch ps[i].Op {
		case ExactScanEQ:
			lo, hi = max(lo, bound), min(hi, bound)
		case ExactScanGE:
			lo = max(lo, bound)
		case ExactScanLE:
			hi = min(hi, bound)
		case ExactScanGT:
			if bound == most {
				return most, least, true
			}
			lo = max(lo, bound+1)
		case ExactScanLT:
			if bound == least {
				return most, least, true
			}
			hi = min(hi, bound-1)
		default:
			return 0, 0, false
		}
	}
	return lo, hi, true
}

// exactLimits returns the smallest and the largest value of C.
func exactLimits[C exactOrdered]() (least, most C) {
	var zero C
	if zero-1 > 0 {
		return 0, zero - 1
	}
	// The sign bit alone.
	for least = 1; least<<1 != 0; least <<= 1 {
	}
	return least, least - 1
}

func andExactCompare[T, C exactOrdered](values []T, bound C, op ExactScanOp, words []uint64) {
	switch op {
	case ExactScanEQ:
		andExactEQ(values, bound, words)
	case ExactScanNE:
		andExactNE(values, bound, words)
	case ExactScanLT:
		andExactLT(values, bound, words)
	case ExactScanLE:
		// A block with at most exactSparseBits rows always takes the sparse loop.
		if exactSIMD32[T]() && ^C(0) < 0 && len(values) > exactSparseBits {
			// [MinInt32, bound] in signed order starts at the sign bit in
			// uint32. Subtraction wraps when the range crosses zero.
			const first = uint32(1 << 31)
			andExactRange(values, first, uint32(bound)-first, words)
			return
		}
		andExactLE(values, bound, words)
	case ExactScanGT:
		andExactGT(values, bound, words)
	case ExactScanGE:
		andExactGE(values, bound, words)
	}
}

// andExactDict is andExactOrdered for a DICT vector: ps are tested once per
// dictionary entry, and each row looks its code up. The NULL code never
// passes. Like the comparison kernels below, it looks up only the kept rows of
// a word that keeps few.
func andExactDict[T, C exactOrdered](v *vector.Vector, ps []ExactScanPredicate, words []uint64, n int) {
	var dict vector.Vector
	v.DictEntries(&dict)
	values := vector.MustFixedColNoTypeCheck[T](&dict)
	var pass [256]uint8
	bound := C(ps[0].Value)
	for c, value := range values {
		pass[c] = uint8(b2u(exactCompare(C(value), bound, ps[0].Op)))
	}
	for i := range ps[1:] {
		p := &ps[i+1]
		bound := C(p.Value)
		for c, value := range values {
			pass[c] &= uint8(b2u(exactCompare(C(value), bound, p.Op)))
		}
	}
	codes := v.DictCodes()[:n]
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		var keep uint64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				keep |= uint64(pass[codes[base+i]]) << (uint(i) & 63)
			}
		} else if base+64 <= n {
			for i, code := range (*[64]uint8)(codes[base : base+64]) {
				keep |= uint64(pass[code]) << (uint(i) & 63)
			}
		} else {
			for i, code := range codes[base:] {
				keep |= uint64(pass[code]) << (uint(i) & 63)
			}
		}
		words[w] = word & keep
	}
}

func exactCompare[C exactOrdered](value, bound C, op ExactScanOp) bool {
	switch op {
	case ExactScanEQ:
		return value == bound
	case ExactScanNE:
		return value != bound
	case ExactScanLT:
		return value < bound
	case ExactScanLE:
		return value <= bound
	case ExactScanGT:
		return value > bound
	case ExactScanGE:
		return value >= bound
	}
	return false
}

// The comparison kernels AND each word of results into words, skipping a
// word that already keeps nothing. A word that keeps few rows tests only
// those rows, so a later predicate of a conjunction costs what survives the
// earlier ones; a fuller word tests all 64 rows without branches.

// exactSparseBits is the most kept rows a word may have to be tested row by
// row rather than all at once.
const exactSparseBits = 16

func b2u(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func andExactEQ[T, C exactOrdered](values []T, bound C, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(C(values[base+i]) == bound)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		if base+64 <= len(values) {
			for i, v := range (*[64]T)(values[base : base+64]) {
				m |= b2u(C(v) == bound) << (uint(i) & 63)
			}
		} else {
			for i, v := range values[base:] {
				m |= b2u(C(v) == bound) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
}

func andExactNE[T, C exactOrdered](values []T, bound C, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(C(values[base+i]) != bound)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		if base+64 <= len(values) {
			for i, v := range (*[64]T)(values[base : base+64]) {
				m |= b2u(C(v) != bound) << (uint(i) & 63)
			}
		} else {
			for i, v := range values[base:] {
				m |= b2u(C(v) != bound) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
}

func andExactLT[T, C exactOrdered](values []T, bound C, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(C(values[base+i]) < bound)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		if base+64 <= len(values) {
			for i, v := range (*[64]T)(values[base : base+64]) {
				m |= b2u(C(v) < bound) << (uint(i) & 63)
			}
		} else {
			for i, v := range values[base:] {
				m |= b2u(C(v) < bound) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
}

func andExactLE[T, C exactOrdered](values []T, bound C, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(C(values[base+i]) <= bound)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		if base+64 <= len(values) {
			for i, v := range (*[64]T)(values[base : base+64]) {
				m |= b2u(C(v) <= bound) << (uint(i) & 63)
			}
		} else {
			for i, v := range values[base:] {
				m |= b2u(C(v) <= bound) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
}

func andExactGT[T, C exactOrdered](values []T, bound C, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(C(values[base+i]) > bound)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		if base+64 <= len(values) {
			for i, v := range (*[64]T)(values[base : base+64]) {
				m |= b2u(C(v) > bound) << (uint(i) & 63)
			}
		} else {
			for i, v := range values[base:] {
				m |= b2u(C(v) > bound) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
}

func andExactGE[T, C exactOrdered](values []T, bound C, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(C(values[base+i]) >= bound)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		if base+64 <= len(values) {
			for i, v := range (*[64]T)(values[base : base+64]) {
				m |= b2u(C(v) >= bound) << (uint(i) & 63)
			}
		} else {
			for i, v := range values[base:] {
				m |= b2u(C(v) >= bound) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
}

// andExactRange keeps the values from lo to lo+span. The difference to lo wraps
// around for a smaller value and is then larger than span, signed or not. This is
// one more step for a row than a single comparison takes, so the loops are written to
// save at least that: a range must not cost more than its first bound alone, which
// may remove all rows.
func andExactRange[T exactOrdered, U exactUnsigned](values []T, lo, span U, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		sparse := bits.OnesCount64(word) <= exactSparseBits
		if sparse && base+64 <= len(values) {
			rows := (*[64]T)(values[base : base+64])
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m) & 63
				word &^= b2u(U(rows[i])-lo > span) << uint(i)
			}
			words[w] = word
			continue
		}
		rows := values[base:min(base+64, len(values))]
		if sparse {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(U(rows[i])-lo > span) << (uint(i) & 63)
			}
			words[w] = word
			continue
		}
		if exactSIMD32[T]() && len(rows) == 64 {
			words[w] = word & exactRange32((*[64]T)(rows), uint32(lo), uint32(span))
			continue
		}
		var m uint64
		i := 0
		for ; i+8 <= len(rows); i += 8 {
			r := (*[8]T)(rows[i : i+8])
			m |= (b2u(U(r[0])-lo <= span) | b2u(U(r[1])-lo <= span)<<1 |
				b2u(U(r[2])-lo <= span)<<2 | b2u(U(r[3])-lo <= span)<<3 |
				b2u(U(r[4])-lo <= span)<<4 | b2u(U(r[5])-lo <= span)<<5 |
				b2u(U(r[6])-lo <= span)<<6 | b2u(U(r[7])-lo <= span)<<7) << (uint(i) & 63)
		}
		for ; i < len(rows); i++ {
			m |= b2u(U(rows[i])-lo <= span) << (uint(i) & 63)
		}
		words[w] = word & m
	}
}
