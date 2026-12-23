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
type ExactScanFilter struct{ predicates []ExactScanPredicate }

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
	return &ExactScanFilter{predicates: predicates}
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

// ExactScanState is owned by one sequential reader/filter execution. Bound views
// are cleared before every return; only row scratch and scalar predicates persist.
type ExactScanState struct {
	filter *ExactScanFilter
	views  []vector.Vector
	// sel holds the kept rows as a bitmap encoding (bitmap.MarshalHeaderSize
	// bytes of header, then one word per 64 rows); kept views it read-only.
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

// selectRows evaluates every predicate over the block's n rows, starting from
// selection (nil: every row), into the state's bitmap. It returns the kept
// rows, a read-only view valid until the state is next used, and their count.
func (s *ExactScanState) selectRows(selection *bitmap.Bitmap, n int) (*bitmap.Bitmap, int) {
	const header = bitmap.MarshalHeaderSize / 8
	nw := (n + 63) / 64
	if cap(s.sel) < header+nw {
		s.sel = make([]uint64, header+nw)
	}
	buf := s.sel[:header+nw]
	words := buf[header:]
	if selection != nil {
		for i := range words {
			words[i] = selection.Word(i)
		}
	} else {
		for i := range words {
			words[i] = ^uint64(0)
		}
		if tail := n % 64; tail != 0 {
			words[nw-1] = 1<<uint(tail) - 1
		}
	}
	for i := 0; i < len(s.filter.predicates); i++ {
		p := &s.filter.predicates[i]
		v := &s.views[p.Column]
		if p.Compare {
			andExactColumnsOf(v, &s.views[p.Against], p, words, n)
			continue
		}
		if p.Op == ExactScanIn {
			andExactStringIn(v, p.members, words, n)
			continue
		}
		ps := s.filter.predicates[i : i+1]
		if v.IsDict() {
			// The dictionary is tested against all of them before the rows are
			// read, once.
			ps = exactConstRun(s.filter.predicates[i:])
			i += len(ps) - 1
		}
		switch p.Type.Oid {
		case types.T_int8:
			andExactOrdered[int8, int8](v, ps, words, n)
		case types.T_int16:
			andExactOrdered[int16, int16](v, ps, words, n)
		case types.T_int32:
			andExactOrdered[int32, int32](v, ps, words, n)
		case types.T_date:
			andExactOrdered[types.Date, int32](v, ps, words, n)
		case types.T_int64:
			andExactOrdered[int64, int64](v, ps, words, n)
		case types.T_decimal64:
			// Keep the physical slice typed Decimal64; compare its signed coefficients.
			andExactOrdered[types.Decimal64, int64](v, ps, words, n)
		case types.T_uint8:
			andExactOrdered[uint8, uint8](v, ps, words, n)
		case types.T_uint16:
			andExactOrdered[uint16, uint16](v, ps, words, n)
		case types.T_uint32:
			andExactOrdered[uint32, uint32](v, ps, words, n)
		case types.T_uint64:
			andExactOrdered[uint64, uint64](v, ps, words, n)
		default:
			panic(moerr.NewInternalErrorNoCtx("unadmitted exact scan type"))
		}
	}
	count := 0
	for _, w := range words {
		count += bits.OnesCount64(w)
	}
	buf[0], buf[1], buf[2] = uint64(count), uint64(n), uint64(nw*8)
	s.kept.UnmarshalNoCopy(types.EncodeSlice(buf))
	return &s.kept, count
}

// exactConstRun returns the first of ps, a comparison with a constant, with
// those right after it that compare the same column with a constant too.
func exactConstRun(ps []ExactScanPredicate) []ExactScanPredicate {
	n := 1
	for n < len(ps) && ps[n].Column == ps[0].Column && ps[n].Type.Oid == ps[0].Type.Oid &&
		!ps[n].Compare && ps[n].Op != ExactScanIn {
		n++
	}
	return ps[:n]
}

type exactOrdered interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

// andExactOrdered clears in words, the kept rows of the block's n rows, every
// row where v fails one of ps, which is a single predicate unless v is DICT.
// NULL never passes.
func andExactOrdered[T, C exactOrdered](v *vector.Vector, ps []ExactScanPredicate, words []uint64, n int) {
	if v.IsConstNull() {
		clear(words)
		return
	}
	if v.IsDict() {
		andExactDict[T, C](v, ps, words, n)
		return
	}
	p := &ps[0]
	values := vector.MustFixedColNoTypeCheck[T](v)
	bound := C(p.Value)
	if v.IsConst() {
		value := C(values[0])
		keep := false
		switch p.Op {
		case ExactScanEQ:
			keep = value == bound
		case ExactScanNE:
			keep = value != bound
		case ExactScanLT:
			keep = value < bound
		case ExactScanLE:
			keep = value <= bound
		case ExactScanGT:
			keep = value > bound
		case ExactScanGE:
			keep = value >= bound
		}
		if !keep {
			clear(words)
		}
		return
	}
	values = values[:n]
	switch p.Op {
	case ExactScanEQ:
		andExactEQ[T, C](values, bound, words)
	case ExactScanNE:
		andExactNE[T, C](values, bound, words)
	case ExactScanLT:
		andExactLT[T, C](values, bound, words)
	case ExactScanLE:
		andExactLE[T, C](values, bound, words)
	case ExactScanGT:
		andExactGT[T, C](values, bound, words)
	case ExactScanGE:
		andExactGE[T, C](values, bound, words)
	}
	if nulls := v.GetNulls(); !nulls.IsEmpty() {
		nb := nulls.GetBitmap()
		for i := range words {
			words[i] &^= nb.Word(i)
		}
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
