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

package vector

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// UnionByMask appends to v, in order, every row r of w that is set in mask.
// Rows of mask at or beyond w.Length() are ignored. It is the row-selection
// form of Union: a selection is a bitmap, and no row list is built. w may be
// v itself or a window of it; mask is only read.
func (v *Vector) UnionByMask(w *Vector, mask *bitmap.Bitmap, mp *mpool.MPool) error {
	if ok, err := v.dictSource(w); ok || err != nil {
		if err != nil {
			return err
		}
		rows := w.Length()
		return v.appendDictRowSet(w, selectedCount(mask, rows), dictRows{mask: mask, rows: rows}, mp)
	}
	rows := w.Length()
	cnt := selectedCount(mask, rows)
	if cnt == 0 {
		return nil
	}
	if cnt == rows || w.IsConst() {
		// Every row, or copies of one constant: the contiguous path.
		return v.UnionBatch(w, 0, cnt, nil, mp)
	}
	// As in UnionBatch: growing v may release storage an aliased w reads.
	if v.dataAliases(w) || v.typ.IsVarlen() && byteSlicesOverlap(v.area, w.area) {
		return v.withClonedSource(w, 0, rows, mp, func(source *Vector) error {
			return v.UnionByMask(source, mask, mp)
		})
	}
	if err := v.checkMP(mp); err != nil {
		return err
	}
	hasNull := !w.nsp.IsEmpty()
	if err := extendWithBitmaps(v, cnt, mp, hasNull); err != nil {
		return err
	}
	if v.typ.IsVarlen() {
		return v.unionVarlenByMask(w, mask, rows, cnt, hasNull, mp)
	}
	oldLen := v.length
	switch v.typ.TypeSize() {
	case 1:
		gatherFixedByMask[uint8](v, w, mask, rows, oldLen, cnt)
	case 2:
		gatherFixedByMask[uint16](v, w, mask, rows, oldLen, cnt)
	case 4:
		gatherFixedByMask[uint32](v, w, mask, rows, oldLen, cnt)
	case 8:
		gatherFixedByMask[uint64](v, w, mask, rows, oldLen, cnt)
	case 16:
		gatherFixedByMask[types.Decimal128](v, w, mask, rows, oldLen, cnt)
	default:
		tlen := v.typ.TypeSize()
		out := oldLen
		forSelectedRows(mask, rows, func(r int) {
			copy(v.data[out*tlen:(out+1)*tlen], w.data[r*tlen:(r+1)*tlen])
			out++
		})
	}
	if hasNull {
		unionNullsByMask(v, w, mask, rows, oldLen)
	}
	v.setLengthAfterExtend(oldLen + cnt)
	return nil
}

// gatherFixedByMask copies the selected rows of w into v starting at row
// out. NULL slots are copied too; their bitmap, not their bytes, is visible.
func gatherFixedByMask[T any](v, w *Vector, mask *bitmap.Bitmap, rows, out, cnt int) {
	dst := toSliceOfLengthNoTypeCheck[T](v, out+cnt)
	src := toSliceOfLengthNoTypeCheck[T](w, rows)
	if ws := directWordsFor(mask, rows); ws != nil {
		// The word holding row rows-1 needs its bits past rows cleared; keep
		// that test out of the loop over the (mostly zero) other words.
		last, tail := tailOf(rows)
		body := ws
		if last < len(ws) {
			body = ws[:last]
		}
		// Stop once every selected row is copied: the rest of the words are
		// zero.
		end := out + cnt
		for i := 0; out < end && i < len(body); i++ {
			word := body[i]
			if word == 0 {
				continue
			}
			// The common words of a search result, inline. The sparsest
			// test comes first: it is the most common word and gets one
			// comparison.
			n := bits.OnesCount64(word)
			if n < maskViewMinRows {
				for base := 64 * i; word != 0; word &= word - 1 {
					dst[out] = src[base+bits.TrailingZeros64(word)]
					out++
				}
				continue
			}
			if n < 16 {
				// Every word before the last covers 64 rows of src.
				gatherSparseView(dst[out:out+n], (*[64]T)(src[64*i:64*i+64]), word)
				out += n
				continue
			}
			out = gatherWord(dst, src, word, 64*i, out)
		}
		if last < len(ws) && out < end {
			if word := ws[last] & tail; word != 0 {
				gatherWord(dst, src, word, 64*last, out)
			}
		}
		return
	}
	words := maskWords(mask, rows)
	mr := maskReader{mask: mask}
	for i := 0; i < words; i++ {
		if word := selectedWord(&mr, i, rows); word != 0 {
			out = gatherWord(dst, src, word, 64*i, out)
		}
	}
}

// gatherWord copies the rows of src set in word, rows base..base+63, to dst
// from out, and returns the next out. A full word is one copy; a sparse word
// is the plain `x &= x-1` loop; a dense word of runs (a range selection)
// copies run by run; a dense scattered word is split into two independent
// chains (see BenchmarkMaskGatherByCount).
//
// Words of maskViewMinRows rows or more are read through a 64-row array view
// of src indexed by a masked bit position and written to a destination slice
// of exactly the selected rows, so their per-row loops carry no bounds
// checks. Setting the views up costs two checks per word, more than a word of
// fewer rows saves, so those keep the plain loop.
func gatherWord[T any](dst, src []T, word uint64, base, out int) int {
	if word == ^uint64(0) {
		return out + copy(dst[out:out+64], src[base:base+64])
	}
	n := bits.OnesCount64(word)
	if n < maskViewMinRows || base+64 > len(src) {
		return gatherTailWord(dst, src, word, base, out)
	}
	s := (*[64]T)(src[base : base+64])
	d := dst[out : out+n]
	if n < 16 {
		gatherSparseView(d, s, word)
		return out + n
	}
	if bits.OnesCount64(word&(word>>1)) >= n-n/4 {
		// Mostly runs: copy each run at once.
		o := 0
		for word != 0 {
			t := bits.TrailingZeros64(word)
			r := bits.TrailingZeros64(^(word >> uint(t)))
			o += copy(d[o:], s[t:t+r])
			if t+r == 64 {
				break
			}
			word &= ^uint64(0) << uint(t+r)
		}
		return out + n
	}
	// Dense scattered rows: take them from the two 32-row halves in one loop.
	// The halves' `x &= x-1` chains are independent, so the CPU overlaps them
	// instead of waiting on one serial chain.
	lo, hi := uint32(word), uint32(word>>32)
	d1, d2 := d[:bits.OnesCount32(lo)], d[bits.OnesCount32(lo):]
	s1, s2 := (*[32]T)(s[:32]), (*[32]T)(s[32:])
	k := 0
	for ; k < len(d1) && k < len(d2); k++ {
		d1[k] = s1[bits.TrailingZeros32(lo)&31]
		d2[k] = s2[bits.TrailingZeros32(hi)&31]
		lo &= lo - 1
		hi &= hi - 1
	}
	for d1 = d1[k:]; len(d1) > 0; d1 = d1[1:] {
		d1[0] = s1[bits.TrailingZeros32(lo)&31]
		lo &= lo - 1
	}
	for d2 = d2[k:]; len(d2) > 0; d2 = d2[1:] {
		d2[0] = s2[bits.TrailingZeros32(hi)&31]
		hi &= hi - 1
	}
	return out + n
}

// maskViewMinRows is the fewest selected rows in a 64-row word for which
// the gather and scatter use the check-free array views.
const maskViewMinRows = 8

// gatherSparseView copies the rows of s set in word to d, which has exactly
// one row per set bit.
func gatherSparseView[T any](d []T, s *[64]T, word uint64) {
	for k := range d {
		d[k] = s[bits.TrailingZeros64(word)&63]
		word &= word - 1
	}
}

// gatherTailWord is the plain gather loop: for a word of few rows, and for
// the last word of a source shorter than base+64 rows (word has no bits at
// or past len(src)-base).
func gatherTailWord[T any](dst, src []T, word uint64, base, out int) int {
	for ; word != 0; word &= word - 1 {
		dst[out] = src[base+bits.TrailingZeros64(word)]
		out++
	}
	return out
}

// selectedCount is the number of rows of mask below rows. A mask that covers
// at most rows rows has them all below: its count is kept, not computed.
func selectedCount(mask *bitmap.Bitmap, rows int) int {
	if mask.Len() <= int64(rows) {
		return mask.Count()
	}
	return mask.CountRange(0, uint64(rows))
}

// directWordsFor returns the words of mask that cover rows [0, rows), or nil
// when they cannot be read in place (Bitmap.DirectWords) and are read through
// Word instead. Bits at or past rows in word tailOf(rows) must be cleared by
// the caller.
func directWordsFor(mask *bitmap.Bitmap, rows int) []uint64 {
	words := maskWords(mask, rows)
	data := mask.DirectWords()
	if len(data) < words || data == nil {
		return nil
	}
	return data[:words]
}

// tailOf returns the index of the word holding row rows-1 and the mask of its
// bits below rows.
func tailOf(rows int) (int, uint64) {
	if rows%64 == 0 {
		return (rows - 1) / 64, ^uint64(0)
	}
	return (rows - 1) / 64, ^uint64(0) >> uint(64-rows%64)
}

// maskReader reads a selection a word at a time: straight from its words where
// Bitmap.DirectWords allows it, through Word otherwise.
type maskReader struct {
	mask  *bitmap.Bitmap
	words []uint64
}

func newMaskReader(mask *bitmap.Bitmap) maskReader {
	words := mask.DirectWords()
	if len(words) < mask.NumWords() {
		// Not the shape the invariant promises; read through Word.
		words = nil
	}
	return maskReader{mask: mask, words: words}
}

// word returns rows 64i..64i+63 of the mask, as mask.Word(i) does, for
// i < mask.NumWords().
func (r *maskReader) word(i int) uint64 {
	if r.words != nil {
		return r.words[i]
	}
	return r.mask.Word(i)
}

// maskWords is the number of words of mask that cover rows [0, rows). A mask
// shorter than rows has fewer words than rows does; only word (rows-1)/64,
// the last word of the rows, may need its bits past rows cleared.
func maskWords(mask *bitmap.Bitmap, rows int) int {
	words := (rows + 63) / 64
	if w := mask.NumWords(); w < words {
		words = w
	}
	return words
}

// forSelectedRows calls visit, in order, for every row below rows set in
// mask, a word at a time.
func forSelectedRows(mask *bitmap.Bitmap, rows int, visit func(r int)) {
	words := maskWords(mask, rows)
	mr := newMaskReader(mask)
	for i := 0; i < words; i++ {
		word := mr.word(i)
		if i == (rows-1)/64 && rows%64 != 0 {
			word &= ^uint64(0) >> uint(64-rows%64)
		}
		base := 64 * i
		for word != 0 {
			visit(base + bits.TrailingZeros64(word))
			word &= word - 1
		}
	}
}

// nullWords reads the words of a vector's NULL bitmap, which may cover
// fewer rows than the vector: words past it read as zero.
type nullWords struct {
	r maskReader
	n int
}

func newNullWords(w *Vector) nullWords {
	if w.nsp.IsEmpty() {
		return nullWords{}
	}
	nsp := w.nsp.GetBitmap()
	return nullWords{r: newMaskReader(nsp), n: nsp.NumWords()}
}

func (z *nullWords) word(i int) uint64 {
	if i < z.n {
		return z.r.word(i)
	}
	return 0
}

// selectedWord is word i of mask limited to rows [0, rows).
func selectedWord(mr *maskReader, i, rows int) uint64 {
	word := mr.word(i)
	if i == (rows-1)/64 && rows%64 != 0 {
		word &= ^uint64(0) >> uint(64-rows%64)
	}
	return word
}

// unionNullsByMask sets the NULL rows of v for the selected rows of w, which
// were appended starting at row out. Only the selected NULL rows are
// visited: such a row's destination is out plus the number of selected rows
// below it.
func unionNullsByMask(v, w *Vector, mask *bitmap.Bitmap, rows, out int) {
	mr := newMaskReader(mask)
	nw := newNullWords(w)
	words := maskWords(mask, rows)
	for i := 0; i < words; i++ {
		m := selectedWord(&mr, i, rows)
		for x := m & nw.word(i); x != 0; x &= x - 1 {
			t := uint(bits.TrailingZeros64(x))
			v.nsp.Add(uint64(out + bits.OnesCount64(m&(uint64(1)<<t-1))))
		}
		out += bits.OnesCount64(m)
	}
}

func (v *Vector) unionVarlenByMask(w *Vector, mask *bitmap.Bitmap, rows, cnt int, hasNull bool, mp *mpool.MPool) error {
	if len(w.area) == 0 {
		// Every value of w is inline (or empty): its descriptors are plain
		// 24-byte values.
		gatherVarlenaDescriptorsByMask(v, w, mask, rows, cnt, hasNull)
		return nil
	}
	vCol := toSliceOfLengthNoTypeCheck[types.Varlena](v, v.length+cnt)
	var wCol []types.Varlena
	ToSliceNoTypeCheck(w, &wCol)
	mr := newMaskReader(mask)
	var nw nullWords
	if hasNull {
		nw = newNullWords(w)
	}
	words := maskWords(mask, rows)
	// Grow the area once, by exactly the payload of the selected non-NULL,
	// out-of-line values. len(w.area) is no bound: it also holds unselected
	// values and, for a window, the payload of the whole parent vector.
	total := 0
	for i := 0; i < words; i++ {
		base := 64 * i
		for m := selectedWord(&mr, i, rows) &^ nw.word(i); m != 0; m &= m - 1 {
			if s := &wCol[base+bits.TrailingZeros64(m)]; !s.IsSmall() {
				_, l := s.OffsetLen()
				total += int(l)
			}
		}
	}
	if err := pregrowVarlenaArea(v, total, mp); err != nil {
		return err
	}
	out := v.length
	for i := 0; i < words; i++ {
		base := 64 * i
		m := selectedWord(&mr, i, rows)
		nulls := m & nw.word(i)
		for ; m != 0; m &= m - 1 {
			t := uint(bits.TrailingZeros64(m))
			if nulls&(uint64(1)<<t) != 0 {
				// A NULL slot holds no payload; clear any stale descriptor.
				vCol[out] = types.Varlena{}
				v.nsp.Add(uint64(out))
			} else if src := &wCol[base+int(t)]; src.IsSmall() {
				vCol[out] = *src
			} else {
				off, l := src.OffsetLen()
				payload := w.area[off : off+l]
				if err := buildVarlenaNoInline(v, &vCol[out], &payload, mp); err != nil {
					v.setLengthAfterExtend(out)
					return err
				}
			}
			out++
		}
	}
	v.setLengthAfterExtend(out)
	return nil
}

// gatherVarlenaDescriptorsByMask appends the selected descriptors of w to v
// unchanged, as fixed-width rows, and clears the descriptors of NULL rows,
// which may be stale. v must be extended by cnt rows. The appended rows are
// valid values of v only when they are inline or v reads w's area.
func gatherVarlenaDescriptorsByMask(v, w *Vector, mask *bitmap.Bitmap, rows, cnt int, hasNull bool) {
	out := v.length
	gatherFixedByMask[types.Varlena](v, w, mask, rows, out, cnt)
	if hasNull {
		vCol := toSliceOfLengthNoTypeCheck[types.Varlena](v, out+cnt)
		mr := newMaskReader(mask)
		nw := newNullWords(w)
		words := maskWords(mask, rows)
		for i := 0; i < words; i++ {
			m := selectedWord(&mr, i, rows)
			for x := m & nw.word(i); x != 0; x &= x - 1 {
				t := uint(bits.TrailingZeros64(x))
				p := out + bits.OnesCount64(m&(uint64(1)<<t-1))
				vCol[p] = types.Varlena{}
				v.nsp.Add(uint64(p))
			}
			out += bits.OnesCount64(m)
		}
	}
	v.setLengthAfterExtend(v.length + cnt)
}

// ScatterByMask appends rows rows to v, the inverse of UnionByMask: the rows
// set in mask take the values of w in order, one row of w per set bit (or
// copies of w's one value when w is constant), and every other row is NULL.
// mask must cover rows [0, rows); bits at or above rows are ignored.
func (v *Vector) ScatterByMask(w *Vector, mask *bitmap.Bitmap, rows int, mp *mpool.MPool) error {
	if err := flatSource(w); err != nil {
		return err
	}
	if rows == 0 {
		return nil
	}
	cnt := mask.CountRange(0, uint64(rows))
	if !v.typ.IsFixedLen() {
		return v.scatterRowsByMask(w, mask, rows, cnt, mp)
	}
	if v.typ.TypeSize() != w.typ.TypeSize() {
		return moerr.NewInternalErrorNoCtxf("scatter by mask: %s values into %s", w.typ.String(), v.typ.String())
	}
	if !w.IsConst() && w.Length() < cnt {
		return moerr.NewInternalErrorNoCtxf("scatter by mask: %d rows for %d selected", w.Length(), cnt)
	}
	if v.dataAliases(w) {
		return v.withClonedSource(w, 0, w.Length(), mp, func(source *Vector) error {
			return v.ScatterByMask(source, mask, rows, mp)
		})
	}
	if err := extendWithBitmaps(v, rows, mp, true); err != nil {
		return err
	}
	oldLen := v.length
	if w.IsConstNull() {
		// Every row is NULL, selected or not.
		v.nsp.AddRange(uint64(oldLen), uint64(oldLen+rows))
		v.setLengthAfterExtend(oldLen + rows)
		return nil
	}
	switch v.typ.TypeSize() {
	case 1:
		scatterFixedByMask[uint8](v, w, mask, rows, oldLen)
	case 2:
		scatterFixedByMask[uint16](v, w, mask, rows, oldLen)
	case 4:
		scatterFixedByMask[uint32](v, w, mask, rows, oldLen)
	case 8:
		scatterFixedByMask[uint64](v, w, mask, rows, oldLen)
	case 16:
		scatterFixedByMask[types.Decimal128](v, w, mask, rows, oldLen)
	default:
		tlen := v.typ.TypeSize()
		in := 0
		forSelectedRows(mask, rows, func(r int) {
			src := in
			if w.IsConst() {
				src = 0
			}
			copy(v.data[(oldLen+r)*tlen:(oldLen+r+1)*tlen], w.data[src*tlen:(src+1)*tlen])
			in++
		})
	}
	scatterNullsByMask(v, w, mask, rows, oldLen)
	v.setLengthAfterExtend(oldLen + rows)
	return nil
}

// scatterFixedByMask writes the i-th value of w to the row of v at out plus the
// position of the i-th set bit of mask. Unselected slots keep stale bytes; the
// NULL bitmap hides them.
func scatterFixedByMask[T any](v, w *Vector, mask *bitmap.Bitmap, rows, out int) {
	dst := toSliceOfLengthNoTypeCheck[T](v, out+rows)[out:]
	if w.IsConst() {
		value := toSliceOfLengthNoTypeCheck[T](w, 1)[0]
		forSelectedRows(mask, rows, func(r int) { dst[r] = value })
		return
	}
	src := toSliceOfLengthNoTypeCheck[T](w, w.Length())
	words := maskWords(mask, rows)
	mr := newMaskReader(mask)
	in := 0
	for i := 0; i < words; i++ {
		word := selectedWord(&mr, i, rows)
		if word == 0 {
			continue
		}
		base := 64 * i
		n := bits.OnesCount64(word)
		if n < maskViewMinRows {
			// A sparse word: the plain loop (see gatherWord).
			for ; word != 0; word &= word - 1 {
				dst[base+bits.TrailingZeros64(word)] = src[in]
				in++
			}
			continue
		}
		s := src[in : in+n]
		in += n
		if base+64 > len(dst) {
			// The last word of a row count that is not a multiple of 64.
			for k := range s {
				dst[base+bits.TrailingZeros64(word)] = s[k]
				word &= word - 1
			}
			continue
		}
		// A 64-row array view and a masked bit position: no bounds checks.
		d := (*[64]T)(dst[base : base+64])
		if word == ^uint64(0) {
			copy(d[:], s)
			continue
		}
		for k := range s {
			d[bits.TrailingZeros64(word)&63] = s[k]
			word &= word - 1
		}
	}
}

// scatterNullsByMask marks the rows of v from out on that mask leaves
// unselected, a word of the mask at a time, and the selected rows whose value
// in w is NULL.
func scatterNullsByMask(v, w *Vector, mask *bitmap.Bitmap, rows, out int) {
	words := (rows + 63) / 64
	mr := newMaskReader(mask)
	have := mask.NumWords()
	for i := 0; i < words; i++ {
		var word uint64
		if i < have {
			word = mr.word(i)
		}
		valid := ^uint64(0)
		if i == words-1 && rows%64 != 0 {
			valid >>= uint(64 - rows%64)
		}
		// The unselected rows of this word, placed at rows out+64*i on.
		if u := ^word & valid; u != 0 {
			markUnselectedWord(v, u, out+64*i, out+rows)
		}
	}
	if w.IsConst() || w.nsp.IsEmpty() {
		return
	}
	in := 0
	forSelectedRows(mask, rows, func(r int) {
		if w.nsp.Contains(uint64(in)) {
			v.nsp.Add(uint64(out + r))
		}
		in++
	})
}

// markUnselectedWord sets the rows at and after row of v whose bits are set in
// u. It grows v's null bitmap to end rows first, as Nulls.AddRange would.
func markUnselectedWord(v *Vector, u uint64, row, end int) {
	nulls := v.nsp.GetBitmap()
	if err := nulls.TryExpandWithSize(end); err != nil {
		panic(err) // as Nulls.AddRange does
	}
	dst, shift := row/64, uint(row%64)
	nulls.OrWord(dst, u<<shift)
	if shift != 0 {
		if hi := u >> (64 - shift); hi != 0 {
			nulls.OrWord(dst+1, hi)
		}
	}
}

// scatterRowsByMask is ScatterByMask a row at a time, for variable-length
// types.
func (v *Vector) scatterRowsByMask(w *Vector, mask *bitmap.Bitmap, rows, cnt int, mp *mpool.MPool) error {
	if !w.IsConst() && w.Length() < cnt {
		return moerr.NewInternalErrorNoCtxf("scatter by mask: %d rows for %d selected", w.Length(), cnt)
	}
	if err := v.PreExtend(rows, mp); err != nil {
		return err
	}
	in := int64(0)
	for r := 0; r < rows; r++ {
		var err error
		if mask.Contains(uint64(r)) {
			src := in
			if w.IsConst() {
				src = 0
			}
			err = v.UnionOne(w, src, mp)
			in++
		} else {
			err = AppendBytes(v, nil, true, mp)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
