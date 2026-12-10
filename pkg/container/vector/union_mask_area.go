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

// The expression executor evaluates a function on the selected rows of a batch
// by gathering them into compact arguments, calling the kernel on those, and
// scattering the compact result back. For variable-length values the bytes of
// an out-of-line value (longer than types.VarlenaInlineSize) live in the
// vector's area and its 24-byte descriptor holds their offset. The two
// functions here move only the descriptors: the compact argument reads the
// source's area, and the scattered result takes the compact result's area.
// No payload is copied and no offset is rewritten.
//
// They are for that one use, where the lifetimes are known: a compact
// argument lives for one kernel call, and the compact result is dead once it
// is scattered. Everything else uses UnionByMask and ScatterByMask, which
// give independently owned copies.

// AreaBorrowingGather gathers the selected rows of a variable-length vector
// into a read-only view that borrows the source's area. It owns the storage
// of the view's descriptors and NULLs; that storage is never exposed except
// through the view. Reuse one per argument; Free releases it.
type AreaBorrowingGather struct {
	// descriptors holds the gathered descriptors and NULLs. They refer to the
	// source's area, not to descriptors' own (always empty) area, so it is
	// read only through view.
	descriptors *Vector
	view        Vector
}

// Gather returns the rows of w that mask selects, in order, as a read-only
// vector: its descriptors are w's, copied unchanged, and its area is w's.
// Rows of mask at or beyond w.Length() are ignored. w must be a non-constant
// variable-length vector. The result is valid only while w is unchanged and
// until the next Gather or Free; it must not be modified or kept.
func (g *AreaBorrowingGather) Gather(w *Vector, mask *bitmap.Bitmap, mp *mpool.MPool) (*Vector, error) {
	if err := flatSource(w); err != nil {
		return nil, err
	}
	if !w.typ.IsVarlen() || w.IsConst() {
		return nil, moerr.NewInternalErrorNoCtxf("area-borrowing gather of %s vector", w.typ.String())
	}
	if g.descriptors == nil {
		g.descriptors = NewVec(w.typ, mp)
	} else {
		g.descriptors.Reset(w.typ)
	}
	d := g.descriptors
	rows := w.Length()
	cnt := selectedCount(mask, rows)
	if cnt > 0 {
		hasNull := !w.nsp.IsEmpty()
		if err := extendWithBitmaps(d, cnt, mp, hasNull); err != nil {
			return nil, err
		}
		gatherVarlenaDescriptorsByMask(d, w, mask, rows, cnt, hasNull)
	}
	g.view = Vector{typ: w.typ, class: FLAT, length: cnt, area: w.area}
	if cnt > 0 {
		g.view.data = d.data[:cnt*types.VarlenaSize]
	}
	g.view.nsp.InitView(&d.nsp, 0, cnt)
	return &g.view, nil
}

// Free releases the descriptor storage. A view returned earlier is invalid.
func (g *AreaBorrowingGather) Free(mp *mpool.MPool) {
	if g.descriptors != nil {
		g.descriptors.Free(mp)
		g.descriptors = nil
	}
	g.view = Vector{}
}

// ScatterByMaskTakingArea is ScatterByMask for a compact result the caller is
// done with. When v is an empty, owned variable-length vector and w an owned,
// non-constant one of the same pool, v takes w's area instead of copying the
// payload, and only the descriptors are scattered; w is left empty, with v's
// former area as spare capacity. Otherwise it is ScatterByMask and w is
// unchanged.
func (v *Vector) ScatterByMaskTakingArea(w *Vector, mask *bitmap.Bitmap, rows int, mp *mpool.MPool) error {
	if err := flatSource(w); err != nil {
		return err
	}
	if rows == 0 || v == w || v.length != 0 || !v.typ.IsVarlen() || !w.typ.IsVarlen() ||
		w.IsConst() || v.mp == nil || v.mp != mp || w.mp != mp {
		return v.ScatterByMask(w, mask, rows, mp)
	}
	cnt := mask.CountRange(0, uint64(rows))
	if w.Length() < cnt {
		return moerr.NewInternalErrorNoCtxf("scatter by mask: %d rows for %d selected", w.Length(), cnt)
	}
	if err := extendWithBitmaps(v, rows, mp, true); err != nil {
		return err
	}
	// A NULL row's descriptor holds no value: clear it, in w for the selected
	// rows and in v for the rest, so no stale offset is left in v.
	if !w.nsp.IsEmpty() {
		src := toSliceOfLengthNoTypeCheck[types.Varlena](w, cnt)
		nw := newNullWords(w)
		for i := 0; i < (cnt+63)/64; i++ {
			for x := nw.word(i); x != 0; x &= x - 1 {
				if r := 64*i + bits.TrailingZeros64(x); r < cnt {
					src[r] = types.Varlena{}
				}
			}
		}
	}
	clearUnselectedDescriptors(v, mask, rows)
	scatterFixedByMask[types.Varlena](v, w, mask, rows, 0)
	scatterNullsByMask(v, w, mask, rows, 0)
	v.area, w.area = w.area, v.area[:0]
	v.setLengthAfterExtend(rows)
	w.ResetWithSameType()
	return nil
}

// clearUnselectedDescriptors zeroes the descriptors of the rows below rows
// that mask leaves unselected, a run at a time.
func clearUnselectedDescriptors(v *Vector, mask *bitmap.Bitmap, rows int) {
	dst := toSliceOfLengthNoTypeCheck[types.Varlena](v, rows)
	words := (rows + 63) / 64
	mr := newMaskReader(mask)
	have := mask.NumWords()
	for i := 0; i < words; i++ {
		var word uint64
		if i < have {
			word = mr.word(i)
		}
		base := 64 * i
		valid := ^uint64(0)
		if i == words-1 && rows%64 != 0 {
			valid >>= uint(64 - rows%64)
		}
		u := ^word & valid
		if u == valid {
			clear(dst[base : base+bits.OnesCount64(valid)])
			continue
		}
		for u != 0 {
			start := bits.TrailingZeros64(u)
			n := bits.TrailingZeros64(^(u >> uint(start)))
			clear(dst[base+start : base+start+n])
			if start+n == 64 {
				break
			}
			u &= ^uint64(0) << uint(start+n)
		}
	}
}
