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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// RowSources is one column held in several flat vectors of one type, such
// as one column of a hash join's build batches, prepared for gathers that
// address a row by (source, row).
//
// UnionRowsFrom takes a source vector per row, so it checks the source of
// every row (class, type, length, NULLs) and reads its header to find the
// value. RowSources checks each source once, when it is added, and keeps
// what a gather needs per source in small arrays, so a gathered row costs a
// bounds check and the copy of its value.
//
// RowSources borrows its vectors: they must stay unchanged, and alive, while
// it holds them. It owns no memory a pool must free. Gathers only read it, so
// several goroutines can share one.
type RowSources struct {
	typ     types.Type
	width   int
	varlen  bool
	anyNull bool
	srcs    []*Vector
	data    []elemPtr
	lens    []int64
	// nullable[s] reports whether source s has a NULL.
	nullable []bool
}

// NewRowSources prepares srcs for gathers. It returns false when a gather
// from these sources needs the general path of UnionRowsFrom (see Add).
func NewRowSources(srcs []*Vector) (*RowSources, bool) {
	if len(srcs) == 0 {
		return nil, false
	}
	s := &RowSources{
		srcs:     make([]*Vector, 0, len(srcs)),
		data:     make([]elemPtr, 0, len(srcs)),
		lens:     make([]int64, 0, len(srcs)),
		nullable: make([]bool, 0, len(srcs)),
	}
	for _, w := range srcs {
		if !s.Add(w) {
			return nil, false
		}
	}
	return s, true
}

// Add appends w as the next source. It returns false, and leaves s
// unchanged, when a gather from w needs the general path of UnionRowsFrom: w
// is nil, constant or DICT, or its type differs from the first source's. A
// DICT source is left as it is: flattening every source here would decode
// whole columns that a gather may touch only a few rows of, and the general
// path flattens just the sources it reads.
func (s *RowSources) Add(w *Vector) bool {
	if w == nil || w.class != FLAT {
		return false
	}
	if len(s.srcs) == 0 {
		s.typ, s.width, s.varlen = w.typ, w.typ.TypeSize(), w.typ.IsVarlen()
	} else if w.typ != s.typ {
		return false
	}
	hasNull := !w.nsp.IsEmpty()
	s.srcs = append(s.srcs, w)
	s.data = append(s.data, firstElem(w))
	s.lens = append(s.lens, int64(w.length))
	s.nullable = append(s.nullable, hasNull)
	s.anyNull = s.anyNull || hasNull
	return true
}

// Type returns the type of the sources.
func (s *RowSources) Type() types.Type { return s.typ }

// NullSource as an element of sources in UnionFromSources makes that output
// row NULL; its element of rows is not read. A LEFT join's row without a
// match takes it, so one gather serves rows with and without a match.
const NullSource int64 = -1

// UnionFromSources appends one row per element of rows: output row
// v.Length()+i is row rows[i] of source sources[i] of s, or NULL where
// sources[i] is NullSource. v must have the sources' type and must not be one
// of them. NULLs move with their rows and varlena payloads are copied into v.
// A source or row out of range is an error, and v is then unchanged.
func (v *Vector) UnionFromSources(s *RowSources, sources, rows []int64, mp *mpool.MPool) error {
	if len(sources) != len(rows) {
		return moerr.NewInternalErrorNoCtxf("UnionFromSources: %d sources for %d rows", len(sources), len(rows))
	}
	if len(rows) == 0 {
		return nil
	}
	if err := v.checkMP(mp); err != nil {
		return err
	}
	if len(s.srcs) == 0 {
		return moerr.NewInternalErrorNoCtx("UnionFromSources: no sources")
	}
	n := int64(len(s.srcs))
	nullRows := 0
	for i, src := range sources {
		if src == NullSource {
			nullRows++
			continue
		}
		if r := rows[i]; src < 0 || src >= n || r < 0 || r >= s.lens[src] {
			return moerr.NewInternalErrorNoCtxf("UnionFromSources: row %d of source %d out of range", r, src)
		}
	}
	// Another type (say another width or scale) or a destination that is
	// also a source take UnionOne row by row, as in UnionRowsFrom.
	if v.typ != s.typ || slices.Contains(s.srcs, v) {
		for i, src := range sources {
			var err error
			if src == NullSource {
				err = v.UnionNull(mp)
			} else {
				err = v.UnionOne(s.srcs[src], rows[i], mp)
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
	hasNulls := nullRows > 0
	area := 0
	for i, src := range sources {
		r := rows[i]
		if src == NullSource {
			continue
		}
		if s.anyNull && s.nullable[src] && s.srcs[src].nsp.Contains(uint64(r)) {
			hasNulls = true
			continue
		}
		if s.varlen {
			if va := s.varlenaAt(src, r); !va.IsSmall() {
				_, l := va.OffsetLen()
				area += int(l)
			}
		}
	}
	if err := extendWithBitmaps(v, len(rows), mp, hasNulls); err != nil {
		return err
	}
	oldLen := v.length
	if hasNulls {
		if err := v.nsp.GetBitmap().TryExpandWithSize(oldLen + len(rows)); err != nil {
			return err
		}
		out := v.nsp.GetBitmap()
		for i, src := range sources {
			if src == NullSource || s.nullable[src] && s.srcs[src].nsp.Contains(uint64(rows[i])) {
				out.Add(uint64(oldLen + i))
			}
		}
	}
	if s.varlen {
		if err := pregrowVarlenaArea(v, area, mp); err != nil {
			return err
		}
		var vCol []types.Varlena
		v.setLengthAfterExtend(oldLen + len(rows))
		ToSliceNoTypeCheck(v, &vCol)
		out := vCol[oldLen:]
		for i, src := range sources {
			if hasNulls && v.nsp.Contains(uint64(oldLen+i)) {
				// A reused destination can hold a stale descriptor here.
				out[i] = types.Varlena{}
				continue
			}
			va := s.varlenaAt(src, rows[i])
			if va.IsSmall() {
				out[i] = *va
				continue
			}
			// The area was grown for every long value above, so this append
			// never reallocates.
			off, l := va.OffsetLen()
			out[i].SetOffsetLen(uint32(len(v.area)), l)
			v.area = append(v.area, s.srcs[src].area[off:off+l]...)
		}
		return nil
	}
	// Fixed width: copy every value, NULL rows included; a NULL row's value is
	// never read.
	target := v.data[oldLen*s.width : (oldLen+len(rows))*s.width]
	if nullRows > 0 {
		gatherOrNull(target, s.width, s.data, sources, rows)
		v.setLengthAfterExtend(oldLen + len(rows))
		return nil
	}
	switch s.width {
	case 8:
		gatherFromElems[uint64](target, s.data, sources, rows)
	case 4:
		gatherFromElems[uint32](target, s.data, sources, rows)
	case 2:
		gatherFromElems[uint16](target, s.data, sources, rows)
	case 1:
		gatherFromElems[uint8](target, s.data, sources, rows)
	case 12:
		gatherFromElems[types.TS](target, s.data, sources, rows)
	case 16:
		gatherFromElems[types.Decimal128](target, s.data, sources, rows)
	case 20:
		gatherFromElems[types.Blockid](target, s.data, sources, rows)
	case 24:
		gatherFromElems[types.Rowid](target, s.data, sources, rows)
	case 32:
		gatherFromElems[types.Decimal256](target, s.data, sources, rows)
	default:
		copyFromElems(target, s.width, s.data, sources, rows)
	}
	v.setLengthAfterExtend(oldLen + len(rows))
	return nil
}

func (s *RowSources) varlenaAt(src, r int64) *types.Varlena {
	return varlenaAtElem(s.data[src], r)
}

// gatherOrNull is the fixed-width gather of UnionFromSources for a call with
// NullSource elements; those rows get the zero value, as UnionNull writes.
// Calls without one keep the loop that has no test per row.
func gatherOrNull(target []byte, width int, data []elemPtr, sources, rows []int64) {
	switch width {
	case 8:
		gatherFromElemsOrNull[uint64](target, data, sources, rows)
	case 4:
		gatherFromElemsOrNull[uint32](target, data, sources, rows)
	case 2:
		gatherFromElemsOrNull[uint16](target, data, sources, rows)
	case 1:
		gatherFromElemsOrNull[uint8](target, data, sources, rows)
	case 12:
		gatherFromElemsOrNull[types.TS](target, data, sources, rows)
	case 16:
		gatherFromElemsOrNull[types.Decimal128](target, data, sources, rows)
	case 20:
		gatherFromElemsOrNull[types.Blockid](target, data, sources, rows)
	case 24:
		gatherFromElemsOrNull[types.Rowid](target, data, sources, rows)
	case 32:
		gatherFromElemsOrNull[types.Decimal256](target, data, sources, rows)
	default:
		copyFromElemsOrNull(target, width, data, sources, rows)
	}
}
