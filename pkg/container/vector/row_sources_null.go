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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// NullSource as an element of sources in UnionFromSourcesOrNull makes that
// output row NULL; its element of rows is not read.
const NullSource int64 = -1

// UnionFromSourcesOrNull is UnionFromSources where an element of sources may
// be NullSource: that output row is NULL, as UnionNull appends it. A LEFT
// join's rows without a match take it, so one gather serves rows with and
// without a match. It is a function of its own so that the loops of
// UnionFromSources, which other operators run per row, test nothing more.
func (v *Vector) UnionFromSourcesOrNull(s *RowSources, sources, rows []int64, mp *mpool.MPool) error {
	if len(sources) != len(rows) {
		return moerr.NewInternalErrorNoCtxf("UnionFromSourcesOrNull: %d sources for %d rows", len(sources), len(rows))
	}
	if len(rows) == 0 {
		return nil
	}
	if err := v.checkMP(mp); err != nil {
		return err
	}
	if len(s.srcs) == 0 {
		return moerr.NewInternalErrorNoCtx("UnionFromSourcesOrNull: no sources")
	}
	n := int64(len(s.srcs))
	hasNulls := false
	readsDestination := false
	area := 0
	for i, src := range sources {
		if src == NullSource {
			hasNulls = true
			continue
		}
		r := rows[i]
		if src < 0 || src >= n || r < 0 || r >= s.lens[src] {
			return moerr.NewInternalErrorNoCtxf("UnionFromSourcesOrNull: row %d of source %d out of range", r, src)
		}
		// Only a source this call reads matters: one that is v would see v
		// grow under the copy.
		readsDestination = readsDestination || s.srcs[src] == v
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
	// Another type or a destination that is also a source take the row by
	// row appends, as in UnionFromSources.
	if v.typ != s.typ || readsDestination {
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
				out[i] = types.Varlena{}
				continue
			}
			va := s.varlenaAt(src, rows[i])
			if va.IsSmall() {
				out[i] = *va
				continue
			}
			off, l := va.OffsetLen()
			out[i].SetOffsetLen(uint32(len(v.area)), l)
			v.area = append(v.area, s.srcs[src].area[off:off+l]...)
		}
		return nil
	}
	gatherOrNull(v.data[oldLen*s.width:(oldLen+len(rows))*s.width], s.width, s.data, sources, rows)
	v.setLengthAfterExtend(oldLen + len(rows))
	return nil
}

// gatherOrNull is the fixed-width gather of UnionFromSourcesOrNull: a
// NullSource row gets the zero value, so a reused destination keeps no stale
// bytes there (UnionNull itself leaves them; a NULL row's value is not read).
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
