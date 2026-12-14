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

package group

import (
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

const compactCharDomain = 257

// This is a derived index, never the owner of grouping identity. Its entries
// name committed groups in the current resident hash table only.
type compactGroupLookup struct {
	data     []byte
	ids      []uint64
	values   []uint64
	codes    []uint32
	inserted [hashmap.UnitLimit]uint8
	eligible bool
}

func compactGroupExpressions(exprs []*plan.Expr) bool {
	if len(exprs) == 0 || len(exprs) > 2 {
		return false
	}
	for _, expr := range exprs {
		if expr == nil {
			return false
		}
		if types.T(expr.Typ.Id) == types.T_rune1 {
			continue
		}
		if types.T(expr.Typ.Id) != types.T_char || expr.Typ.Width != 1 || expr.Typ.Charset > 255 || types.IsUnicodeCollation(uint8(expr.Typ.Charset)) {
			return false
		}
	}
	return true
}

func compactGroupColumns(vecs []*vector.Vector, start, count int) bool {
	if len(vecs) == 0 || len(vecs) > 2 || start < 0 || count <= 0 || count > hashmap.UnitLimit {
		return false
	}
	for _, vec := range vecs {
		if vec == nil {
			return false
		}
		typ := vec.GetType()
		charKey := typ.Oid == types.T_char && typ.Width == 1 && !types.IsUnicodeCollation(typ.Charset)
		if !(charKey || typ.Oid == types.T_rune1) ||
			vec.IsConst() || vec.HasNull() ||
			start > vec.Length() || count > vec.Length()-start {
			return false
		}
	}
	return true
}

func (ctr *container) previewCompactGroups(vecs []*vector.Vector, start, count int) (groupInsertPreview, bool, error) {
	hr := &ctr.hr
	if hr.compact != nil {
		hr.compact.eligible = false
	}
	if hr.compactDisabled || !compactGroupColumns(vecs, start, count) {
		return groupInsertPreview{}, false, nil
	}
	if hr.compact == nil {
		hr.compactRows += count
		if hr.compactRows < 2*hashmap.UnitLimit {
			return groupInsertPreview{}, false, nil
		}
		slots := compactCharDomain
		if len(vecs) == 2 {
			slots *= compactCharDomain
		}
		size := (slots+hashmap.UnitLimit)*8 + hashmap.UnitLimit*4
		var data []byte
		var err error
		if ctr.allocationAccount == nil {
			data, err = ctr.mp.Alloc(size, false)
		} else {
			data, err = ctr.mp.AllocAccounted(size, ctr.allocationAccount, mpool.AllocationOwnerGroup, GroupAllocationSiteCompactLookup)
		}
		if err != nil {
			if mpool.IsRetryableAllocationCapacity(err) {
				hr.compactDisabled = true
				return groupInsertPreview{}, false, nil
			}
			return groupInsertPreview{}, false, err
		}
		clear(data)
		hr.compact = &compactGroupLookup{
			data:   data,
			ids:    types.DecodeSlice[uint64](data[:slots*8]),
			values: types.DecodeSlice[uint64](data[slots*8 : (slots+hashmap.UnitLimit)*8]),
			codes:  types.DecodeSlice[uint32](data[(slots+hashmap.UnitLimit)*8:]),
		}
	}
	lookup := hr.compact
	if (len(lookup.ids) == compactCharDomain) != (len(vecs) == 1) {
		return groupInsertPreview{}, false, nil
	}
	if len(vecs) == 2 && count > 1 && vecs[0].GetType().Oid == types.T_char && vecs[1].GetType().Oid == types.T_char {
		return lookup.previewFlatTuple(vecs, start, count)
	}
	if len(vecs) == 2 && count > 1 && vecs[0].GetType().Oid == types.T_rune1 && vecs[1].GetType().Oid == types.T_rune1 {
		return lookup.previewRuneTuple(vecs, start, count)
	}
	clear(lookup.codes[:count])
	for col, vec := range vecs {
		if !compactColumnCodes(vec, start, lookup.codes[:count], col == 0) {
			return groupInsertPreview{}, false, nil
		}
	}
	lookup.eligible = true
	allHit := true
	for i, code := range lookup.codes[:count] {
		id := lookup.ids[code]
		lookup.values[i] = id
		allHit = allHit && id != 0
	}
	if !allHit {
		return groupInsertPreview{}, false, nil
	}
	return groupInsertPreview{values: lookup.values[:count], inserted: lookup.inserted[:count], existingOnly: true}, true, nil
}

// Keep the tuple loop out of the shared dispatcher so its extra live values
// do not enlarge the stack/register requirements of one-column lookups.
func (lookup *compactGroupLookup) previewFlatTuple(vecs []*vector.Vector, start, count int) (groupInsertPreview, bool, error) {
	left, _ := vector.MustVarlenaRawData(vecs[0])
	right, _ := vector.MustVarlenaRawData(vecs[1])
	allHit := true
	for i := 0; i < count; i++ {
		a, ok := compactInlineCharCode(&left[start+i])
		if !ok {
			return groupInsertPreview{}, false, nil
		}
		b, ok := compactInlineCharCode(&right[start+i])
		if !ok {
			return groupInsertPreview{}, false, nil
		}
		code := a*compactCharDomain + b
		// Generic insertion publishes these codes after a miss. Even when
		// an earlier ID is absent, validate and initialize the whole suffix.
		lookup.codes[i] = code
		id := lookup.ids[code]
		lookup.values[i] = id
		allHit = allHit && id != 0
	}
	lookup.eligible = true
	if !allHit {
		return groupInsertPreview{}, false, nil
	}
	return groupInsertPreview{values: lookup.values[:count], inserted: lookup.inserted[:count], existingOnly: true}, true, nil
}

// previewRuneTuple is previewFlatTuple for two Rune1 columns (TPC-H Q1's
// l_returnflag, l_linestatus): one pass computes each row's code and looks
// up its group, without a branch per row. A code point that has no compact
// code makes a code that is masked into range and invalidates the whole
// chunk once the pass is over, so nothing it computed is used.
func (lookup *compactGroupLookup) previewRuneTuple(vecs []*vector.Vector, start, count int) (groupInsertPreview, bool, error) {
	left := vector.MustFixedColNoTypeCheck[types.Rune1](vecs[0])[start : start+count]
	right := vector.MustFixedColNoTypeCheck[types.Rune1](vecs[1])[start : start+count]
	codes, values, ids := lookup.codes[:count], lookup.values[:count], lookup.ids
	right = right[:len(left)]
	codes = codes[:len(left)]
	values = values[:len(left)]
	// The codes are those of compactColumnCodes: '' is 0, code point c is
	// c + 1. Codes at or above compactCharDomain-1 have none, and set a bit
	// of invalid at or above it.
	var invalid uint32
	missed := false
	for i := range left {
		a, b := uint32(left[i][0]+1), uint32(right[i][0]+1)
		invalid |= a | b
		code := (a&0xff)*compactCharDomain + b&0xff
		codes[i] = code
		id := ids[code]
		values[i] = id
		missed = missed || id == 0
	}
	if invalid >= compactCharDomain-1 {
		return groupInsertPreview{}, false, nil
	}
	lookup.eligible = true
	if missed {
		return groupInsertPreview{}, false, nil
	}
	return groupInsertPreview{values: values, inserted: lookup.inserted[:count], existingOnly: true}, true, nil
}

// compactColumnCodes sets codes (first column) or appends to them (second
// column) the compact codes of the rows of vec from start. It returns false
// when a row has no compact code.
func compactColumnCodes(vec *vector.Vector, start int, codes []uint32, first bool) bool {
	if vec.GetType().Oid == types.T_rune1 {
		// A Rune1 holds one slot: its code point, or RuneFill (-1) for the
		// empty string. Adding one codes them as compactInlineCharCode
		// codes a CHAR(1): '' 0, code point c c + 1.
		vals := vector.MustFixedColNoTypeCheck[types.Rune1](vec)[start : start+len(codes)]
		for i := range vals {
			code := uint32(vals[i][0] + 1)
			if code >= compactCharDomain-1 {
				return false
			}
			if first {
				codes[i] = code
			} else {
				codes[i] = codes[i]*compactCharDomain + code
			}
		}
		return true
	}
	vals, _ := vector.MustVarlenaRawData(vec)
	for i := range codes {
		// CHAR(1) normally has an inline payload. Other representations retain
		// the generic encoder's validation and canonicalization.
		code, ok := compactInlineCharCode(&vals[start+i])
		if !ok {
			return false
		}
		if first {
			codes[i] = code
		} else {
			codes[i] = codes[i]*compactCharDomain + code
		}
	}
	return true
}

func compactInlineCharCode(value *types.Varlena) (uint32, bool) {
	length := int(value[0])
	if length > types.VarlenaInlineSize {
		return 0, false
	}
	// A one-byte value needs no trim loop. Share the successful return so
	// this decoder stays within the compiler's inlining budget.
	if length > 1 {
		for length > 0 && value[length] == ' ' {
			length--
		}
		if length > 1 {
			return 0, false
		}
	}
	var code uint32
	if length > 0 {
		b := value[1]
		code = uint32(b) + 1
		if b == ' ' {
			code = 0
		}
	}
	return code, true
}

func (hr *ResHashRelated) publishCompactGroups(values []uint64) {
	if hr.compact == nil || !hr.compact.eligible {
		return
	}
	for i, code := range hr.compact.codes[:len(values)] {
		hr.compact.ids[code] = values[i]
	}
}

func (hr *ResHashRelated) freeCompactGroups() {
	if hr.compact != nil {
		hr.mp.Free(hr.compact.data)
		hr.compact = nil
	}
	hr.compactRows = 0
	hr.compactDisabled = false
}
