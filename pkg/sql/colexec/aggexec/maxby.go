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

package aggexec

import (
	"bytes"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func init() {
	RegisterAggregate(AggIdOfMaxBy, func(args []types.Type) (*AggregateDef, error) {
		return maxByDef(args, false)
	})
	RegisterAggregate(AggIdOfMaxByNonNull, func(args []types.Type) (*AggregateDef, error) {
		return maxByDef(args, true)
	})
}

// maxByDef keeps value, order and tie of the winning row in three state
// columns. The comparison is a total order: order, then tie, then canonical
// value bytes. The final component makes merge commutative even if callers
// provide duplicate tie keys. NULL order rows are ignored and NULL tie sorts
// below non-NULL tie; nonNullValue also ignores rows whose value is NULL. A
// NULL order marks a group no row has reached.
func maxByDef(args []types.Type, nonNullValue bool) (*AggregateDef, error) {
	if len(args) != 3 {
		name := "max_by"
		if nonNullValue {
			name = "max_by_non_null"
		}
		return nil, moerr.NewInternalErrorNoCtxf("%s requires value, order, and tie arguments", name)
	}
	orderCmp, tieCmp := compareVectorValue(args[1]), compareVectorValue(args[2])
	// wins reports whether candidate row cr beats current row y.
	wins := func(candidate []*vector.Vector, cr [3]int, current []*vector.Vector, y int) bool {
		if cmp := orderCmp(candidate[1].GetRawBytesAt(cr[1]), current[1].GetRawBytesAt(y)); cmp != 0 {
			return cmp > 0
		}
		if cmp := compareNullable(candidate[2], cr[2], current[2], y, tieCmp); cmp != 0 {
			return cmp > 0
		}
		// A caller-supplied tie should normally be unique. The value bytes are
		// a final deterministic fallback so partial aggregation merge order
		// cannot change the result when it is not.
		return compareNullable(candidate[0], cr[0], current[0], y, bytes.Compare) > 0
	}
	update := func(s *States, group uint64, candidate []*vector.Vector, cr [3]int) error {
		x, y := s.Pos(group)
		current := s.Columns(x)
		if current[1].IsNull(uint64(y)) || wins(candidate, cr, current, y) {
			return copyMaxByWinner(s, current, y, candidate, cr)
		}
		return nil
	}
	def := &AggregateDef{
		Args:   slices.Clone(args),
		Result: args[0],
		State: []StateColumn{
			{Type: args[0], Init: InitNull},
			{Type: args[1], Init: InitNull},
			{Type: args[2], Init: InitNull},
		},
		Step: func(s *States, offset int, groups []uint64, vecs []*vector.Vector) error {
			if len(vecs) != 3 {
				return moerr.NewInternalErrorNoCtx("max_by requires three input vectors")
			}
			for i, group := range groups {
				if group == GroupNotMatched {
					continue
				}
				row := offset + i
				rows := [3]int{row, row, row}
				for column := range rows {
					if vecs[column].IsConst() {
						rows[column] = 0
					}
				}
				if vecs[1].IsNull(uint64(rows[1])) || nonNullValue && vecs[0].IsNull(uint64(rows[0])) {
					continue
				}
				if err := update(s, group-1, vecs, rows); err != nil {
					return err
				}
			}
			return nil
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			for i, group := range groups {
				if group == GroupNotMatched {
					continue
				}
				x2, y2 := src.Pos(uint64(srcOffset + i))
				candidate := src.Columns(x2)
				if candidate[1].IsNull(uint64(y2)) {
					continue
				}
				if err := update(dst, group-1, candidate, [3]int{y2, y2, y2}); err != nil {
					return err
				}
			}
			return nil
		},
		Final: func(s *States, chunk int) (*vector.Vector, error) {
			return resultRows(s.TakeColumn(chunk, 0)), nil
		},
	}
	if slices.ContainsFunc(args, types.Type.IsVarlen) {
		def.Props.VarlenaGrowth = GrowthArgBytes
	}
	return def, nil
}

// copyMaxByWinner copies candidate row cr over the state row y. It reserves
// every varlena value before it changes any column, so a failed allocation
// cannot leave a mixed winner.
func copyMaxByWinner(s *States, dst []*vector.Vector, y int, src []*vector.Vector, cr [3]int) error {
	mp := s.MPool()
	for i := range dst {
		if !dst[i].GetType().IsVarlen() || src[i].IsNull(uint64(cr[i])) {
			continue
		}
		if value := src[i].GetRawBytesAt(cr[i]); len(value) > types.VarlenaInlineSize {
			if err := dst[i].PreExtendWithArea(0, len(value), mp); err != nil {
				return err
			}
		}
	}
	for i := range dst {
		if src[i].IsNull(uint64(cr[i])) {
			dst[i].SetNull(uint64(y))
			continue
		}
		if err := dst[i].SetRawBytesAtFromAndUnsetNull(y, src[i], cr[i], mp); err != nil {
			return err
		}
	}
	return nil
}

// compareNullable orders NULL below every value.
func compareNullable(a *vector.Vector, ai int, b *vector.Vector, bi int, cmp func(x, y []byte) int) int {
	an, bn := a.IsNull(uint64(ai)), b.IsNull(uint64(bi))
	switch {
	case an && bn:
		return 0
	case an:
		return -1
	case bn:
		return 1
	}
	return cmp(a.GetRawBytesAt(ai), b.GetRawBytesAt(bi))
}

// compareVectorValue returns the ascending comparison of encoded values of
// type typ.
func compareVectorValue(typ types.Type) func(x, y []byte) int {
	switch typ.Oid {
	case types.T_bool:
		return func(x, y []byte) int { return types.BoolAscCompare(types.DecodeBool(x), types.DecodeBool(y)) }
	case types.T_int8:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeInt8(x), types.DecodeInt8(y)) }
	case types.T_int16:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeInt16(x), types.DecodeInt16(y)) }
	case types.T_int32:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeInt32(x), types.DecodeInt32(y)) }
	case types.T_int64:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeInt64(x), types.DecodeInt64(y)) }
	case types.T_uint8:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeUint8(x), types.DecodeUint8(y)) }
	case types.T_uint16:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeUint16(x), types.DecodeUint16(y)) }
	case types.T_uint32:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeUint32(x), types.DecodeUint32(y)) }
	case types.T_uint64, types.T_bit:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeUint64(x), types.DecodeUint64(y)) }
	case types.T_float32:
		return func(x, y []byte) int {
			return compareFloat64(float64(types.DecodeFloat32(x)), float64(types.DecodeFloat32(y)))
		}
	case types.T_float64:
		return func(x, y []byte) int { return compareFloat64(types.DecodeFloat64(x), types.DecodeFloat64(y)) }
	case types.T_date:
		return func(x, y []byte) int { return types.GenericAscCompare(types.DecodeDate(x), types.DecodeDate(y)) }
	case types.T_datetime:
		return func(x, y []byte) int {
			return types.GenericAscCompare(types.DecodeDatetime(x), types.DecodeDatetime(y))
		}
	case types.T_timestamp:
		return func(x, y []byte) int {
			return types.GenericAscCompare(types.DecodeTimestamp(x), types.DecodeTimestamp(y))
		}
	case types.T_time:
		return func(x, y []byte) int {
			return types.GenericAscCompare(types.DecodeFixed[types.Time](x), types.DecodeFixed[types.Time](y))
		}
	case types.T_year:
		return func(x, y []byte) int {
			return types.GenericAscCompare(types.DecodeFixed[types.MoYear](x), types.DecodeFixed[types.MoYear](y))
		}
	case types.T_decimal64:
		return func(x, y []byte) int { return types.DecodeDecimal64(x).Compare(types.DecodeDecimal64(y)) }
	case types.T_decimal128:
		return func(x, y []byte) int { return types.DecodeDecimal128(x).Compare(types.DecodeDecimal128(y)) }
	case types.T_decimal256:
		return func(x, y []byte) int { return types.DecodeDecimal256(x).Compare(types.DecodeDecimal256(y)) }
	case types.T_uuid:
		return func(x, y []byte) int { return types.DecodeUuid(x).Compare(types.DecodeUuid(y)) }
	default:
		return bytes.Compare
	}
}

func compareFloat64(a, b float64) int {
	aNaN, bNaN := math.IsNaN(a), math.IsNaN(b)
	if aNaN || bNaN {
		switch {
		case aNaN && bNaN:
			return types.GenericAscCompare(math.Float64bits(a), math.Float64bits(b))
		case aNaN:
			return 1
		default:
			return -1
		}
	}
	return types.GenericAscCompare(a, b)
}
