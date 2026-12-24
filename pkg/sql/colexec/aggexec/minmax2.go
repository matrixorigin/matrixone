// Copyright 2021 - 2022 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func init() {
	RegisterAggregate(AggIdOfMin, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		return minMaxDef(args, true)
	}))
	RegisterAggregate(AggIdOfMax, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		return minMaxDef(args, false)
	}))
}

// pick returns asc for MIN and desc for MAX.
func pick[F any](isMin bool, asc, desc F) F {
	if isMin {
		return asc
	}
	return desc
}

// minMaxDef is MIN or MAX of one argument: the state is the current winner,
// NULL until a non-NULL value arrives, and it is the result.
func minMaxDef(args []types.Type, isMin bool) (*AggregateDef, error) {
	if len(args) != 1 {
		return nil, moerr.NewInternalErrorNoCtx("min / max take one argument")
	}
	param := args[0]
	if param.Oid.IsRune() {
		return runeMinMaxDef(param, isMin)
	}
	// typeswitch:partial minMaxTypeCheck widens bf16/float16/float8/float4 to float32 before
	// binding, and only vecf32/vecf64 have an array comparator here
	switch param.Oid {
	case types.T_bool:
		return fixedMinMaxDef(param, pick(isMin, types.BoolAscCompare, types.BoolDescCompare)), nil
	case types.T_bit:
		return orderedMinMaxDef[uint64](param, isMin), nil
	case types.T_int8:
		return orderedMinMaxDef[int8](param, isMin), nil
	case types.T_int16:
		return orderedMinMaxDef[int16](param, isMin), nil
	case types.T_int32:
		return orderedMinMaxDef[int32](param, isMin), nil
	case types.T_int64:
		return orderedMinMaxDef[int64](param, isMin), nil
	case types.T_uint8:
		return orderedMinMaxDef[uint8](param, isMin), nil
	case types.T_uint16:
		return orderedMinMaxDef[uint16](param, isMin), nil
	case types.T_uint32:
		return orderedMinMaxDef[uint32](param, isMin), nil
	case types.T_uint64:
		return orderedMinMaxDef[uint64](param, isMin), nil
	case types.T_float32:
		return orderedMinMaxDef[float32](param, isMin), nil
	case types.T_float64:
		return orderedMinMaxDef[float64](param, isMin), nil
	case types.T_date:
		return orderedMinMaxDef[types.Date](param, isMin), nil
	case types.T_datetime:
		return orderedMinMaxDef[types.Datetime](param, isMin), nil
	case types.T_time:
		return orderedMinMaxDef[types.Time](param, isMin), nil
	case types.T_timestamp:
		return orderedMinMaxDef[types.Timestamp](param, isMin), nil
	case types.T_year:
		return orderedMinMaxDef[types.MoYear](param, isMin), nil
	case types.T_decimal64:
		return fixedMinMaxDef(param, pick(isMin, types.Decimal64AscCompare, types.Decimal64DescCompare)), nil
	case types.T_decimal128:
		return fixedMinMaxDef(param, pick(isMin, types.Decimal128AscCompare, types.Decimal128DescCompare)), nil
	case types.T_decimal256:
		return fixedMinMaxDef(param, pick(isMin, types.Decimal256AscCompare, types.Decimal256DescCompare)), nil
	case types.T_uuid:
		return fixedMinMaxDef(param, pick(isMin, types.UuidAscCompare, types.UuidDescCompare)), nil
	case types.T_enum:
		return orderedMinMaxDef[types.Enum](param, isMin), nil
	case types.T_char, types.T_varchar, types.T_text:
		return bytesMinMaxDef(param, isMin, textOrderCompare(textMinMaxOrder(param), param)), nil
	case types.T_blob, types.T_binary, types.T_varbinary, types.T_datalink:
		return bytesMinMaxDef(param, isMin, bytes.Compare), nil
	case types.T_json:
		def := bytesMinMaxDef(param, isMin, compareJSONBytes)
		def.Props.StatsSeed = seedJSONMinMax
		return def, nil
	case types.T_array_float32:
		return bytesMinMaxDef(param, isMin, func(x, y []byte) int {
			return types.CompareArrayFromBytes[float32](x, y, false)
		}), nil
	case types.T_array_float64:
		return bytesMinMaxDef(param, isMin, func(x, y []byte) int {
			return types.CompareArrayFromBytes[float64](x, y, false)
		}), nil
	}
	return nil, moerr.NewInternalErrorNoCtxf("unsupported type '%v' for min/max", param.Oid)
}

func orderedMinMaxDef[T types.OrderedT](param types.Type, isMin bool) *AggregateDef {
	return fixedMinMaxDef(param, pick(isMin, types.GenericAscCompare[T], types.GenericDescCompare[T]))
}

// fixedMinMaxDef keeps, per group, the value v with the least comp(v, _).
func fixedMinMaxDef[T types.FixedSizeT](param types.Type, comp func(T, T) int) *AggregateDef {
	return &AggregateDef{
		Args:   []types.Type{param},
		Result: param,
		State:  []StateColumn{{Type: param, Init: InitNull}},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			minMaxFixedStep(s, offset, groups, args[0], comp)
			return nil
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				x2, y2 := src.Pos(uint64(srcOffset + i))
				from := src.Column(x2, 0)
				if from.IsNull(uint64(y2)) {
					continue
				}
				x1, y1 := dst.Pos(grp - 1)
				minMaxFixedUpdate(dst.Column(x1, 0), y1, chunkArr[T](from)[y2], comp)
			}
			return nil
		},
		Props: AggregateProps{
			StatsSeed: func(seed *States, value any) error {
				v, ok := value.(T)
				if !ok {
					return moerr.NewInternalErrorNoCtxf("invalid extra information type %T", value)
				}
				minMaxFixedUpdate(seed.Column(0, 0), 0, v, comp)
				return nil
			},
		},
	}
}

// minMaxFixedUpdate folds value into row y of a fixed-width state column.
func minMaxFixedUpdate[T types.FixedSizeT](state *vector.Vector, y int, value T, comp func(T, T) int) {
	values := chunkArr[T](state)
	if state.IsNull(uint64(y)) {
		state.UnsetNull(uint64(y))
		values[y] = value
	} else if comp(value, values[y]) < 0 {
		values[y] = value
	}
}

// minMaxFixedStep folds a batch. A batch usually routes many rows to few
// groups, so it first reduces the rows in a small local table and then
// updates each group's state once.
func minMaxFixedStep[T types.FixedSizeT](
	s *States, offset int, groups []uint64, vec *vector.Vector, comp func(T, T) int,
) {
	n := len(groups)
	if n == 0 {
		return
	}
	vals, selection, isConst := fixedAggregateInput[T](vec)
	hasNull := vec.HasNull()
	valueAt := func(row int) T {
		if isConst {
			if selection != nil {
				return vals[selection[row]]
			}
			return vals[0]
		}
		return vals[row]
	}

	// A few rows go straight to their groups: setting up the table costs more.
	const directRows = 16
	if n <= directRows {
		for i, grp := range groups {
			row := offset + i
			if grp == GroupNotMatched || (hasNull && vec.IsNull(uint64(row))) {
				continue
			}
			x, y := s.Pos(grp - 1)
			minMaxFixedUpdate(s.Column(x, 0), y, valueAt(row), comp)
		}
		return
	}

	const slotEmpty = 0xFF
	const maxSlots = 255
	var slotOf [256]uint8
	var localVals [maxSlots]T
	var localGrps [maxSlots]uint64
	nSlots := 0
	for i := range slotOf {
		slotOf[i] = slotEmpty
	}

	for i := 0; i < n; i++ {
		grp := groups[i]
		if grp == GroupNotMatched {
			continue
		}
		row := offset + i
		if hasNull && vec.IsNull(uint64(row)) {
			continue
		}
		g := grp - 1
		value := valueAt(row)
		h := uint8(g) ^ uint8(g>>8)
		for {
			slot := slotOf[h]
			if slot == slotEmpty {
				if nSlots >= maxSlots {
					x, y := s.Pos(g)
					minMaxFixedUpdate(s.Column(x, 0), y, value, comp)
					break
				}
				slot = uint8(nSlots)
				slotOf[h] = slot
				localGrps[nSlots] = g
				localVals[nSlots] = value
				nSlots++
				break
			}
			if localGrps[slot] == g {
				if comp(value, localVals[slot]) < 0 {
					localVals[slot] = value
				}
				break
			}
			h++
		}
	}

	for slot := 0; slot < nSlots; slot++ {
		x, y := s.Pos(localGrps[slot])
		minMaxFixedUpdate(s.Column(x, 0), y, localVals[slot], comp)
	}
}

// bytesMinMaxDef keeps, per group, the value v with the least comp(v, _),
// in comparison order asc for MIN and its reverse for MAX.
func bytesMinMaxDef(param types.Type, isMin bool, asc func(x, y []byte) int) *AggregateDef {
	comp := asc
	if !isMin {
		comp = func(x, y []byte) int { return -asc(x, y) }
	}
	return &AggregateDef{
		Args:   []types.Type{param},
		Result: param,
		State:  []StateColumn{{Type: param, Init: InitNull}},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			vec := args[0]
			if vec.IsConst() {
				if vec.IsConstNull() {
					return nil
				}
				value := vec.GetBytesAt(0)
				// Group IDs are nonzero. This bounded call-local cache may lose a
				// group on collision, which only repeats work and cannot change the result.
				var seen [256]uint64
				for _, grp := range groups {
					if grp == GroupNotMatched {
						continue
					}
					slot := (grp ^ (grp >> 8)) & 255
					if seen[slot] == grp {
						continue
					}
					seen[slot] = grp
					x, y := s.Pos(grp - 1)
					state := s.Column(x, 0)
					if !state.IsNull(uint64(y)) && bytes.Equal(value, state.GetBytesAt(y)) {
						continue
					}
					if err := minMaxBytesUpdate(s, state, y, vec, 0, comp); err != nil {
						return err
					}
				}
				return nil
			}
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				row := offset + i
				if vec.IsNull(uint64(row)) {
					continue
				}
				x, y := s.Pos(grp - 1)
				if err := minMaxBytesUpdate(s, s.Column(x, 0), y, vec, row, comp); err != nil {
					return err
				}
			}
			return nil
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				x2, y2 := src.Pos(uint64(srcOffset + i))
				from := src.Column(x2, 0)
				if from.IsNull(uint64(y2)) {
					continue
				}
				x1, y1 := dst.Pos(grp - 1)
				if err := minMaxBytesUpdate(dst, dst.Column(x1, 0), y1, from, y2, comp); err != nil {
					return err
				}
			}
			return nil
		},
		Props: AggregateProps{
			VarlenaGrowth: GrowthArgBytes,
			StatsSeed: func(seed *States, value any) error {
				raw, ok := value.([]byte)
				if !ok {
					return moerr.NewInternalErrorNoCtxf("invalid extra information type %T", value)
				}
				return seedBytes(seed, raw)
			},
		},
	}
}

// minMaxBytesUpdate folds from[row] into row y of a varlena state column.
// The vector copies the value first when from is the state column itself.
func minMaxBytesUpdate(
	s *States, state *vector.Vector, y int, from *vector.Vector, row int, comp func(x, y []byte) int,
) error {
	if state.IsNull(uint64(y)) {
		return state.SetRawBytesAtFromAndUnsetNull(y, from, row, s.MPool())
	}
	if comp(from.GetBytesAt(row), state.GetBytesAt(y)) < 0 {
		return vector.SetBytesAtFrom(state, y, from, row, s.MPool())
	}
	return nil
}

func seedBytes(seed *States, raw []byte) error {
	state := seed.Column(0, 0)
	if err := vector.SetBytesAt(state, 0, raw, seed.MPool()); err != nil {
		return err
	}
	state.UnsetNull(0)
	return nil
}

// seedJSONMinMax checks a JSON statistics value before storing it: the hot
// comparison trusts the values it is given.
func seedJSONMinMax(seed *States, value any) error {
	raw, ok := value.([]byte)
	if !ok {
		return moerr.NewInternalErrorNoCtxf("invalid extra information type %T", value)
	}
	if len(raw) == 0 ||
		!bytejson.IsValidByteJson(bytejson.ByteJson{Type: bytejson.TpCode(raw[0]), Data: raw[1:]}) {
		return moerr.NewInvalidInputNoCtx("invalid JSON extra information")
	}
	return seedBytes(seed, raw)
}

// compareJSONBytes is used only after vector/extra admission has established
// complete ByteJSON values. Keeping the hot comparison on the trusted path
// avoids recursively validating every candidate in every Fill call.
func compareJSONBytes(x, y []byte) int {
	left := bytejson.ByteJson{Type: bytejson.TpCode(x[0]), Data: x[1:]}
	right := bytejson.ByteJson{Type: bytejson.TpCode(y[0]), Data: y[1:]}
	return bytejson.CompareByteJsonTrusted(left, right)
}

// textOrder is the order MIN / MAX use for text of a collation.
type textOrder uint8

const (
	textOrderBytes textOrder = iota
	textOrderUnicode
	textOrderUTF8mb4Bin
	textOrderGeneralCI
)

// textMinMaxOrder returns the order of MIN / MAX of text of type param.
func textMinMaxOrder(param types.Type) textOrder {
	switch {
	case param.Charset == types.CharsetBinary ||
		param.Charset == types.CharsetLegacy:
		return textOrderBytes
	case types.IsUnicodeCollation(param.Charset):
		return textOrderUnicode
	case param.Charset == types.CharsetUTF8MB4Bin:
		return textOrderUTF8mb4Bin
	}
	return textOrderGeneralCI
}

// textOrderCompare returns the ascending comparison of text of type param in
// order o.
func textOrderCompare(o textOrder, param types.Type) func(x, y []byte) int {
	switch o {
	case textOrderUnicode:
		return func(x, y []byte) int { return types.CompareStringValues(param, x, y) }
	case textOrderUTF8mb4Bin:
		return compareUTF8mb4Bin
	case textOrderGeneralCI:
		return collation.CompareGeneralCI
	}
	return bytes.Compare
}
