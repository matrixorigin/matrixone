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
	"encoding/binary"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type bitOp int8

const (
	bitXor bitOp = iota
	bitAnd
	bitOr
)

// MaxBitwiseAggregateOperandBytes is the largest binary-string operand width
// accepted by MySQL's bitwise aggregate functions.
const MaxBitwiseAggregateOperandBytes int32 = 511

// IsBitwiseAggregateOperandTooWide reports whether a binary-string operand
// exceeds the width accepted by MySQL's bitwise aggregate functions.
// The caller must provide a type whose Width is a proven maximum result size;
// generic VARBINARY capacity is not such a proof.
func IsBitwiseAggregateOperandTooWide(param types.Type) bool {
	return (param.Oid == types.T_binary || param.Oid == types.T_varbinary || param.Oid == types.T_blob) &&
		param.Width > MaxBitwiseAggregateOperandBytes
}

func (op bitOp) compute(a, b uint64) uint64 {
	switch op {
	case bitXor:
		return a ^ b
	case bitAnd:
		return a & b
	case bitOr:
		return a | b
	default:
		panic(moerr.NewInternalErrorNoCtxf("unsupported bit operation %d", op))
	}
}

func (op bitOp) computeBytes(a, b []byte) ([]byte, error) {
	var err error
	switch op {
	case bitXor:
		err = types.BitXor(a, a, b)
	case bitAnd:
		err = types.BitAnd(a, a, b)
	case bitOr:
		err = types.BitOr(a, a, b)
	default:
		panic(moerr.NewInternalErrorNoCtxf("unsupported bit operation %d", op))
	}
	return a, err
}

// bytesAbsorbed reports whether value is the absorbing state of op. XOR has
// none; in particular, an all-zero XOR state must keep consuming every byte.
func (op bitOp) bytesAbsorbed(value []byte) bool {
	switch op {
	case bitAnd:
		var any byte
		for _, b := range value {
			any |= b
		}
		return any == 0
	case bitOr:
		all := byte(0xff)
		for _, b := range value {
			all &= b
		}
		return all == 0xff
	case bitXor:
		return false
	default:
		panic(moerr.NewInternalErrorNoCtxf("unsupported bit operation %d", op))
	}
}

// computeBytesTracked computes one non-NULL operand and reports whether the
// resulting state is absorbing. Width mismatches keep the existing error path.
func (op bitOp) computeBytesTracked(a, b []byte) (bool, error) {
	if len(a) != len(b) {
		_, err := op.computeBytes(a, b)
		return false, err
	}
	switch op {
	case bitAnd:
		var any uint64
		i := 0
		for ; i+8 <= len(a); i += 8 {
			v := binary.LittleEndian.Uint64(a[i:]) & binary.LittleEndian.Uint64(b[i:])
			binary.LittleEndian.PutUint64(a[i:], v)
			any |= v
		}
		var tail byte
		for ; i < len(a); i++ {
			a[i] &= b[i]
			tail |= a[i]
		}
		return any == 0 && tail == 0, nil
	case bitOr:
		all := ^uint64(0)
		i := 0
		for ; i+8 <= len(a); i += 8 {
			v := binary.LittleEndian.Uint64(a[i:]) | binary.LittleEndian.Uint64(b[i:])
			binary.LittleEndian.PutUint64(a[i:], v)
			all &= v
		}
		tail := byte(0xff)
		for ; i < len(a); i++ {
			a[i] |= b[i]
			tail &= a[i]
		}
		return all == ^uint64(0) && tail == 0xff, nil
	case bitXor:
		_, err := op.computeBytes(a, b)
		return false, err
	default:
		panic(moerr.NewInternalErrorNoCtxf("unsupported bit operation %d", op))
	}
}

func init() {
	RegisterAggregate(AggIdOfBitXor, bitOpFactory(bitXor))
	RegisterAggregate(AggIdOfBitAnd, bitOpFactory(bitAnd))
	RegisterAggregate(AggIdOfBitOr, bitOpFactory(bitOr))
}

func bitOpFactory(op bitOp) AggregateFactory {
	return func(args []types.Type) (*AggregateDef, error) {
		if len(args) != 1 {
			return nil, moerr.NewInternalErrorNoCtx("bit operations take one argument")
		}
		param := args[0]
		switch param.Oid {
		case types.T_int8:
			return bitOpFixedDef[int8](param, op), nil
		case types.T_int16:
			return bitOpFixedDef[int16](param, op), nil
		case types.T_int32:
			return bitOpFixedDef[int32](param, op), nil
		case types.T_int64:
			return bitOpFixedDef[int64](param, op), nil
		case types.T_uint8:
			return bitOpFixedDef[uint8](param, op), nil
		case types.T_uint16:
			return bitOpFixedDef[uint16](param, op), nil
		case types.T_uint32:
			return bitOpFixedDef[uint32](param, op), nil
		case types.T_uint64, types.T_bit:
			return bitOpFixedDef[uint64](param, op), nil
		case types.T_binary, types.T_varbinary, types.T_blob:
			return bitOpBytesDef(param, op), nil
		default:
			return nil, moerr.NewInternalErrorNoCtxf(
				"unsupported parameter type %s for bit operations", param.String())
		}
	}
}

// bitOpFixedDef folds integers into a uint64 state. A group no row reached is
// NULL in state and the operation's neutral value in the result.
func bitOpFixedDef[T types.Ints | types.UInts](param types.Type, op bitOp) *AggregateDef {
	u64 := types.T_uint64.ToType()
	return &AggregateDef{
		Args:   []types.Type{param},
		Result: u64,
		State:  []StateColumn{{Type: u64, Init: InitNull}},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			vec := args[0]
			lastX := -1
			var aggs []uint64
			var aggVec *vector.Vector
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				idx := uint64(i) + uint64(offset)
				if vec.IsNull(idx) {
					continue
				}
				x, y := s.Pos(grp - 1)
				if x != lastX {
					lastX = x
					aggVec = s.Column(x, 0)
					aggs = vector.MustFixedColNoTypeCheck[uint64](aggVec)
				}
				value := uint64(vector.GetFixedAtNoTypeCheck[T](vec, int(idx)))
				if aggVec.IsNull(uint64(y)) {
					aggVec.UnsetNull(uint64(y))
					aggs[y] = value
				} else {
					aggs[y] = op.compute(aggs[y], value)
				}
			}
			return nil
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				x1, y1 := dst.Pos(grp - 1)
				x2, y2 := src.Pos(uint64(srcOffset + i))
				from := src.Column(x2, 0)
				if from.IsNull(uint64(y2)) {
					continue
				}
				to := dst.Column(x1, 0)
				value := vector.MustFixedColNoTypeCheck[uint64](from)[y2]
				aggs := vector.MustFixedColNoTypeCheck[uint64](to)
				if to.IsNull(uint64(y1)) {
					to.UnsetNull(uint64(y1))
					aggs[y1] = value
				} else {
					aggs[y1] = op.compute(aggs[y1], value)
				}
			}
			return nil
		},
		Final: func(s *States, chunk int, out *vector.Vector) error {
			// MySQL: BIT_AND of no rows is all bits set; BIT_OR and BIT_XOR
			// are 0. The result is never NULL.
			var neutral uint64
			if op == bitAnd {
				neutral = math.MaxUint64
			}
			state := s.Column(chunk, 0)
			aggs := vector.MustFixedColNoTypeCheck[uint64](state)
			for j := range s.Rows(chunk) {
				value := aggs[j]
				if state.IsNull(uint64(j)) {
					value = neutral
				}
				if err := vector.AppendFixed(out, value, false, out.MPool()); err != nil {
					return err
				}
			}
			return nil
		},
	}
}

// bitOpBytesDef folds binary strings into a state of the argument type. The
// first value of a group is copied; later values update it in place.
func bitOpBytesDef(param types.Type, op bitOp) *AggregateDef {
	isBlob := param.Oid == types.T_blob
	validate := func(value []byte) error {
		if isBlob && len(value) > int(MaxBitwiseAggregateOperandBytes) {
			return moerr.NewInvalidBitwiseAggregateOperandsSizeNoCtx()
		}
		return nil
	}
	fold := func(to *vector.Vector, y int, value []byte, mp *mpool.MPool) error {
		if err := validate(value); err != nil {
			return err
		}
		if to.IsNull(uint64(y)) {
			if err := vector.SetBytesAt(to, y, value, mp); err != nil {
				return err
			}
			to.UnsetNull(uint64(y))
			return nil
		}
		// computeBytes updates the state in place.
		_, err := op.computeBytes(to.GetBytesAt(y), value)
		return err
	}
	foldStep := func(to *vector.Vector, y int, value []byte, mp *mpool.MPool, absorbed bool) (bool, error) {
		if err := validate(value); err != nil {
			return false, err
		}
		if to.IsNull(uint64(y)) {
			if err := vector.SetBytesAt(to, y, value, mp); err != nil {
				return false, err
			}
			to.UnsetNull(uint64(y))
			return op.bytesAbsorbed(value), nil
		}
		current := to.GetBytesAt(y)
		if absorbed && len(current) == len(value) {
			return true, nil
		}
		// An absorbing state still takes the mismatch path to preserve the error.
		return op.computeBytesTracked(current, value)
	}
	return &AggregateDef{
		Args:   []types.Type{param},
		Result: param,
		State:  []StateColumn{{Type: param, Init: InitNull}},
		Props:  AggregateProps{VarlenaGrowth: GrowthArgBytes},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			if op != bitXor {
				// Group IDs are nonzero. A collision only discards the cached
				// absorbing state and repeats work; it cannot change the result.
				var cacheGroups [256]uint64
				var cacheAbsorbed [256]bool
				for i, grp := range groups {
					if grp == GroupNotMatched {
						continue
					}
					idx := offset + i
					if args[0].IsNull(uint64(idx)) {
						continue
					}
					x, y := s.Pos(grp - 1)
					state := s.Column(x, 0)
					slot := (grp ^ (grp >> 8)) & 255
					absorbed := false
					if cacheGroups[slot] == grp {
						absorbed = cacheAbsorbed[slot]
					} else {
						cacheGroups[slot] = grp
						if !state.IsNull(uint64(y)) {
							absorbed = op.bytesAbsorbed(state.GetBytesAt(y))
						}
					}
					nextAbsorbed, err := foldStep(state, y, args[0].GetBytesAt(idx), s.MPool(), absorbed)
					cacheAbsorbed[slot] = nextAbsorbed
					if err != nil {
						return err
					}
				}
				return nil
			}
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				idx := offset + i
				if args[0].IsNull(uint64(idx)) {
					continue
				}
				x, y := s.Pos(grp - 1)
				if err := fold(s.Column(x, 0), y, args[0].GetBytesAt(idx), s.MPool()); err != nil {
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
				value := from.GetBytesAt(y2)
				if dst == src {
					// SetBytesAt may reallocate the area value points into.
					value = bytes.Clone(value)
				}
				x1, y1 := dst.Pos(grp - 1)
				if err := fold(dst.Column(x1, 0), y1, value, dst.MPool()); err != nil {
					return err
				}
			}
			return nil
		},
		Final: func(s *States, chunk int, out *vector.Vector) error {
			width := param.Width
			if width < 0 {
				return moerr.NewInternalErrorNoCtxf(
					"invalid binary bit aggregate width %d", width)
			}
			// MySQL: the neutral value of an empty group has the argument's
			// byte length: 0xFF bytes for BIT_AND, 0x00 for BIT_OR and BIT_XOR.
			// The result is never NULL.
			fill := byte(0x00)
			if op == bitAnd {
				fill = 0xFF
			}
			neutral := bytes.Repeat([]byte{fill}, int(width))
			state := s.Column(chunk, 0)
			for j := range s.Rows(chunk) {
				value := neutral
				if !state.IsNull(uint64(j)) {
					value = state.GetBytesAt(j)
				}
				if err := vector.AppendBytes(out, value, false, out.MPool()); err != nil {
					return err
				}
			}
			return nil
		},
	}
}
