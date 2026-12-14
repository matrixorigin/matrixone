// Copyright 2024 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

var AvgTwCacheSupportedTypes = []types.T{
	types.T_bit,
	types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
	types.T_int8, types.T_int16, types.T_int32, types.T_int64,
	types.T_float32, types.T_float64,
	types.T_decimal64, types.T_decimal128,
}

func AvgTwCacheReturnType(typs []types.Type) types.Type {
	switch typs[0].Oid {
	case types.T_decimal64, types.T_decimal128:
		s := int32(12)
		if s < typs[0].Scale {
			s = typs[0].Scale
		}
		if s > typs[0].Scale+6 {
			s = typs[0].Scale + 6
		}
		return types.New(types.T_varchar, types.MaxVarcharLen, s)
	default:
		return types.T_char.ToType()
	}
}

func init() {
	// The time-window stages fold every row: DISTINCT is ignored.
	RegisterAggregate(AggIdOfAvgTwCache, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		if len(args) != 1 {
			return nil, moerr.NewInternalErrorNoCtx("avg_tw_cache takes one argument")
		}
		return avgTwCacheDef(args[0])
	}))
	RegisterAggregate(AggIdOfAvgTwResult, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		if len(args) != 1 {
			return nil, moerr.NewInternalErrorNoCtx("avg_tw_result takes one argument")
		}
		return avgTwResultDef(args[0])
	}))
}

func avgTwCacheDef(param types.Type) (*AggregateDef, error) {
	// typeswitch:partial AvgTwCacheSupportedTypes lists the arguments
	switch param.Oid {
	case types.T_bit, types.T_uint64:
		return avgTwCacheNumericDef[uint64](param), nil
	case types.T_int8:
		return avgTwCacheNumericDef[int8](param), nil
	case types.T_int16:
		return avgTwCacheNumericDef[int16](param), nil
	case types.T_int32:
		return avgTwCacheNumericDef[int32](param), nil
	case types.T_int64:
		return avgTwCacheNumericDef[int64](param), nil
	case types.T_uint8:
		return avgTwCacheNumericDef[uint8](param), nil
	case types.T_uint16:
		return avgTwCacheNumericDef[uint16](param), nil
	case types.T_uint32:
		return avgTwCacheNumericDef[uint32](param), nil
	case types.T_float32:
		return avgTwCacheNumericDef[float32](param), nil
	case types.T_float64:
		return avgTwCacheNumericDef[float64](param), nil
	case types.T_decimal64:
		return avgTwCacheDecimalDef(param, types.Decimal128.Add64), nil
	case types.T_decimal128:
		return avgTwCacheDecimalDef(param, types.Decimal128.Add128), nil
	}
	return nil, moerr.NewInternalErrorNoCtxf("unsupported type '%v' for avg_tw_cache", param.Oid)
}

// avgTwCacheNumericDef keeps a float64 sum and a count, NULL until a row
// reaches the group. Its result packs them into 16 bytes, which
// avg_tw_result reads.
func avgTwCacheNumericDef[A numeric](param types.Type) *AggregateDef {
	return &AggregateDef{
		Name:   "avg_tw_cache",
		Args:   []types.Type{param},
		Result: AvgTwCacheReturnType([]types.Type{param}),
		State: []StateColumn{
			{Type: types.T_float64.ToType(), Init: InitNull},
			{Type: types.T_int64.ToType(), Init: InitNull},
		},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			vec := args[0]
			var c sumCountCols[float64]
			return avgTwStep(s.ae, offset, groups, vec, func(x, y, row int) error {
				c.at(s.ae, x)
				c.sums[y] += float64(vector.GetFixedAtNoTypeCheck[A](vec, row))
				c.cnts[y]++
				return nil
			})
		},
		Combine: avgTwCombine(func(dst, src *float64, _ bool) error {
			*dst += *src
			return nil
		}),
		Final: func(s *States, chunk int, out *vector.Vector) error {
			return avgTwAppendPacked(s.ae, chunk, out, func(j int, buf []byte) []byte {
				sum := vector.MustFixedColNoTypeCheck[float64](s.ae.state[chunk].vecs[0])[j]
				cnt := vector.MustFixedColNoTypeCheck[int64](s.ae.state[chunk].vecs[1])[j]
				buf = append(buf, types.EncodeFloat64(&sum)...)
				return append(buf, types.EncodeInt64(&cnt)...)
			})
		},
	}
}

// avgTwCacheDecimalDef keeps a DECIMAL128 sum and a count, NULL until a row
// reaches the group. Its result packs them and the argument scale into 28
// bytes, which avg_tw_result reads.
func avgTwCacheDecimalDef[A types.Decimal64 | types.Decimal128](
	param types.Type, add func(types.Decimal128, A) (types.Decimal128, error),
) *AggregateDef {
	scale := param.Scale
	return &AggregateDef{
		Name:   "avg_tw_cache",
		Args:   []types.Type{param},
		Result: AvgTwCacheReturnType([]types.Type{param}),
		State: []StateColumn{
			{Type: types.T_decimal128.ToType(), Init: InitNull},
			{Type: types.T_int64.ToType(), Init: InitNull},
		},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			vec := args[0]
			var c sumCountCols[types.Decimal128]
			return avgTwStep(s.ae, offset, groups, vec, func(x, y, row int) (err error) {
				c.at(s.ae, x)
				c.sums[y], err = add(c.sums[y], vector.GetFixedAtNoTypeCheck[A](vec, row))
				c.cnts[y]++
				return err
			})
		},
		Combine: avgTwCombine(addDecimal128Sum),
		Final: func(s *States, chunk int, out *vector.Vector) error {
			return avgTwAppendPacked(s.ae, chunk, out, func(j int, buf []byte) []byte {
				sum := vector.MustFixedColNoTypeCheck[types.Decimal128](s.ae.state[chunk].vecs[0])[j]
				cnt := vector.MustFixedColNoTypeCheck[int64](s.ae.state[chunk].vecs[1])[j]
				buf = append(buf, types.EncodeUint64(&sum.B0_63)...)
				buf = append(buf, types.EncodeUint64(&sum.B64_127)...)
				buf = append(buf, types.EncodeInt64(&cnt)...)
				return append(buf, types.EncodeInt32(&scale)...)
			})
		},
	}
}

// addDecimal128Sum adds src to dst; first means dst is still NULL.
func addDecimal128Sum(dst, src *types.Decimal128, first bool) (err error) {
	if first {
		*dst = *src
		return nil
	}
	*dst, err = dst.Add128(*src)
	return err
}

// avgTwStep calls add(x, y, row) for each non-NULL row of vec that reaches
// a group, at chunk x and row y of the state, after making every state
// column of the group non-NULL.
func avgTwStep(ae *aggExec, offset int, groups []uint64, vec *vector.Vector, add func(x, y, row int) error) error {
	isConst := vec.IsConst()
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		row := offset + i
		if isConst {
			row = 0
		}
		if vec.IsNull(uint64(row)) {
			continue
		}
		x, y := ae.getXY(grp - 1)
		cols := ae.state[x].vecs
		if cols[0].IsNull(uint64(y)) {
			for _, col := range cols {
				col.UnsetNull(uint64(y))
			}
		}
		if err := add(x, int(y), row); err != nil {
			return err
		}
	}
	return nil
}

// sumCountCols returns typed views of a chunk's sum and count columns, and
// reuses them while x stays the same.
type sumCountCols[S any] struct {
	x    int
	sums []S
	cnts []int64
}

func (c *sumCountCols[S]) at(ae *aggExec, x int) {
	if c.sums == nil || c.x != x {
		c.x = x
		c.sums = vector.MustFixedColNoTypeCheck[S](ae.state[x].vecs[0])
		c.cnts = vector.MustFixedColNoTypeCheck[int64](ae.state[x].vecs[1])
	}
}

// avgTwCombine adds src groups' sums (column 0) and counts (column 1) to
// dst's; a dst group still NULL takes every column of src.
func avgTwCombine[S any](addSum func(dst, src *S, first bool) error) CombineFunc {
	return func(dst *States, groups []uint64, src *States, srcOffset int) error {
		for i, grp := range groups {
			if grp == GroupNotMatched {
				continue
			}
			x1, y1 := dst.ae.getXY(grp - 1)
			x2, y2 := src.ae.getXY(uint64(srcOffset + i))
			cols1, cols2 := dst.ae.state[x1].vecs, src.ae.state[x2].vecs
			if cols2[0].IsNull(uint64(y2)) {
				continue
			}
			first := cols1[0].IsNull(uint64(y1))
			if first {
				for c := 2; c < len(cols1); c++ {
					copy(cols1[c].GetRawBytesAt(int(y1)), cols2[c].GetRawBytesAt(int(y2)))
				}
				for _, col := range cols1 {
					col.UnsetNull(uint64(y1))
				}
			}
			sum1 := &vector.MustFixedColNoTypeCheck[S](cols1[0])[y1]
			sum2 := vector.MustFixedColNoTypeCheck[S](cols2[0])[y2]
			if err := addSum(sum1, &sum2, first); err != nil {
				return err
			}
			vector.MustFixedColNoTypeCheck[int64](cols1[1])[y1] += vector.MustFixedColNoTypeCheck[int64](cols2[1])[y2]
		}
		return nil
	}
}

// avgTwAppendPacked appends each group's packed cache value, or NULL for a
// group no row reached.
func avgTwAppendPacked(ae *aggExec, chunk int, out *vector.Vector, pack func(j int, buf []byte) []byte) error {
	st := &ae.state[chunk]
	cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[1])
	mp := out.MPool()
	var buf [28]byte
	for j := 0; j < int(st.length); j++ {
		if st.vecs[0].IsNull(uint64(j)) || cnts[j] == 0 {
			if err := vector.AppendBytes(out, nil, true, mp); err != nil {
				return err
			}
			continue
		}
		if err := vector.AppendBytes(out, pack(j, buf[:0]), false, mp); err != nil {
			return err
		}
	}
	return nil
}
