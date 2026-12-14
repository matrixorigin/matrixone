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

var AvgTwResultSupportedTypes = []types.T{
	types.T_char, types.T_varchar,
}

func AvgTwResultReturnType(typs []types.Type) types.Type {
	switch typs[0].Oid {
	case types.T_varchar:
		return types.New(types.T_decimal128, 18, typs[0].Scale)
	default:
		return types.T_float64.ToType()
	}
}

func avgTwResultDef(param types.Type) (*AggregateDef, error) {
	// typeswitch:partial AvgTwResultSupportedTypes: the CHAR and VARCHAR
	// payloads avg_tw_cache returns
	switch param.Oid {
	case types.T_char:
		return avgTwResultFloatDef(param), nil
	case types.T_varchar:
		return avgTwResultDecimalDef(param), nil
	}
	return nil, moerr.NewInternalErrorNoCtxf("unsupported type '%v' for avg_tw_result", param.Oid)
}

// avgTwResultFloatDef adds the 16-byte float caches into a float64 sum and
// a count, NULL until a row reaches the group, and returns sum/count.
func avgTwResultFloatDef(param types.Type) *AggregateDef {
	return &AggregateDef{
		Name:   "avg_tw_result",
		Args:   []types.Type{param},
		Result: AvgTwResultReturnType([]types.Type{param}),
		State: []StateColumn{
			{Type: types.T_float64.ToType(), Init: InitNull},
			{Type: types.T_int64.ToType(), Init: InitNull},
		},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			vec := args[0]
			var c sumCountCols[float64]
			return avgTwStep(s.ae, offset, groups, vec, func(x, y, row int) error {
				value := vec.GetBytesAt(row)
				if len(value) < 16 {
					return moerr.NewInternalErrorNoCtx("avg_tw_result: invalid float cache payload")
				}
				c.at(s.ae, x)
				c.sums[y] += types.DecodeFloat64(value[0:])
				c.cnts[y] += types.DecodeInt64(value[8:])
				return nil
			})
		},
		Combine: avgTwCombine(func(dst, src *float64, _ bool) error {
			*dst += *src
			return nil
		}),
		Final: func(s *States, chunk int, out *vector.Vector) error {
			st := &s.ae.state[chunk]
			sums := vector.MustFixedColNoTypeCheck[float64](st.vecs[0])
			cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[1])
			return appendFinal(out, int(st.length), func(j int) (float64, bool, error) {
				if st.vecs[0].IsNull(uint64(j)) || cnts[j] == 0 {
					return 0, false, nil
				}
				return sums[j] / float64(cnts[j]), true, nil
			})
		},
	}
}

// avgTwResultDecimalDef adds the 28-byte decimal caches into a DECIMAL128
// sum, a count and the cache scale, NULL until a row reaches the group, and
// returns sum/count.
func avgTwResultDecimalDef(param types.Type) *AggregateDef {
	return &AggregateDef{
		Name:   "avg_tw_result",
		Args:   []types.Type{param},
		Result: AvgTwResultReturnType([]types.Type{param}),
		State: []StateColumn{
			{Type: types.T_decimal128.ToType(), Init: InitNull},
			{Type: types.T_int64.ToType(), Init: InitNull},
			{Type: types.T_int32.ToType(), Init: InitNull},
		},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			vec := args[0]
			var c sumCountCols[types.Decimal128]
			var scales []int32
			return avgTwStep(s.ae, offset, groups, vec, func(x, y, row int) (err error) {
				value := vec.GetBytesAt(row)
				if len(value) < 28 {
					return moerr.NewInternalErrorNoCtx("avg_tw_result: invalid decimal cache payload")
				}
				if c.sums == nil || c.x != x {
					scales = vector.MustFixedColNoTypeCheck[int32](s.ae.state[x].vecs[2])
				}
				c.at(s.ae, x)
				sum := types.Decimal128{
					B0_63:   types.DecodeUint64(value[0:]),
					B64_127: types.DecodeUint64(value[8:]),
				}
				c.sums[y], err = c.sums[y].Add128(sum)
				c.cnts[y] += types.DecodeInt64(value[16:])
				scales[y] = types.DecodeInt32(value[24:])
				return err
			})
		},
		Combine: avgTwCombine(addDecimal128Sum),
		Final: func(s *States, chunk int, out *vector.Vector) error {
			st := &s.ae.state[chunk]
			sums := vector.MustFixedColNoTypeCheck[types.Decimal128](st.vecs[0])
			cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[1])
			scales := vector.MustFixedColNoTypeCheck[int32](st.vecs[2])
			return appendFinal(out, int(st.length), func(j int) (types.Decimal128, bool, error) {
				if st.vecs[0].IsNull(uint64(j)) || cnts[j] == 0 {
					return types.Decimal128{}, false, nil
				}
				v, _, err := sums[j].Div(types.Decimal128{B0_63: uint64(cnts[j])}, scales[j], 0)
				return v, true, err
			})
		},
	}
}
