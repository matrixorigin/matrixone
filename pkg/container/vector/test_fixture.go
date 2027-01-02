// Copyright 2021 Matrix Origin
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
	"encoding/binary"
	"math/rand"
	"reflect"
	"strconv"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"

	"github.com/matrixorigin/matrixone/pkg/container/types"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

// NewTestVector uses explicit values when a matching non-nil slice is supplied.
// Otherwise generate n rows. An omitted mask entry means non-NULL.
func NewTestVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, values any) *Vector {
	// typeswitch:partial Specialized fixtures accept typed slices. Other fixed types use the integer generator and unsupported array encodings are rejected.
	switch typ.Oid {
	case types.T_bool:
		vs, _ := values.([]bool)
		return NewTestBoolVector(n, typ, m, random, nulls, vs)
	case types.T_int8:
		vs, _ := values.([]int8)
		return NewTestIntegerVector[int8](n, typ, m, random, nulls, vs)
	case types.T_int16:
		vs, _ := values.([]int16)
		return NewTestIntegerVector[int16](n, typ, m, random, nulls, vs)
	case types.T_int32:
		vs, _ := values.([]int32)
		return NewTestIntegerVector[int32](n, typ, m, random, nulls, vs)
	case types.T_int64:
		vs, _ := values.([]int64)
		return NewTestIntegerVector[int64](n, typ, m, random, nulls, vs)
	case types.T_uint8:
		vs, _ := values.([]uint8)
		return NewTestIntegerVector[uint8](n, typ, m, random, nulls, vs)
	case types.T_uint16, types.T_enum:
		vs, _ := values.([]uint16)
		return NewTestIntegerVector[uint16](n, typ, m, random, nulls, vs)
	case types.T_uint32:
		vs, _ := values.([]uint32)
		return NewTestIntegerVector[uint32](n, typ, m, random, nulls, vs)
	case types.T_bit, types.T_uint64:
		vs, _ := values.([]uint64)
		return NewTestIntegerVector[uint64](n, typ, m, random, nulls, vs)
	case types.T_float32:
		vs, _ := values.([]float32)
		return NewTestFloat32Vector(n, typ, m, random, nulls, vs)
	case types.T_float64:
		vs, _ := values.([]float64)
		return NewTestFloat64Vector(n, typ, m, random, nulls, vs)
	case types.T_date:
		vs, _ := values.([]string)
		return NewTestDateVector(n, typ, m, random, nulls, vs)
	case types.T_time:
		vs, _ := values.([]string)
		return NewTestTimeVector(n, typ, m, random, nulls, vs)
	case types.T_datetime:
		vs, _ := values.([]string)
		return NewTestDatetimeVector(n, typ, m, random, nulls, vs)
	case types.T_timestamp:
		vs, _ := values.([]string)
		return NewTestTimestampVector(n, typ, m, random, nulls, vs)
	case types.T_decimal64:
		vs, _ := values.([]types.Decimal64)
		return NewTestIntegerVector[types.Decimal64](n, typ, m, random, nulls, vs)
	case types.T_decimal128:
		vs, _ := values.([]types.Decimal128)
		return NewTestDecimal128Vector(n, typ, m, random, nulls, vs)
	case types.T_char, types.T_varchar,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink, types.T_geometry:
		vs, _ := values.([]string)
		return NewTestStringVector(n, typ, m, random, nulls, vs)
	case types.T_array_float32:
		vs, _ := values.([][]float32)
		return NewTestArrayVector[float32](n, typ, m, random, nulls, vs)
	case types.T_array_float64:
		vs, _ := values.([][]float64)
		return NewTestArrayVector[float64](n, typ, m, random, nulls, vs)
	case types.T_json:
		vs, _ := values.([]string)
		return NewTestJSONVector(n, typ, m, random, nulls, vs)
	case types.T_TS:
		vs, _ := values.([]types.TS)
		return NewTestTSVector(n, typ, m, random, nulls, vs)
	case types.T_Rowid:
		vs, _ := values.([]types.Rowid)
		return NewTestRowidVector(n, typ, m, random, nulls, vs)
	case types.T_Blockid:
		vs, _ := values.([]types.Blockid)
		return NewTestBlockidVector(n, typ, m, random, nulls, vs)
	case types.T_uuid:
		vs, _ := values.([]types.Uuid)
		return NewTestUUIDVector(n, typ, m, random, nulls, vs)
	default:
		if typ.IsVarlen() || !SupportsAny(typ.Oid) {
			panic(moerr.NewInternalErrorNoCtxf("unsupport vector's type '%v", typ))
		}
		return NewTestFixedValueVector(n, typ, m, random, nulls)
	}
}

// NewTestFixedValueVector supplies sequential or random rows through the type's integer conversion.
func NewTestFixedValueVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool) *Vector {
	vec := NewVec(typ, m)
	for i := 0; i < n; i++ {
		v := int64(i)
		if random {
			v = rand.Int63()
		}
		isNull := len(nulls) > i && nulls[i]
		if err := AppendAny(vec, FixedValueOfInt(typ.Oid, v), isNull, m); err != nil {
			vec.Free(m)
			return nil
		}
	}
	return vec
}

// Some fixtures use a physical carrier (e.g. uint16 for ENUM). Validate
// its width before filling the fresh flat column directly.
func fixed[T types.FixedSizeTExceptStrType](n int, typ types.Type, mp *mpool.MPool, nulls []bool, values []T, generate func(int) T) *Vector {
	if typ.IsVarlen() || int(reflect.TypeFor[T]().Size()) != typ.TypeSize() {
		return nil
	}
	if values != nil {
		n = len(values)
	}
	v := NewVec(typ, mp)
	if n <= 0 {
		return v
	}
	if err := v.PreExtend(n, mp); err != nil {
		v.Free(mp)
		return nil
	}
	v.SetLength(n)
	col := MustFixedColNoTypeCheck[T](v)
	if values != nil {
		copy(col, values)
	} else {
		for i := range col {
			col[i] = generate(i)
		}
	}
	if len(nulls) > 0 {
		if err := v.PreExtendNulls(n, mp); err != nil {
			v.Free(mp)
			return nil
		}
	}
	for i, isNull := range nulls[:min(n, len(nulls))] {
		if isNull {
			var zero T
			col[i] = zero
			v.GetNulls().Add(uint64(i))
		}
	}
	return v
}

func integerAt(i int, random bool) int {
	if random {
		return rand.Int()
	}
	return i
}

func NewTestIntegerVector[T interface {
	types.FixedSizeTExceptStrType
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}](n int, typ types.Type, mp *mpool.MPool, random bool, nulls []bool, values []T) *Vector {
	return fixed(n, typ, mp, nulls, values, func(i int) T { return T(integerAt(i, random)) })
}

func NewTestTSVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.TS) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) types.TS { return types.TimestampToTS(timestamp.Timestamp{PhysicalTime: int64(i)}) })
}

func NewTestRowidVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.Rowid) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) types.Rowid {
		var id types.Rowid
		binary.LittleEndian.PutUint64(id[len(id)/2:], uint64(i))
		return id
	})
}

func NewTestBlockidVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.Blockid) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) types.Blockid {
		var id types.Blockid
		binary.LittleEndian.PutUint64(id[len(id)/2:], uint64(i))
		return id
	})
}

func NewTestBoolVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []bool) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) bool { return i%2 == 0 })
}

func NewTestFloat32Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []float32) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) float32 {
		if random {
			return rand.Float32()
		}
		return float32(i)
	})
}

func NewTestFloat64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []float64) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) float64 {
		if random {
			return rand.Float64()
		}
		return float64(i)
	})
}

func NewTestDecimal128Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Decimal128) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) types.Decimal128 { return types.Decimal128{B0_63: uint64(integerAt(i, random))} })
}

func NewTestUUIDVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Uuid) *Vector {
	return fixed(n, typ, m, nulls, vs, func(i int) types.Uuid {
		v := types.Uuid{}
		v[0] = 'a'
		if random {
			v[0] += byte(rand.Intn(8))
		}
		return v
	})
}

func temporal[T types.Date | types.Time | types.Datetime | types.Timestamp](n int, typ types.Type, mp *mpool.MPool, random bool, nulls []bool, values []string, parse func(string) (T, error)) *Vector {
	if values == nil {
		return NewTestIntegerVector[T](n, typ, mp, random, nulls, nil)
	}
	vec := NewVec(typ, mp)
	for i, text := range values {
		isNull := i < len(nulls) && nulls[i]
		var value T
		if !isNull {
			var err error
			if value, err = parse(text); err != nil {
				vec.Free(mp)
				return nil
			}
		}
		if err := AppendFixed(vec, value, isNull, mp); err != nil {
			vec.Free(mp)
			return nil
		}
	}
	return vec
}

func NewTestDateVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *Vector {
	return temporal(n, typ, m, random, nulls, vs, types.ParseDateCast)
}

func NewTestTimeVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *Vector {
	return temporal(n, typ, m, random, nulls, vs, func(s string) (types.Time, error) { return types.ParseTime(s, 6) })
}

func NewTestDatetimeVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *Vector {
	return temporal(n, typ, m, random, nulls, vs, func(s string) (types.Datetime, error) { return types.ParseDatetime(s, 6) })
}

func NewTestTimestampVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *Vector {
	return temporal(n, typ, m, random, nulls, vs, func(s string) (types.Timestamp, error) { return types.ParseTimestamp(time.Local, s, 6) })
}

func encodeJSON(text string) ([]byte, error) {
	v, err := types.ParseStringToByteJson(text)
	if err != nil {
		return nil, err
	}
	return v.Marshal()
}

func NewTestJSONVector(n int, typ types.Type, mp *mpool.MPool, _ bool, nulls []bool, values []string) *Vector {
	var sample []byte
	if values != nil {
		n = len(values)
	} else if n > 0 {
		var err error
		sample, err = encodeJSON(`{"a":1}`)
		if err != nil {
			return nil
		}
	}
	vec := NewVec(typ, mp)
	for i := 0; i < n; i++ {
		isNull := i < len(nulls) && nulls[i]
		data := sample
		if !isNull && values != nil {
			var err error
			if data, err = encodeJSON(values[i]); err != nil {
				vec.Free(mp)
				return nil
			}
		}
		if err := AppendBytes(vec, data, isNull, mp); err != nil {
			vec.Free(mp)
			return nil
		}
	}
	return vec
}

func NewTestStringVector(n int, typ types.Type, mp *mpool.MPool, random bool, nulls []bool, values []string) *Vector {
	if values != nil {
		n = len(values)
	}
	vec := NewVec(typ, mp)
	if n > 0 {
		if err := vec.PreExtend(n, mp); err != nil {
			vec.Free(mp)
			return nil
		}
	}
	for i := 0; i < n; i++ {
		var text string
		if values != nil {
			text = values[i]
		} else {
			text = strconv.Itoa(integerAt(i, random))
		}
		if err := AppendBytes(vec, []byte(text), i < len(nulls) && nulls[i], mp); err != nil {
			vec.Free(mp)
			return nil
		}
	}
	return vec
}

func NewTestArrayVector[T types.RealNumbers](n int, typ types.Type, mp *mpool.MPool, random bool, nulls []bool, values [][]T) *Vector {
	if values != nil {
		n = len(values)
	}
	vec := NewVec(typ, mp)
	if n > 0 {
		if err := vec.PreExtend(n, mp); err != nil {
			vec.Free(mp)
			return nil
		}
	}
	for i := 0; i < n; i++ {
		var row []T
		if values != nil {
			row = values[i]
		} else {
			v := integerAt(i, random)
			row = []T{T(v), T(v + 1)}
		}
		if err := AppendArray(vec, row, i < len(nulls) && nulls[i], mp); err != nil {
			vec.Free(mp)
			return nil
		}
	}
	return vec
}
