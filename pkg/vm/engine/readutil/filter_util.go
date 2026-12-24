// Copyright 2022 Matrix Origin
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

package readutil

import (
	"bytes"
	"fmt"
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func EncodePrimaryKey(v any, packer *types.Packer) []byte {
	packer.Reset()

	switch v := v.(type) {

	case bool:
		packer.EncodeBool(v)

	case int8:
		packer.EncodeInt8(v)

	case int16:
		packer.EncodeInt16(v)

	case int32:
		packer.EncodeInt32(v)

	case int64:
		packer.EncodeInt64(v)

	case uint8:
		packer.EncodeUint8(v)

	case uint16:
		packer.EncodeUint16(v)

	case uint32:
		packer.EncodeUint32(v)

	case uint64:
		packer.EncodeUint64(v)

	case float32:
		packer.EncodeFloat32(v)

	case float64:
		packer.EncodeFloat64(v)

	case types.Date:
		packer.EncodeDate(v)

	case types.Time:
		packer.EncodeTime(v)

	case types.Datetime:
		packer.EncodeDatetime(v)

	case types.Timestamp:
		packer.EncodeTimestamp(v)

	case types.Decimal64:
		packer.EncodeDecimal64(v)

	case types.Decimal128:
		packer.EncodeDecimal128(v)

	case types.Decimal256:
		packer.EncodeDecimal256(v)

	case types.Uuid:
		packer.EncodeStringType(v[:])

	case types.Enum:
		packer.EncodeEnum(v)

	case types.MoYear:
		packer.EncodeMoYear(v)

	case string:
		packer.EncodeStringType([]byte(v))

	case []byte:
		packer.EncodeStringType(v)

	default:
		// a RuneX packs as its UTF-8 text, the key of the CHAR / VARCHAR it
		// stands for, whose byte order is its order
		text, ok := types.AppendRuneValueUTF8(nil, v)
		if !ok {
			panic(fmt.Sprintf("unknown type: %T", v))
		}
		packer.EncodeStringType(text)
	}

	return packer.Bytes()
}

func EncodePrimaryKeyVector(vec *vector.Vector, packer *types.Packer) [][]byte {
	return encodePrimaryKeyVector(vec, packer, 0)
}

func encodePrimaryKeyVector(vec *vector.Vector, packer *types.Packer, extra int) (ret [][]byte) {
	if vec.Length() > 0 || vec.IsConstNull() {
		ret = make([][]byte, 0, vec.Length()+extra)
	}
	visitEncodedPrimaryKeyVector(vec, packer, func(key []byte, repeats int) {
		owned := bytes.Clone(key)
		for i := 0; i < repeats; i++ {
			ret = append(ret, owned)
		}
	})
	if len(ret) != vec.Length() {
		panic(fmt.Sprintf("bad result, expecting %v, got %v", vec.Length(), len(ret)))
	}
	return
}
func visitEncodedPrimaryKeyVector(vec *vector.Vector, packer *types.Packer, visit func([]byte, int)) {
	encodePKRowsForTest.Add(uint64(vec.Length()))
	packer.Reset()

	if vec.IsConstNull() {
		visit(nil, vec.Length())
		return
	}
	repeats := 1
	if vec.IsConst() {
		repeats = max(1, vec.Length())
	}

	// typeswitch:partial bf16/float16/float8/float4 and VECTOR columns cannot be in a primary key (rejected at DDL)
	switch vec.GetType().Oid {

	case types.T_bool:
		s := vector.MustFixedColNoTypeCheck[bool](vec)
		for _, v := range s {
			packer.EncodeBool(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_bit:
		s := vector.MustFixedColNoTypeCheck[uint64](vec)
		for _, v := range s {
			packer.EncodeUint64(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_int8:
		s := vector.MustFixedColNoTypeCheck[int8](vec)
		for _, v := range s {
			packer.EncodeInt8(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_int16:
		s := vector.MustFixedColNoTypeCheck[int16](vec)
		for _, v := range s {
			packer.EncodeInt16(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_int32:
		s := vector.MustFixedColNoTypeCheck[int32](vec)
		for _, v := range s {
			packer.EncodeInt32(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_int64:
		s := vector.MustFixedColNoTypeCheck[int64](vec)
		for _, v := range s {
			packer.EncodeInt64(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_uint8:
		s := vector.MustFixedColNoTypeCheck[uint8](vec)
		for _, v := range s {
			packer.EncodeUint8(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_uint16:
		s := vector.MustFixedColNoTypeCheck[uint16](vec)
		for _, v := range s {
			packer.EncodeUint16(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_uint32:
		s := vector.MustFixedColNoTypeCheck[uint32](vec)
		for _, v := range s {
			packer.EncodeUint32(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_uint64:
		s := vector.MustFixedColNoTypeCheck[uint64](vec)
		for _, v := range s {
			packer.EncodeUint64(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_float32:
		s := vector.MustFixedColNoTypeCheck[float32](vec)
		for _, v := range s {
			packer.EncodeFloat32(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_float64:
		s := vector.MustFixedColNoTypeCheck[float64](vec)
		for _, v := range s {
			packer.EncodeFloat64(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_date:
		s := vector.MustFixedColNoTypeCheck[types.Date](vec)
		for _, v := range s {
			packer.EncodeDate(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_time:
		s := vector.MustFixedColNoTypeCheck[types.Time](vec)
		for _, v := range s {
			packer.EncodeTime(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_datetime:
		s := vector.MustFixedColNoTypeCheck[types.Datetime](vec)
		for _, v := range s {
			packer.EncodeDatetime(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_timestamp:
		s := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
		for _, v := range s {
			packer.EncodeTimestamp(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_enum:
		s := vector.MustFixedColNoTypeCheck[types.Enum](vec)
		for _, v := range s {
			packer.EncodeEnum(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_year:
		s := vector.MustFixedColNoTypeCheck[types.MoYear](vec)
		for _, v := range s {
			packer.EncodeMoYear(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_decimal64:
		s := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
		for _, v := range s {
			packer.EncodeDecimal64(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_decimal128:
		s := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
		for _, v := range s {
			packer.EncodeDecimal128(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_decimal256:
		s := vector.MustFixedColNoTypeCheck[types.Decimal256](vec)
		for _, v := range s {
			packer.EncodeDecimal256(v)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_uuid:
		s := vector.MustFixedColNoTypeCheck[types.Uuid](vec)
		for _, v := range s {
			packer.EncodeStringType(v[:])
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}

	case types.T_json, types.T_char, types.T_varchar,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_Rowid,
		types.T_array_float32, types.T_array_float64, types.T_datalink:
		for i := 0; i < vec.Length(); i++ {
			packer.EncodeStringType(vec.GetBytesAt(i))
			visit(packer.GetBuf(), 1)
			packer.Reset()
		}
	default:
		if !vec.GetType().Oid.IsRune() {
			panic(fmt.Sprintf("unknown type: %v", vec.GetType().String()))
		}
		// as in EncodePrimaryKey: a RuneX packs as its UTF-8 text
		rows := vec.Length()
		if vec.IsConst() {
			rows = 1
		}
		var text []byte
		for i := 0; i < rows; i++ {
			text = types.AppendRawRuneUTF8(text[:0], vec.GetRawBytesAt(i))
			packer.EncodeStringType(text)
			visit(packer.GetBuf(), repeats)
			packer.Reset()
		}
	}

}

// missingFloatZero returns the position and sign of a missing zero probe.
// Do not mutate shared IN vectors or change the physical keys used for writes.
func missingFloatZero[T float32 | float64](vec *vector.Vector) (int, T) {
	if vec.IsConstNull() {
		return -1, 0
	}
	pos := -1
	var peer T
	for i, v := range vector.MustFixedColNoTypeCheck[T](vec) {
		if v != 0 || vec.IsNull(uint64(i)) {
			continue
		}
		if pos >= 0 && math.Signbit(float64(v)) == math.Signbit(float64(peer)) {
			// Both signs are already in the probe set.
			return -1, 0
		}
		pos, peer = i, -v
	}
	// Insert the missing sign next to its peer in packed key order.
	if pos >= 0 && !math.Signbit(float64(peer)) {
		pos++
	}
	return pos, peer
}
