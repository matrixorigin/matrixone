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

package jsonvalue

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

const (
	mysqlTypeVarchar = 15
	mysqlTypeBit     = 16
	mysqlTypeBlob    = 252
	mysqlTypeString  = 254
)

type GeometryConverter func([]byte) (bytejson.ByteJson, error)

// FromBinary converts a resolved binary SQL value to the opaque JSON scalar
// used by MySQL-compatible JSON constructors and comparisons. The field
// subtype is part of the value's comparison domain, so prepared values must
// use this same conversion when their concrete type metadata is available.
func FromBinary(
	ctx context.Context,
	protocolVersion int64,
	oid types.T,
	payload []byte,
) (bytejson.ByteJson, error) {
	fieldType, ok := mysqlOpaqueFieldType(oid)
	if !ok {
		return bytejson.ByteJson{}, moerr.NewInvalidInputf(
			ctx, "unsupported binary type for JSON conversion: %s", oid.String())
	}
	return bytejson.NewMySQLOpaque(protocolVersion, fieldType, payload)
}

func mysqlOpaqueFieldType(oid types.T) (uint8, bool) {
	switch oid {
	case types.T_binary:
		return mysqlTypeString, true
	case types.T_varbinary:
		return mysqlTypeVarchar, true
	case types.T_blob:
		return mysqlTypeBlob, true
	default:
		return 0, false
	}
}

// OpaqueValueEncoder holds the size and append operations bound to one vector.
// The caller passes physical row indexes (zero for a constant vector).
type OpaqueValueEncoder struct {
	Size   func(row int) (int, error)
	Append func(dst []byte, row int) ([]byte, error)
}

// NewOpaqueValueEncoder selects the subtype, BIT width, and null handling once.
// It returns false for types outside the aggregate opaque family.
func NewOpaqueValueEncoder(ctx context.Context, v *vector.Vector) (OpaqueValueEncoder, bool) {
	return newOpaqueValueEncoder(ctx, v, false)
}

func newOpaqueValueEncoder(ctx context.Context, v *vector.Vector, scalar bool) (OpaqueValueEncoder, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	typ := v.GetType()
	fieldType, binaryType := mysqlOpaqueFieldType(typ.Oid)
	if !scalar && !binaryType && typ.Oid != types.T_bit {
		return OpaqueValueEncoder{}, false
	}

	nullSize := func(int) (int, error) { return 2, nil }
	nullAppend := func(dst []byte, _ int) ([]byte, error) {
		return append(dst, bytejson.TpCodeLiteral, bytejson.LiteralNull), nil
	}
	if v.IsConstNull() || typ.Oid == types.T_any {
		return OpaqueValueEncoder{Size: nullSize, Append: nullAppend}, true
	}

	var encoder OpaqueValueEncoder
	switch {
	case binaryType:
		values, area := vector.MustVarlenaRawData(v)
		encoder.Size = func(row int) (int, error) {
			return bytejson.MySQLOpaqueValueSize(fieldType, len(values[row].GetByteSlice(area)))
		}
		encoder.Append = func(dst []byte, row int) ([]byte, error) {
			return bytejson.AppendMySQLOpaque(dst, fieldType, values[row].GetByteSlice(area))
		}
	case typ.Oid == types.T_bit:
		byteLen, err := bitPayloadLen(typ.Width, ctx)
		if err != nil {
			encoder = opaqueValueEncoderError(err)
			break
		}
		width := max(typ.Width, 1)
		mask := ^uint64(0) >> uint(64-width)
		values := vector.MustFixedColNoTypeCheck[uint64](v)
		size, err := bytejson.MySQLOpaqueValueSize(mysqlTypeBit, byteLen)
		encoder.Size = func(int) (int, error) { return size, err }
		encoder.Append = func(dst []byte, row int) ([]byte, error) {
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], values[row]&mask)
			return bytejson.AppendMySQLOpaque(dst, mysqlTypeBit, raw[8-byteLen:])
		}
	default:
		encoder = opaqueValueEncoderError(moerr.NewInvalidInputf(ctx,
			"unsupported opaque type for JSON conversion: %s", typ.String()))
	}

	if !v.IsConst() && v.HasNull() {
		nulls := v.GetNulls()
		return OpaqueValueEncoder{
			Size: func(row int) (int, error) {
				if nulls.Contains(uint64(row)) {
					return nullSize(row)
				}
				return encoder.Size(row)
			},
			Append: func(dst []byte, row int) ([]byte, error) {
				if nulls.Contains(uint64(row)) {
					return nullAppend(dst, row)
				}
				return encoder.Append(dst, row)
			},
		}, true
	}
	return encoder, true
}

func opaqueValueEncoderError(err error) OpaqueValueEncoder {
	// Report errors only for selected non-NULL rows.
	return OpaqueValueEncoder{
		Size:   func(int) (int, error) { return 0, err },
		Append: func(dst []byte, _ int) ([]byte, error) { return dst, err },
	}
}

// OpaqueValueSize returns the exact binary JSON size of a single scalar.
func OpaqueValueSize(ctx context.Context, v *vector.Vector, row int) (int, error) {
	if v.IsConst() {
		row = 0
	}
	encoder, _ := newOpaqueValueEncoder(ctx, v, true)
	return encoder.Size(row)
}

// AppendOpaqueValue appends the canonical binary JSON encoding of one scalar.
func AppendOpaqueValue(ctx context.Context, dst []byte, v *vector.Vector, row int) ([]byte, error) {
	if v.IsConst() {
		row = 0
	}
	encoder, _ := newOpaqueValueEncoder(ctx, v, true)
	return encoder.Append(dst, row)
}

// BuildOpaqueValue constructs the same canonical scalar used by the SQL JSON
// constructors. It intentionally accepts only the aggregate opaque family so
// Geometry/ENUM/SET/UUID/vector and ordinary JSON values retain their existing
// aggregate semantics.
func BuildOpaqueValue(
	ctx context.Context,
	v *vector.Vector,
	row int,
) (bytejson.ByteJson, error) {
	data, err := AppendOpaqueValue(ctx, nil, v, row)
	if err != nil {
		return bytejson.ByteJson{}, err
	}
	return types.DecodeJson(data), nil
}

// FromVector converts one resolved SQL value to the scalar representation used
// inside MySQL-compatible JSON constructors. Prepared TEXT provenance is
// resolved by the caller before entering this type-driven conversion.
func FromVector(
	ctx context.Context,
	v *vector.Vector,
	row int,
	loc *time.Location,
	protocolVersion int64,
	geometry GeometryConverter,
) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if v.IsNull(uint64(row)) {
		return nil, nil
	}
	typ := v.GetType()
	switch typ.Oid {
	case types.T_bool:
		return vector.GetFixedAtNoTypeCheck[bool](v, row), nil
	case types.T_int8:
		return int64(vector.GetFixedAtNoTypeCheck[int8](v, row)), nil
	case types.T_int16:
		return int64(vector.GetFixedAtNoTypeCheck[int16](v, row)), nil
	case types.T_int32:
		return int64(vector.GetFixedAtNoTypeCheck[int32](v, row)), nil
	case types.T_int64:
		return vector.GetFixedAtNoTypeCheck[int64](v, row), nil
	case types.T_uint8:
		return uint64(vector.GetFixedAtNoTypeCheck[uint8](v, row)), nil
	case types.T_uint16:
		return uint64(vector.GetFixedAtNoTypeCheck[uint16](v, row)), nil
	case types.T_uint32:
		return uint64(vector.GetFixedAtNoTypeCheck[uint32](v, row)), nil
	case types.T_uint64:
		return vector.GetFixedAtNoTypeCheck[uint64](v, row), nil
	case types.T_float32:
		return float64(vector.GetFixedAtNoTypeCheck[float32](v, row)), nil
	case types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		f, _ := vector.GetLowPrecisionFloatAt(v, row)
		return float64(f), nil
	case types.T_float64:
		return vector.GetFixedAtNoTypeCheck[float64](v, row), nil
	case types.T_char, types.T_varchar, types.T_text:
		return string(v.GetBytesAt(row)), nil
	case types.T_json:
		data := v.GetBytesAt(row)
		if len(data) == 0 {
			return nil, nil
		}
		return types.DecodeJson(data), nil
	case types.T_date:
		return typed(bytejson.TpCodeDate, vector.GetFixedAtNoTypeCheck[types.Date](v, row).String()), nil
	case types.T_time:
		return typed(bytejson.TpCodeTime, vector.GetFixedAtNoTypeCheck[types.Time](v, row).String2(6)), nil
	case types.T_datetime:
		return typed(bytejson.TpCodeDatetime, vector.GetFixedAtNoTypeCheck[types.Datetime](v, row).String2(6)), nil
	case types.T_timestamp:
		if loc == nil {
			loc = time.Local
		}
		return typed(bytejson.TpCodeDatetime, vector.GetFixedAtNoTypeCheck[types.Timestamp](v, row).String2(loc, 6)), nil
	case types.T_decimal64:
		value := vector.GetFixedAtNoTypeCheck[types.Decimal64](v, row)
		return typed(bytejson.TpCodeDecimal, value.Format(typ.Scale)), nil
	case types.T_decimal128:
		value := vector.GetFixedAtNoTypeCheck[types.Decimal128](v, row)
		return typed(bytejson.TpCodeDecimal, value.Format(typ.Scale)), nil
	case types.T_decimal256:
		value := vector.GetFixedAtNoTypeCheck[types.Decimal256](v, row)
		return typed(bytejson.TpCodeDecimal, value.Format(typ.Scale)), nil
	case types.T_binary:
		return FromBinary(ctx, protocolVersion, typ.Oid, v.GetBytesAt(row))
	case types.T_varbinary:
		return FromBinary(ctx, protocolVersion, typ.Oid, v.GetBytesAt(row))
	case types.T_blob:
		return FromBinary(ctx, protocolVersion, typ.Oid, v.GetBytesAt(row))
	case types.T_year:
		return uint64(vector.GetFixedAtNoTypeCheck[types.MoYear](v, row)), nil
	case types.T_bit:
		return bit(vector.GetFixedAtNoTypeCheck[uint64](v, row), typ.Width, protocolVersion, ctx)
	case types.T_enum:
		return vector.GetFixedAtNoTypeCheck[types.Enum](v, row).String(), nil
	case types.T_geometry, types.T_geometry32:
		if geometry == nil {
			return nil, moerr.NewInvalidInputf(ctx, "geometry JSON conversion is unavailable")
		}
		return geometry(v.GetBytesAt(row))
	case types.T_uuid:
		return vector.GetFixedAtNoTypeCheck[types.Uuid](v, row).String(), nil
	case types.T_array_float32:
		values := types.BytesToArray[float32](v.GetBytesAt(row))
		out := make([]any, len(values))
		for i, value := range values {
			out[i] = float64(value)
		}
		return out, nil
	case types.T_array_float64:
		values := types.BytesToArray[float64](v.GetBytesAt(row))
		out := make([]any, len(values))
		for i, value := range values {
			out[i] = value
		}
		return out, nil
	case types.T_array_float8, types.T_array_float4:
		values, err := types.BlockScaledToFloat32(v.GetBytesAt(row))
		if err != nil {
			return nil, err
		}
		out := make([]any, len(values))
		for i, value := range values {
			out[i] = float64(value)
		}
		return out, nil
	case types.T_array_bf16:
		values := types.BytesToArray[types.BF16](v.GetBytesAt(row))
		out := make([]any, len(values))
		for i, value := range values {
			out[i] = float64(value.ToFloat32())
		}
		return out, nil
	case types.T_array_float16:
		values := types.BytesToArray[types.Float16](v.GetBytesAt(row))
		out := make([]any, len(values))
		for i, value := range values {
			out[i] = float64(value.ToFloat32())
		}
		return out, nil
	case types.T_array_int8:
		values := types.BytesToArray[int8](v.GetBytesAt(row))
		out := make([]any, len(values))
		for i, value := range values {
			out[i] = float64(value)
		}
		return out, nil
	case types.T_array_uint8:
		values := types.BytesToArray[uint8](v.GetBytesAt(row))
		out := make([]any, len(values))
		for i, value := range values {
			out[i] = float64(value)
		}
		return out, nil
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported type for JSON constructor: %v", typ.String())
	}
}

func typed(tp bytejson.TpCode, value string) bytejson.ByteJson {
	data := binary.AppendUvarint(nil, uint64(len(value)))
	data = append(data, value...)
	return bytejson.ByteJson{Type: tp, Data: data}
}

func bit(value uint64, width int32, protocolVersion int64, ctx context.Context) (bytejson.ByteJson, error) {
	raw, byteLen, err := bitPayload(value, width, ctx)
	if err != nil {
		return bytejson.ByteJson{}, err
	}
	return bytejson.NewMySQLOpaque(protocolVersion, mysqlTypeBit, raw[8-byteLen:])
}

func bitPayloadLen(width int32, ctx context.Context) (int, error) {
	if width <= 0 {
		width = 1
	}
	if width > 64 {
		return 0, moerr.NewInvalidInputf(ctx, "cannot cast BIT(%d) to json", width)
	}
	return int((width + 7) / 8), nil
}

func bitPayload(value uint64, width int32, ctx context.Context) ([8]byte, int, error) {
	byteLen, err := bitPayloadLen(width, ctx)
	if err != nil {
		return [8]byte{}, 0, err
	}
	if width <= 0 {
		width = 1
	}
	if width < 64 {
		value &= uint64(1)<<uint(width) - 1
	}
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], value)
	return raw, byteLen, nil
}
