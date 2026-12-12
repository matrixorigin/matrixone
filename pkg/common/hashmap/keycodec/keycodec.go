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

// Package keycodec defines the canonical byte contract shared by resident
// hashmaps and spill partitioning.
package keycodec

import (
	"bytes"
	"encoding/binary"
	"math"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// ValidVectors verifies that each vector covers the requested logical rows.
// Scalar const vectors physically store one value and broadcast it across
// those rows; ordinary short or nil vectors must never leave a hash suffix at
// its seed.
func ValidVectors(vecs []*vector.Vector, rows int) bool {
	if rows < 0 || len(vecs) == 0 {
		return false
	}
	for _, vec := range vecs {
		if vec == nil {
			return false
		}
		if vec.IsConst() {
			if !vec.CoversLogicalRows(0, rows) {
				return false
			}
			continue
		}
		if vec.Length() != rows {
			return false
		}
	}
	return true
}

// Float32Codec holds the SQL comparison normalization for one FLOAT32 type.
// Construct it once per vector so scale processing is not repeated per row.
type Float32Codec struct {
	normalizer types.Float32ScaleNormalizer
}

// ExactRuntimeFilterEncoding describes the closure a runtime-filter producer
// must apply before raw IN, zonemap, and persistent Bloom-filter consumers may
// use its payload.
type ExactRuntimeFilterEncoding uint8

const (
	ExactRuntimeFilterUnsupported ExactRuntimeFilterEncoding = iota
	ExactRuntimeFilterRaw
	ExactRuntimeFilterFloatZeroClosed
)

// RuntimeFilterIntegerWidth classifies integer widths and signedness for exact runtime filters.
func RuntimeFilterIntegerWidth(oid types.T) (int, bool, bool) {
	switch oid {
	case types.T_int8:
		return 8, true, true
	case types.T_int16:
		return 16, true, true
	case types.T_int32:
		return 32, true, true
	case types.T_int64:
		return 64, true, true
	case types.T_uint8:
		return 8, false, true
	case types.T_uint16:
		return 16, false, true
	case types.T_uint32:
		return 32, false, true
	case types.T_uint64:
		return 64, false, true
	default:
		return 0, false, false
	}
}

// SupportsExactRawRuntimeFilter reports whether a raw vector payload can be
// used as an exact join runtime filter for this type without transformation.
// Keep this as an explicit allowlist: a new type must prove that its raw
// representation preserves SQL join equality before it can opt in.
func SupportsExactRawRuntimeFilter(oid types.T) bool {
	switch oid {
	case types.T_bool,
		types.T_bit,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp,
		types.T_uuid, types.T_year, types.T_enum:
		return true
	default:
		return false
	}
}

// LegacyExactRawProducerSafe reports whether pre-versioned producers and
// consumers can execute this raw contract using only RuntimeFilterSpec.Expr.
// Decimal equality depends on scale, and legacy consumers have no ENUM IN
// overload, so both require the versioned BuildExpr/ProbeType contract and
// make a legacy producer PASS.
func LegacyExactRawProducerSafe(oid types.T) bool {
	if !SupportsExactRawRuntimeFilter(oid) {
		return false
	}
	switch oid {
	case types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_enum:
		return false
	default:
		return true
	}
}

// ExactRuntimeFilterEncodingForPair returns the least transformation which
// makes payloadType a conservative exact filter for probeType. OIDs must match
// because the runtime message has no cross-type conversion contract. Width is
// representational metadata for the allowed string and fixed-width types.
//
// FLOAT64 and unscaled FLOAT32 need only signed-zero closure: non-NaN SQL
// equality otherwise implies identical bits. Scaled FLOAT32 remains
// unsupported because one rounded SQL value can cover many physical values;
// neither a raw IN vector nor a persisted Bloom filter can represent that
// interval without false negatives.
func ExactRuntimeFilterEncodingForPair(probeType, payloadType types.Type) ExactRuntimeFilterEncoding {
	if probeType.Oid != payloadType.Oid {
		return ExactRuntimeFilterUnsupported
	}
	// Raw runtime-filter payloads have no collation-key envelope. Native UCA
	// text must use the ordinary comparison path until the runtime-filter wire
	// contract carries the text identity and transformed key domain.
	if types.IsUnicodeCollation(probeType.Charset) || types.IsUnicodeCollation(payloadType.Charset) {
		return ExactRuntimeFilterUnsupported
	}
	switch probeType.Oid {
	case types.T_float32:
		if probeType.Scale <= 0 && payloadType.Scale <= 0 {
			return ExactRuntimeFilterFloatZeroClosed
		}
		return ExactRuntimeFilterUnsupported
	case types.T_float64:
		return ExactRuntimeFilterFloatZeroClosed
	}
	if !SupportsExactRawRuntimeFilter(probeType.Oid) {
		return ExactRuntimeFilterUnsupported
	}
	switch probeType.Oid {
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		if probeType.Scale != payloadType.Scale {
			return ExactRuntimeFilterUnsupported
		}
	default:
	}
	return ExactRuntimeFilterRaw
}

// SupportsExactRawRuntimeFilterPair reports whether no payload transformation
// is required for the pair.
func SupportsExactRawRuntimeFilterPair(probeType, payloadType types.Type) bool {
	return ExactRuntimeFilterEncodingForPair(probeType, payloadType) == ExactRuntimeFilterRaw
}

// NewFloat32Codec returns the canonical key codec for a FLOAT32 scale.
func NewFloat32Codec(scale int32) Float32Codec {
	return Float32Codec{
		normalizer: types.NewFloat32ScaleNormalizer(scale),
	}
}

// CanonicalBits makes SQL-equal FLOAT32 values use one hash key. Scaled
// values are normalized exactly as scalar comparisons normalize them, and
// signed zero uses the single all-zero representation.
func (c Float32Codec) CanonicalBits(value float32) uint32 {
	return CanonicalFloat32Bits(c.normalizer.Normalize(value))
}

const (
	canonicalFloat32NaNBits = uint32(0x7fc00000)
	canonicalFloat64NaNBits = uint64(0x7ff8000000000000)
)

// CanonicalFloat32Bits returns canonical bits for a FLOAT32 value after any
// required scale normalization. SQL equality identifies signed zero and all
// NaN sign/payload encodings, so each equivalence class has one hash key.
func CanonicalFloat32Bits(value float32) uint32 {
	if math.IsNaN(float64(value)) {
		return canonicalFloat32NaNBits
	}
	bits := math.Float32bits(value)
	if bits<<1 == 0 {
		return 0
	}
	return bits
}

// CanonicalBytes returns the native-endian bytes used by resident hashmaps and
// spill partitioning.
func (c Float32Codec) CanonicalBytes(value float32) [4]byte {
	bits := c.CanonicalBits(value)
	return *(*[4]byte)(unsafe.Pointer(&bits))
}

// CanonicalFloat64Bits makes SQL-equal signed zero and NaN values use one hash
// key while preserving finite values and infinities.
func CanonicalFloat64Bits(value float64) uint64 {
	if math.IsNaN(value) {
		return canonicalFloat64NaNBits
	}
	bits := math.Float64bits(value)
	if bits<<1 == 0 {
		return 0
	}
	return bits
}

// CanonicalFloat64Bytes returns the native-endian bytes used by the resident
// hashmaps and spill partitioning. Returning the bytes by value avoids exposing
// mutable package-global storage to callers.
func CanonicalFloat64Bytes(value float64) [8]byte {
	bits := CanonicalFloat64Bits(value)
	return *(*[8]byte)(unsafe.Pointer(&bits))
}

// CanonicalJSONSize returns the exact resident key size for one binary JSON
// value. Arrays and objects are walked recursively because scalar JSON
// equality also identifies numeric forms below the root.
const canonicalJSONMalformedMarker byte = 0

func CanonicalJSONSize(value []byte) int {
	if len(value) == 0 {
		return 0
	}
	decoded := types.DecodeJson(value)
	if !canonicalByteJSONValid(decoded) {
		return 1 + len(value)
	}
	return canonicalByteJSONSize(decoded)
}

// CanonicalCharValue returns the SQL PAD SPACE key for one CHAR value.
// Trailing ASCII spaces are insignificant for CHAR comparison, while spaces
// in the middle or at the beginning remain part of the value. The returned
// slice aliases value.
func CanonicalCharValue(value []byte) []byte {
	for len(value) > 0 && value[len(value)-1] == ' ' {
		value = value[:len(value)-1]
	}
	return value
}

// AppendCanonicalChar appends the SQL PAD SPACE key for one CHAR value.
// Keeping this as a named codec avoids a closure on the partition-hash path.
func AppendCanonicalChar(dst, value []byte) []byte {
	return append(dst, CanonicalCharValue(value)...)
}

// CanonicalValueCodec measures and appends equality keys for one bound type.
// Size is the number of bytes Append writes after the destination prefix.
type CanonicalValueCodec struct {
	Size   func(value []byte) int
	Append func(dst, value []byte) []byte
}

// BindCanonicalValue selects the canonical operations once for callers that
// need to reserve an accounted key buffer before encoding each row.
func BindCanonicalValue(typ types.Type) CanonicalValueCodec {
	if types.IsUnicodeCollation(typ.Charset) && typ.Oid.IsMySQLString() {
		charset := typ.Charset
		return CanonicalValueCodec{
			Size: func(value []byte) int { return len(types.CollationKeyOrOriginal(charset, value)) },
			Append: func(dst, value []byte) []byte {
				return append(dst, types.CollationKeyOrOriginal(charset, value)...)
			},
		}
	}

	codec := CanonicalValueCodec{
		Size:   func(value []byte) int { return len(value) },
		Append: func(dst, value []byte) []byte { return append(dst, value...) },
	}
	// typeswitch:partial Only encodings that need canonicalization override the raw-byte key.
	switch typ.Oid {
	case types.T_char:
		codec.Size = func(value []byte) int { return len(CanonicalCharValue(value)) }
		codec.Append = AppendCanonicalChar
	case types.T_json:
		codec.Size = CanonicalJSONSize
		codec.Append = AppendCanonicalJSON
	case types.T_array_float32:
		codec.Append = AppendCanonicalVecF32
	case types.T_array_float64:
		codec.Append = AppendCanonicalVecF64
	case types.T_array_bf16, types.T_array_float16:
		codec.Append = AppendCanonicalVecF16
	case types.T_array_float8, types.T_array_float4:
		codec.Size = CanonicalVecBlockSize
		codec.Append = AppendCanonicalVecBlock
	case types.T_float32:
		codec.Append = NewFloat32Codec(typ.Scale).appendValue
	case types.T_float64:
		codec.Append = appendCanonicalFloat64
	}
	return codec
}

func (c Float32Codec) appendValue(dst, value []byte) []byte {
	if len(value) != types.T_float32.TypeLen() {
		return append(dst, value...)
	}
	encoded := c.CanonicalBytes(types.DecodeFixed[float32](value))
	return append(dst, encoded[:]...)
}

func appendCanonicalFloat64(dst, value []byte) []byte {
	if len(value) != types.T_float64.TypeLen() {
		return append(dst, value...)
	}
	encoded := CanonicalFloat64Bytes(types.DecodeFixed[float64](value))
	return append(dst, encoded[:]...)
}

// CanonicalValueSize returns the exact number of bytes appended by
// AppendCanonicalValue. Callers use it before reserving an accounted key
// buffer; keeping the size calculation beside the codec prevents canonical
// JSON/vector keys from being copied into a buffer sized for their raw form.
func CanonicalValueSize(typ types.Type, value []byte) int {
	if types.IsUnicodeCollation(typ.Charset) && typ.Oid.IsMySQLString() {
		return len(types.CollationKeyOrOriginal(typ.Charset, value))
	}
	switch typ.Oid {
	case types.T_char:
		return len(CanonicalCharValue(value))
	case types.T_json:
		return CanonicalJSONSize(value)
	case types.T_array_float8, types.T_array_float4:
		return CanonicalVecBlockSize(value)
	case types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16,
		types.T_float32, types.T_float64:
		return len(value)
	default:
		return len(value)
	}
}

// AppendCanonicalValue appends the equality-key representation for one typed
// scalar. It is deliberately key-only: callers that retain an aggregate
// argument must still keep the original payload, because canonical encodings
// are not necessarily valid values for result reconstruction.
func AppendCanonicalValue(dst []byte, typ types.Type, value []byte) []byte {
	if types.IsUnicodeCollation(typ.Charset) && typ.Oid.IsMySQLString() {
		return append(dst, types.CollationKeyOrOriginal(typ.Charset, value)...)
	}
	switch typ.Oid {
	case types.T_char:
		return AppendCanonicalChar(dst, value)
	case types.T_json:
		return AppendCanonicalJSON(dst, value)
	case types.T_array_float32:
		return AppendCanonicalVecF32(dst, value)
	case types.T_array_float64:
		return AppendCanonicalVecF64(dst, value)
	case types.T_array_bf16, types.T_array_float16:
		return AppendCanonicalVecF16(dst, value)
	case types.T_array_float8, types.T_array_float4:
		return AppendCanonicalVecBlock(dst, value)
	case types.T_float32:
		return NewFloat32Codec(typ.Scale).appendValue(dst, value)
	case types.T_float64:
		return appendCanonicalFloat64(dst, value)
	}
	return append(dst, value...)
}

// CanonicalValuesEqual compares two values in the same equivalence domain as
// AppendCanonicalValue without materializing either canonical key. Callers
// use this on duplicate candidates, where allocating two data-sized temporary
// slices would bypass the aggregate allocation account.
func CanonicalValuesEqual(typ types.Type, left, right []byte) bool {
	if types.IsUnicodeCollation(typ.Charset) && typ.Oid.IsMySQLString() {
		return types.CompareStringValues(typ, left, right) == 0
	}
	switch typ.Oid {
	case types.T_char:
		return bytes.Equal(CanonicalCharValue(left), CanonicalCharValue(right))
	case types.T_float32:
		if len(left) == types.T_float32.TypeLen() &&
			len(right) == types.T_float32.TypeLen() {
			leftBits := NewFloat32Codec(typ.Scale).CanonicalBits(
				types.DecodeFixed[float32](left))
			rightBits := NewFloat32Codec(typ.Scale).CanonicalBits(
				types.DecodeFixed[float32](right))
			return leftBits == rightBits
		}
		return bytes.Equal(left, right)
	case types.T_float64:
		if len(left) == types.T_float64.TypeLen() &&
			len(right) == types.T_float64.TypeLen() {
			return CanonicalFloat64Bits(types.DecodeFixed[float64](left)) ==
				CanonicalFloat64Bits(types.DecodeFixed[float64](right))
		}
		return bytes.Equal(left, right)
	case types.T_json:
		leftJSON := types.DecodeJson(left)
		rightJSON := types.DecodeJson(right)
		if !bytejson.IsValidByteJson(leftJSON) || !bytejson.IsValidByteJson(rightJSON) {
			return bytes.Equal(left, right)
		}
		return bytejson.CompareByteJson(leftJSON, rightJSON) == 0
	case types.T_array_float32:
		return canonicalVecEqual(left, right, 4)
	case types.T_array_float64:
		return canonicalVecEqual(left, right, 8)
	case types.T_array_bf16, types.T_array_float16:
		return canonicalVecEqual(left, right, 2)
	case types.T_array_float8, types.T_array_float4:
		// the decoded values compared element-wise; malformed cells by bytes
		return types.CompareBlockScaledFromBytes(left, right, false) == 0
	default:
		return bytes.Equal(left, right)
	}
}

func canonicalVecEqual(left, right []byte, elementSize int) bool {
	if len(left) != len(right) || len(left)%elementSize != 0 {
		return bytes.Equal(left, right)
	}
	for offset := 0; offset < len(left); offset += elementSize {
		switch elementSize {
		case 2:
			leftBits := binary.LittleEndian.Uint16(left[offset:])
			rightBits := binary.LittleEndian.Uint16(right[offset:])
			if leftBits<<1 == 0 {
				leftBits = 0
			}
			if rightBits<<1 == 0 {
				rightBits = 0
			}
			if leftBits != rightBits {
				return false
			}
		case 4:
			leftBits := CanonicalFloat32Bits(
				math.Float32frombits(binary.LittleEndian.Uint32(left[offset:])))
			rightBits := CanonicalFloat32Bits(
				math.Float32frombits(binary.LittleEndian.Uint32(right[offset:])))
			if leftBits != rightBits {
				return false
			}
		case 8:
			leftBits := CanonicalFloat64Bits(
				math.Float64frombits(binary.LittleEndian.Uint64(left[offset:])))
			rightBits := CanonicalFloat64Bits(
				math.Float64frombits(binary.LittleEndian.Uint64(right[offset:])))
			if leftBits != rightBits {
				return false
			}
		}
	}
	return true
}

func canonicalByteJSONSize(value bytejson.ByteJson) int {
	if size, ok := bytejson.CanonicalNumberSize(value); ok {
		return size
	}
	if size, ok := bytejson.CanonicalBinarySize(value); ok {
		return size
	}
	switch value.Type {
	case bytejson.TpCodeArray:
		size := 1 + 4
		for i := 0; i < value.GetElemCnt(); i++ {
			size += 4 + canonicalByteJSONSize(value.GetArrayElem(i))
		}
		return size
	case bytejson.TpCodeObject:
		size := 1 + 4
		for i := 0; i < value.GetElemCnt(); i++ {
			size += 4 + len(value.GetObjectKey(i))
			size += 4 + canonicalByteJSONSize(value.GetObjectVal(i))
		}
		return size
	default:
		return 1 + len(value.Data)
	}
}

// AppendCanonicalJSON appends the resident/spill key bytes for one JSON value.
// Binary JSON stores 1 as INT64 and 1.0 as FLOAT64 even though scalar JSON
// equality identifies them. Numeric nodes therefore use a private key-only
// domain, including inside arrays and objects; other scalar representations
// remain byte-for-byte compatible with their storage form.
func AppendCanonicalJSON(dst, value []byte) []byte {
	if len(value) == 0 {
		return dst
	}
	decoded := types.DecodeJson(value)
	if !canonicalByteJSONValid(decoded) {
		dst = append(dst, canonicalJSONMalformedMarker)
		return append(dst, value...)
	}
	return appendCanonicalByteJSON(dst, decoded)
}

func canonicalByteJSONValid(value bytejson.ByteJson) bool {
	switch value.Type {
	case bytejson.TpCodeLiteral:
		return len(value.Data) == 1 &&
			(value.Data[0] == bytejson.LiteralNull ||
				value.Data[0] == bytejson.LiteralTrue ||
				value.Data[0] == bytejson.LiteralFalse)
	case bytejson.TpCodeInt64, bytejson.TpCodeUint64, bytejson.TpCodeFloat64, bytejson.TpCodeDecimal:
		_, ok := bytejson.CanonicalNumberSize(value)
		return ok
	case bytejson.TpCodeString, bytejson.TpCodeDate, bytejson.TpCodeTime, bytejson.TpCodeDatetime:
		_, ok := bytejson.ValidUvarintPayload(value.Data)
		return ok
	case bytejson.TpCodeBlob, bytejson.TpCodeOpaque, bytejson.TpCodeBit:
		_, ok := bytejson.CanonicalBinarySize(value)
		return ok
	case bytejson.TpCodeArray, bytejson.TpCodeObject:
		return bytejson.ValidContainer(value.Type, value.Data, func(tp byte, data []byte) bool {
			return canonicalByteJSONValid(bytejson.ByteJson{Type: bytejson.TpCode(tp), Data: data})
		})
	default:
		return false
	}
}

func appendCanonicalByteJSON(dst []byte, value bytejson.ByteJson) []byte {
	if numeric, ok := bytejson.AppendCanonicalNumber(dst, value); ok {
		return numeric
	}
	if binaryValue, ok := bytejson.AppendCanonicalBinary(dst, value); ok {
		return binaryValue
	}

	switch value.Type {
	case bytejson.TpCodeArray:
		dst = append(dst, byte(value.Type))
		dst = appendCanonicalUint32(dst, uint32(value.GetElemCnt()))
		for i := 0; i < value.GetElemCnt(); i++ {
			lengthOffset := len(dst)
			dst = appendCanonicalUint32(dst, 0)
			valueOffset := len(dst)
			dst = appendCanonicalByteJSON(dst, value.GetArrayElem(i))
			binary.LittleEndian.PutUint32(dst[lengthOffset:], uint32(len(dst)-valueOffset))
		}
		return dst
	case bytejson.TpCodeObject:
		dst = append(dst, byte(value.Type))
		dst = appendCanonicalUint32(dst, uint32(value.GetElemCnt()))
		for i := 0; i < value.GetElemCnt(); i++ {
			key := value.GetObjectKey(i)
			dst = appendCanonicalUint32(dst, uint32(len(key)))
			dst = append(dst, key...)
			lengthOffset := len(dst)
			dst = appendCanonicalUint32(dst, 0)
			valueOffset := len(dst)
			dst = appendCanonicalByteJSON(dst, value.GetObjectVal(i))
			binary.LittleEndian.PutUint32(dst[lengthOffset:], uint32(len(dst)-valueOffset))
		}
		return dst
	default:
		dst = append(dst, byte(value.Type))
		return append(dst, value.Data...)
	}
}

func appendCanonicalUint32(dst []byte, value uint32) []byte {
	var encoded [4]byte
	binary.LittleEndian.PutUint32(encoded[:], value)
	return append(dst, encoded[:]...)
}

// AppendCanonicalVecF32 appends VECF32 key bytes with SQL-equal signed-zero
// elements mapped to the single all-zero representation. The input vector is
// never mutated and its byte length is preserved.
func AppendCanonicalVecF32(dst, value []byte) []byte {
	start := len(dst)
	dst = append(dst, value...)
	if len(value)%4 != 0 {
		return dst
	}
	canonical := dst[start:]
	for offset := 0; offset < len(canonical); offset += 4 {
		bits := binary.LittleEndian.Uint32(canonical[offset:])
		canonicalBits := CanonicalFloat32Bits(math.Float32frombits(bits))
		if bits != canonicalBits {
			binary.LittleEndian.PutUint32(canonical[offset:], canonicalBits)
		}
	}
	return dst
}

// AppendCanonicalVecF64 is the FLOAT64-array counterpart of
// AppendCanonicalVecF32.
func AppendCanonicalVecF64(dst, value []byte) []byte {
	start := len(dst)
	dst = append(dst, value...)
	if len(value)%8 != 0 {
		return dst
	}
	canonical := dst[start:]
	for offset := 0; offset < len(canonical); offset += 8 {
		bits := binary.LittleEndian.Uint64(canonical[offset:])
		canonicalBits := CanonicalFloat64Bits(math.Float64frombits(bits))
		if bits != canonicalBits {
			binary.LittleEndian.PutUint64(canonical[offset:], canonicalBits)
		}
	}
	return dst
}

// AppendCanonicalVecF16 appends BF16/FLOAT16 array bytes with both signed-zero
// representations mapped to zero. Both formats use the high bit as sign and
// all remaining bits as exponent/mantissa.
func AppendCanonicalVecF16(dst, value []byte) []byte {
	start := len(dst)
	dst = append(dst, value...)
	if len(value)%2 != 0 {
		return dst
	}
	canonical := dst[start:]
	for offset := 0; offset < len(canonical); offset += 2 {
		bits := binary.LittleEndian.Uint16(canonical[offset:])
		if bits<<1 == 0 {
			binary.LittleEndian.PutUint16(canonical[offset:], 0)
		}
	}
	return dst
}

// AppendCanonicalVecBlock appends the equality key of a vecf8/vecf4 cell: its decoded
// float32 values, little endian, with signed zero mapped to zero. Cells that encode the
// same values (another block or global scale) get one key, as SQL equality compares the
// decoded values. A malformed cell keeps its bytes.
func AppendCanonicalVecBlock(dst, value []byte) []byte {
	cell, err := types.ParseBlockScaledCell(value)
	if err != nil {
		return append(dst, value...)
	}
	var buf [32]float32
	for off := 0; off < cell.Dim; off += len(buf) {
		n := min(len(buf), cell.Dim-off)
		cell.DequantizeRange(off, buf[:n])
		for _, v := range buf[:n] {
			dst = binary.LittleEndian.AppendUint32(dst, CanonicalFloat32Bits(v))
		}
	}
	return dst
}

// CanonicalVecBlockSize is the length of AppendCanonicalVecBlock's key.
func CanonicalVecBlockSize(value []byte) int {
	if cell, err := types.ParseBlockScaledCell(value); err == nil {
		return 4 * cell.Dim
	}
	return len(value)
}

// HashCombine merges one column hash into the hash state for a composite key.
func HashCombine(hash, columnHash uint64) uint64 {
	return hash ^ (columnHash + 0x9e3779b97f4a7c15 + (hash << 6) + (hash >> 2))
}

// ComputeXXHash computes the canonical partition hash for a set of typed key
// vectors. Type dispatch happens once per vector; row loops remain specialized
// so common raw-byte keys do not pay a per-row codec dispatch cost.
func ComputeXXHash(keyVecs []*vector.Vector, hashValues []uint64, seed uint64) {
	if len(hashValues) == 0 {
		return
	}

	rowCount := len(hashValues)
	for i := 0; i < rowCount; i++ {
		hashValues[i] = seed
	}
	if len(keyVecs) == 0 {
		return
	}

	for _, vec := range keyVecs {
		if types.IsUnicodeCollation(vec.GetType().Charset) && vec.GetType().Oid.IsMySQLString() {
			charset := vec.GetType().Charset
			computeCanonicalVarlenaXXHash(vec, hashValues, func(dst, value []byte) []byte {
				return append(dst, types.CollationKeyOrOriginal(charset, value)...)
			})
			continue
		}
		switch vec.GetType().Oid {
		case types.T_float32:
			computeFloat32XXHash(vec, hashValues)
			continue
		case types.T_float64:
			computeFloat64XXHash(vec, hashValues)
			continue
		case types.T_json:
			computeCanonicalVarlenaXXHash(vec, hashValues, AppendCanonicalJSON)
			continue
		case types.T_char:
			computeCanonicalVarlenaXXHash(vec, hashValues, AppendCanonicalChar)
			continue
		case types.T_array_float32:
			computeCanonicalVarlenaXXHash(vec, hashValues, AppendCanonicalVecF32)
			continue
		case types.T_array_float64:
			computeCanonicalVarlenaXXHash(vec, hashValues, AppendCanonicalVecF64)
			continue
		case types.T_array_bf16, types.T_array_float16:
			computeCanonicalVarlenaXXHash(vec, hashValues, AppendCanonicalVecF16)
			continue
		case types.T_array_float8, types.T_array_float4:
			computeCanonicalVarlenaXXHash(vec, hashValues, AppendCanonicalVecBlock)
			continue
		}
		if vec.IsConst() {
			columnHash := uint64(0)
			if !vec.IsConstNull() {
				columnHash = xxhash.Sum64(vec.GetRawBytesAt(0))
			}
			for i := 0; i < rowCount; i++ {
				hashValues[i] = HashCombine(hashValues[i], columnHash)
			}
			continue
		}

		n := rowCount
		if vec.Length() < n {
			n = vec.Length()
		}
		if vec.GetNulls().Any() {
			nulls := vec.GetNulls()
			for i := 0; i < n; i++ {
				if nulls.Contains(uint64(i)) {
					hashValues[i] = HashCombine(hashValues[i], 0)
				} else {
					hashValues[i] = HashCombine(hashValues[i], xxhash.Sum64(vec.GetRawBytesAt(i)))
				}
			}
		} else {
			for i := 0; i < n; i++ {
				hashValues[i] = HashCombine(hashValues[i], xxhash.Sum64(vec.GetRawBytesAt(i)))
			}
		}
	}
}

func computeCanonicalVarlenaXXHash(
	vec *vector.Vector,
	hashValues []uint64,
	appendCanonical func([]byte, []byte) []byte,
) {
	rowCount := len(hashValues)
	var scratch []byte
	if vec.IsConst() {
		columnHash := uint64(0)
		if !vec.IsConstNull() {
			scratch = appendCanonical(scratch, vec.GetRawBytesAt(0))
			columnHash = xxhash.Sum64(scratch)
		}
		for i := 0; i < rowCount; i++ {
			hashValues[i] = HashCombine(hashValues[i], columnHash)
		}
		return
	}

	n := min(rowCount, vec.Length())
	nulls := vec.GetNulls()
	for i := 0; i < n; i++ {
		if nulls.Contains(uint64(i)) {
			hashValues[i] = HashCombine(hashValues[i], 0)
			continue
		}
		scratch = appendCanonical(scratch[:0], vec.GetRawBytesAt(i))
		hashValues[i] = HashCombine(hashValues[i], xxhash.Sum64(scratch))
	}
}

func computeFloat32XXHash(vec *vector.Vector, hashValues []uint64) {
	rowCount := len(hashValues)
	codec := NewFloat32Codec(vec.GetType().Scale)
	if vec.IsConst() {
		columnHash := uint64(0)
		if !vec.IsConstNull() {
			values := vector.MustFixedColNoTypeCheck[float32](vec)
			value := codec.CanonicalBytes(values[0])
			columnHash = xxhash.Sum64(value[:])
		}
		for i := 0; i < rowCount; i++ {
			hashValues[i] = HashCombine(hashValues[i], columnHash)
		}
		return
	}

	n := rowCount
	if vec.Length() < n {
		n = vec.Length()
	}
	values := vector.MustFixedColNoTypeCheck[float32](vec)
	if vec.GetNulls().Any() {
		nulls := vec.GetNulls()
		for i := 0; i < n; i++ {
			if nulls.Contains(uint64(i)) {
				hashValues[i] = HashCombine(hashValues[i], 0)
			} else {
				value := codec.CanonicalBytes(values[i])
				hashValues[i] = HashCombine(hashValues[i], xxhash.Sum64(value[:]))
			}
		}
		return
	}
	for i := 0; i < n; i++ {
		value := codec.CanonicalBytes(values[i])
		hashValues[i] = HashCombine(hashValues[i], xxhash.Sum64(value[:]))
	}
}

// CanonicalBytesAt returns the byte representation used by SQL grouping
// equality. The caller owns null handling. canonical can alias vector storage;
// reusable preserves scratch capacity for the next call even in that case.
// Keeping this contract in keycodec prevents statistics, hash joins, and GROUP
// BY from silently defining different equality domains.
func CanonicalBytesAt(vec *vector.Vector, row int, scratch []byte) (canonical, reusable []byte) {

	if vec.IsConst() {
		row = 0
	}
	if types.IsUnicodeCollation(vec.GetType().Charset) && vec.GetType().Oid.IsMySQLString() {
		key := types.CollationKeyOrOriginal(vec.GetType().Charset, vec.GetRawBytesAt(row))
		return key, key
	}
	switch vec.GetType().Oid {
	case types.T_float32:
		values := vector.MustFixedColNoTypeCheck[float32](vec)
		value := NewFloat32Codec(vec.GetType().Scale).CanonicalBytes(values[row])
		scratch = append(scratch, value[:]...)
		return scratch, scratch
	case types.T_float64:
		values := vector.MustFixedColNoTypeCheck[float64](vec)
		value := CanonicalFloat64Bytes(values[row])
		scratch = append(scratch, value[:]...)
		return scratch, scratch
	case types.T_char:
		scratch = AppendCanonicalChar(scratch, vec.GetRawBytesAt(row))
		return scratch, scratch
	case types.T_json:
		scratch = AppendCanonicalJSON(scratch, vec.GetRawBytesAt(row))
		return scratch, scratch
	case types.T_array_float32:
		scratch = AppendCanonicalVecF32(scratch, vec.GetRawBytesAt(row))
		return scratch, scratch
	case types.T_array_float64:
		scratch = AppendCanonicalVecF64(scratch, vec.GetRawBytesAt(row))
		return scratch, scratch
	case types.T_array_bf16, types.T_array_float16:
		scratch = AppendCanonicalVecF16(scratch, vec.GetRawBytesAt(row))
		return scratch, scratch
	case types.T_array_float8, types.T_array_float4:
		scratch = AppendCanonicalVecBlock(scratch, vec.GetRawBytesAt(row))
		return scratch, scratch
	default:
		return vec.GetRawBytesAt(row), scratch
	}
}

func computeFloat64XXHash(vec *vector.Vector, hashValues []uint64) {
	rowCount := len(hashValues)
	if vec.IsConst() {
		columnHash := uint64(0)
		if !vec.IsConstNull() {
			values := vector.MustFixedColNoTypeCheck[float64](vec)
			value := CanonicalFloat64Bytes(values[0])
			columnHash = xxhash.Sum64(value[:])
		}
		for i := 0; i < rowCount; i++ {
			hashValues[i] = HashCombine(hashValues[i], columnHash)
		}
		return
	}

	n := rowCount
	if vec.Length() < n {
		n = vec.Length()
	}
	values := vector.MustFixedColNoTypeCheck[float64](vec)
	if vec.GetNulls().Any() {
		nulls := vec.GetNulls()
		for i := 0; i < n; i++ {
			if nulls.Contains(uint64(i)) {
				hashValues[i] = HashCombine(hashValues[i], 0)
			} else {
				value := CanonicalFloat64Bytes(values[i])
				hashValues[i] = HashCombine(hashValues[i], xxhash.Sum64(value[:]))
			}
		}
		return
	}
	for i := 0; i < n; i++ {
		value := CanonicalFloat64Bytes(values[i])
		hashValues[i] = HashCombine(hashValues[i], xxhash.Sum64(value[:]))
	}
}
