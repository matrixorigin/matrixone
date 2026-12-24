/*
 * tuple.go
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2018 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Portions of this file are additionally subject to the following
 * copyright.
 *
 * Copyright (C) 2022 Matrix Origin.
 *
 * Modified the behavior of the tuple.
 */

package types

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

/*
 * Tuple type is used for encoding multiColumns to single column
 * for example:
 * we create table (a int8, b int8, primary key(a, b))
 * we need to create composite primary key to combine a and b
 * we have one method to generate the primary key([]byte):
 *    var a int8 = 1, var b int8 = 1
 *    packer := newPacker()
 *    packer.EncodeInt8(a)
 *    packer.EncodeInt8(b)
 *    var byteArr []byte
 *    byteArr = packer.GetBuf()
 * we have one method recover from []byte to tuple
 *    var tuple Tuple
 *    tuple, err = Unpack(byteArr)
 *    tuple[0] = 1
 *    tuple[1] = 1
 *
 * in the composite_primary_key_util.go, we default use method2 to encode tupleElement
 */

type TupleElement any

type Tuple []TupleElement

func (tp Tuple) String() string {
	return printTuple(tp)
}

func (tp Tuple) ErrString(scales []int32) string {
	var res strings.Builder
	if len(tp) > 1 {
		res.WriteString("(")
	}
	for i, t := range tp {
		switch t := t.(type) {
		case bool, int8, int16, int32, int64, uint8, uint16, uint32, uint64, float32, float64:
			res.WriteString(fmt.Sprintf("%v", t))
		case []byte:
			res.WriteString(*(*string)(unsafe.Pointer(&t)))
		case Date:
			res.WriteString(fmt.Sprintf("%v", t.String()))
		case Time:
			res.WriteString(fmt.Sprintf("%v", t.String()))
		case Datetime:
			res.WriteString(fmt.Sprintf("%v", t.String()))
		case Timestamp:
			res.WriteString(fmt.Sprintf("%v", t.String()))
		case Decimal64:
			res.WriteString(fmt.Sprintf("%v", t.Format(scales[i])))
		case Decimal128:
			res.WriteString(fmt.Sprintf("%v", t.Format(scales[i])))
		case Decimal256:
			res.WriteString(fmt.Sprintf("%v", t.Format(scales[i])))
		default:
			res.WriteString(fmt.Sprintf("%v", t))
		}
		if i != len(tp)-1 {
			res.WriteString(",")
		}
	}
	if len(tp) > 1 {
		res.WriteString(")")
	}
	return res.String()
}

func (tp Tuple) SQLStrings(scales []int32) []string {
	res := make([]string, 0, len(tp))
	defaultScale := int32(0)
	for i, t := range tp {
		switch t := t.(type) {
		case bool, int8, int16, int32, int64, uint8, uint16, uint32, uint64, float32, float64:
			res = append(res, fmt.Sprintf("%v", t))
		case []byte:
			res = append(res, *(*string)(unsafe.Pointer(&t)))
		case Uuid:
			res = append(res, fmt.Sprintf("%v", t.String()))
		case Date:
			res = append(res, fmt.Sprintf("%v", t.String()))
		case Time:
			res = append(res, fmt.Sprintf("%v", t.String()))
		case Datetime:
			res = append(res, fmt.Sprintf("%v", t.String()))
		case Timestamp:
			res = append(res, fmt.Sprintf("%v", t.String()))
		case Decimal64:
			if len(scales) > i {
				res = append(res, fmt.Sprintf("%v", t.Format(scales[i])))
			} else {
				res = append(res, fmt.Sprintf("%v", t.Format(defaultScale)))
			}
		case Decimal128:
			if len(scales) > i {
				res = append(res, fmt.Sprintf("%v", t.Format(scales[i])))
			} else {
				res = append(res, fmt.Sprintf("%v", t.Format(defaultScale)))
			}
		case Decimal256:
			if len(scales) > i {
				res = append(res, fmt.Sprintf("%v", t.Format(scales[i])))
			} else {
				res = append(res, fmt.Sprintf("%v", t.Format(defaultScale)))
			}
		default:
			res = append(res, fmt.Sprintf("%v", t))
		}
	}
	return res
}

func printTuple(tuple Tuple) string {
	var res strings.Builder
	for i, t := range tuple {
		switch t := t.(type) {
		case bool:
			res.WriteString(fmt.Sprintf("(bool: %v)", t))
		case int8:
			res.WriteString(fmt.Sprintf("(int8: %v)", t))
		case int16:
			res.WriteString(fmt.Sprintf("(int16: %v)", t))
		case int32:
			res.WriteString(fmt.Sprintf("(int32: %v)", t))
		case int64:
			res.WriteString(fmt.Sprintf("(int64: %v)", t))
		case uint8:
			res.WriteString(fmt.Sprintf("(uint8: %v)", t))
		case uint16:
			res.WriteString(fmt.Sprintf("(uint16: %v)", t))
		case uint32:
			res.WriteString(fmt.Sprintf("(uint32: %v)", t))
		case uint64:
			res.WriteString(fmt.Sprintf("(uint64: %v)", t))
		case Date:
			res.WriteString(fmt.Sprintf("(date: %v)", t.String()))
		case Time:
			res.WriteString(fmt.Sprintf("(time: %v)", t.String()))
		case Datetime:
			res.WriteString(fmt.Sprintf("(datetime: %v)", t.String()))
		case Timestamp:
			res.WriteString(fmt.Sprintf("(timestamp: %v)", t.String()))
		case Decimal64:
			res.WriteString(fmt.Sprintf("(decimal64: %v)", t.Format(0)))
		case Decimal128:
			res.WriteString(fmt.Sprintf("(decimal128: %v)", t.Format(0)))
		case Decimal256:
			res.WriteString(fmt.Sprintf("(decimal256: %v)", t.Format(0)))
		case []byte:
			res.WriteString(fmt.Sprintf("([]byte: %v)", t))
		case float32:
			res.WriteString(fmt.Sprintf("(float32: %v)", t))
		case float64:
			res.WriteString(fmt.Sprintf("(float64: %v)", t))
		default:
			res.WriteString(fmt.Sprintf("(unorganizedType: %v)", t))
		}
		if i != len(tuple)-1 {
			res.WriteString(",")
		}
	}
	res.WriteString(")")
	return res.String()
}

const (
	nilCode        = 0x00
	bytesCode      = 0x01
	bytesMaxCode   = 0x02
	intZeroCode    = 0x14
	float32Code    = 0x20
	float64Code    = 0x21
	falseCode      = 0x26
	trueCode       = 0x27
	int8Code       = 0x28
	int16Code      = 0x29
	int32Code      = 0x3a
	int64Code      = 0x3b
	uint8Code      = 0x3c
	uint16Code     = 0x3d
	uint32Code     = 0x3e
	uint64Code     = 0x40
	dateCode       = 0x41
	datetimeCode   = 0x42
	timestampCode  = 0x43
	decimal64Code  = 0x44
	decimal128Code = 0x45
	stringTypeCode = 0x46
	timeCode       = 0x47
	decimal256Code = 0x48
	enumCode       = 0x50 // TODO: reorder the list to put timeCode next to date type code?
	bitCode        = 0x51
	uuidCode       = 0x52
	objectIdCode   = 0x53
	yearCode       = 0x54
)

var sizeLimits = []uint64{
	1<<(0*8) - 1,
	1<<(1*8) - 1,
	1<<(2*8) - 1,
	1<<(3*8) - 1,
	1<<(4*8) - 1,
	1<<(5*8) - 1,
	1<<(6*8) - 1,
	1<<(7*8) - 1,
	1<<(8*8) - 1,
}

func bisectLeft(u uint64) int {
	var n int
	for sizeLimits[n] < u {
		n++
	}
	return n
}

func adjustFloatBytes(b []byte, encode bool) {
	if (encode && b[0]&0x80 != 0x00) || (!encode && b[0]&0x80 == 0x00) {
		// Negative numbers: flip all of the bytes.
		for i := 0; i < len(b); i++ {
			b[i] = b[i] ^ 0xff
		}
	} else {
		// Positive number: flip just the sign bit.
		b[0] = b[0] ^ 0x80
	}
}

func findTerminator(b []byte) int {
	bp := b
	var length int

	for {
		idx := bytes.IndexByte(bp, 0x00)
		length += idx
		if idx+1 == len(bp) || bp[idx+1] != 0xFF {
			break
		}
		length += 2
		bp = bp[idx+2:]
	}
	if length == -1 {
		return len(b)
	}

	return length
}

func decodeBytes(b []byte) ([]byte, int) {
	idx := findTerminator(b[1:])
	return bytes.ReplaceAll(b[1:idx+1], []byte{0x00, 0xFF}, []byte{0x00}), idx + 2
}

func decodeInt(code byte, b []byte) (interface{}, int) {
	if b[0] == intZeroCode {
		switch code {
		case int8Code:
			return int8(0), 1
		case int16Code:
			return int16(0), 1
		case int32Code:
			return int32(0), 1
		case dateCode:
			return Date(0), 1
		case datetimeCode:
			return Datetime(0), 1
		case timestampCode:
			return Timestamp(0), 1
		case timeCode:
			return Time(0), 1
		case yearCode:
			return MoYear(0), 1
		default:
			return int64(0), 1
		}
	}

	var neg bool

	n := int(b[0]) - intZeroCode
	if n < 0 {
		n = -n
		neg = true
	}

	var bp [8]byte
	copy(bp[8-n:], b[1:n+1])
	ret := int64(binary.BigEndian.Uint64(bp[:]))

	if neg {
		switch code {
		case int8Code:
			return int8(ret - int64(sizeLimits[n])), n + 1
		case int16Code:
			return int16(ret - int64(sizeLimits[n])), n + 1
		case int32Code:
			return int32(ret - int64(sizeLimits[n])), n + 1
		case dateCode:
			return Date(ret - int64(sizeLimits[n])), n + 1
		case datetimeCode:
			return Datetime(ret - int64(sizeLimits[n])), n + 1
		case timestampCode:
			return Timestamp(ret - int64(sizeLimits[n])), n + 1
		case timeCode:
			return Time(ret - int64(sizeLimits[n])), n + 1
		case yearCode:
			return MoYear(ret - int64(sizeLimits[n])), n + 1
		default:
			return ret - int64(sizeLimits[n]), n + 1
		}
	}
	switch code {
	case int8Code:
		return int8(ret), n + 1
	case int16Code:
		return int16(ret), n + 1
	case int32Code:
		return int32(ret), n + 1
	case dateCode:
		return Date(ret), n + 1
	case datetimeCode:
		return Datetime(ret), n + 1
	case timestampCode:
		return Timestamp(ret), n + 1
	case timeCode:
		return Time(ret), n + 1
	case yearCode:
		return MoYear(ret), n + 1
	case enumCode:
		return Enum(ret), n + 1
	default:
		return ret, n + 1
	}
}

func decodeUint(code byte, b []byte) (interface{}, int) {
	if b[0] == intZeroCode {
		switch code {
		case uint8Code:
			return uint8(0), 1
		case uint16Code:
			return uint16(0), 1
		case uint32Code:
			return uint32(0), 1
		}
		return uint64(0), 1
	}
	n := int(b[0]) - intZeroCode

	var bp [8]byte
	copy(bp[8-n:], b[1:n+1])
	ret := binary.BigEndian.Uint64(bp[:])

	switch code {
	case uint8Code:
		return uint8(ret), n + 1
	case uint16Code:
		return uint16(ret), n + 1
	case uint32Code:
		return uint32(ret), n + 1
	default:
		return ret, n + 1
	}
}

func decodeFloat32(b []byte) (float32, int) {
	var bp [4]byte
	copy(bp[:], b[1:])
	adjustFloatBytes(bp[:], false)
	return math.Float32frombits(binary.BigEndian.Uint32(bp[:])), 5
}

func decodeFloat64(b []byte) (float64, int) {
	var bp [8]byte
	copy(bp[:], b[1:])
	adjustFloatBytes(bp[:], false)
	return math.Float64frombits(binary.BigEndian.Uint64(bp[:])), 9
}

func decodeDecimal64(b []byte) (Decimal64, int) {
	bp := make([]byte, 8)
	copy(bp, b[:])
	bp[0] ^= 0x80
	for i := 0; i < 4; i++ {
		bp[i] ^= bp[7-i]
		bp[7-i] ^= bp[i]
		bp[i] ^= bp[7-i]
	}
	ret := *(*Decimal64)(unsafe.Pointer(&bp[0]))
	return ret, 9
}

func decodeDecimal128(b []byte) (Decimal128, int) {
	bp := make([]byte, 16)
	copy(bp, b[:])
	bp[0] ^= 0x80
	for i := 0; i < 8; i++ {
		bp[i] ^= bp[15-i]
		bp[15-i] ^= bp[i]
		bp[i] ^= bp[15-i]
	}
	ret := *(*Decimal128)(unsafe.Pointer(&bp[0]))
	return ret, 17
}

func decodeDecimal256(b []byte) (Decimal256, int) {
	bp := make([]byte, 32)
	copy(bp, b[:])
	bp[0] ^= 0x80
	for i := 0; i < 16; i++ {
		bp[i] ^= bp[31-i]
		bp[31-i] ^= bp[i]
		bp[i] ^= bp[31-i]
	}
	ret := *(*Decimal256)(unsafe.Pointer(&bp[0]))
	return ret, 33
}

func decodeUuid(b []byte) (Uuid, int) {
	var ret Uuid
	copy(ret[:], b[1:])
	return ret, 17
}

func decodeObjectid(b []byte) (Objectid, int) {
	var ret Objectid
	segid, pos1 := decodeUuid(b)
	offset, pos2 := decodeUint(uint16Code, b[pos1:])
	u16 := offset.(uint16)
	copy(ret[:], segid[:])
	copy(ret[UuidSize:], util.UnsafeToBytes(&u16))
	return ret, pos1 + pos2
}

var DecodeTuple = decodeTuple

func decodeTuple(b []byte) (Tuple, int, []T, error) {
	var t Tuple
	schema := make([]T, 0)

	return decodeTupleTo(b, t, schema, nil)
}

// ConstraintTupleKey folds signed zeros only at typed element boundaries.
// The common case borrows the original bytes. Never edit a stored tuple or
// replace a matching byte pattern inside a string, decimal or NaN payload.
func ConstraintTupleKey(b []byte) ([]byte, error) {
	if !bytes.Contains(b, []byte{float32Code, 0x7f, 0xff, 0xff, 0xff}) &&
		!bytes.Contains(b, []byte{float64Code, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}) {
		return b, nil
	}
	return tupleZeroKey(b, false)
}

var (
	packedZero32 = []byte{float32Code, 0x80, 0, 0, 0}
	packedZero64 = []byte{float64Code, 0x80, 0, 0, 0, 0, 0, 0, 0}
)

// MayContainConstraintZero cheaply excludes canonical packed keys that
// cannot match a second physical encoding. Payload matches are conservative.
func MayContainConstraintZero(b []byte) bool {
	return bytes.Contains(b, packedZero32) || bytes.Contains(b, packedZero64)
}

// AdditionalZeroProbe is only for conservative membership probes, never for
// equality or storage. A hidden unique index can also hold opaque strings,
// so do not decode these bytes as a tuple. Keep the original probe: a
// payload match can only add an extra candidate. Multiple markers require
// fallback because two endpoints would miss mixed signs.
func AdditionalZeroProbe(b []byte) ([]byte, bool) {
	pos, width := -1, 0
	for _, marker := range [][]byte{packedZero32, packedZero64} {
		if i := bytes.Index(b, marker); i >= 0 {
			if pos >= 0 || bytes.Contains(b[i+len(marker):], marker) {
				return nil, false
			}
			pos, width = i+1, len(marker)-1
		}
	}
	if pos < 0 {
		return nil, true
	}
	alt := bytes.Clone(b)
	alt[pos] = 0x7f
	for i := pos + 1; i < pos+width; i++ {
		alt[i] = 0xff
	}
	return alt, true
}

// ConstraintTupleLower returns the lower bound of an already canonical tuple,
// or nil for an exact probe. A closed range avoids enumerating 2^N signs.
func ConstraintTupleLower(b []byte) ([]byte, error) {
	if !MayContainConstraintZero(b) {
		return nil, nil
	}
	key, err := tupleZeroKey(b, true)
	if bytes.Equal(key, b) {
		return nil, err
	}
	return key, err
}

func tupleZeroKey(b []byte, negative bool) ([]byte, error) {
	key := bytes.Clone(b)
	var values [8]TupleElement
	var schema [8]T
	_, n, _, err := decodeTupleTo(key, values[:0], schema[:0], &negative)
	if err == nil && n != len(key) {
		return nil, moerr.NewInternalErrorNoCtx("truncated constraint key")
	}
	return key, err
}

func decodeTupleTo(b []byte, t Tuple, schema []T, negativeZero *bool) (Tuple, int, []T, error) {
	// Helper function to check if we have enough bytes remaining
	checkBytes := func(pos, need int) error {
		if pos+need > len(b) {
			return moerr.NewInternalErrorNoCtxf("insufficient bytes: need %d at position %d, but only %d bytes available", need, pos, len(b)-pos)
		}
		return nil
	}

	// Helper function to decode with type code offset (most common pattern)
	decodeWithOffset := func(i int, decodeFn func(byte, []byte) (any, int), code byte) (any, int, error) {
		if err := checkBytes(i, 2); err != nil { // At least type code + 1 byte for data
			return nil, 0, err
		}
		el, off := decodeFn(code, b[i+1:])
		return el, off + 1, nil
	}
	decodeEnumWithOffset := func(i int) (any, int, error) {
		if err := checkBytes(i, 3); err != nil { // enum code + uint16 code + at least 1 byte data
			return nil, 0, err
		}
		el, off := decodeUint(uint16Code, b[i+2:])
		return Enum(el.(uint16)), off + 2, nil
	}

	i := 0
	for i < len(b) {
		var el any
		var off int
		var err error

		switch b[i] {
		case nilCode:
			schema = append(schema, T_any)
			el, off = nil, 1

		case int8Code:
			schema = append(schema, T_int8)
			el, off, err = decodeWithOffset(i, decodeInt, int8Code)

		case int16Code:
			schema = append(schema, T_int16)
			el, off, err = decodeWithOffset(i, decodeInt, int16Code)

		case int32Code:
			schema = append(schema, T_int32)
			el, off, err = decodeWithOffset(i, decodeInt, int32Code)

		case int64Code:
			schema = append(schema, T_int64)
			el, off, err = decodeWithOffset(i, decodeInt, int64Code)

		case uint8Code:
			schema = append(schema, T_uint8)
			el, off, err = decodeWithOffset(i, decodeUint, uint8Code)

		case uint16Code:
			schema = append(schema, T_uint16)
			el, off, err = decodeWithOffset(i, decodeUint, uint16Code)

		case uint32Code:
			schema = append(schema, T_uint32)
			el, off, err = decodeWithOffset(i, decodeUint, uint32Code)

		case uint64Code:
			schema = append(schema, T_uint64)
			el, off, err = decodeWithOffset(i, decodeUint, uint64Code)

		case trueCode:
			schema = append(schema, T_bool)
			el, off = true, 1

		case falseCode:
			schema = append(schema, T_bool)
			el, off = false, 1

		case float32Code:
			if err = checkBytes(i, 5); err != nil {
				return nil, i, nil, err
			}
			schema = append(schema, T_float32)
			el, off = decodeFloat32(b[i:])
			if negativeZero != nil && el.(float32) == 0 {
				bits := uint32(1 << 31)
				if *negativeZero {
					bits--
				}
				binary.BigEndian.PutUint32(b[i+1:], bits)
			}

		case float64Code:
			if err = checkBytes(i, 9); err != nil {
				return nil, i, nil, err
			}
			schema = append(schema, T_float64)
			el, off = decodeFloat64(b[i:])
			if negativeZero != nil && el.(float64) == 0 {
				bits := uint64(1 << 63)
				if *negativeZero {
					bits--
				}
				binary.BigEndian.PutUint64(b[i+1:], bits)
			}

		case dateCode:
			schema = append(schema, T_date)
			el, off, err = decodeWithOffset(i, decodeInt, dateCode)

		case datetimeCode:
			schema = append(schema, T_datetime)
			el, off, err = decodeWithOffset(i, decodeInt, datetimeCode)

		case timestampCode:
			schema = append(schema, T_timestamp)
			el, off, err = decodeWithOffset(i, decodeInt, timestampCode)

		case timeCode:
			schema = append(schema, T_time)
			el, off, err = decodeWithOffset(i, decodeInt, timeCode)

		case yearCode:
			schema = append(schema, T_year)
			el, off, err = decodeWithOffset(i, decodeInt, yearCode)

		case decimal64Code:
			if err = checkBytes(i, 9); err != nil {
				return nil, i, nil, err
			}
			schema = append(schema, T_decimal64)
			el, off = decodeDecimal64(b[i+1:])

		case decimal128Code:
			if err = checkBytes(i, 17); err != nil {
				return nil, i, nil, err
			}
			schema = append(schema, T_decimal128)
			el, off = decodeDecimal128(b[i+1:])

		case decimal256Code:
			if err = checkBytes(i, 33); err != nil {
				return nil, i, nil, err
			}
			schema = append(schema, T_decimal256)
			el, off = decodeDecimal256(b[i+1:])

		case stringTypeCode:
			if err = checkBytes(i, 2); err != nil { // At least type code + terminator
				return nil, i, nil, err
			}
			schema = append(schema, T_varchar)
			el, off = decodeBytes(b[i+1:])
			off += 1

		case bitCode:
			schema = append(schema, T_bit)
			el, off, err = decodeWithOffset(i, decodeUint, uint64Code)

		case enumCode:
			schema = append(schema, T_enum)
			el, off, err = decodeEnumWithOffset(i)

		case uuidCode:
			if err = checkBytes(i, 17); err != nil {
				return nil, i, nil, err
			}
			schema = append(schema, T_uuid)
			el, off = decodeUuid(b[i:])

		case objectIdCode:
			if err = checkBytes(i, 19); err != nil { // UUID (17) + uint16 offset (at least 2)
				return nil, i, nil, err
			}
			schema = append(schema, T_Objectid)
			el, off = decodeObjectid(b[i:])

		default:
			return nil, i, nil, moerr.NewInternalErrorNoCtxf("unable to decode tuple element with unknown typecode %02x", b[i])
		}

		if err != nil {
			return nil, i, nil, err
		}

		t = append(t, el)
		i += off
	}

	return t, i, schema, nil
}

func Unpack(b []byte) (Tuple, error) {
	t, _, _, err := decodeTuple(b)
	return t, err
}

func UnpackTo(b []byte, t Tuple, schema []T) (Tuple, []T, error) {
	t, _, schema, err := decodeTupleTo(b, t, schema, nil)
	return t, schema, err
}

func UnpackWithSchema(b []byte) (Tuple, []T, error) {
	t, _, schema, err := decodeTuple(b)
	return t, schema, err
}

// DecodeDatetimeTuplePrefix decodes the first DATETIME of a packed key. A
// zone-map endpoint may omit the rest of the tuple or contain a rounded prefix.
func DecodeDatetimeTuplePrefix(b []byte) (Datetime, bool) {
	if len(b) < 2 || b[0] != datetimeCode {
		return 0, false
	}
	width := int(b[1]) - intZeroCode
	if width < -8 || width > 8 || len(b) < 2+max(width, -width) {
		return 0, false
	}
	value, _ := decodeInt(datetimeCode, b[1:])
	dt := value.(Datetime)
	if dt == 0 {
		return dt, width == 0
	}
	if dt < 0 {
		return dt, width == -bisectLeft(-uint64(dt))
	}
	return dt, width == bisectLeft(uint64(dt))
}

// UnpackNthElement decodes only up to the nth element (0-based) and returns
// just that element plus its type. This avoids deserializing the entire tuple
// when only one element is needed, which is critical for performance in
// GROUP BY serial_extract(__mo_index_idx_col, 0, VARCHAR) queries.
func UnpackNthElement(b []byte, n int) (any, T, error) {
	checkBytes := func(pos, need int) error {
		if pos+need > len(b) {
			return moerr.NewInternalErrorNoCtxf("insufficient bytes: need %d at position %d, but only %d bytes available", need, pos, len(b)-pos)
		}
		return nil
	}

	decodeWithOffset := func(i int, decodeFn func(byte, []byte) (any, int), code byte) (any, int, error) {
		if err := checkBytes(i, 2); err != nil {
			return nil, 0, err
		}
		el, off := decodeFn(code, b[i+1:])
		return el, off + 1, nil
	}
	decodeEnumWithOffset := func(i int) (any, int, error) {
		if err := checkBytes(i, 3); err != nil {
			return nil, 0, err
		}
		el, off := decodeUint(uint16Code, b[i+2:])
		return Enum(el.(uint16)), off + 2, nil
	}

	idx := 0
	i := 0
	for i < len(b) {
		var el any
		var off int
		var err error
		var schema T

		switch b[i] {
		case nilCode:
			schema, el, off = T_any, nil, 1
		case int8Code:
			schema = T_int8
			el, off, err = decodeWithOffset(i, decodeInt, int8Code)
		case int16Code:
			schema = T_int16
			el, off, err = decodeWithOffset(i, decodeInt, int16Code)
		case int32Code:
			schema = T_int32
			el, off, err = decodeWithOffset(i, decodeInt, int32Code)
		case int64Code:
			schema = T_int64
			el, off, err = decodeWithOffset(i, decodeInt, int64Code)
		case uint8Code:
			schema = T_uint8
			el, off, err = decodeWithOffset(i, decodeUint, uint8Code)
		case uint16Code:
			schema = T_uint16
			el, off, err = decodeWithOffset(i, decodeUint, uint16Code)
		case uint32Code:
			schema = T_uint32
			el, off, err = decodeWithOffset(i, decodeUint, uint32Code)
		case uint64Code:
			schema = T_uint64
			el, off, err = decodeWithOffset(i, decodeUint, uint64Code)
		case trueCode:
			schema, el, off = T_bool, true, 1
		case falseCode:
			schema, el, off = T_bool, false, 1
		case float32Code:
			if err = checkBytes(i, 5); err != nil {
				return nil, 0, err
			}
			schema = T_float32
			el, off = decodeFloat32(b[i:])
		case float64Code:
			if err = checkBytes(i, 9); err != nil {
				return nil, 0, err
			}
			schema = T_float64
			el, off = decodeFloat64(b[i:])
		case dateCode:
			schema = T_date
			el, off, err = decodeWithOffset(i, decodeInt, dateCode)
		case datetimeCode:
			schema = T_datetime
			el, off, err = decodeWithOffset(i, decodeInt, datetimeCode)
		case timestampCode:
			schema = T_timestamp
			el, off, err = decodeWithOffset(i, decodeInt, timestampCode)
		case timeCode:
			schema = T_time
			el, off, err = decodeWithOffset(i, decodeInt, timeCode)
		case yearCode:
			schema = T_year
			el, off, err = decodeWithOffset(i, decodeInt, yearCode)
		case decimal64Code:
			if err = checkBytes(i, 9); err != nil {
				return nil, 0, err
			}
			schema = T_decimal64
			el, off = decodeDecimal64(b[i+1:])
		case decimal128Code:
			if err = checkBytes(i, 17); err != nil {
				return nil, 0, err
			}
			schema = T_decimal128
			el, off = decodeDecimal128(b[i+1:])
		case decimal256Code:
			if err = checkBytes(i, 33); err != nil {
				return nil, 0, err
			}
			schema = T_decimal256
			el, off = decodeDecimal256(b[i+1:])
		case stringTypeCode:
			if err = checkBytes(i, 2); err != nil {
				return nil, 0, err
			}
			schema = T_varchar
			el, off = decodeBytes(b[i+1:])
			off += 1
		case bitCode:
			schema = T_bit
			el, off, err = decodeWithOffset(i, decodeUint, uint64Code)
		case enumCode:
			schema = T_enum
			el, off, err = decodeEnumWithOffset(i)
		case uuidCode:
			if err = checkBytes(i, 17); err != nil {
				return nil, 0, err
			}
			schema = T_uuid
			el, off = decodeUuid(b[i:])
		case objectIdCode:
			if err = checkBytes(i, 19); err != nil {
				return nil, 0, err
			}
			schema = T_Objectid
			el, off = decodeObjectid(b[i:])
		default:
			return nil, 0, moerr.NewInternalErrorNoCtxf("unable to decode tuple element with unknown typecode %02x", b[i])
		}

		if err != nil {
			return nil, 0, err
		}

		if idx == n {
			return el, schema, nil
		}

		idx++
		i += off
	}

	return nil, 0, moerr.NewInternalErrorNoCtx("index out of range")
}

func StringifyTuple(b []byte, types []plan.Type) ([]string, error) {
	items := make([]string, len(types))

	offset := 0
	for i := 0; i < len(items) && offset < len(b); i++ {
		var (
			item    string
			itemLen int
		)

		switch {
		case b[offset] == nilCode:
			item = "null"
			itemLen = 1
		case b[offset] == int8Code:
			item, itemLen = stringifyInt(int8Code, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == int16Code:
			item, itemLen = stringifyInt(int16Code, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == int32Code:
			item, itemLen = stringifyInt(int32Code, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == int64Code:
			item, itemLen = stringifyInt(int64Code, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == uint8Code:
			item, itemLen = stringifyUint(uint8Code, b[offset+1:])
			itemLen += 1
		case b[offset] == uint16Code:
			item, itemLen = stringifyUint(uint16Code, b[offset+1:])
			itemLen += 1
		case b[offset] == uint32Code:
			item, itemLen = stringifyUint(uint32Code, b[offset+1:])
			itemLen += 1
		case b[offset] == uint64Code:
			item, itemLen = stringifyUint(uint64Code, b[offset+1:])
			itemLen += 1
		case b[offset] == trueCode:
			item = "true"
			itemLen = 1
		case b[offset] == falseCode:
			item = "false"
			itemLen = 1
		case b[offset] == float32Code:
			item, itemLen = stringifyFloat32(b[offset:])
		case b[offset] == float64Code:
			item, itemLen = stringifyFloat64(b[offset:])
		case b[offset] == dateCode:
			item, itemLen = stringifyInt(dateCode, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == datetimeCode:
			item, itemLen = stringifyInt(datetimeCode, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == timestampCode:
			item, itemLen = stringifyInt(timestampCode, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == timeCode:
			item, itemLen = stringifyInt(timeCode, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == yearCode:
			item, itemLen = stringifyInt(yearCode, b[offset+1:], types[i].Scale)
			itemLen += 1
		case b[offset] == decimal64Code:
			item, itemLen = stringifyDecimal64(b[offset+1:], types[i].Scale)
		case b[offset] == decimal128Code:
			item, itemLen = stringifyDecimal128(b[offset+1:], types[i].Scale)
		case b[offset] == decimal256Code:
			item, itemLen = stringifyDecimal256(b[offset+1:], types[i].Scale)
		case b[offset] == stringTypeCode:
			item, itemLen = stringifyBytes(b[offset+1:])
			itemLen += 1
		case b[offset] == bitCode:
			item, itemLen = stringifyUint(uint64Code, b[offset+1:])
			itemLen += 1
		case b[offset] == enumCode:
			// EncodeEnum emits [enumCode, uint16Code, ...]: skip both the enumCode and
			// the nested uint16Code byte before reading the uint payload.
			item, itemLen = stringifyUint(uint16Code, b[offset+2:])
			itemLen += 2
		case b[offset] == uuidCode:
			item, itemLen = stringifyUuid(b[offset:])
			// off += 1
		default:
			return nil, moerr.NewInternalErrorNoCtxf("unable to decode tuple element with unknown typecode %02x", b[offset])
		}

		items[i] = item
		offset += itemLen
	}

	return items, nil
}

func stringifyBytes(b []byte) (string, int) {
	idx := findTerminator(b[1:])
	return string(bytes.ReplaceAll(b[1:idx+1], []byte{0x00, 0xFF}, []byte{0x00})), idx + 2
}

func stringifyInt(code byte, b []byte, scale int32) (string, int) {
	loc := time.Local
	if b[0] == intZeroCode {
		switch code {
		case dateCode:
			return Date(0).String(), 1
		case timeCode:
			return Time(0).String2(scale), 1
		case datetimeCode:
			return Datetime(0).String2(scale), 1
		case timestampCode:
			return Timestamp(0).String2(loc, scale), 1
		case yearCode:
			return MoYear(0).String(), 1
		default:
			return "0", 1
		}
	}

	var neg bool

	n := int(b[0]) - intZeroCode
	if n < 0 {
		n = -n
		neg = true
	}

	bp := make([]byte, 8)
	copy(bp[8-n:], b[1:n+1])

	var ret int64
	binary.Read(bytes.NewBuffer(bp), binary.BigEndian, &ret)

	if neg {
		switch code {
		case dateCode:
			return Date(ret - int64(sizeLimits[n])).String(), n + 1
		case timeCode:
			return Time(ret - int64(sizeLimits[n])).String2(scale), n + 1
		case datetimeCode:
			return Datetime(ret - int64(sizeLimits[n])).String2(scale), n + 1
		case timestampCode:
			return Timestamp(ret-int64(sizeLimits[n])).String2(loc, scale), n + 1
		case yearCode:
			return MoYear(ret - int64(sizeLimits[n])).String(), n + 1
		default:
			return strconv.FormatInt(ret-int64(sizeLimits[n]), 10), n + 1
		}
	}
	switch code {
	case dateCode:
		return Date(ret).String(), n + 1
	case timeCode:
		return Time(ret).String2(scale), n + 1
	case datetimeCode:
		return Datetime(ret).String2(scale), n + 1
	case timestampCode:
		return Timestamp(ret).String2(loc, scale), n + 1
	case yearCode:
		return MoYear(ret).String(), n + 1
	//case enumCode:
	//	return Enum(ret), n + 1
	default:
		return strconv.FormatInt(ret, 10), n + 1
	}
}

func stringifyUint(code byte, b []byte) (string, int) {
	if b[0] == intZeroCode {
		return "0", 1
	}
	n := int(b[0]) - intZeroCode

	bp := make([]byte, 8)
	copy(bp[8-n:], b[1:n+1])

	var ret uint64
	binary.Read(bytes.NewBuffer(bp), binary.BigEndian, &ret)

	return strconv.FormatUint(ret, 10), n + 1
}

func stringifyFloat32(b []byte) (string, int) {
	bp := make([]byte, 4)
	copy(bp, b[1:])
	adjustFloatBytes(bp, false)
	var ret float32
	binary.Read(bytes.NewBuffer(bp), binary.BigEndian, &ret)
	return strconv.FormatFloat(float64(ret), 'G', -1, 32), 5
}

func stringifyFloat64(b []byte) (string, int) {
	bp := make([]byte, 8)
	copy(bp, b[1:])
	adjustFloatBytes(bp, false)
	var ret float64
	binary.Read(bytes.NewBuffer(bp), binary.BigEndian, &ret)
	return strconv.FormatFloat(ret, 'G', -1, 64), 9
}

func stringifyDecimal64(b []byte, scale int32) (string, int) {
	bp := make([]byte, 8)
	copy(bp, b[:])
	bp[0] ^= 0x80
	for i := 0; i < 4; i++ {
		bp[i] ^= bp[7-i]
		bp[7-i] ^= bp[i]
		bp[i] ^= bp[7-i]
	}
	ret := *(*Decimal64)(unsafe.Pointer(&bp[0]))
	return ret.Format(scale), 9
}

func stringifyDecimal128(b []byte, scale int32) (string, int) {
	bp := make([]byte, 16)
	copy(bp, b[:])
	bp[0] ^= 0x80
	for i := 0; i < 8; i++ {
		bp[i] ^= bp[15-i]
		bp[15-i] ^= bp[i]
		bp[i] ^= bp[15-i]
	}
	ret := *(*Decimal128)(unsafe.Pointer(&bp[0]))
	return ret.Format(scale), 17
}

func stringifyDecimal256(b []byte, scale int32) (string, int) {
	bp := make([]byte, 32)
	copy(bp, b[:])
	bp[0] ^= 0x80
	for i := 0; i < 16; i++ {
		bp[i] ^= bp[31-i]
		bp[31-i] ^= bp[i]
		bp[i] ^= bp[31-i]
	}
	ret := *(*Decimal256)(unsafe.Pointer(&bp[0]))
	return ret.Format(scale), 33
}

func stringifyUuid(b []byte) (string, int) {
	var ret Uuid
	copy(ret[:], b[1:])
	return ret.String(), 17
}
