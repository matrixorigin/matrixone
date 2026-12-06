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

//go:build !debug

package types

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
)

const (
	TSize          int = int(unsafe.Sizeof(Type{}))
	DateSize       int = 4
	TimeSize       int = 8
	DatetimeSize   int = 8
	TimestampSize  int = 8
	Decimal64Size  int = 8
	Decimal128Size int = 16
	Decimal256Size int = 32
	UuidSize       int = 16
)

func EncodeSliceWithCap[T any](v []T) []byte {
	var t T
	sz := int(unsafe.Sizeof(t))
	if cap(v) > 0 {
		return unsafe.Slice((*byte)(unsafe.Pointer(&v[0])), cap(v)*sz)[:len(v)*sz]
	}
	return nil
}

func EncodeSlice[T any](v []T) []byte {
	var t T
	sz := int(unsafe.Sizeof(t))
	if len(v) > 0 {
		return unsafe.Slice((*byte)(unsafe.Pointer(&v[0])), len(v)*sz)[:len(v)*sz]
	}
	return nil
}

func DecodeSlice[T any](v []byte) []T {
	var t T
	sz := int(unsafe.Sizeof(t))

	if len(v)%sz != 0 {
		panic(moerr.NewInternalErrorNoCtx("decode slice that is not a multiple of element size"))
	}

	if len(v) > 0 {
		return unsafe.Slice((*T)(unsafe.Pointer(&v[0])), len(v)/sz)[:len(v)/sz]
	}
	return nil
}

func Encode(v encoding.BinaryMarshaler) ([]byte, error) {
	return v.MarshalBinary()
}

func Decode(data []byte, v encoding.BinaryUnmarshaler) error {
	return v.UnmarshalBinary(data)
}

func EncodeJson(v bytejson.ByteJson) ([]byte, error) {
	//TODO handle error
	buf, _ := v.Marshal()
	return buf, nil
}

func DecodeJson(buf []byte) bytejson.ByteJson {
	bj := bytejson.ByteJson{}
	//TODO handle error
	_ = bj.Unmarshal(buf)
	return bj
}

func EncodeType(p *Type) []byte {
	return util.UnsafeToBytes(p)
}

// DecodeType is for trusted fixed-width buffers. External readers must use
// DecodeTypeChecked to reject truncated or unknown metadata without panicking.
func DecodeType(v []byte) Type {
	return *(*Type)(unsafe.Pointer(&v[0]))
}

func DecodeTypeChecked(v []byte) (Type, error) {
	if len(v) < TSize {
		return Type{}, moerr.NewInvalidInputNoCtx("short native type encoding")
	}
	typ := DecodeType(v)
	if err := typ.ValidateCollation(); err != nil {
		return Type{}, err
	}
	return typ, nil
}

func EncodeFixed[T FixedSizeT](v T) []byte {
	return util.UnsafeToBytes(&v)
}

func DecodeFixed[T FixedSizeT](v []byte) T {
	return *(*T)(unsafe.Pointer(&v[0]))
}

func DecodeBool(v []byte) bool {
	return *(*bool)(unsafe.Pointer(&v[0]))
}

func EncodeBool(v *bool) []byte {
	return util.UnsafeToBytes(v)
}

func EncodeInt8(v *int8) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeInt8(v []byte) int8 {
	return *(*int8)(unsafe.Pointer(&v[0]))
}

func EncodeUint8(v *uint8) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeUint8(v []byte) uint8 {
	return v[0]
}

func EncodeInt16(v *int16) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeInt16(v []byte) int16 {
	return *(*int16)(unsafe.Pointer(&v[0]))
}

func EncodeUint16(v *uint16) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeUint16(v []byte) uint16 {
	return *(*uint16)(unsafe.Pointer(&v[0]))
}

func EncodeInt32(v *int32) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeInt32(v []byte) int32 {
	return *(*int32)(unsafe.Pointer(&v[0]))
}

func EncodeUint32(v *uint32) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeUint32(v []byte) uint32 {
	return *(*uint32)(unsafe.Pointer(&v[0]))
}

func EncodeInt64(v *int64) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeInt64(v []byte) int64 {
	return *(*int64)(unsafe.Pointer(&v[0]))
}

func EncodeUint64(v *uint64) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeUint64(v []byte) uint64 {
	return *(*uint64)(unsafe.Pointer(&v[0]))
}

func EncodeFloat32(v *float32) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeFloat32(v []byte) float32 {
	return *(*float32)(unsafe.Pointer(&v[0]))
}

func EncodeFloat64(v *float64) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeFloat64(v []byte) float64 {
	return *(*float64)(unsafe.Pointer(&v[0]))
}

func EncodeDate(v *Date) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeDate(v []byte) Date {
	return *(*Date)(unsafe.Pointer(&v[0]))
}

func EncodeTime(v *Time) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeTime(v []byte) Time {
	return *(*Time)(unsafe.Pointer(&v[0]))
}

func EncodeDatetime(v *Datetime) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeDatetime(v []byte) Datetime {
	return *(*Datetime)(unsafe.Pointer(&v[0]))
}

func EncodeTimestamp(v *Timestamp) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeTimestamp(v []byte) Timestamp {
	return *(*Timestamp)(unsafe.Pointer(&v[0]))
}

func EncodeEnum(v *Enum) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeEnum(v []byte) Enum {
	return *(*Enum)(unsafe.Pointer(&v[0]))
}

func EncodeMoYear(v *MoYear) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeMoYear(v []byte) MoYear {
	return *(*MoYear)(unsafe.Pointer(&v[0]))
}

func EncodeDecimal64(v *Decimal64) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeDecimal64(v []byte) Decimal64 {
	return *(*Decimal64)(unsafe.Pointer(&v[0]))
}

func EncodeDecimal128(v *Decimal128) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeDecimal128(v []byte) Decimal128 {
	return *(*Decimal128)(unsafe.Pointer(&v[0]))
}

func EncodeDecimal256(v *Decimal256) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeDecimal256(v []byte) Decimal256 {
	return *(*Decimal256)(unsafe.Pointer(&v[0]))
}

func EncodeUuid(v *Uuid) []byte {
	return util.UnsafeToBytes(v)
}

func DecodeUuid(v []byte) Uuid {
	return *(*Uuid)(unsafe.Pointer(&v[0]))
}

func EncodeBlockID(v *Blockid) []byte {
	return util.UnsafeToBytes(v)
}

func EncodeTxnTS(v *TS) []byte {
	return util.UnsafeToBytes(v)
}

func EncodeStringSlice(vs []string) []byte {
	var o int32
	var buf bytes.Buffer

	cnt := int32(len(vs))
	buf.Write(EncodeInt32(&cnt))
	if cnt == 0 {
		return buf.Bytes()
	}
	os := make([]int32, cnt)
	for i, v := range vs {
		os[i] = o
		o += int32(len(v))
	}
	buf.Write(EncodeSlice(os))
	for _, v := range vs {
		buf.WriteString(v)
	}
	return buf.Bytes()
}

func DecodeStringSlice(data []byte) []string {
	var tm []byte

	cnt := DecodeInt32(data)
	if cnt == 0 {
		return nil
	}
	data = data[4:]
	vs := make([]string, cnt)
	os := DecodeSlice[int32](data[:4*cnt])
	data = data[4*cnt:]
	for i := int32(0); i < cnt; i++ {
		if i == cnt-1 {
			tm = data[os[i]:]
			vs[i] = util.UnsafeBytesToString(tm)
		} else {
			tm = data[os[i]:os[i+1]]
			vs[i] = util.UnsafeBytesToString(tm)
		}
	}
	return vs
}

func DecodeValue(val []byte, t T) any {
	switch t {
	case T_bool:
		return DecodeFixed[bool](val)
	case T_bit:
		return DecodeFixed[uint64](val)
	case T_int8:
		return DecodeFixed[int8](val)
	case T_int16:
		return DecodeFixed[int16](val)
	case T_int32:
		return DecodeFixed[int32](val)
	case T_int64:
		return DecodeFixed[int64](val)
	case T_uint8:
		return DecodeFixed[uint8](val)
	case T_uint16:
		return DecodeFixed[uint16](val)
	case T_uint32:
		return DecodeFixed[uint32](val)
	case T_uint64:
		return DecodeFixed[uint64](val)
	case T_float32:
		return DecodeFixed[float32](val)
	case T_float64:
		return DecodeFixed[float64](val)
	case T_bf16:
		return DecodeFixed[BF16](val)
	case T_float16:
		return DecodeFixed[Float16](val)
	case T_float8:
		return DecodeFixed[Float8](val)
	case T_float4:
		return DecodeFixed[Float4](val)
	case T_date:
		return DecodeFixed[Date](val)
	case T_time:
		return DecodeFixed[Time](val)
	case T_datetime:
		return DecodeFixed[Datetime](val)
	case T_timestamp:
		return DecodeFixed[Timestamp](val)
	case T_year:
		return DecodeFixed[MoYear](val)
	case T_decimal64:
		return DecodeFixed[Decimal64](val)
	case T_decimal128:
		return DecodeFixed[Decimal128](val)
	case T_decimal256:
		return DecodeFixed[Decimal256](val)
	case T_uuid:
		return DecodeFixed[Uuid](val)
	case T_rune1:
		return DecodeFixed[Rune1](val)
	case T_rune2:
		return DecodeFixed[Rune2](val)
	case T_rune3:
		return DecodeFixed[Rune3](val)
	case T_rune4:
		return DecodeFixed[Rune4](val)
	case T_TS:
		return DecodeFixed[TS](val)
	case T_Rowid:
		return DecodeFixed[Rowid](val)
	case T_Blockid:
		return DecodeFixed[Blockid](val)
	case T_char, T_varchar, T_blob, T_json, T_text, T_binary, T_varbinary, T_array_float32, T_array_float64, T_array_bf16, T_array_float16, T_array_int8, T_array_uint8, T_array_float8, T_array_float4, T_datalink, T_geometry, T_geometry32:
		return val
	case T_enum:
		return DecodeFixed[Enum](val)
	default:
		panic(fmt.Sprintf("unsupported type %v", t))
	}
}

func CompareValue(left, right any) int {
	if left == nil {
		if right == nil {
			return 0
		}
		return -1
	}
	if right == nil {
		return 1
	}

	switch lVal := left.(type) {
	case bool:
		rVal := right.(bool)
		switch {
		case lVal && !rVal:
			return 1
		case !lVal && rVal:
			return -1
		default:
			return 0
		}
	case uint64:
		return cmp.Compare(lVal, right.(uint64))
	case int8:
		return cmp.Compare(lVal, right.(int8))
	case int16:
		return cmp.Compare(lVal, right.(int16))
	case int32:
		return cmp.Compare(lVal, right.(int32))
	case int64:
		return cmp.Compare(lVal, right.(int64))
	case uint8:
		return cmp.Compare(lVal, right.(uint8))
	case uint16:
		return cmp.Compare(lVal, right.(uint16))
	case uint32:
		return cmp.Compare(lVal, right.(uint32))
	case float32:
		return cmp.Compare(lVal, right.(float32))
	case float64:
		return cmp.Compare(lVal, right.(float64))
	case BF16:
		return cmp.Compare(lVal.ToFloat32(), right.(BF16).ToFloat32())
	case Float16:
		return cmp.Compare(lVal.ToFloat32(), right.(Float16).ToFloat32())
	case Float8:
		return cmp.Compare(lVal.ToFloat32(), right.(Float8).ToFloat32())
	case Float4:
		return cmp.Compare(lVal.ToFloat32(), right.(Float4).ToFloat32())
	case Decimal64:
		return lVal.Compare(right.(Decimal64))
	case Decimal128:
		return lVal.Compare(right.(Decimal128))
	case Decimal256:
		return lVal.Compare(right.(Decimal256))
	case Date:
		return cmp.Compare(lVal, right.(Date))
	case Time:
		return cmp.Compare(lVal, right.(Time))
	case Timestamp:
		return cmp.Compare(lVal, right.(Timestamp))
	case Datetime:
		return cmp.Compare(lVal, right.(Datetime))
	case MoYear:
		return cmp.Compare(lVal, right.(MoYear))
	case Uuid:
		return lVal.Compare(right.(Uuid))
	case TS:
		rVal := right.(TS)
		return lVal.Compare(&rVal)
	case Blockid:
		rVal := right.(Blockid)
		return lVal.Compare(&rVal)
	case Rowid:
		rVal := right.(Rowid)
		return lVal.Compare(&rVal)
	case []byte:
		return bytes.Compare(lVal, right.([]byte))
	case bytejson.ByteJson:
		return bytejson.CompareByteJson(lVal, right.(bytejson.ByteJson))
	case []float32:
		return compareFloatSlice(lVal, right.([]float32))
	case []float64:
		return compareFloatSlice(lVal, right.([]float64))
	// Narrow vector element slices. ArrayElementCompare covers every element
	// type; compareFloatSlice is float-only.
	case []BF16:
		return ArrayElementCompare(lVal, right.([]BF16))
	case []Float16:
		return ArrayElementCompare(lVal, right.([]Float16))
	case []int8:
		return ArrayElementCompare(lVal, right.([]int8))
	// NOTE: no []uint8 arm — []uint8 IS []byte in Go, so a vecuint8 value is
	// already caught by the []byte case above. That is correct: for equal-length
	// arrays bytes.Compare is exactly element-wise unsigned comparison, which is
	// what ArrayElementCompare[uint8] would do.
	case Enum:
		return cmp.Compare(lVal, right.(Enum))
	case string:
		return strings.Compare(lVal, right.(string))
	default:
		panic(fmt.Sprintf("CompareValue unsupported type %T", left))
	}
}

func compareFloatSlice[T ~float32 | ~float64](left, right []T) int {
	min := len(left)
	if len(right) < min {
		min = len(right)
	}
	for i := 0; i < min; i++ {
		if left[i] < right[i] {
			return -1
		}
		if left[i] > right[i] {
			return 1
		}
	}
	switch {
	case len(left) < len(right):
		return -1
	case len(left) > len(right):
		return 1
	default:
		return 0
	}
}

func EncodeValue(val any, t T) []byte {
	switch t {
	case T_bool:
		return EncodeFixed(val.(bool))
	case T_bit:
		return EncodeFixed(val.(uint64))
	case T_int8:
		return EncodeFixed(val.(int8))
	case T_int16:
		return EncodeFixed(val.(int16))
	case T_int32:
		return EncodeFixed(val.(int32))
	case T_int64:
		return EncodeFixed(val.(int64))
	case T_uint8:
		return EncodeFixed(val.(uint8))
	case T_uint16:
		return EncodeFixed(val.(uint16))
	case T_uint32:
		return EncodeFixed(val.(uint32))
	case T_uint64:
		return EncodeFixed(val.(uint64))
	case T_float32:
		return EncodeFixed(val.(float32))
	case T_float64:
		return EncodeFixed(val.(float64))
	case T_bf16:
		return EncodeFixed(val.(BF16))
	case T_float16:
		return EncodeFixed(val.(Float16))
	case T_float8:
		return EncodeFixed(val.(Float8))
	case T_float4:
		return EncodeFixed(val.(Float4))
	case T_decimal64:
		return EncodeFixed(val.(Decimal64))
	case T_decimal128:
		return EncodeFixed(val.(Decimal128))
	case T_decimal256:
		return EncodeFixed(val.(Decimal256))
	case T_date:
		return EncodeFixed(val.(Date))
	case T_time:
		return EncodeFixed(val.(Time))
	case T_timestamp:
		return EncodeFixed(val.(Timestamp))
	case T_datetime:
		return EncodeFixed(val.(Datetime))
	case T_year:
		return EncodeFixed(val.(MoYear))
	case T_uuid:
		return EncodeFixed(val.(Uuid))
	case T_rune1:
		return EncodeFixed(val.(Rune1))
	case T_rune2:
		return EncodeFixed(val.(Rune2))
	case T_rune3:
		return EncodeFixed(val.(Rune3))
	case T_rune4:
		return EncodeFixed(val.(Rune4))
	case T_TS:
		return EncodeFixed(val.(TS))
	case T_Rowid:
		return EncodeFixed(val.(Rowid))
	case T_Blockid:
		return EncodeFixed(val.(Blockid))
	case T_char, T_varchar, T_blob, T_json, T_text, T_binary, T_varbinary,
		T_array_float32, T_array_float64, T_array_bf16, T_array_float16, T_array_int8, T_array_uint8, T_array_float8, T_array_float4, T_datalink, T_geometry, T_geometry32:
		// Mainly used by Zonemap, which receives val input from DN batch/vector.
		// This val is mostly []bytes and not []float32 or []float64
		return val.([]byte)
	case T_enum:
		return EncodeFixed(val.(Enum))
	default:
		panic(fmt.Sprintf("unsupported type %v", t))
	}
}

func WriteValues(w io.Writer, vals ...any) (n int64, err error) {
	var nr int
	for _, val := range vals {
		switch v := val.(type) {
		case []byte:
			if nr, err = w.Write(v); err != nil {
				return
			}
			n += int64(nr)
		case bool:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case int8:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case int16:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case int32:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case int64:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case uint8:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case uint16:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case uint32:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case uint64:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case float32:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case float64:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Date:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Time:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Datetime:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Timestamp:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Decimal64:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Decimal128:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Uuid:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case TS:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		case Rowid:
			if nr, err = w.Write(EncodeFixed(v)); err != nil {
				return
			}
			n += int64(nr)
		default:
			panic(moerr.NewInternalErrorNoCtxf("%T:%v not supported", v, v))
		}
	}
	return
}

func Int32ToUint32(x int32) uint32 {
	ux := uint32(x) << 1
	if x < 0 {
		ux = ^ux
	}
	return ux
}

func Uint32ToInt32(ux uint32) int32 {
	x := int32(ux >> 1)
	if ux&1 != 0 {
		x = ^x
	}
	return x
}

func WriteSizeBytes(bs []byte, w io.Writer) error {
	sz := int32(len(bs))
	if err := WriteFull(w, EncodeInt32(&sz)); err != nil {
		return err
	}
	if sz > 0 {
		if err := WriteFull(w, bs); err != nil {
			return err
		}
	}
	return nil
}

func ReadInt64(r io.Reader) (int64, error) {
	var buf [8]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(buf[:])), nil
}

func ReadUint64(r io.Reader) (uint64, error) {
	var buf [8]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(buf[:]), nil
}

func WriteInt64(w io.Writer, v int64) error {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(v))
	return WriteFull(w, buf[:])
}

func WriteUint64(w io.Writer, v uint64) error {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	return WriteFull(w, buf[:])
}

func ReadBool(r io.Reader) (bool, error) {
	var buf [1]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return false, err
	}
	return buf[0] != 0, nil
}

func ReadInt16(r io.Reader) (int16, error) {
	var buf [2]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return int16(binary.LittleEndian.Uint16(buf[:])), nil
}

func WriteInt16(w io.Writer, v int16) error {
	var buf [2]byte
	binary.LittleEndian.PutUint16(buf[:], uint16(v))
	return WriteFull(w, buf[:])
}

func ReadUint16(r io.Reader) (uint16, error) {
	var buf [2]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(buf[:]), nil
}

func WriteUint16(w io.Writer, v uint16) error {
	var buf [2]byte
	binary.LittleEndian.PutUint16(buf[:], v)
	return WriteFull(w, buf[:])
}

func ReadInt32(r io.Reader) (int32, error) {
	var buf [4]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return int32(binary.LittleEndian.Uint32(buf[:])), nil
}

func WriteInt32(w io.Writer, v int32) error {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], uint32(v))
	return WriteFull(w, buf[:])
}

func ReadUint32(r io.Reader) (uint32, error) {
	var buf [4]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(buf[:]), nil
}

func WriteUint32(w io.Writer, v uint32) error {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], v)
	return WriteFull(w, buf[:])
}

// WriteFull performs one write and reports a short write as io.ErrShortWrite.
func WriteFull(w io.Writer, data []byte) error {
	written, err := w.Write(data)
	if err != nil {
		return err
	}
	if written != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func ReadInt32AsInt(r io.Reader) (int, error) {
	var buf [4]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return int(int32(binary.LittleEndian.Uint32(buf[:]))), nil
}

func ReadByte(r io.Reader) (byte, error) {
	var buf [1]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return buf[0], nil
}

func ReadByteAsInt(r io.Reader) (int, error) {
	var buf [1]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, err
	}
	return int(buf[0]), nil
}

func ReadType(r io.Reader) (Type, error) {
	var buf [TSize]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return Type{}, err
	}
	return DecodeTypeChecked(buf[:])
}

func ReadSizeBytes(r io.Reader) (int32, []byte, error) {
	sz, err := ReadInt32(r)
	if err != nil {
		return 0, nil, err
	}
	if sz > 0 {
		bs := make([]byte, sz)
		if _, err := io.ReadFull(r, bs); err != nil {
			return 0, nil, err
		}
		return sz, bs, nil
	}
	return sz, nil, nil
}

func ReadSizeBytesToBuf(r io.Reader, buf []byte, offset int32) (int32, []byte, error) {
	sz, err := ReadInt32(r)
	if err != nil || sz == 0 {
		return 0, buf, err
	}

	if sz+offset <= int32(cap(buf)) {
		buf = buf[:offset+sz]
		if _, err := io.ReadFull(r, buf[offset:offset+sz]); err != nil {
			return 0, buf, err
		}
		return sz, buf, nil
	} else {
		newbuf := make([]byte, sz+offset)
		copy(newbuf, buf[:offset])
		if _, err := io.ReadFull(r, newbuf[offset:offset+sz]); err != nil {
			return 0, newbuf, err
		}
		return sz, newbuf, nil
	}
}

func ReadSizeBytesMp(r io.Reader, bs []byte, mp *mpool.MPool, offHeap bool) (int32, []byte, error) {
	sz, err := ReadInt32(r)
	if err != nil {
		return 0, nil, err
	}
	if sz > 0 {
		bs, err = mp.Grow(bs, int(sz), offHeap)
		if err != nil {
			return 0, nil, err
		}
		if _, err := io.ReadFull(r, bs); err != nil {
			return 0, nil, err
		}
	} else {
		if bs != nil {
			bs = bs[:0]
		}
	}
	return sz, bs, nil
}

// runeSlots views the slots of a RuneX value.
func runeSlots[R RuneT](v *R) []uint32 {
	return unsafe.Slice((*uint32)(unsafe.Pointer(v)), unsafe.Sizeof(*v)/4)
}
