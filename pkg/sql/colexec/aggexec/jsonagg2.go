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
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/jsonvalue"
)

// jsonAgg is JSON_ARRAYAGG and JSON_OBJECTAGG: a SavedArgs column whose
// entry is a row's encoded JSON value (JSON_ARRAYAGG), or its key and value
// as SplitSaved reads them (JSON_OBJECTAGG). Final builds the document.
type jsonAgg struct {
	object   bool
	text     bool
	timeZone *time.Location
}

func jsonArrayAggDef(args []types.Type) (*AggregateDef, error) {
	if len(args) != 1 {
		return nil, moerr.NewInternalErrorNoCtx("json_arrayagg needs exactly one argument")
	}
	return newJSONAggDef("json_arrayagg", args, false), nil
}

func jsonObjectAggDef(args []types.Type) (*AggregateDef, error) {
	if len(args) != 2 {
		return nil, moerr.NewInternalErrorNoCtx("json_objectagg needs exactly two arguments")
	}
	return newJSONAggDef("json_objectagg", args, true), nil
}

func newJSONAggDef(name string, args []types.Type, object bool) *AggregateDef {
	j := &jsonAgg{object: object, text: jsonAggregateTextType(args[len(args)-1].Oid)}
	return &AggregateDef{
		Name:    name,
		Args:    slices.Clone(args),
		Result:  types.T_json.ToType(),
		State:   []StateColumn{{Kind: StateSavedArgs, Init: InitNull, Encode: j.encode}},
		Step:    SaveEncoded,
		Final:   j.final,
		Runtime: j,
	}
}

// The runtime holds only the session time zone, which the operator sets.
func (j *jsonAgg) setTimeZone(loc *time.Location)                           { j.timeZone = loc }
func (j *jsonAgg) SetAllocationAccount(allocation *AllocationAccount) error { return nil }
func (j *jsonAgg) ClearAllocationAccount()                                  {}
func (j *jsonAgg) Sync(s *States) error                                     { return nil }
func (j *jsonAgg) Size() int64                                              { return 0 }
func (j *jsonAgg) Free()                                                    {}

func (j *jsonAgg) encode(args []*vector.Vector) (RowEncoder, error) {
	if !j.object {
		value := jsonAggregateValueEncoder(args[0], j.timeZone, true)
		stride := jsonAggregateRowStride(args[0])
		return RowEncoder{
			Size: func(row int) (int, error) { return value.Size(row * stride) },
			Append: func(dst []byte, row int) ([]byte, error) {
				return value.Append(dst, row*stride)
			},
		}, nil
	}
	keys := args[0]
	if !keys.GetType().Oid.IsMySQLString() {
		return RowEncoder{}, moerr.NewInvalidInputNoCtxf(
			"json_objectagg key must be a string, got %v", keys.GetType().String())
	}
	keyParam := vector.GenerateFunctionStrParameter(keys)
	value := jsonAggregateValueEncoder(args[1], j.timeZone, false)
	keyStride, valueStride := jsonAggregateRowStride(keys), jsonAggregateRowStride(args[1])
	key := func(row int) ([]byte, error) {
		k, null := keyParam.GetStrValue(uint64(row * keyStride))
		if null {
			return nil, moerr.NewInvalidInputNoCtx("json_objectagg key cannot be NULL")
		}
		return k, nil
	}
	return RowEncoder{
		Size: func(row int) (int, error) {
			k, err := key(row)
			if err != nil {
				return 0, err
			}
			n, err := value.Size(row * valueStride)
			if err != nil {
				return 0, err
			}
			if len(k) > math.MaxUint32 || n > math.MaxUint32 || len(k) > math.MaxInt-8-n {
				return 0, mpool.ErrAllocationAllocatorLimit
			}
			return 8 + len(k) + n, nil
		},
		Append: func(dst []byte, row int) ([]byte, error) {
			k, err := key(row)
			if err != nil {
				return nil, err
			}
			n, err := value.Size(row * valueStride)
			if err != nil {
				return nil, err
			}
			dst = binary.BigEndian.AppendUint32(dst, uint32(len(k)))
			dst = append(dst, k...)
			dst = binary.BigEndian.AppendUint32(dst, uint32(n))
			return value.Append(dst, row*valueStride)
		},
	}, nil
}

func isJSONNullValue(value []byte) bool {
	return len(value) == 2 && value[0] == bytejson.TpCodeLiteral && value[1] == bytejson.LiteralNull
}

// final builds each group's document from its entries, which reference the
// saved arguments and stay valid until the state changes.
func (j *jsonAgg) final(s *States, chunk int, out *vector.Vector) error {
	ae := s.ae
	var kv [2][]byte
	for row := 0; row < s.Rows(chunk); row++ {
		n := s.SavedRows(chunk, row)
		if n == 0 {
			if err := vector.AppendNull(out, ae.mp); err != nil {
				return err
			}
			continue
		}
		entries, err := makeAccountedScratch[jsonAggregateEntry](ae.allocation, ae.mp, n)
		if err != nil {
			return err
		}
		count := 0
		err = s.EachSaved(chunk, row, func(arg []byte) error {
			if count == n {
				return moerr.NewInternalErrorNoCtx("json aggregate has more entries than it saved")
			}
			entry := jsonAggregateEntry{ordinal: uint32(count), value: arg}
			if j.object {
				if err := SplitSaved(arg, kv[:]); err != nil {
					return err
				}
				entry.key, entry.value = kv[0], kv[1]
			}
			if len(entry.value) == 0 {
				return moerr.NewInvalidInputNoCtx("invalid json aggregate value")
			}
			entries[count] = entry
			count++
			return nil
		})
		var normalized []byte
		if err == nil {
			if s.Distinct() {
				count = j.distinct(entries[:count])
			}
			normalized, err = normalizeJSONAggregateEntries(
				entries[:count], j.object, j.text, ae.allocation, ae.mp)
		}
		if err == nil {
			err = j.appendDocument(out, entries[:count], ae.mp)
		}
		mpool.FreeSlice(ae.mp, normalized)
		mpool.FreeSlice(ae.mp, entries)
		if err != nil {
			return err
		}
	}
	return nil
}

// distinct keeps the first of each value, or (key, value) pair, and every
// JSON_ARRAYAGG NULL; the entries stay in input order.
func (j *jsonAgg) distinct(entries []jsonAggregateEntry) int {
	slices.SortFunc(entries, func(left, right jsonAggregateEntry) int {
		if !j.object {
			leftNull, rightNull := isJSONNullValue(left.value), isJSONNullValue(right.value)
			if leftNull || rightNull {
				if leftNull != rightNull {
					if leftNull {
						return -1
					}
					return 1
				}
				return int(left.ordinal) - int(right.ordinal)
			}
		} else if cmp := bytes.Compare(left.key, right.key); cmp != 0 {
			return cmp
		}
		if cmp := bytes.Compare(left.value, right.value); cmp != 0 {
			return cmp
		}
		return int(left.ordinal) - int(right.ordinal)
	})
	out := 0
	for _, entry := range entries {
		if out > 0 && (j.object || !isJSONNullValue(entry.value)) &&
			bytes.Equal(entries[out-1].key, entry.key) &&
			bytes.Equal(entries[out-1].value, entry.value) {
			continue
		}
		entries[out] = entry
		out++
	}
	slices.SortFunc(entries[:out], func(left, right jsonAggregateEntry) int {
		return int(left.ordinal) - int(right.ordinal)
	})
	return out
}

// appendDocument appends the array of the entries, or the object of each
// key's last value.
func (j *jsonAgg) appendDocument(out *vector.Vector, entries []jsonAggregateEntry, mp *mpool.MPool) error {
	if !j.object {
		return vector.AppendByteJsonEncoded(out, bytejson.NewIndexedArrayEncoder(
			jsonArrayEntrySource(entries)), mp)
	}
	slices.SortStableFunc(entries, func(left, right jsonAggregateEntry) int {
		return bytes.Compare(left.key, right.key)
	})
	count := 0
	for index := 0; index < len(entries); {
		last := index
		for last+1 < len(entries) && bytes.Equal(entries[last+1].key, entries[index].key) {
			last++
		}
		entries[count] = entries[last]
		count++
		index = last + 1
	}
	return vector.AppendByteJsonEncoded(out, bytejson.NewIndexedObjectEncoder(
		jsonObjectEntrySource(entries[:count])), mp)
}

func jsonAggregateValueSize(vec *vector.Vector, row uint64, locations ...*time.Location) (int, error) {
	var loc *time.Location
	if len(locations) > 0 {
		loc = locations[0]
	}
	if vec.IsNull(row) || vec.GetType().Oid == types.T_any || vec.GetType().Oid == types.T_bool {
		return 2, nil
	}
	typ := vec.GetType()
	if typ.Oid == types.T_date || typ.Oid == types.T_time || typ.Oid == types.T_datetime ||
		typ.Oid == types.T_timestamp || typ.Oid == types.T_year {
		value, err := buildValueByteJsonWithLocation(vec, row, loc)
		if err != nil {
			return 0, err
		}
		encoded, err := value.Marshal()
		if err != nil {
			return 0, err
		}
		return len(encoded), nil
	}
	switch typ.Oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64:
		return 9, nil
	case types.T_decimal64:
		value := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)[row].Format(typ.Scale)
		return jsonAggregateDecimalSize(value), nil
	case types.T_decimal128:
		value := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)[row].Format(typ.Scale)
		return jsonAggregateDecimalSize(value), nil
	case types.T_decimal256:
		value := vector.MustFixedColNoTypeCheck[types.Decimal256](vec)[row].Format(typ.Scale)
		return jsonAggregateDecimalSize(value), nil
	case types.T_char, types.T_varchar, types.T_text:
		length := len(vec.GetBytesAt(int(row)))
		return 1 + jsonUvarintSize(uint64(length)) + length, nil
	case types.T_uuid:
		return 1 + jsonUvarintSize(36) + 36, nil
	case types.T_json:
		data := vec.GetBytesAt(int(row))
		if len(data) == 0 {
			return 0, moerr.NewInvalidInputNoCtx("invalid json aggregate value")
		}
		return len(data), nil
	case types.T_array_float32:
		return jsonArrayAggregateSize[float32](vec.GetBytesAt(int(row)))
	case types.T_array_float64:
		return jsonArrayAggregateSize[float64](vec.GetBytesAt(int(row)))
	case types.T_array_bf16:
		return jsonArrayAggregateSize[types.BF16](vec.GetBytesAt(int(row)))
	case types.T_array_float16:
		return jsonArrayAggregateSize[types.Float16](vec.GetBytesAt(int(row)))
	case types.T_array_int8:
		return jsonArrayAggregateSize[int8](vec.GetBytesAt(int(row)))
	case types.T_array_uint8:
		return jsonArrayAggregateSize[uint8](vec.GetBytesAt(int(row)))
	default:
		return 0, moerr.NewInvalidInputNoCtxf(
			"unsupported type for json aggregate: %v", typ.String())
	}
}

func jsonAggregateDecimalSize(value string) int {
	return 1 + jsonUvarintSize(uint64(len(value))) + len(value)
}

func jsonArrayAggregateValueSize(vec *vector.Vector, row uint64, locations ...*time.Location) (int, error) {
	var loc *time.Location
	if len(locations) > 0 {
		loc = locations[0]
	}
	if !isSharedJSONArrayValueType(vec.GetType().Oid) {
		return jsonAggregateValueSize(vec, row, loc)
	}
	value, err := buildJSONArrayValueByteJson(vec, row, loc)
	if err != nil {
		return 0, err
	}
	return 1 + len(value.Data), nil
}

func appendJSONAggregateDecimal(dst []byte, value string) []byte {
	dst = append(dst, bytejson.TpCodeDecimal)
	return appendJSONBinaryString(dst, []byte(value))
}

func jsonAggregateDecimal(value string) bytejson.ByteJson {
	return bytejson.ByteJson{
		Type: bytejson.TpCodeDecimal,
		Data: appendJSONBinaryString(nil, []byte(value)),
	}
}

func jsonUvarintSize(value uint64) int {
	var scratch [binary.MaxVarintLen64]byte
	return binary.PutUvarint(scratch[:], value)
}

func jsonArrayAggregateSize[T types.ArrayElement](raw []byte) (int, error) {
	count := len(types.BytesToArray[T](raw))
	if uint64(count) > (math.MaxUint32-8)/13 {
		return 0, moerr.NewInvalidInputNoCtx("json array is too large")
	}
	return 1 + 8 + count*13, nil
}

func appendJSONBinaryString(dst, value []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendJSONInt64(dst []byte, value int64) []byte {
	var data [8]byte
	binary.LittleEndian.PutUint64(data[:], uint64(value))
	return append(dst, data[:]...)
}

func appendJSONUint64(dst []byte, value uint64) []byte {
	var data [8]byte
	binary.LittleEndian.PutUint64(data[:], value)
	return append(dst, data[:]...)
}

func appendJSONFloat64(dst []byte, value float64) []byte {
	return appendJSONUint64(dst, math.Float64bits(value))
}

func appendJSONAggregateValue(
	dst []byte,
	vec *vector.Vector,
	row uint64,
	locations ...*time.Location,
) ([]byte, error) {
	var loc *time.Location
	if len(locations) > 0 {
		loc = locations[0]
	}
	if vec.IsNull(row) {
		return append(dst, bytejson.TpCodeLiteral, bytejson.LiteralNull), nil
	}
	typ := vec.GetType()
	if typ.Oid == types.T_date || typ.Oid == types.T_time || typ.Oid == types.T_datetime ||
		typ.Oid == types.T_timestamp || typ.Oid == types.T_year {
		value, err := buildValueByteJsonWithLocation(vec, row, loc)
		if err != nil {
			return nil, err
		}
		encoded, err := value.Marshal()
		if err != nil {
			return nil, err
		}
		return append(dst, encoded...), nil
	}
	switch typ.Oid {
	case types.T_any:
		return append(dst, bytejson.TpCodeLiteral, bytejson.LiteralNull), nil
	case types.T_bool:
		literal := bytejson.LiteralFalse
		if vector.MustFixedColNoTypeCheck[bool](vec)[row] {
			literal = bytejson.LiteralTrue
		}
		return append(dst, bytejson.TpCodeLiteral, literal), nil
	case types.T_int8:
		dst = append(dst, bytejson.TpCodeInt64)
		return appendJSONInt64(dst, int64(vector.MustFixedColNoTypeCheck[int8](vec)[row])), nil
	case types.T_int16:
		dst = append(dst, bytejson.TpCodeInt64)
		return appendJSONInt64(dst, int64(vector.MustFixedColNoTypeCheck[int16](vec)[row])), nil
	case types.T_int32:
		dst = append(dst, bytejson.TpCodeInt64)
		return appendJSONInt64(dst, int64(vector.MustFixedColNoTypeCheck[int32](vec)[row])), nil
	case types.T_int64:
		dst = append(dst, bytejson.TpCodeInt64)
		return appendJSONInt64(dst, vector.MustFixedColNoTypeCheck[int64](vec)[row]), nil
	case types.T_uint8:
		dst = append(dst, bytejson.TpCodeUint64)
		return appendJSONUint64(dst, uint64(vector.MustFixedColNoTypeCheck[uint8](vec)[row])), nil
	case types.T_uint16:
		dst = append(dst, bytejson.TpCodeUint64)
		return appendJSONUint64(dst, uint64(vector.MustFixedColNoTypeCheck[uint16](vec)[row])), nil
	case types.T_uint32:
		dst = append(dst, bytejson.TpCodeUint64)
		return appendJSONUint64(dst, uint64(vector.MustFixedColNoTypeCheck[uint32](vec)[row])), nil
	case types.T_uint64:
		dst = append(dst, bytejson.TpCodeUint64)
		return appendJSONUint64(dst, vector.MustFixedColNoTypeCheck[uint64](vec)[row]), nil
	case types.T_float32:
		dst = append(dst, bytejson.TpCodeFloat64)
		return appendJSONFloat64(dst, float64(vector.MustFixedColNoTypeCheck[float32](vec)[row])), nil
	case types.T_float64:
		dst = append(dst, bytejson.TpCodeFloat64)
		return appendJSONFloat64(dst, vector.MustFixedColNoTypeCheck[float64](vec)[row]), nil
	case types.T_decimal64:
		value := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)[row].Format(typ.Scale)
		return appendJSONAggregateDecimal(dst, value), nil
	case types.T_decimal128:
		value := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)[row].Format(typ.Scale)
		return appendJSONAggregateDecimal(dst, value), nil
	case types.T_decimal256:
		value := vector.MustFixedColNoTypeCheck[types.Decimal256](vec)[row].Format(typ.Scale)
		return appendJSONAggregateDecimal(dst, value), nil
	case types.T_char, types.T_varchar, types.T_text:
		dst = append(dst, bytejson.TpCodeString)
		return appendJSONBinaryString(dst, vec.GetBytesAt(int(row))), nil
	case types.T_uuid:
		value := vector.MustFixedColNoTypeCheck[types.Uuid](vec)[row].String()
		dst = append(dst, bytejson.TpCodeString)
		return appendJSONBinaryString(dst, []byte(value)), nil
	case types.T_json:
		data := vec.GetBytesAt(int(row))
		if len(data) == 0 {
			return nil, moerr.NewInvalidInputNoCtx("invalid json aggregate value")
		}
		return append(dst, data...), nil
	case types.T_array_float32:
		return appendJSONArray[float32](dst, vec.GetBytesAt(int(row)), func(v float32) float64 { return float64(v) })
	case types.T_array_float64:
		return appendJSONArray[float64](dst, vec.GetBytesAt(int(row)), func(v float64) float64 { return v })
	case types.T_array_bf16:
		return appendJSONArray[types.BF16](dst, vec.GetBytesAt(int(row)), func(v types.BF16) float64 { return float64(v.ToFloat32()) })
	case types.T_array_float16:
		return appendJSONArray[types.Float16](dst, vec.GetBytesAt(int(row)), func(v types.Float16) float64 { return float64(v.ToFloat32()) })
	case types.T_array_int8:
		return appendJSONArray[int8](dst, vec.GetBytesAt(int(row)), func(v int8) float64 { return float64(v) })
	case types.T_array_uint8:
		return appendJSONArray[uint8](dst, vec.GetBytesAt(int(row)), func(v uint8) float64 { return float64(v) })
	default:
		return nil, moerr.NewInvalidInputNoCtxf(
			"unsupported type for json aggregate: %v", typ.String())
	}
}

func appendJSONArrayAggregateValue(dst []byte, vec *vector.Vector, row uint64, locations ...*time.Location) ([]byte, error) {
	var loc *time.Location
	if len(locations) > 0 {
		loc = locations[0]
	}
	if !isSharedJSONArrayValueType(vec.GetType().Oid) {
		return appendJSONAggregateValue(dst, vec, row, loc)
	}
	value, err := buildJSONArrayValueByteJson(vec, row, loc)
	if err != nil {
		return nil, err
	}
	dst = append(dst, byte(value.Type))
	return append(dst, value.Data...), nil
}

func appendJSONArray[T types.ArrayElement](
	dst []byte,
	raw []byte,
	widen func(T) float64,
) ([]byte, error) {
	values := types.BytesToArray[T](raw)
	if uint64(len(values)) > math.MaxUint32 ||
		uint64(len(values)) > (math.MaxUint32-8)/13 {
		return nil, moerr.NewInvalidInputNoCtx("json array is too large")
	}
	dst = append(dst, bytejson.TpCodeArray)
	dataStart := len(dst)
	dataSize := 8 + len(values)*13
	end := dataStart + dataSize
	if end < dataStart || end > cap(dst) {
		return nil, mpool.ErrAllocationAccountInvariant
	}
	dst = dst[:end]
	clear(dst[dataStart:end])
	binary.LittleEndian.PutUint32(dst[dataStart:], uint32(len(values)))
	binary.LittleEndian.PutUint32(dst[dataStart+4:], uint32(dataSize))
	payload := dataStart + 8 + len(values)*5
	for i, value := range values {
		entry := dataStart + 8 + i*5
		dst[entry] = bytejson.TpCodeFloat64
		binary.LittleEndian.PutUint32(dst[entry+1:], uint32(payload-dataStart))
		binary.LittleEndian.PutUint64(dst[payload:], math.Float64bits(widen(value)))
		payload += 8
	}
	return dst, nil
}

func jsonAggregateValueEncoder(vec *vector.Vector, loc *time.Location, array bool) jsonvalue.OpaqueValueEncoder {
	if encoder, ok := jsonvalue.NewOpaqueValueEncoder(context.Background(), vec); ok {
		return encoder
	}
	if array {
		return jsonvalue.OpaqueValueEncoder{
			Size: func(row int) (int, error) {
				return jsonArrayAggregateValueSize(vec, uint64(row), loc)
			},
			Append: func(dst []byte, row int) ([]byte, error) {
				return appendJSONArrayAggregateValue(dst, vec, uint64(row), loc)
			},
		}
	}
	return jsonvalue.OpaqueValueEncoder{
		Size: func(row int) (int, error) {
			return jsonAggregateValueSize(vec, uint64(row), loc)
		},
		Append: func(dst []byte, row int) ([]byte, error) {
			return appendJSONAggregateValue(dst, vec, uint64(row), loc)
		},
	}
}

// jsonAggregateRowStride maps a constant vector's logical rows to row zero.
func jsonAggregateRowStride(vec *vector.Vector) int {
	if vec.IsConst() {
		return 0
	}
	return 1
}

type jsonAggregateEntry struct {
	key     []byte
	value   []byte
	ordinal uint32
}

func jsonEntryValue(entry jsonAggregateEntry) (bytejson.ByteJson, error) {
	if len(entry.value) == 0 {
		return bytejson.ByteJson{}, moerr.NewInvalidInputNoCtx("invalid json aggregate value")
	}
	return types.DecodeJson(entry.value), nil
}

func jsonAggregateTextType(oid types.T) bool {
	return oid == types.T_char || oid == types.T_varchar || oid == types.T_text
}

func jsonAggregateValueText(value []byte) ([]byte, error) {
	if len(value) == 2 && value[0] == bytejson.TpCodeLiteral && value[1] == bytejson.LiteralNull {
		return nil, nil
	}
	if len(value) < 2 || value[0] != bytejson.TpCodeString {
		return nil, moerr.NewInvalidInputNoCtx("invalid json aggregate text")
	}
	n, prefix := binary.Uvarint(value[1:])
	if prefix <= 0 || n != uint64(len(value)-1-prefix) {
		return nil, moerr.NewInvalidInputNoCtx("invalid json aggregate text")
	}
	return value[1+prefix:], nil
}

// JSON aggregate state retains the original bytes for DISTINCT and merge.
// Normalize text only when constructing the final document. Each invalid
// UTF-8 byte becomes one replacement character, as in vector_matmul's JSON.
func normalizeJSONAggregateEntries(entries []jsonAggregateEntry, keys, text bool, allocation *AllocationAccount, mp *mpool.MPool) ([]byte, error) {
	var total int
	add := func(n int) error {
		if n < 0 || n > math.MaxInt-total || uint64(n) > math.MaxUint32 {
			return moerr.NewInvalidInputNoCtx("json aggregate text is too large")
		}
		total += n
		return nil
	}
	for _, entry := range entries {
		if keys && !utf8.Valid(entry.key) {
			if err := add(jsonValidUTF8Len(entry.key)); err != nil {
				return nil, err
			}
		}
		if text {
			value, err := jsonAggregateValueText(entry.value)
			if err != nil {
				return nil, err
			}
			if value != nil && !utf8.Valid(value) {
				n := jsonValidUTF8Len(value)
				if err := add(1 + jsonUvarintSize(uint64(n)) + n); err != nil {
					return nil, err
				}
			}
		}
	}
	if total == 0 {
		return nil, nil
	}
	backing, err := makeAccountedScratch[byte](allocation, mp, total)
	if err != nil {
		return nil, err
	}
	pos := 0
	for i := range entries {
		entry := &entries[i]
		if keys && !utf8.Valid(entry.key) {
			start := pos
			pos += putJSONValidUTF8(backing[pos:], entry.key)
			entry.key = backing[start:pos]
		}
		if text {
			value, _ := jsonAggregateValueText(entry.value) // validated in the sizing pass
			if value != nil && !utf8.Valid(value) {
				start := pos
				backing[pos] = bytejson.TpCodeString
				pos++
				pos += binary.PutUvarint(backing[pos:], uint64(jsonValidUTF8Len(value)))
				pos += putJSONValidUTF8(backing[pos:], value)
				entry.value = backing[start:pos]
			}
		}
	}
	return backing, nil
}

type jsonArrayEntrySource []jsonAggregateEntry

func (s jsonArrayEntrySource) Len() int { return len(s) }
func (s jsonArrayEntrySource) Value(index int) (bytejson.ByteJson, error) {
	return jsonEntryValue(s[index])
}

type jsonObjectEntrySource []jsonAggregateEntry

func (s jsonObjectEntrySource) Len() int             { return len(s) }
func (s jsonObjectEntrySource) Key(index int) []byte { return s[index].key }
func (s jsonObjectEntrySource) Value(index int) (bytejson.ByteJson, error) {
	return jsonEntryValue(s[index])
}

func buildValueByteJsonWithLocation(vec *vector.Vector, row uint64, loc *time.Location) (bytejson.ByteJson, error) {
	if vec.GetType().Oid == types.T_date {
		// DATE has no session-dependent rendering; retain the aggregate's
		// historical string representation.
		return bytejson.CreateByteJSONWithCheck(vector.MustFixedColNoTypeCheck[types.Date](vec)[int(row)].String())
	}
	if vec.GetType().Oid == types.T_time ||
		vec.GetType().Oid == types.T_datetime || vec.GetType().Oid == types.T_timestamp ||
		vec.GetType().Oid == types.T_year {
		value, err := jsonvalue.FromVector(context.Background(), vec, int(row), loc, 0, nil)
		if err != nil {
			return bytejson.ByteJson{}, err
		}
		return bytejson.CreateByteJSONWithCheck(value)
	}
	typ := vec.GetType()
	switch typ.Oid {
	case types.T_any:
		return bytejson.Null, nil
	case types.T_bool:
		val := vector.MustFixedColNoTypeCheck[bool](vec)[int(row)]
		return bytejson.CreateByteJSONWithCheck(val)
	case types.T_int8:
		return bytejson.CreateByteJSONWithCheck(int64(vector.MustFixedColNoTypeCheck[int8](vec)[int(row)]))
	case types.T_int16:
		return bytejson.CreateByteJSONWithCheck(int64(vector.MustFixedColNoTypeCheck[int16](vec)[int(row)]))
	case types.T_int32:
		return bytejson.CreateByteJSONWithCheck(int64(vector.MustFixedColNoTypeCheck[int32](vec)[int(row)]))
	case types.T_int64:
		return bytejson.CreateByteJSONWithCheck(vector.MustFixedColNoTypeCheck[int64](vec)[int(row)])
	case types.T_uint8:
		return bytejson.CreateByteJSONWithCheck(uint64(vector.MustFixedColNoTypeCheck[uint8](vec)[int(row)]))
	case types.T_uint16:
		return bytejson.CreateByteJSONWithCheck(uint64(vector.MustFixedColNoTypeCheck[uint16](vec)[int(row)]))
	case types.T_uint32:
		return bytejson.CreateByteJSONWithCheck(uint64(vector.MustFixedColNoTypeCheck[uint32](vec)[int(row)]))
	case types.T_uint64:
		return bytejson.CreateByteJSONWithCheck(vector.MustFixedColNoTypeCheck[uint64](vec)[int(row)])
	case types.T_float32:
		return bytejson.CreateByteJSONWithCheck(float64(vector.MustFixedColNoTypeCheck[float32](vec)[int(row)]))
	case types.T_float64:
		return bytejson.CreateByteJSONWithCheck(vector.MustFixedColNoTypeCheck[float64](vec)[int(row)])
	case types.T_decimal64:
		val := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)[int(row)]
		return jsonAggregateDecimal(val.Format(typ.Scale)), nil
	case types.T_decimal128:
		val := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)[int(row)]
		return jsonAggregateDecimal(val.Format(typ.Scale)), nil
	case types.T_decimal256:
		val := vector.MustFixedColNoTypeCheck[types.Decimal256](vec)[int(row)]
		return jsonAggregateDecimal(val.Format(typ.Scale)), nil
	case types.T_char, types.T_varchar, types.T_text:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		return bytejson.CreateByteJSONWithCheck(string(data))
	case types.T_array_float32:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		arr := types.BytesToArray[float32](data)
		res := make([]any, 0, len(arr))
		for i := range arr {
			res = append(res, float64(arr[i]))
		}
		return bytejson.CreateByteJSONWithCheck(res)
	case types.T_array_float64:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		arr := types.BytesToArray[float64](data)
		res := make([]any, 0, len(arr))
		for i := range arr {
			res = append(res, arr[i])
		}
		return bytejson.CreateByteJSONWithCheck(res)
	// Narrow vector element types. BF16/Float16 widen to float32 for JSON;
	// int8/uint8 emit as JSON numbers. Each needs its own decode because
	// BytesToArray is element-typed, so a single IsArrayRelate arm cannot work.
	case types.T_array_bf16:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		arr := types.BytesToArray[types.BF16](data)
		res := make([]any, 0, len(arr))
		for i := range arr {
			res = append(res, float64(arr[i].ToFloat32()))
		}
		return bytejson.CreateByteJSONWithCheck(res)
	case types.T_array_float16:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		arr := types.BytesToArray[types.Float16](data)
		res := make([]any, 0, len(arr))
		for i := range arr {
			res = append(res, float64(arr[i].ToFloat32()))
		}
		return bytejson.CreateByteJSONWithCheck(res)
	case types.T_array_int8:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		arr := types.BytesToArray[int8](data)
		res := make([]any, 0, len(arr))
		for i := range arr {
			res = append(res, float64(arr[i]))
		}
		return bytejson.CreateByteJSONWithCheck(res)
	case types.T_array_uint8:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		arr := types.BytesToArray[uint8](data)
		res := make([]any, 0, len(arr))
		for i := range arr {
			res = append(res, float64(arr[i]))
		}
		return bytejson.CreateByteJSONWithCheck(res)
	case types.T_uuid:
		val := vector.MustFixedColNoTypeCheck[types.Uuid](vec)[int(row)]
		return bytejson.CreateByteJSONWithCheck(val.String())
	case types.T_json:
		val := vector.GenerateFunctionStrParameter(vec)
		data, _ := val.GetStrValue(row)
		return types.DecodeJson(data), nil
	default:
		return bytejson.ByteJson{}, moerr.NewInvalidInputNoCtxf("unsupported type for json aggregate: %v", typ.String())
	}
}

func buildJSONArrayValueByteJson(vec *vector.Vector, row uint64, locations ...*time.Location) (bytejson.ByteJson, error) {
	var loc *time.Location
	if len(locations) > 0 {
		loc = locations[0]
	}
	return buildValueByteJsonWithLocation(vec, row, loc)
}

func isSharedJSONArrayValueType(oid types.T) bool {
	switch oid {
	case types.T_time, types.T_datetime, types.T_timestamp, types.T_year:
		return true
	default:
		return false
	}
}
