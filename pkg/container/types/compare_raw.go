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

package types

import (
	"bytes"
	"cmp"
	"fmt"
)

// RawCompareFunc orders two values given as their raw bytes: the value's
// memory for a fixed-size type, the bytes themselves for a varlena type. The
// scales are those of the two values; only decimal types read them.
type RawCompareFunc func(a, b []byte, scale1, scale2 int32) int

// rawCompareRow is one row of the table.
type rawCompareRow struct {
	oid T
	fn  RawCompareFunc
}

// rawCompareRows has one row per type id whose raw bytes can be ordered.
// Adding a type means adding its row here (or to rawCompareUnsupported).
//
// The order is the one zone maps are built in: NaN sorts before every number,
// and json is ordered by its bytes.
var rawCompareRows = []rawCompareRow{
	// an uninitialized zone map has type any
	{T_any, func(_, _ []byte, _, _ int32) int { return 0 }},

	{T_bool, rawCompare(BoolAscCompare)},
	{T_bit, rawCompareOrdered[uint64]},

	{T_int8, rawCompareOrdered[int8]},
	{T_int16, rawCompareOrdered[int16]},
	{T_int32, rawCompareOrdered[int32]},
	{T_int64, rawCompareOrdered[int64]},
	{T_uint8, rawCompareOrdered[uint8]},
	{T_uint16, rawCompareOrdered[uint16]},
	{T_uint32, rawCompareOrdered[uint32]},
	{T_uint64, rawCompareOrdered[uint64]},

	{T_float32, rawCompareOrdered[float32]},
	{T_float64, rawCompareOrdered[float64]},
	{T_bf16, rawCompare(LowPrecFloatCompare[BF16])},
	{T_float16, rawCompare(LowPrecFloatCompare[Float16])},
	{T_float8, rawCompare(LowPrecFloatCompare[Float8])},
	{T_float4, rawCompare(LowPrecFloatCompare[Float4])},

	{T_decimal64, func(a, b []byte, scale1, scale2 int32) int {
		return CompareDecimal64WithScale(DecodeFixed[Decimal64](a), DecodeFixed[Decimal64](b), scale1, scale2)
	}},
	{T_decimal128, func(a, b []byte, scale1, scale2 int32) int {
		return CompareDecimal128WithScale(DecodeFixed[Decimal128](a), DecodeFixed[Decimal128](b), scale1, scale2)
	}},
	{T_decimal256, func(a, b []byte, scale1, scale2 int32) int {
		return CompareDecimal256WithScale(DecodeFixed[Decimal256](a), DecodeFixed[Decimal256](b), scale1, scale2)
	}},

	{T_date, rawCompareOrdered[Date]},
	{T_time, rawCompareOrdered[Time]},
	{T_datetime, rawCompareOrdered[Datetime]},
	{T_timestamp, rawCompareOrdered[Timestamp]},
	{T_year, rawCompareOrdered[MoYear]},

	{T_enum, rawCompareOrdered[Enum]},
	{T_uuid, rawCompare(CompareUuid)},
	{T_rune1, rawCompareRunes},
	{T_rune2, rawCompareRunes},
	{T_rune3, rawCompareRunes},
	{T_rune4, rawCompareRunes},
	{T_TS, rawCompare(TxntsAscCompare)},
	{T_Rowid, rawCompareRowid},
	{T_Blockid, rawCompare(BlockidAscCompare)},

	{T_char, rawCompareBytes},
	{T_varchar, rawCompareBytes},
	{T_binary, rawCompareBytes},
	{T_varbinary, rawCompareBytes},
	{T_json, rawCompareBytes},
	{T_blob, rawCompareBytes},
	{T_text, rawCompareBytes},
	{T_datalink, rawCompareBytes},
	{T_geometry, rawCompareBytes},
	{T_geometry32, rawCompareBytes},

	{T_array_float32, rawCompareArray(OrderedArrayCompare[float32])},
	{T_array_float64, rawCompareArray(OrderedArrayCompare[float64])},
	{T_array_bf16, rawCompareArray(LowPrecArrayCompare[BF16])},
	{T_array_float16, rawCompareArray(LowPrecArrayCompare[Float16])},
	{T_array_int8, rawCompareArray(OrderedArrayCompare[int8])},
	{T_array_uint8, rawCompareArray(OrderedArrayCompare[uint8])},
	{T_array_float8, rawCompareBlockScaled},
	{T_array_float4, rawCompareBlockScaled},
}

// rawCompareUnsupported are the type ids with no order on raw bytes.
var rawCompareUnsupported = []T{
	T_star,
	T_int128,
	T_uint128,
	T_interval,
	T_Objectid,
	T_tuple,
}

// rawCompareFuncs holds an entry for every T value; nil when the type id has
// no row.
var rawCompareFuncs = buildRawCompareFuncs(rawCompareRows)

func buildRawCompareFuncs(rows []rawCompareRow) (tbl [256]RawCompareFunc) {
	for _, r := range rows {
		if tbl[r.oid] != nil {
			panic(fmt.Sprintf("types: two raw compare rows for type id %d", r.oid))
		}
		tbl[r.oid] = r.fn
	}
	return
}

// RawComparator returns the function that orders raw values of type t. A loop
// resolves it once, before the loop. It panics for a type with no order on
// raw bytes.
// HasRawComparator reports whether RawComparator(t) exists.
func HasRawComparator(t T) bool {
	return rawCompareFuncs[t] != nil
}

func RawComparator(t T) RawCompareFunc {
	fn := rawCompareFuncs[t]
	if fn == nil {
		panic(fmt.Sprintf("unsupported type: %s", t.String()))
	}
	return fn
}

// CompareRaw orders two raw values of type t, for a single comparison such as
// that of two zone map bounds. A loop uses RawComparator.
func CompareRaw(a, b []byte, t T, scale1, scale2 int32) int {
	return RawComparator(t)(a, b, scale1, scale2)
}

func rawCompareOrdered[T OrderedT](a, b []byte, _, _ int32) int {
	return cmp.Compare(DecodeFixed[T](a), DecodeFixed[T](b))
}

func rawCompare[T FixedSizeTExceptStrType](compare func(x, y T) int) RawCompareFunc {
	return func(a, b []byte, _, _ int32) int {
		return compare(DecodeFixed[T](a), DecodeFixed[T](b))
	}
}

func rawCompareArray[T ArrayElement](compare func(x, y []T) int) RawCompareFunc {
	return func(a, b []byte, _, _ int32) int {
		return compare(BytesToArray[T](a), BytesToArray[T](b))
	}
}

func rawCompareBytes(a, b []byte, _, _ int32) int {
	return bytes.Compare(a, b)
}

func rawCompareBlockScaled(a, b []byte, _, _ int32) int {
	return CompareBlockScaledFromBytes(a, b, false)
}

// rawCompareRowid orders row ids. Either side may be a prefix of a row id (a
// segment, object or block id), which is compared with that prefix of the
// other.
func rawCompareRowid(a, b []byte, _, _ int32) int {
	if len(a) == RowidSize {
		return (*Rowid)(a).ComparePrefix(b)
	}
	return -(*Rowid)(b).ComparePrefix(a)
}
