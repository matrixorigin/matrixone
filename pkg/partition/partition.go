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

package partition

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func genericPartition[T types.FixedSizeT](sels []int64, diffs []bool, partitions []int64, vec *vector.Vector) []int64 {
	partitions = partitions[:0]
	if len(sels) == 0 {
		return partitions
	}
	diffs[0] = true
	diffs = diffs[:len(sels)]

	// Note: diffs is accumulated across multiple Partition calls (one per
	// sort key in pkg/sql/colexec/order/order.go and per partition spec in
	// pkg/sql/colexec/window/window.go). We must only OR new boundaries in
	// and never overwrite existing ones with false.
	if !vec.IsConst() {
		var n bool
		var v T

		vs := vector.MustFixedColWithTypeCheck[T](vec)
		nsp := vec.GetNulls()
		if nsp.Any() {
			for i, sel := range sels {
				w := vs[sel]
				isNull := nsp.Contains(uint64(sel))
				if n != isNull {
					diffs[i] = true
				} else if !isNull {
					diffs[i] = diffs[i] || (v != w)
				}
				// else: both NULL → equal, preserve diffs[i]
				n = isNull
				v = w
			}
		} else {
			for i, sel := range sels {
				w := vs[sel]
				diffs[i] = diffs[i] || (v != w)
				v = w
			}
		}
	}
	// vec.IsConst(): all rows equal under this key, no new boundaries.

	for i, j := int64(0), int64(len(diffs)); i < j; i++ {
		if diffs[i] {
			partitions = append(partitions, i)
		}
	}

	return partitions
}

// lowPrecisionIdentity compares bf16, float16, float8 and float4 values as float32 values
// for GROUP BY and PARTITION BY peers: 0 when equal (so -0 equals +0 and NaN equals
// nothing), 1 otherwise.
func lowPrecisionIdentity[T interface{ ToFloat32() float32 }](x, y T) int {
	if x.ToFloat32() == y.ToFloat32() {
		return 0
	}
	return 1
}

// lowPrecisionOrder compares bf16, float16, float8 and float4 values with the float32
// ORDER BY relation.
func lowPrecisionOrder[T interface{ ToFloat32() float32 }](x, y T) int {
	return types.Float32OrderAscCompare(x.ToFloat32(), y.ToFloat32())
}

func floatOrderPartition[T types.FixedSizeT](
	sels []int64,
	diffs []bool,
	partitions []int64,
	vec *vector.Vector,
	compare func(T, T) int,
) []int64 {
	partitions = partitions[:0]
	if len(sels) == 0 {
		return partitions
	}
	diffs[0] = true
	diffs = diffs[:len(sels)]

	if !vec.IsConst() {
		var n bool
		var v T
		vs := vector.MustFixedColWithTypeCheck[T](vec)
		nsp := vec.GetNulls()
		if nsp.Any() {
			for i, sel := range sels {
				w := vs[sel]
				isNull := nsp.Contains(uint64(sel))
				if n != isNull {
					diffs[i] = true
				} else if !isNull {
					diffs[i] = diffs[i] || compare(v, w) != 0
				}
				n = isNull
				v = w
			}
		} else {
			for i, sel := range sels {
				w := vs[sel]
				diffs[i] = diffs[i] || compare(v, w) != 0
				v = w
			}
		}
	}

	for i, j := int64(0), int64(len(diffs)); i < j; i++ {
		if diffs[i] {
			partitions = append(partitions, i)
		}
	}
	return partitions
}

// comparePartition partitions the rows of vec, which is not constant, by
// compare.
func comparePartition(
	sels []int64, diffs []bool, partitions []int64, vec *vector.Vector, compare vector.SQLCompare,
) []int64 {
	partitions = partitions[:0]
	if len(sels) == 0 {
		return partitions
	}
	// See genericPartition: diffs is accumulated; never overwrite to false.
	diffs[0] = true
	partitions = append(partitions, 0)
	col := vector.NewSQLColumn(vec)
	for i := 1; i < len(sels); i++ {
		diffs[i] = diffs[i] || compare(col, sels[i-1], col, sels[i]) != 0
		if diffs[i] {
			partitions = append(partitions, int64(i))
		}
	}
	return partitions
}

func bytesPartition(sels []int64, diffs []bool, partitions []int64, vec *vector.Vector) []int64 {
	return bytesPartitionBy(sels, diffs, partitions, vec, false)
}

// cellsEqual reports whether two non-null cells are equal: by decoded value for vecf8/vecf4
// cells (decoded), by collation for a unicode charset, and by bytes otherwise. decoded and
// unicode are mutually exclusive (a block-scaled vector is not a unicode string).
func cellsEqual(typ types.Type, decoded, unicode bool, v, w []byte) bool {
	if decoded {
		return types.CompareBlockScaledFromBytes(v, w, false) == 0
	}
	if unicode {
		return types.CompareStringValues(typ, v, w) == 0
	}
	return bytes.Equal(v, w)
}

// bytesPartitionBy partitions varlena cells, comparing them with cellsEqual(decoded).
func bytesPartitionBy(sels []int64, diffs []bool, partitions []int64, vec *vector.Vector, decoded bool) []int64 {
	partitions = partitions[:0]
	if len(sels) == 0 {
		return partitions
	}
	diffs[0] = true
	diffs = diffs[:len(sels)]

	// See genericPartition: diffs is accumulated; never overwrite to false. Row 0 is always
	// a boundary, so it is never compared.
	if !vec.IsConst() {
		var n bool
		var v []byte
		typ := *vec.GetType()
		unicode := types.IsUnicodeCollation(typ.Charset)

		vs, area := vector.MustVarlenaRawData(vec)
		nsp := vec.GetNulls()
		if nsp.Any() {
			for i, sel := range sels {
				w := vs[sel].GetByteSlice(area)
				isNull := nsp.Contains(uint64(sel))
				if n != isNull {
					diffs[i] = true
				} else if !isNull && i > 0 {
					diffs[i] = diffs[i] || !cellsEqual(typ, decoded, unicode, v, w)
				}
				// else: both NULL → equal, preserve diffs[i]
				n = isNull
				v = w
			}
		} else {
			for i, sel := range sels {
				w := vs[sel].GetByteSlice(area)
				if i > 0 {
					diffs[i] = diffs[i] || !cellsEqual(typ, decoded, unicode, v, w)
				}
				v = w
			}
		}
	}

	for i, j := int64(0), int64(len(diffs)); i < j; i++ {
		if diffs[i] {
			partitions = append(partitions, i)
		}
	}

	return partitions
}

// bytesOrderPartition is the ORDER BY counterpart of bytesPartition: peer
// groups follow the SQL ORDER BY comparison domain. Case-insensitive
// collations fold case (utf8mb4_general_ci weights, UCA keys for the native
// Unicode identities); every other identity keeps byte equality.
func bytesOrderPartition(sels []int64, diffs []bool, partitions []int64, vec *vector.Vector) []int64 {
	partitions = partitions[:0]
	if len(sels) == 0 {
		return partitions
	}
	diffs[0] = true
	diffs = diffs[:len(sels)]

	// See genericPartition: diffs is accumulated; never overwrite to false.
	if !vec.IsConst() {
		var n bool
		var v []byte
		typ := *vec.GetType()
		caseInsensitive := types.IsCaseInsensitiveCollation(typ.Charset)
		compare := types.StringOrderCompare(typ)

		vs, area := vector.MustVarlenaRawData(vec)
		nsp := vec.GetNulls()
		if nsp.Any() {
			for i, sel := range sels {
				w := vs[sel].GetByteSlice(area)
				isNull := nsp.Contains(uint64(sel))
				if n != isNull {
					diffs[i] = true
				} else if !isNull {
					if caseInsensitive {
						diffs[i] = diffs[i] || compare(v, w) != 0
					} else {
						diffs[i] = diffs[i] || !(bytes.Equal(v, w))
					}
				}
				// else: both NULL → equal, preserve diffs[i]
				n = isNull
				v = w
			}
		} else {
			for i, sel := range sels {
				w := vs[sel].GetByteSlice(area)
				if caseInsensitive {
					diffs[i] = diffs[i] || compare(v, w) != 0
				} else {
					diffs[i] = diffs[i] || !(bytes.Equal(v, w))
				}
				v = w
			}
		}
	}

	for i, j := int64(0), int64(len(diffs)); i < j; i++ {
		if diffs[i] {
			partitions = append(partitions, i)
		}
	}

	return partitions
}

// Partitions will return the rowSels; vs[rowSel] != vs[last_rowSel].
// by default, the 0th row is always not equal to the one before it
// (though it doesn't exist)
func Partition(sels []int64, diffs []bool, partitions []int64, vec *vector.Vector) []int64 {
	// A constant NULL has no payload domain (a literal NULL can be ANY).
	// It contributes no new boundaries, but must retain earlier sort keys.
	if vec.IsConstNull() || (vec.GetType().Oid == types.T_any && (vec.Length() == 0 || vec.AllNull())) {
		partitions = partitions[:0]
		if len(sels) == 0 {
			return partitions
		}
		diffs[0] = true
		for i, different := range diffs[:len(sels)] {
			if different {
				partitions = append(partitions, int64(i))
			}
		}
		return partitions
	}
	switch vec.GetType().Oid {
	case types.T_bool:
		return genericPartition[bool](sels, diffs, partitions, vec)
	case types.T_bit:
		return genericPartition[uint64](sels, diffs, partitions, vec)
	case types.T_int8:
		return genericPartition[int8](sels, diffs, partitions, vec)
	case types.T_int16:
		return genericPartition[int16](sels, diffs, partitions, vec)
	case types.T_int32:
		return genericPartition[int32](sels, diffs, partitions, vec)
	case types.T_int64:
		return genericPartition[int64](sels, diffs, partitions, vec)
	case types.T_uint8:
		return genericPartition[uint8](sels, diffs, partitions, vec)
	case types.T_uint16:
		return genericPartition[uint16](sels, diffs, partitions, vec)
	case types.T_uint32:
		return genericPartition[uint32](sels, diffs, partitions, vec)
	case types.T_uint64:
		return genericPartition[uint64](sels, diffs, partitions, vec)
	case types.T_float32:
		return genericPartition[float32](sels, diffs, partitions, vec)
	case types.T_float64:
		return genericPartition[float64](sels, diffs, partitions, vec)
	case types.T_uuid:
		return genericPartition[types.Uuid](sels, diffs, partitions, vec)
	case types.T_date:
		return genericPartition[types.Date](sels, diffs, partitions, vec)
	case types.T_datetime:
		return genericPartition[types.Datetime](sels, diffs, partitions, vec)
	case types.T_time:
		return genericPartition[types.Time](sels, diffs, partitions, vec)
	case types.T_timestamp:
		return genericPartition[types.Timestamp](sels, diffs, partitions, vec)
	case types.T_enum:
		return genericPartition[types.Enum](sels, diffs, partitions, vec)
	case types.T_year:
		return genericPartition[types.MoYear](sels, diffs, partitions, vec)
	case types.T_decimal64:
		return genericPartition[types.Decimal64](sels, diffs, partitions, vec)
	case types.T_decimal128:
		return genericPartition[types.Decimal128](sels, diffs, partitions, vec)
	case types.T_decimal256:
		return genericPartition[types.Decimal256](sels, diffs, partitions, vec)
	case types.T_TS:
		return genericPartition[types.TS](sels, diffs, partitions, vec)
	case types.T_Rowid:
		return genericPartition[types.Rowid](sels, diffs, partitions, vec)
	case types.T_Blockid:
		return genericPartition[types.Blockid](sels, diffs, partitions, vec)
	case types.T_bf16:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionIdentity[types.BF16])
	case types.T_float16:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionIdentity[types.Float16])
	case types.T_float8:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionIdentity[types.Float8])
	case types.T_float4:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionIdentity[types.Float4])
	case types.T_json:
		// Partition identity for JSON follows MySQL JSON value semantics,
		// matching how GROUP BY, DISTINCT and the comparison operators treat
		// the type: 1, 1.0 and 1e0 are one value, not byte-distinct
		// partitions. Reuses the JSON peer-group detector ORDER BY already
		// applies, so PARTITION BY and ORDER BY agree on grouped values.
		return jsonOrderPartition(sels, diffs, partitions, vec)
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_datalink:
		//Used by ORDER_BY SQL clause.
		//Byte partition logic doesn't use byte.Compare or Str.
		//Hence, we can use bytesPartition here.
		return bytesPartition(sels, diffs, partitions, vec)
	case types.T_array_float8, types.T_array_float4:
		// vecf8/vecf4 cells are equal when their decoded values are
		return bytesPartitionBy(sels, diffs, partitions, vec, true)
	default:
		if vec.IsConst() {
			// Even untyped NULL contributes no boundaries. This path never
			// reads values, so the helper's type parameter is immaterial.
			return genericPartition[bool](sels, diffs, partitions, vec)
		}
		if !vector.SupportsSQLCompare(vec.GetType().Oid) {
			panic(moerr.NewNotSupportedNoCtx(vec.GetType().Oid.String()))
		}
		compare, err := vector.NewSQLIdentityCompare(*vec.GetType(), false, false)
		if err != nil {
			panic(err)
		}
		return comparePartition(sels, diffs, partitions, vec, compare)
	}
}

// PartitionForOrder returns peer-group boundaries for SQL ORDER BY. Generic
// Partition intentionally retains value-identity semantics for GROUP BY,
// PARTITION BY, and storage callers; scalar NaN equality and case-insensitive
// text collation differ here.
func PartitionForOrder(sels []int64, diffs []bool, partitions []int64, vec *vector.Vector) []int64 {
	switch vec.GetType().Oid {
	case types.T_float32:
		return floatOrderPartition(sels, diffs, partitions, vec, types.Float32OrderAscCompare)
	case types.T_float64:
		return floatOrderPartition(sels, diffs, partitions, vec, types.Float64OrderAscCompare)
	case types.T_json:
		return jsonOrderPartition(sels, diffs, partitions, vec)
	case types.T_bf16:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionOrder[types.BF16])
	case types.T_float16:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionOrder[types.Float16])
	case types.T_float8:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionOrder[types.Float8])
	case types.T_float4:
		return floatOrderPartition(sels, diffs, partitions, vec, lowPrecisionOrder[types.Float4])
	case types.T_char, types.T_varchar, types.T_text, types.T_blob:
		return bytesOrderPartition(sels, diffs, partitions, vec)
	default:
		// Any other type: peers are the rows its SQL order ties (a RuneX of a
		// case-insensitive collation folds case).
		if vec.IsConst() || !vector.SupportsSQLCompare(vec.GetType().Oid) {
			return Partition(sels, diffs, partitions, vec)
		}
		compare, err := vector.NewSQLCompare(*vec.GetType(), false, false)
		if err != nil {
			panic(err)
		}
		return comparePartition(sels, diffs, partitions, vec, compare)
	}
}

func jsonOrderPartition(
	sels []int64, diffs []bool, partitions []int64, vec *vector.Vector,
) []int64 {
	partitions = partitions[:0]
	if len(sels) == 0 {
		return partitions
	}
	diffs[0] = true
	diffs = diffs[:len(sels)]

	if !vec.IsConst() {
		data, area := vector.MustVarlenaRawData(vec)
		nsp := vec.GetNulls()
		var previous bytejson.ByteJson
		var previousValid bool
		var previousNull bool
		var havePrevious bool
		for i, sel := range sels {
			isNull := nsp.Contains(uint64(sel))
			var current bytejson.ByteJson
			var currentValid bool
			if !isNull {
				current = types.DecodeJson(data[sel].GetByteSlice(area))
				currentValid = bytejson.IsValidByteJson(current)
			}

			if havePrevious {
				if previousNull != isNull {
					diffs[i] = true
				} else if !isNull {
					var cmp int
					if currentValid && previousValid {
						cmp = bytejson.CompareByteJsonTrusted(current, previous)
					} else {
						cmp = bytejson.CompareByteJson(current, previous)
					}
					diffs[i] = diffs[i] || cmp != 0
				}
			}

			if !isNull {
				previous = current
				previousValid = currentValid
			}
			previousNull = isNull
			havePrevious = true
		}
	}

	for i, j := int64(0), int64(len(diffs)); i < j; i++ {
		if diffs[i] {
			partitions = append(partitions, i)
		}
	}
	return partitions
}
