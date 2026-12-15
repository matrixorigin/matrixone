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

package sort

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mopartition "github.com/matrixorigin/matrixone/pkg/partition"
)

// ByVectorsScratch carries caller-owned, row-scaled work storage for
// SortByVectorsWithScratch. Retaining operators can place that storage under
// their execution allocation account; callers that do not need this control
// keep using SortByVectors unchanged.
type ByVectorsScratch struct {
	Partitions []int64
	Diffs      []bool
	// RadixKeys and RadixRows hold the radix sort of the first vector; their lengths
	// come from RadixScratchRows.
	RadixKeys []uint64
	RadixRows []uint32
}

// JSONOrderScratch carries decoded and validated JSON values across peer-group
// sorts in one multi-key SQL ordering operation.
type JSONOrderScratch struct {
	values   []jsonOrderValue
	prepared bool
}

// Prepare decodes and validates each selected non-NULL JSON row once for the
// vector. The scratch value is intended to be reused for peer-group sorts in
// the same operation.
func (s *JSONOrderScratch) Prepare(os []int64, vec *vector.Vector) {
	if s == nil {
		return
	}
	s.prepared = false
	if vec == nil || vec.GetType().Oid != types.T_json || vec.IsConst() || len(os) <= 1 {
		return
	}
	data, area := vector.MustVarlenaRawData(vec)
	s.values = prepareJSONOrderValues(s.values, os, data, area, vec.GetNulls())
	s.prepared = true
}

const (
	unknownHint sortedHint = iota
	increasingHint
	decreasingHint
)

type sortType interface {
	struct {
		data []types.Varlena
		area []byte
	} | ~[]bool | ~[]int | ~[]int8 | ~[]int16 | ~[]int32 | ~[]int64 |
		~[]uint | ~[]uint8 | ~[]uint16 | ~[]uint32 | ~[]uint64 | ~[]uintptr |
		~[]float32 | ~[]float64 |
		~[]types.BF16 | ~[]types.Float16 | ~[]types.Float8 | ~[]types.Float4 |
		~[]types.Date | ~[]types.Datetime | ~[]types.Timestamp |
		~[]types.Time | ~[]types.Enum | ~[]types.MoYear | ~[]types.TS |
		~[]types.Decimal64 | ~[]types.Decimal128 | ~[]types.Decimal256 |
		~[]types.Rowid | ~[]types.Blockid | ~[]types.Uuid |
		~[][]float32 | ~[][]float64 |
		~[][]types.BF16 | ~[][]types.Float16 | ~[][]int8 | ~[][]uint8
}

type xorshift uint64
type sortedHint int // hint for pdqsort when choosing the pivot

type LessFunc[T any] func(a, b T) bool

func IsSupportedType(typ types.T) bool {
	switch typ {
	case types.T_bool, types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_bf16, types.T_float16, types.T_float8, types.T_float4,
		types.T_uuid, types.T_date, types.T_datetime, types.T_time,
		types.T_timestamp, types.T_enum, types.T_year,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_TS, types.T_Rowid, types.T_Blockid,
		types.T_char, types.T_varchar, types.T_json, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_datalink,
		types.T_array_float32, types.T_array_float64, types.T_array_bf16,
		types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_array_float8, types.T_array_float4:
		return true
	default:
		return false
	}
}

func GenericLess[T types.OrderedT](a, b T) bool {
	return a < b
}

// LowPrecisionLess orders bf16, float16, float8 and float4 values by their float32 values,
// the order Sort gives them.
func LowPrecisionLess[T types.LowPrecFloat](a, b T) bool {
	return a.ToFloat32() < b.ToFloat32()
}

// ByteJsonPhysicalLess compares the pre-SQL-order relation used by persisted
// JSON cluster keys. The varlena strings point into immutable vector storage;
// converting them with UnsafeStringToBytes avoids a comparator allocation.
func ByteJsonPhysicalLess(a, b string) bool {
	return bytejson.CompareByteJsonPhysical(
		types.DecodeJson(util.UnsafeStringToBytes(a)),
		types.DecodeJson(util.UnsafeStringToBytes(b)),
	) < 0
}

func BoolLess(a, b bool) bool { return !a && b }

func Decimal64Less(a, b types.Decimal64) bool { return a.Lt(b) }

func Decimal128Less(a, b types.Decimal128) bool { return a.Lt(b) }

func Decimal256Less(a, b types.Decimal256) bool { return a.Less(b) }

func UuidLess(a, b types.Uuid) bool {
	return a.Lt(b)
}

// it seems that go has no const generic type, handle these types respectively
func TsLess(a, b types.TS) bool {
	return a.Compare(&b) < 0
}
func RowidLess(a, b types.Rowid) bool     { return a.LT(&b) }
func BlockidLess(a, b types.Blockid) bool { return a.LT(&b) }

func Sort(desc, nullsLast, hasNull bool, os []int64, vec *vector.Vector) {
	sortByVector(desc, nullsLast, hasNull, os, vec, false, nil, nil)
}

// SortForSQLOrder sorts selectors with the SQL ORDER BY relation. Keep Sort's
// legacy floating-point behavior for physical/storage callers whose ordering
// is part of an existing persisted-data contract.
func SortForSQLOrder(desc, nullsLast, hasNull bool, os []int64, vec *vector.Vector) {
	sortByVector(desc, nullsLast, hasNull, os, vec, true, nil, nil)
}

// SortForSQLOrderWithScratch sorts one selector range using values prepared by
// JSONOrderScratch. A missing or unprepared scratch value falls back to the
// regular SQL ordering path.
func SortForSQLOrderWithScratch(
	desc, nullsLast, hasNull bool,
	os []int64,
	vec *vector.Vector,
	scratch *JSONOrderScratch,
) {
	if scratch == nil || !scratch.prepared {
		SortForSQLOrder(desc, nullsLast, hasNull, os, vec)
		return
	}
	sortByVector(desc, nullsLast, hasNull, os, vec, true, scratch.values, nil)
}

func sortByVector(
	desc, nullsLast, hasNull bool,
	os []int64,
	vec *vector.Vector,
	sqlOrder bool,
	jsonValues []jsonOrderValue,
	radixScratch *ByVectorsScratch,
) {
	if hasNull {
		sz := len(os)
		if nullsLast { // move null rows to the tail
			var cursor int
			for cursor < sz && !vec.GetNulls().Contains(uint64(os[cursor])) {
				cursor++
			}
			if cursor < sz {
				for i := cursor; i < sz; i++ {
					if !vec.GetNulls().Contains(uint64(os[i])) {
						os[cursor], os[i] = os[i], os[cursor]
						cursor++
					}
				}
				os = os[:cursor]
			}
		} else { // move null rows to the head
			var cursor int
			for cursor < sz && vec.GetNulls().Contains(uint64(os[cursor])) {
				cursor++
			}
			if cursor == sz {
				return
			}
			for i := cursor; i < sz; i++ {
				if vec.GetNulls().Contains(uint64(os[i])) {
					os[cursor], os[i] = os[i], os[cursor]
					cursor++
				}
			}
			os = os[cursor:]
		}
	}
	// sort only non-null rows
	if trySortByKeys(desc, os, vec, sqlOrder, radixScratch) {
		return
	}
	switch vec.GetType().Oid {
	case types.T_bool:
		col := vector.MustFixedColNoTypeCheck[bool](vec)
		if !desc {
			genericSort(col, os, boolLess[bool])
		} else {
			genericSort(col, os, boolGreater[bool])
		}
	case types.T_bit:
		col := vector.MustFixedColNoTypeCheck[uint64](vec)
		if !desc {
			genericSort(col, os, genericLess[uint64])
		} else {
			genericSort(col, os, genericGreater[uint64])
		}
	case types.T_int8:
		col := vector.MustFixedColNoTypeCheck[int8](vec)
		if !desc {
			genericSort(col, os, genericLess[int8])
		} else {
			genericSort(col, os, genericGreater[int8])
		}
	case types.T_int16:
		col := vector.MustFixedColNoTypeCheck[int16](vec)
		if !desc {
			genericSort(col, os, genericLess[int16])
		} else {
			genericSort(col, os, genericGreater[int16])
		}
	case types.T_int32:
		col := vector.MustFixedColNoTypeCheck[int32](vec)
		if !desc {
			genericSort(col, os, genericLess[int32])
		} else {
			genericSort(col, os, genericGreater[int32])
		}
	case types.T_int64:
		col := vector.MustFixedColNoTypeCheck[int64](vec)
		if !desc {
			genericSort(col, os, genericLess[int64])
		} else {
			genericSort(col, os, genericGreater[int64])
		}
	case types.T_uint8:
		col := vector.MustFixedColNoTypeCheck[uint8](vec)
		if !desc {
			genericSort(col, os, genericLess[uint8])
		} else {
			genericSort(col, os, genericGreater[uint8])
		}
	case types.T_uint16:
		col := vector.MustFixedColNoTypeCheck[uint16](vec)
		if !desc {
			genericSort(col, os, genericLess[uint16])
		} else {
			genericSort(col, os, genericGreater[uint16])
		}
	case types.T_uint32:
		col := vector.MustFixedColNoTypeCheck[uint32](vec)
		if !desc {
			genericSort(col, os, genericLess[uint32])
		} else {
			genericSort(col, os, genericGreater[uint32])
		}
	case types.T_uint64:
		col := vector.MustFixedColNoTypeCheck[uint64](vec)
		if !desc {
			genericSort(col, os, genericLess[uint64])
		} else {
			genericSort(col, os, genericGreater[uint64])
		}
	case types.T_float32:
		col := vector.MustFixedColNoTypeCheck[float32](vec)
		if sqlOrder && !desc {
			genericSort(col, os, float32OrderAscLess)
		} else if sqlOrder {
			genericSort(col, os, float32OrderDescLess)
		} else if !desc {
			genericSort(col, os, genericLess[float32])
		} else {
			genericSort(col, os, genericGreater[float32])
		}
	case types.T_float64:
		col := vector.MustFixedColNoTypeCheck[float64](vec)
		if sqlOrder && !desc {
			genericSort(col, os, float64OrderAscLess)
		} else if sqlOrder {
			genericSort(col, os, float64OrderDescLess)
		} else if !desc {
			genericSort(col, os, genericLess[float64])
		} else {
			genericSort(col, os, genericGreater[float64])
		}
	case types.T_bf16:
		col := vector.MustFixedColNoTypeCheck[types.BF16](vec)
		if sqlOrder && !desc {
			genericSort(col, os, lowPrecOrderAscLess[types.BF16])
		} else if sqlOrder {
			genericSort(col, os, lowPrecOrderDescLess[types.BF16])
		} else if !desc {
			genericSort(col, os, lowPrecLess[types.BF16])
		} else {
			genericSort(col, os, lowPrecGreater[types.BF16])
		}
	case types.T_float16:
		col := vector.MustFixedColNoTypeCheck[types.Float16](vec)
		if sqlOrder && !desc {
			genericSort(col, os, lowPrecOrderAscLess[types.Float16])
		} else if sqlOrder {
			genericSort(col, os, lowPrecOrderDescLess[types.Float16])
		} else if !desc {
			genericSort(col, os, lowPrecLess[types.Float16])
		} else {
			genericSort(col, os, lowPrecGreater[types.Float16])
		}
	case types.T_float8:
		col := vector.MustFixedColNoTypeCheck[types.Float8](vec)
		if sqlOrder && !desc {
			genericSort(col, os, lowPrecOrderAscLess[types.Float8])
		} else if sqlOrder {
			genericSort(col, os, lowPrecOrderDescLess[types.Float8])
		} else if !desc {
			genericSort(col, os, lowPrecLess[types.Float8])
		} else {
			genericSort(col, os, lowPrecGreater[types.Float8])
		}
	case types.T_float4:
		col := vector.MustFixedColNoTypeCheck[types.Float4](vec)
		if sqlOrder && !desc {
			genericSort(col, os, lowPrecOrderAscLess[types.Float4])
		} else if sqlOrder {
			genericSort(col, os, lowPrecOrderDescLess[types.Float4])
		} else if !desc {
			genericSort(col, os, lowPrecLess[types.Float4])
		} else {
			genericSort(col, os, lowPrecGreater[types.Float4])
		}
	case types.T_date:
		col := vector.MustFixedColNoTypeCheck[types.Date](vec)
		if !desc {
			genericSort(col, os, genericLess[types.Date])
		} else {
			genericSort(col, os, genericGreater[types.Date])
		}
	case types.T_datetime:
		col := vector.MustFixedColNoTypeCheck[types.Datetime](vec)
		if !desc {
			genericSort(col, os, genericLess[types.Datetime])
		} else {
			genericSort(col, os, genericGreater[types.Datetime])
		}
	case types.T_time:
		col := vector.MustFixedColNoTypeCheck[types.Time](vec)
		if !desc {
			genericSort(col, os, genericLess[types.Time])
		} else {
			genericSort(col, os, genericGreater[types.Time])
		}
	case types.T_timestamp:
		col := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
		if !desc {
			genericSort(col, os, genericLess[types.Timestamp])
		} else {
			genericSort(col, os, genericGreater[types.Timestamp])
		}
	case types.T_enum:
		col := vector.MustFixedColNoTypeCheck[types.Enum](vec)
		if !desc {
			genericSort(col, os, genericLess[types.Enum])
		} else {
			genericSort(col, os, genericGreater[types.Enum])
		}
	case types.T_year:
		col := vector.MustFixedColNoTypeCheck[types.MoYear](vec)
		if !desc {
			genericSort(col, os, genericLess[types.MoYear])
		} else {
			genericSort(col, os, genericGreater[types.MoYear])
		}
	case types.T_decimal64:
		col := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
		if !desc {
			genericSort(col, os, decimal64Less)
		} else {
			genericSort(col, os, decimal64Greater)
		}
	case types.T_decimal128:
		col := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
		if !desc {
			genericSort(col, os, decimal128Less)
		} else {
			genericSort(col, os, decimal128Greater)
		}
	case types.T_decimal256:
		col := vector.MustFixedColNoTypeCheck[types.Decimal256](vec)
		if !desc {
			genericSort(col, os, decimal256Less)
		} else {
			genericSort(col, os, decimal256Greater)
		}
	case types.T_uuid:
		col := vector.MustFixedColNoTypeCheck[types.Uuid](vec)
		if !desc {
			genericSort(col, os, uuidLess)
		} else {
			genericSort(col, os, uuidGreater)
		}
	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_binary, types.T_varbinary, types.T_datalink:
		sortVarlenaByCompare(desc, os, vec, sqlOrder)
	case types.T_array_float32:
		col := vector.MustArrayCol[float32](vec)
		if !desc {
			genericSort(col, os, arrayLess[float32])
		} else {
			genericSort(col, os, arrayGreater[float32])
		}
	case types.T_array_float64:
		col := vector.MustArrayCol[float64](vec)
		if !desc {
			genericSort(col, os, arrayLess[float64])
		} else {
			genericSort(col, os, arrayGreater[float64])
		}
	case types.T_array_bf16:
		col := vector.MustArrayCol[types.BF16](vec)
		if !desc {
			genericSort(col, os, arrayElementLess[types.BF16])
		} else {
			genericSort(col, os, arrayElementGreater[types.BF16])
		}
	case types.T_array_float16:
		col := vector.MustArrayCol[types.Float16](vec)
		if !desc {
			genericSort(col, os, arrayElementLess[types.Float16])
		} else {
			genericSort(col, os, arrayElementGreater[types.Float16])
		}
	case types.T_array_int8:
		col := vector.MustArrayCol[int8](vec)
		if !desc {
			genericSort(col, os, arrayElementLess[int8])
		} else {
			genericSort(col, os, arrayElementGreater[int8])
		}
	case types.T_array_uint8:
		col := vector.MustArrayCol[uint8](vec)
		if !desc {
			genericSort(col, os, arrayElementLess[uint8])
		} else {
			genericSort(col, os, arrayElementGreater[uint8])
		}
	case types.T_array_float8, types.T_array_float4:
		// Order by the dequantized values, as vecf32 does, comparing the cells in place.
		data, area := vector.MustVarlenaRawData(vec)
		col := struct {
			data []types.Varlena
			area []byte
		}{data: data, area: area}
		genericSort(col, os, func(v struct {
			data []types.Varlena
			area []byte
		}, i, j int64) bool {
			return types.CompareBlockScaledFromBytes(v.data[i].GetByteSlice(v.area), v.data[j].GetByteSlice(v.area), desc) < 0
		})
	case types.T_TS:
		col := vector.MustFixedColNoTypeCheck[types.TS](vec)
		if !desc {
			genericSort(col, os, tsLess)
		} else {
			genericSort(col, os, tsGreater)
		}
	case types.T_Rowid:
		col := vector.MustFixedColNoTypeCheck[types.Rowid](vec)
		if !desc {
			genericSort(col, os, rowidLess)
		} else {
			genericSort(col, os, rowidGreater)
		}
	case types.T_Blockid:
		col := vector.MustFixedColNoTypeCheck[types.Blockid](vec)
		if !desc {
			genericSort(col, os, blockidLess)
		} else {
			genericSort(col, os, blockidGreater)
		}
	case types.T_json:
		data, area := vector.MustVarlenaRawData(vec)
		col := struct {
			data []types.Varlena
			area []byte
		}{data: data, area: area}
		if !sqlOrder {
			// JSON cluster keys are persisted and merged in their serialized
			// pre-SQL order. Changing this to the SQL relation would make old
			// and newly written objects incompatible during physical merge.
			if !desc {
				genericSort(col, os, byteJSONPhysicalLess)
			} else {
				genericSort(col, os, byteJSONPhysicalGreater)
			}
			break
		}
		if len(os) <= 1 {
			break
		}
		values := jsonValues
		if values == nil {
			values = prepareJSONOrderValues(nil, os, data, area, vec.GetNulls())
		}
		compare := func(i, j int64) int {
			left := values[i]
			right := values[j]
			if left.valid && right.valid {
				return bytejson.CompareByteJsonTrusted(left.value, right.value)
			}
			return bytejson.CompareByteJson(left.value, right.value)
		}
		if !desc {
			genericSort(col, os, func(_ struct {
				data []types.Varlena
				area []byte
			}, i, j int64) bool {
				return compare(i, j) < 0
			})
		} else {
			genericSort(col, os, func(_ struct {
				data []types.Varlena
				area []byte
			}, i, j int64) bool {
				return compare(i, j) > 0
			})
		}
	default:
		// Any other type. A string without a collation has one order, its
		// bytes, for SQL and for storage. A RuneX of a case-insensitive
		// collation orders by it in SQL, and stores by its bytes.
		newCompare := vector.NewSQLIdentityCompare
		if sqlOrder {
			newCompare = vector.NewSQLCompare
		}
		compare, err := newCompare(*vec.GetType(), desc, nullsLast)
		if err != nil {
			panic(err)
		}
		rows := vector.NewSQLColumn(vec)
		genericSort(os, os, func(_ []int64, i, j int64) bool {
			return compare(rows, i, rows, j) < 0
		})
	}
}

// SortByVectors sorts row selectors by multiple vectors. Each later vector is
// applied only within rows that are equal on every preceding vector.
func SortByVectors(
	os []int64,
	vectors []*vector.Vector,
	desc []bool,
	nullsLast []bool,
) {
	SortByVectorsWithScratch(os, vectors, desc, nullsLast, nil)
}

// SortByVectorsWithTypes is the SQL-order variant of SortByVectors with the
// semantic type of each expression supplied by the plan. A materialized
// vector may retain only its physical string OID after a storage/spill round
// trip; using the plan type keeps native Unicode collations active in that
// case without mutating the owned vector metadata.
func SortByVectorsWithTypes(
	os []int64,
	vectors []*vector.Vector,
	desc []bool,
	nullsLast []bool,
	semanticTypes []types.Type,
) {
	SortByVectorsWithTypesAndScratch(os, vectors, desc, nullsLast, semanticTypes, nil)
}

// SortByVectorsWithTypesAndScratch is the allocation-aware counterpart of
// SortByVectorsWithTypes.
func SortByVectorsWithTypesAndScratch(
	os []int64,
	vectors []*vector.Vector,
	desc []bool,
	nullsLast []bool,
	semanticTypes []types.Type,
	scratch *ByVectorsScratch,
) {
	if len(semanticTypes) != 0 && len(semanticTypes) != len(vectors) {
		panic("sort: mismatched multi-column semantic types")
	}
	if len(semanticTypes) == 0 {
		SortByVectorsWithScratch(os, vectors, desc, nullsLast, scratch)
		return
	}
	views := make([]*vector.Vector, len(vectors))
	for i, vec := range vectors {
		views[i] = vectorWithSemanticType(vec, semanticTypes[i])
	}
	SortByVectorsWithScratch(os, views, desc, nullsLast, scratch)
}

// vectorWithSemanticType creates a read-only metadata view. Sorting and
// partitioning only inspect the vector, so the shallow view does not acquire
// ownership and cannot affect the source vector's allocation or payload.
func vectorWithSemanticType(vec *vector.Vector, typ types.Type) *vector.Vector {
	if vec == nil || *vec.GetType() == typ {
		return vec
	}
	// The semantic type is only allowed to decorate a vector when it has the
	// same physical OID.  In particular, replacing an int8 vector's metadata
	// with an int64 plan type would make the fixed-width sort path reinterpret
	// its backing bytes and can panic.  String vectors are the one case where
	// the plan carries comparison semantics (charset/collation) that may be
	// absent after materialization, so retain that overlay for a matching OID.
	physical := vec.GetType().Oid
	if physical != typ.Oid {
		return vec
	}
	switch physical {
	case types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_datalink:
		view := *vec
		view.SetType(typ)
		return &view
	default:
		return vec
	}
}

// SortByVectorsWithScratch sorts row selectors like SortByVectors and reuses
// the supplied buffers when sorting by multiple keys. The buffers must be
// large enough for os; passing nil retains the legacy allocation behavior.
func SortByVectorsWithScratch(
	os []int64,
	vectors []*vector.Vector,
	desc []bool,
	nullsLast []bool,
	scratch *ByVectorsScratch,
) {
	if len(os) < 2 || len(vectors) == 0 {
		return
	}
	if len(vectors) != len(desc) || len(vectors) != len(nullsLast) {
		panic("sort: mismatched multi-column sort metadata")
	}

	sortSelectorsByVector(os, vectors[0], desc[0], nullsLast[0], nil, scratch)
	if len(vectors) == 1 {
		return
	}

	var partitions []int64
	var diffs []bool
	if scratch == nil {
		partitions = make([]int64, 0, 16)
		diffs = make([]bool, len(os))
	} else {
		if cap(scratch.Partitions) < len(os) || cap(scratch.Diffs) < len(os) {
			panic("sort: insufficient multi-column scratch capacity")
		}
		partitions = scratch.Partitions[:0]
		diffs = scratch.Diffs[:len(os)]
		clear(diffs)
	}
	var scratchJSONOrder JSONOrderScratch
	previous := vectors[0]
	for i := 1; i < len(vectors); i++ {
		partitions = mopartition.PartitionForOrder(os, diffs, partitions, previous)
		vec := vectors[i]
		var jsonScratch *JSONOrderScratch
		nullCount := vec.GetNulls().Count()
		if !vec.IsConst() && vec.GetType().Oid == types.T_json && nullCount < vec.Length() {
			jsonScratch = &scratchJSONOrder
			scratchJSONOrder.Prepare(os, vec)
		}
		if !vec.IsConst() {
			for j := range partitions {
				end := len(os)
				if j+1 < len(partitions) {
					end = int(partitions[j+1])
				}
				start := int(partitions[j])
				sortSelectorsByVector(os[start:end], vec, desc[i], nullsLast[i], jsonScratch, scratch)
			}
		}
		previous = vec
	}
	if scratch != nil {
		scratch.Partitions = partitions
		scratch.Diffs = diffs
	}
}

func sortSelectorsByVector(
	os []int64,
	vec *vector.Vector,
	desc, nullsLast bool,
	jsonScratch *JSONOrderScratch,
	radixScratch *ByVectorsScratch,
) {
	if vec.IsConst() {
		return
	}
	nullCount := vec.GetNulls().Count()
	if nullCount < vec.Length() {
		if jsonScratch != nil && vec.GetType().Oid == types.T_json {
			SortForSQLOrderWithScratch(desc, nullsLast, nullCount > 0, os, vec, jsonScratch)
			return
		}
		sortByVector(desc, nullsLast, nullCount > 0, os, vec, true, nil, radixScratch)
	}
}

func float32OrderAscLess(data []float32, i, j int64) bool {
	return types.Float32OrderAscCompare(data[i], data[j]) < 0
}

func float32OrderDescLess(data []float32, i, j int64) bool {
	return types.Float32OrderDescCompare(data[i], data[j]) < 0
}

// Low-precision float comparators widen each element to float32 (raw bits do not order
// floats) and reuse the float32 SQL NaN-aware ordering.
func lowPrecOrderAscLess[T types.LowPrecFloat](data []T, i, j int64) bool {
	return types.Float32OrderAscCompare(data[i].ToFloat32(), data[j].ToFloat32()) < 0
}

func lowPrecOrderDescLess[T types.LowPrecFloat](data []T, i, j int64) bool {
	return types.Float32OrderDescCompare(data[i].ToFloat32(), data[j].ToFloat32()) < 0
}

func lowPrecLess[T types.LowPrecFloat](data []T, i, j int64) bool {
	return data[i].ToFloat32() < data[j].ToFloat32()
}

func lowPrecGreater[T types.LowPrecFloat](data []T, i, j int64) bool {
	return data[i].ToFloat32() > data[j].ToFloat32()
}

func float64OrderAscLess(data []float64, i, j int64) bool {
	return types.Float64OrderAscCompare(data[i], data[j]) < 0
}

func float64OrderDescLess(data []float64, i, j int64) bool {
	return types.Float64OrderDescCompare(data[i], data[j]) < 0
}

func boolLess[T bool](data []T, i, j int64) bool {
	return bool(!data[i] && data[j])
}

func boolGreater[T bool](data []T, i, j int64) bool {
	return bool(data[i] && !data[j])
}

func decimal64Less(data []types.Decimal64, i, j int64) bool {
	return data[i].Compare(data[j]) < 0
}

func decimal64Greater(data []types.Decimal64, i, j int64) bool {
	return data[i].Compare(data[j]) > 0
}

func decimal128Less(data []types.Decimal128, i, j int64) bool {
	return data[i].Compare(data[j]) < 0
}

func decimal128Greater(data []types.Decimal128, i, j int64) bool {
	return data[i].Compare(data[j]) > 0
}

func decimal256Less(data []types.Decimal256, i, j int64) bool {
	return data[i].Compare(data[j]) < 0
}

func decimal256Greater(data []types.Decimal256, i, j int64) bool {
	return data[i].Compare(data[j]) > 0
}

func tsLess(data []types.TS, i, j int64) bool {
	return data[i].LT(&data[j])
}

func tsGreater(data []types.TS, i, j int64) bool {
	return data[i].GT(&data[j])
}

func rowidLess(data []types.Rowid, i, j int64) bool {
	return data[i].LT(&data[j])
}

func rowidGreater(data []types.Rowid, i, j int64) bool {
	return data[i].GT(&data[j])
}

func blockidLess(data []types.Blockid, i, j int64) bool {
	return data[i].LT(&data[j])
}

func blockidGreater(data []types.Blockid, i, j int64) bool {
	return data[i].GT(&data[j])
}

func uuidLess(data []types.Uuid, i, j int64) bool {
	return data[i].Compare(data[j]) < 0
}

func arrayLess[T types.RealNumbers](data [][]T, i, j int64) bool {
	return types.ArrayCompare[T](data[i], data[j]) < 0
}

func uuidGreater(data []types.Uuid, i, j int64) bool {
	return data[i].Compare(data[j]) > 0
}

func arrayGreater[T types.RealNumbers](data [][]T, i, j int64) bool {
	return types.ArrayCompare[T](data[i], data[j]) > 0
}

// Narrow vector element types (bf16/f16/int8) order through the float32 bridge
// so bf16/f16 sign bits do not corrupt the ordering.
func arrayElementLess[T types.ArrayElement](data [][]T, i, j int64) bool {
	return types.ArrayElementCompare[T](data[i], data[j]) < 0
}

func arrayElementGreater[T types.ArrayElement](data [][]T, i, j int64) bool {
	return types.ArrayElementCompare[T](data[i], data[j]) > 0
}

func genericLess[T types.OrderedT](data []T, i, j int64) bool {
	return data[i] < data[j]
}

func genericGreater[T types.OrderedT](data []T, i, j int64) bool {
	return data[i] > data[j]
}

func varlenaLess(vs struct {
	data []types.Varlena
	area []byte
}, i, j int64) bool {
	return vs.data[i].UnsafeGetString(vs.area) < vs.data[j].UnsafeGetString(vs.area)
}

func byteJSONPhysicalLess(vs struct {
	data []types.Varlena
	area []byte
}, i, j int64) bool {
	return bytejson.CompareByteJsonPhysical(
		types.DecodeJson(vs.data[i].GetByteSlice(vs.area)),
		types.DecodeJson(vs.data[j].GetByteSlice(vs.area)),
	) < 0
}

func byteJSONPhysicalGreater(vs struct {
	data []types.Varlena
	area []byte
}, i, j int64) bool {
	return bytejson.CompareByteJsonPhysical(
		types.DecodeJson(vs.data[i].GetByteSlice(vs.area)),
		types.DecodeJson(vs.data[j].GetByteSlice(vs.area)),
	) > 0
}

type jsonOrderValue struct {
	value    bytejson.ByteJson
	valid    bool
	prepared bool
}

func prepareJSONOrderValues(
	values []jsonOrderValue,
	os []int64,
	data []types.Varlena,
	area []byte,
	nsp *nulls.Nulls,
) []jsonOrderValue {
	if cap(values) < len(data) {
		values = make([]jsonOrderValue, len(data))
	} else {
		values = values[:len(data)]
		clear(values)
	}
	for _, selector := range os {
		index := int(selector)
		if nsp != nil && nsp.Contains(uint64(index)) {
			continue
		}
		if values[index].prepared {
			continue
		}
		value := types.DecodeJson(data[index].GetByteSlice(area))
		values[index] = jsonOrderValue{
			value:    value,
			valid:    bytejson.IsValidByteJson(value),
			prepared: true,
		}
	}
	return values
}

func varlenaGreater(vs struct {
	data []types.Varlena
	area []byte
}, i, j int64) bool {
	return vs.data[i].UnsafeGetString(vs.area) > vs.data[j].UnsafeGetString(vs.area)
}

func (r *xorshift) Next() uint64 {
	*r ^= *r << 13
	*r ^= *r >> 17
	*r ^= *r << 5
	return uint64(*r)
}

func nextPowerOfTwo(length int) uint {
	shift := uint(bits.Len(uint(length)))
	return uint(1 << shift)
}

// Sort sorts data in ascending order as determined by the Less method.
// It makes one call to data.Len to determine n and O(n*log(n)) calls to
// data.Less and data.Swap. The sort is not guaranteed to be stable.
func genericSort[S sortType](data S, os []int64, fn func(S, int64, int64) bool) {
	n := len(os)
	if n <= 1 {
		return
	}
	limit := bits.Len(uint(n))
	pdqsort(data, 0, n, limit, os, fn)
}

// pdqsort sorts data[a:b].
// The algorithm based on pattern-defeating quicksort(pdqsort), but without the optimizations from BlockQuicksort.
// pdqsort paper: https://arxiv.org/pdf/2106.05123.pdf
// C++ implementation: https://github.com/orlp/pdqsort
// Rust implementation: https://docs.rs/pdqsort/latest/pdqsort/
// limit is the number of allowed bad (very unbalanced) pivots before falling back to heapsort.
func pdqsort[S sortType](data S, a, b, limit int, os []int64, fn func(S, int64, int64) bool) {
	const maxInsertion = 12

	var (
		wasBalanced    = true // whether the last partitioning was reasonably balanced
		wasPartitioned = true // whether the slice was already partitioned
	)

	for {
		length := b - a

		if length <= maxInsertion {
			insertionSort(data, a, b, os, fn)
			return
		}

		// Fall back to heapsort if too many bad choices were made.
		if limit == 0 {
			heapSort(data, a, b, os, fn)
			return
		}

		// If the last partitioning was imbalanced, we need to breaking patterns.
		if !wasBalanced {
			breakPatterns(a, b, os)
			limit--
		}

		pivot, hint := choosePivot(data, a, b, os, fn)
		if hint == decreasingHint {
			reverseRange(a, b, os)
			// The chosen pivot was pivot-a elements after the start of the array.
			// After reversing it is pivot-a elements before the end of the array.
			// The idea came from Rust's implementation.
			pivot = (b - 1) - (pivot - a)
			hint = increasingHint
		}

		// The slice is likely already sorted.
		if wasBalanced && wasPartitioned && hint == increasingHint {
			if partialInsertionSort(data, a, b, os, fn) {
				return
			}
		}

		// Probably the slice contains many duplicate elements, partition the slice into
		// elements equal to and elements greater than the pivot.
		if a > 0 && !fn(data, os[a-1], os[pivot]) {
			mid := partitionEqual(data, a, b, pivot, os, fn)
			a = mid
			continue
		}

		mid, alreadyPartitioned := partition(data, a, b, pivot, os, fn)
		wasPartitioned = alreadyPartitioned

		leftLen, rightLen := mid-a, b-mid
		balanceThreshold := length / 8
		if leftLen < rightLen {
			wasBalanced = leftLen >= balanceThreshold
			pdqsort(data, a, mid, limit, os, fn)
			a = mid + 1
		} else {
			wasBalanced = rightLen >= balanceThreshold
			pdqsort(data, mid+1, b, limit, os, fn)
			b = mid
		}
	}
}

// insertionSort sorts data[a:b] using insertion sort.
func insertionSort[S sortType](data S, a, b int, os []int64, fn func(S, int64, int64) bool) {
	for i := a + 1; i < b; i++ {
		for j := i; j > a && fn(data, os[j], os[j-1]); j-- {
			os[j], os[j-1] = os[j-1], os[j]
		}
	}
}

// siftDown implements the heap property on data[lo:hi].
// first is an offset into the array where the root of the heap lies.
func siftDown[S sortType](data S, lo, hi, first int, os []int64, fn func(S, int64, int64) bool) {
	root := lo
	for {
		child := 2*root + 1
		if child >= hi {
			break
		}
		if child+1 < hi && fn(data, os[first+child], os[first+child+1]) {
			child++
		}
		if !fn(data, os[first+root], os[first+child]) {
			return
		}
		os[first+root], os[first+child] = os[first+child], os[first+root]
		root = child
	}
}

func heapSort[S sortType](data S, a, b int, os []int64, fn func(S, int64, int64) bool) {
	first := a
	lo := 0
	hi := b - a

	// Build heap with greatest element at top.
	for i := (hi - 1) / 2; i >= 0; i-- {
		siftDown(data, i, hi, first, os, fn)
	}

	// Pop elements, largest first, into end of data.
	for i := hi - 1; i >= 0; i-- {
		os[first], os[first+i] = os[first+i], os[first]
		siftDown(data, lo, i, first, os, fn)
	}
}

// partition does one quicksort partition.
// Let p = data[pivot]
// Moves elements in data[a:b] around, so that data[i]<p and data[j]>=p for i<newpivot and j>newpivot.
// On return, data[newpivot] = p
func partition[S sortType](data S, a, b, pivot int, os []int64, fn func(S, int64, int64) bool) (newpivot int, alreadyPartitioned bool) {
	os[a], os[pivot] = os[pivot], os[a]
	i, j := a+1, b-1 // i and j are inclusive of the elements remaining to be partitioned

	for i <= j && fn(data, os[i], os[a]) {
		i++
	}
	for i <= j && !fn(data, os[j], os[a]) {
		j--
	}
	if i > j {
		os[j], os[a] = os[a], os[j]
		return j, true
	}
	os[i], os[j] = os[j], os[i]
	i++
	j--

	for {
		for i <= j && fn(data, os[i], os[a]) {
			i++
		}
		for i <= j && !fn(data, os[j], os[a]) {
			j--
		}
		if i > j {
			break
		}
		os[i], os[j] = os[j], os[i]
		i++
		j--
	}
	os[j], os[a] = os[a], os[j]
	return j, false
}

// partitionEqual partitions data[a:b] into elements equal to data[pivot] followed by elements greater than data[pivot].
// It assumed that data[a:b] does not contain elements smaller than the data[pivot].
func partitionEqual[S sortType](data S, a, b, pivot int, os []int64, fn func(S, int64, int64) bool) (newpivot int) {
	os[a], os[pivot] = os[pivot], os[a]
	i, j := a+1, b-1 // i and j are inclusive of the elements remaining to be partitioned

	for {
		for i <= j && !fn(data, os[a], os[i]) {
			i++
		}
		for i <= j && fn(data, os[a], os[j]) {
			j--
		}
		if i > j {
			break
		}
		os[i], os[j] = os[j], os[i]
		i++
		j--
	}
	return i
}

// partialInsertionSort partially sorts a slice, returns true if the slice is sorted at the end.
func partialInsertionSort[S sortType](data S, a, b int, os []int64, fn func(S, int64, int64) bool) bool {
	const (
		maxSteps         = 5  // maximum number of adjacent out-of-order pairs that will get shifted
		shortestShifting = 50 // don't shift any elements on short arrays
	)
	i := a + 1
	for j := 0; j < maxSteps; j++ {
		for i < b && !fn(data, os[i], os[i-1]) {
			i++
		}

		if i == b {
			return true
		}

		if b-a < shortestShifting {
			return false
		}

		os[i], os[i-1] = os[i-1], os[i]

		// Shift the smaller one to the left.
		if i-a >= 2 {
			for j := i - 1; j >= 1; j-- {
				if !fn(data, os[j], os[j-1]) {
					break
				}
				os[j], os[j-1] = os[j-1], os[j]
			}
		}
		// Shift the greater one to the right.
		if b-i >= 2 {
			for j := i + 1; j < b; j++ {
				if !fn(data, os[j], os[j-1]) {
					break
				}
				os[j], os[j-1] = os[j-1], os[j]
			}
		}
	}
	return false
}

// breakPatterns scatters some elements around in an attempt to break some patterns
// that might cause imbalanced partitions in quicksort.
func breakPatterns(a, b int, os []int64) {
	length := b - a
	if length >= 8 {
		random := xorshift(length)
		modulus := nextPowerOfTwo(length)

		for idx := a + (length/4)*2 - 1; idx <= a+(length/4)*2+1; idx++ {
			other := int(uint(random.Next()) & (modulus - 1))
			if other >= length {
				other -= length
			}
			os[idx], os[a+other] = os[a+other], os[idx]
		}
	}
}

// choosePivot chooses a pivot in data[a:b].
//
// [0,8): chooses a static pivot.
// [8,shortestNinther): uses the simple median-of-three method.
// [shortestNinther,∞): uses the Tukey ninther method.
func choosePivot[S sortType](data S, a, b int, os []int64, fn func(S, int64, int64) bool) (pivot int, hint sortedHint) {
	const (
		shortestNinther = 50
		maxSwaps        = 4 * 3
	)

	l := b - a

	var (
		swaps int
		i     = a + l/4*1
		j     = a + l/4*2
		k     = a + l/4*3
	)

	if l >= 8 {
		if l >= shortestNinther {
			// Tukey ninther method, the idea came from Rust's implementation.
			i = medianAdjacent(data, i, &swaps, os, fn)
			j = medianAdjacent(data, j, &swaps, os, fn)
			k = medianAdjacent(data, k, &swaps, os, fn)
		}
		// Find the median among i, j, k and stores it into j.
		j = median(data, i, j, k, &swaps, os, fn)
	}

	switch swaps {
	case 0:
		return j, increasingHint
	case maxSwaps:
		return j, decreasingHint
	default:
		return j, unknownHint
	}
}

// order2 returns x,y where data[x] <= data[y], where x,y=a,b or x,y=b,a.
func order2[S sortType](data S, a, b int, swaps *int, os []int64, fn func(S, int64, int64) bool) (int, int) {
	if fn(data, os[b], os[a]) {
		*swaps++
		return b, a
	}
	return a, b
}

// median returns x where data[x] is the median of data[a],data[b],data[c], where x is a, b, or c.
func median[S sortType](data S, a, b, c int, swaps *int, os []int64, fn func(S, int64, int64) bool) int {
	a, b = order2(data, a, b, swaps, os, fn)
	b, _ = order2(data, b, c, swaps, os, fn)
	_, b = order2(data, a, b, swaps, os, fn)
	return b
}

// medianAdjacent finds the median of data[a - 1], data[a], data[a + 1] and stores the index into a.
func medianAdjacent[S sortType](data S, a int, swaps *int, os []int64, fn func(S, int64, int64) bool) int {
	return median(data, a-1, a, a+1, swaps, os, fn)
}

func reverseRange(a, b int, os []int64) {
	i := a
	j := b - 1
	for i < j {
		os[i], os[j] = os[j], os[i]
		i++
		j--
	}
}

// sortVarlenaByCompare sorts the non-null selectors os of a string vector with its
// comparator: the resolved collation in SQL order for a case-insensitive collation, the
// bytes otherwise.
func sortVarlenaByCompare(desc bool, os []int64, vec *vector.Vector, sqlOrder bool) {
	data, area := vector.MustVarlenaRawData(vec)
	col := struct {
		data []types.Varlena
		area []byte
	}{data: data, area: area}
	if sqlOrder && types.IsCaseInsensitiveCollation(vec.GetType().Charset) {
		// Case-insensitive collations must use the same resolved ORDER BY
		// comparison domain as top/merge comparison and peer partitioning.
		// The legacy byte comparator remains the fast path for all other
		// string types, and physical/storage callers pass sqlOrder=false.
		compare := types.StringOrderCompare(*vec.GetType())
		if !desc {
			genericSort(col, os, func(v struct {
				data []types.Varlena
				area []byte
			}, i, j int64) bool {
				return compare(v.data[i].GetByteSlice(v.area), v.data[j].GetByteSlice(v.area)) < 0
			})
		} else {
			genericSort(col, os, func(v struct {
				data []types.Varlena
				area []byte
			}, i, j int64) bool {
				return compare(v.data[i].GetByteSlice(v.area), v.data[j].GetByteSlice(v.area)) > 0
			})
		}
	} else if !desc {
		genericSort(col, os, varlenaLess)
	} else {
		genericSort(col, os, varlenaGreater)
	}
}
