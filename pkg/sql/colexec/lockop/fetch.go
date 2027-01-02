// Copyright 2023 Matrix Origin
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

package lockop

import (
	"bytes"
	"cmp"
	"fmt"
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
)

var (
	minUUID = [16]byte{}
	maxUUID = [16]byte{
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8,
		math.MaxUint8}
)

func getFetchRowsFunc(t types.Type) FetchLockRowsFunc {
	switch t.Oid {
	case types.T_bool:
		return fetchBoolRows
	case types.T_bit:
		return fetchUint64Rows
	case types.T_int8:
		return fetchInt8Rows
	case types.T_int16:
		return fetchInt16Rows
	case types.T_int32:
		return fetchInt32Rows
	case types.T_int64:
		return fetchInt64Rows
	case types.T_uint8:
		return fetchUint8Rows
	case types.T_uint16:
		return fetchUint16Rows
	case types.T_uint32:
		return fetchUint32Rows
	case types.T_uint64:
		return fetchUint64Rows
	case types.T_float32:
		return fetchFloat32Rows
	case types.T_float64:
		return fetchFloat64Rows
	case types.T_date:
		return fetchDateRows
	case types.T_year:
		return fetchYearRows
	case types.T_time:
		return fetchTimeRows
	case types.T_datetime:
		return fetchDateTimeRows
	case types.T_timestamp:
		return fetchTimestampRows
	case types.T_decimal64:
		return fetchDecimal64Rows
	case types.T_decimal128:
		return fetchDecimal128Rows
	case types.T_decimal256:
		return fetchDecimal256Rows
	case types.T_uuid:
		return fetchUUIDRows
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary:
		return fetchVarlenaRows
		// T_json, T_blob, T_array_float32 etc. cannot be PK.
	case types.T_enum:
		return fetchEnumRows
	default:
		if t.Oid.IsRune() {
			return fetchRuneRows
		}
		return nil
	}
}

// SupportsTotalLockTableRange reports whether lockop's table range covers the
// complete physical keyspace for the primary-key type.
func SupportsTotalLockTableRange(t types.Type) bool {
	return colexec.SupportsTotalLockTableRange(t)
}

// GetFetchRowsFunc get FetchLockRowsFunc based on primary key type
func GetFetchRowsFunc(t types.Type) FetchLockRowsFunc {
	fetcher := getFetchRowsFunc(t)
	if fetcher == nil {
		panic(fmt.Sprintf("not support for %s", t.String()))
	}
	return func(
		vec *vector.Vector,
		packer *types.Packer,
		tp types.Type,
		max int,
		lockTable bool,
		filter RowsFilter,
		filterCols []int32,
	) (bool, [][]byte, lock.Granularity) {
		if !lockTable && vec.IsConst() {
			// Partition filters address logical rows. Only one physical
			// key needs encoding if any of those rows qualify.
			n := vec.Length()
			if n == 0 || vec.IsConstNull() {
				return false, nil, lock.Granularity_Row
			}
			if filter != nil {
				i := 0
				for i < n && !filter(i, filterCols) {
					i++
				}
				if i == n {
					return false, nil, lock.Granularity_Row
				}
				filter = nil
			}
		}
		return fetcher(vec, packer, tp, max, lockTable, filter, filterCols)
	}
}

func fetchBoolRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v bool) []byte {
		parker.Reset()
		parker.EncodeBool(v)
		return parker.Bytes()
	}
	if lockTable {
		return true, [][]byte{fn(false), fn(true)},
			lock.Granularity_Range
	}
	return fetchFixedRowsWithCompare(
		vec,
		max,
		fn,
		func(left, right bool) int {
			if left == right {
				return 0
			}
			if !left {
				return -1
			}
			return 1
		},
		filter,
		filterCols,
	)
}

func fetchInt8Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v int8) []byte {
		parker.Reset()
		parker.EncodeInt8(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt8)
		max := fn(math.MaxInt8)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchInt16Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v int16) []byte {
		parker.Reset()
		parker.EncodeInt16(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt16)
		max := fn(math.MaxInt16)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchInt32Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v int32) []byte {
		parker.Reset()
		parker.EncodeInt32(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt32)
		max := fn(math.MaxInt32)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchInt64Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v int64) []byte {
		parker.Reset()
		parker.EncodeInt64(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt64)
		max := fn(math.MaxInt64)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchUint8Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v uint8) []byte {
		parker.Reset()
		parker.EncodeUint8(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(0)
		max := fn(math.MaxUint8)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchUint16Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v uint16) []byte {
		parker.Reset()
		parker.EncodeUint16(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(0)
		max := fn(math.MaxUint16)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchUint32Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v uint32) []byte {
		parker.Reset()
		parker.EncodeUint32(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(0)
		max := fn(math.MaxUint32)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchUint64Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v uint64) []byte {
		parker.Reset()
		parker.EncodeUint64(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(0)
		max := fn(math.MaxUint64)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchFloat32Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v float32) []byte {
		parker.Reset()
		parker.EncodeFloat32(v)
		return parker.Bytes()
	}
	if lockTable {
		// Packer's physical total order covers every IEEE-754 bit pattern,
		// including infinities, signed zeroes, and every NaN payload. The raw
		// MaxUint32 and MaxInt32 bit patterns encode to the all-zero and all-one
		// payload endpoints respectively.
		min := fn(math.Float32frombits(math.MaxUint32))
		max := fn(math.Float32frombits(math.MaxInt32))
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRowsWithCompare(
		vec,
		max,
		fn,
		types.Float32TupleAscCompare,
		filter,
		filterCols)
}

func fetchFloat64Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v float64) []byte {
		parker.Reset()
		parker.EncodeFloat64(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.Float64frombits(math.MaxUint64))
		max := fn(math.Float64frombits(math.MaxInt64))
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRowsWithCompare(
		vec,
		max,
		fn,
		types.Float64TupleAscCompare,
		filter,
		filterCols)
}

func fetchDateRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Date) []byte {
		parker.Reset()
		parker.EncodeDate(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt32)
		max := fn(math.MaxInt32)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchYearRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.MoYear) []byte {
		parker.Reset()
		parker.EncodeMoYear(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt16)
		max := fn(math.MaxInt16)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchTimeRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Time) []byte {
		parker.Reset()
		parker.EncodeTime(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt64)
		max := fn(math.MaxInt64)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchEnumRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Enum) []byte {
		parker.Reset()
		parker.EncodeEnum(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(0)
		max := fn(math.MaxUint16)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchDateTimeRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Datetime) []byte {
		parker.Reset()
		parker.EncodeDatetime(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt64)
		max := fn(math.MaxInt64)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchTimestampRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Timestamp) []byte {
		parker.Reset()
		parker.EncodeTimestamp(v)
		return parker.Bytes()
	}
	if lockTable {
		min := fn(math.MinInt64)
		max := fn(math.MaxInt64)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchDecimal64Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Decimal64) []byte {
		parker.Reset()
		parker.EncodeDecimal64(v)
		return parker.Bytes()
	}
	if lockTable {
		maxDecimal64 := types.Decimal64(999999999999999999)
		min := fn(maxDecimal64.Minus())
		max := fn(maxDecimal64)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRows(
		vec,
		max,
		fn,
		filter,
		filterCols)
}

func fetchDecimal128Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Decimal128) []byte {
		parker.Reset()
		parker.EncodeDecimal128(v)
		return parker.Bytes()
	}
	if lockTable {
		maxDecimal128, _, _ := types.Parse128("99999999999999999999999999999999999999")
		min := fn(maxDecimal128.Minus())
		max := fn(maxDecimal128)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRowsWithCompare(
		vec,
		max,
		fn,
		func(v1, v2 types.Decimal128) int {
			return v1.Compare(v2)
		},
		filter,
		filterCols,
	)
}

func fetchDecimal256Rows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Decimal256) []byte {
		parker.Reset()
		parker.EncodeDecimal256(v)
		return parker.Bytes()
	}
	if lockTable {
		maxDecimal256 := maxDecimal256Value()
		min := fn(maxDecimal256.Minus())
		max := fn(maxDecimal256)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRowsWithCompare(
		vec,
		max,
		fn,
		func(v1, v2 types.Decimal256) int {
			return v1.Compare(v2)
		},
		filter,
		filterCols,
	)
}

func maxDecimal256Value() types.Decimal256 {
	maxDecimal256, _, err := types.Parse256(strings.Repeat("9", int(types.T_decimal256.ToType().Width)))
	if err != nil {
		panic(fmt.Sprintf("failed to build decimal256 lock range: %v", err))
	}
	return maxDecimal256
}

func fetchUUIDRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v types.Uuid) []byte {
		parker.Reset()
		parker.EncodeStringType(v[:])
		return parker.Bytes()
	}
	if lockTable {
		min := fn(minUUID)
		max := fn(maxUUID)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}
	return fetchFixedRowsWithCompare(
		vec,
		max,
		func(v types.Uuid) []byte {
			parker.Reset()
			parker.EncodeStringType(v[:])
			return parker.Bytes()
		},
		func(v1, v2 types.Uuid) int {
			return bytes.Compare(v1[:], v2[:])
		},
		filter,
		filterCols,
	)
}

func fetchVarlenaRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(v []byte) []byte {
		parker.Reset()
		if v == nil {
			parker.EncodeStringTypeMax()
		} else {
			parker.EncodeStringType(v[:])
		}
		return parker.Bytes()
	}

	if lockTable {
		min := fn([]byte{})
		max := fn(nil)
		return true, [][]byte{min, max},
			lock.Granularity_Range
	}

	n := vec.Length()
	data, area := vector.MustVarlenaRawData(vec)
	if len(data) == 1 {
		if vec.GetNulls().Contains(0) || filter != nil &&
			!filter(0, filterCols) {
			return false, nil, lock.Granularity_Row
		}
		return true, [][]byte{fn(data[0].GetByteSlice(area))},
			lock.Granularity_Row
	}

	if n > max {
		var min, max []byte
		initialized := false
		applied := 0
		for i := 0; i < n; i++ {
			if vec.GetNulls().Contains(uint64(i)) || filter != nil &&
				!filter(i, filterCols) {
				continue
			}
			applied++
			v := data[i].GetByteSlice(area)
			if !initialized {
				min, max = v, v
				initialized = true
				continue
			}
			if bytes.Compare(v, min) < 0 {
				min = v
			}
			if bytes.Compare(v, max) > 0 {
				max = v
			}
		}

		if applied == 0 {
			return false, nil, lock.Granularity_Row
		}
		rows := [][]byte{fn(min), fn(max)}
		if bytes.Equal(rows[0], rows[1]) {
			return true, rows[:1], lock.Granularity_Row
		}
		return true, rows, lock.Granularity_Range
	}
	rows := make([][]byte, 0, n)
	for idx := range data {
		if vec.GetNulls().Contains(uint64(idx)) || filter != nil &&
			!filter(idx, filterCols) {
			continue
		}
		rows = append(rows, fn(data[idx].GetByteSlice(area)))
	}
	return len(rows) > 0, rows, lock.Granularity_Row
}

// fetchRuneRows locks RuneX keys by their UTF-8 text, the key of the
// CHAR / VARCHAR they stand for. Raw RuneX order is that text's byte order,
// so the bounds of a range lock are the raw minimum and maximum.
func fetchRuneRows(
	vec *vector.Vector,
	parker *types.Packer,
	tp types.Type,
	max int,
	lockTable bool,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	fn := func(raw []byte) []byte {
		parker.Reset()
		if raw == nil {
			parker.EncodeStringTypeMax()
		} else {
			parker.EncodeRawRune(raw)
		}
		return parker.Bytes()
	}
	if lockTable {
		return true, [][]byte{fn([]byte{}), fn(nil)}, lock.Granularity_Range
	}

	n := vec.Length()
	if n == 1 || vec.IsConst() {
		if vec.GetNulls().Contains(0) || filter != nil && !filter(0, filterCols) {
			return false, nil, lock.Granularity_Row
		}
		return true, [][]byte{fn(vec.GetRawBytesAt(0))}, lock.Granularity_Row
	}
	if n > max {
		compare := types.RawComparator(tp.Oid)
		var min, max []byte
		for i := 0; i < n; i++ {
			if vec.GetNulls().Contains(uint64(i)) || filter != nil && !filter(i, filterCols) {
				continue
			}
			v := vec.GetRawBytesAt(i)
			if min == nil {
				min, max = v, v
				continue
			}
			if compare(v, min, 0, 0) < 0 {
				min = v
			}
			if compare(v, max, 0, 0) > 0 {
				max = v
			}
		}
		if min == nil {
			return false, nil, lock.Granularity_Row
		}
		rows := [][]byte{fn(min), fn(max)}
		if bytes.Equal(rows[0], rows[1]) {
			return true, rows[:1], lock.Granularity_Row
		}
		return true, rows, lock.Granularity_Range
	}
	rows := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		if vec.GetNulls().Contains(uint64(i)) || filter != nil && !filter(i, filterCols) {
			continue
		}
		rows = append(rows, fn(vec.GetRawBytesAt(i)))
	}
	return len(rows) > 0, rows, lock.Granularity_Row
}

func fetchFixedRows[T cmp.Ordered](
	vec *vector.Vector,
	max int,
	fn func(v T) []byte,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	return fetchFixedRowsWithCompare(
		vec,
		max,
		fn,
		func(v1, v2 T) int {
			if v1 < v2 {
				return -1
			} else if v1 > v2 {
				return 1
			}
			return 0
		},
		filter,
		filterCols,
	)
}

func fetchFixedRowsWithCompare[T any](
	vec *vector.Vector,
	max int,
	fn func(v T) []byte,
	compare func(a, b T) int,
	filter RowsFilter,
	filterCols []int32) (bool, [][]byte, lock.Granularity) {
	n := vec.Length()
	values := vector.MustFixedColWithTypeCheck[T](vec)
	if len(values) == 1 {
		if vec.GetNulls().Contains(0) || filter != nil && !filter(0, filterCols) {
			return false, nil, lock.Granularity_Row
		}
		return true, [][]byte{fn(values[0])}, lock.Granularity_Row
	}
	if n > max {
		var min, max T
		initialized := false
		nulls := vec.GetNulls()
		for row, v := range values {
			if nulls.Contains(uint64(row)) || filter != nil &&
				!filter(row, filterCols) {
				continue
			}

			if !initialized {
				min, max = v, v
				initialized = true
				continue
			}
			if compare(v, max) > 0 {
				max = v
			} else if compare(v, min) < 0 {
				min = v
			}
		}

		if !initialized {
			return false, nil, lock.Granularity_Row
		}
		rows := [][]byte{fn(min), fn(max)}
		if bytes.Equal(rows[0], rows[1]) {
			return true, rows[:1], lock.Granularity_Row
		}
		return true, rows, lock.Granularity_Range
	}
	rows := make([][]byte, 0, n)
	for row, v := range values {
		if vec.GetNulls().Contains(uint64(row)) || filter != nil &&
			!filter(row, filterCols) {
			continue
		}
		rows = append(rows, fn(v))
	}
	return len(rows) > 0, rows, lock.Granularity_Row
}
