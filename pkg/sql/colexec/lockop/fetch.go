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
)

var (
	maxDecimal64  = decimalLimit(types.T_decimal64, types.Parse64)
	maxDecimal128 = decimalLimit(types.T_decimal128, types.Parse128)
	maxDecimal256 = decimalLimit(types.T_decimal256, types.Parse256)
)

func decimalLimit[T any](oid types.T, parse func(string) (T, int32, error)) T {
	v, _, err := parse(strings.Repeat("9", int(oid.ToType().Width)))
	if err != nil {
		panic(fmt.Sprintf("invalid %s lock bound: %v", oid, err))
	}
	return v
}

// GetFetchRowsFunc selects the primary key encoding and table lock bounds.
func GetFetchRowsFunc(t types.Type) FetchLockRowsFunc {
	switch t.Oid {
	case types.T_bool:
		return fetchBoolRows
	case types.T_int8:
		return orderedRows((*types.Packer).EncodeInt8, math.MinInt8, math.MaxInt8)
	case types.T_int16:
		return orderedRows((*types.Packer).EncodeInt16, math.MinInt16, math.MaxInt16)
	case types.T_int32:
		return orderedRows((*types.Packer).EncodeInt32, math.MinInt32, math.MaxInt32)
	case types.T_int64:
		return orderedRows((*types.Packer).EncodeInt64, math.MinInt64, math.MaxInt64)
	case types.T_uint8:
		return orderedRows((*types.Packer).EncodeUint8, 0, math.MaxUint8)
	case types.T_uint16:
		return orderedRows((*types.Packer).EncodeUint16, 0, math.MaxUint16)
	case types.T_uint32:
		return orderedRows((*types.Packer).EncodeUint32, 0, math.MaxUint32)
	case types.T_bit, types.T_uint64:
		return orderedRows((*types.Packer).EncodeUint64, 0, math.MaxUint64)
	case types.T_float32:
		return orderedRows(func(p *types.Packer, v float32) {
			// Both signs of zero must map to the same lock key.
			if v == 0 {
				v = 0
			}
			p.EncodeFloat32(v)
		}, -math.MaxFloat32, math.MaxFloat32)
	case types.T_float64:
		return orderedRows(func(p *types.Packer, v float64) {
			if v == 0 {
				v = 0
			}
			p.EncodeFloat64(v)
		}, -math.MaxFloat64, math.MaxFloat64)
	case types.T_date:
		return orderedRows((*types.Packer).EncodeDate, math.MinInt32, math.MaxInt32)
	case types.T_year:
		return orderedRows((*types.Packer).EncodeMoYear, math.MinInt16, math.MaxInt16)
	case types.T_time:
		return orderedRows((*types.Packer).EncodeTime, math.MinInt64, math.MaxInt64)
	case types.T_datetime:
		return orderedRows((*types.Packer).EncodeDatetime, math.MinInt64, math.MaxInt64)
	case types.T_timestamp:
		return orderedRows((*types.Packer).EncodeTimestamp, math.MinInt64, math.MaxInt64)
	case types.T_enum:
		return orderedRows((*types.Packer).EncodeEnum, 0, math.MaxUint16)
	case types.T_decimal64:
		// Decimal64 stores a signed coefficient in a uint64.
		return fixedRows((*types.Packer).EncodeDecimal64, maxDecimal64.Minus(), maxDecimal64, types.Decimal64.Less)
	case types.T_decimal128:
		return fixedRows((*types.Packer).EncodeDecimal128, maxDecimal128.Minus(), maxDecimal128, types.Decimal128.Less)
	case types.T_decimal256:
		return fixedRows((*types.Packer).EncodeDecimal256, maxDecimal256.Minus(), maxDecimal256, types.Decimal256.Less)
	case types.T_uuid:
		var high types.Uuid
		for i := range high {
			high[i] = math.MaxUint8
		}
		return fixedRows(func(p *types.Packer, v types.Uuid) { p.EncodeStringType(v[:]) }, types.Uuid{}, high, types.Uuid.Lt)
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary:
		return fetchVarlenaRows
	default:
		panic(fmt.Sprintf("not support for %s", t.String()))
	}
}

func orderedRows[T cmp.Ordered](encode func(*types.Packer, T), low, high T) FetchLockRowsFunc {
	return fixedRows(encode, low, high, func(a, b T) bool { return a < b })
}

func fixedRows[T any](encode func(*types.Packer, T), low, high T, less func(T, T) bool) FetchLockRowsFunc {
	return func(vec *vector.Vector, p *types.Packer, _ types.Type, limit int,
		table bool, filter RowsFilter, cols []int32,
	) (bool, [][]byte, lock.Granularity) {
		if table {
			return true, [][]byte{packKey(p, encode, low), packKey(p, encode, high)}, lock.Granularity_Range
		}
		values := vector.MustFixedColWithTypeCheck[T](vec)
		if len(values) <= 1 || len(values) <= limit {
			return fetchRowKeys(vec, p, filter, cols, values, encode)
		}
		return fixedRange(vec, p, filter, cols, values, encode, less)
	}
}

func fixedRange[T any](vec *vector.Vector, p *types.Packer, filter RowsFilter, cols []int32,
	values []T, encode func(*types.Packer, T), less func(T, T) bool,
) (bool, [][]byte, lock.Granularity) {
	nulls := vec.GetNulls()
	var min, max T
	found := false
	for i, v := range values {
		if nulls.Contains(uint64(i)) || filter != nil && !filter(i, cols) {
			continue
		}
		if !found {
			min, max = v, v
			found = true
			continue
		}
		if less(v, min) {
			min = v
		}
		if less(max, v) {
			max = v
		}
	}
	if !found {
		return false, nil, lock.Granularity_Row
	}
	return keyRange(packKey(p, encode, min), packKey(p, encode, max))
}

func packKey[T any](p *types.Packer, encode func(*types.Packer, T), value T) []byte {
	p.Reset()
	encode(p, value)
	return p.Bytes()
}

func fetchBoolRows(vec *vector.Vector, p *types.Packer, _ types.Type, _ int,
	table bool, filter RowsFilter, cols []int32,
) (bool, [][]byte, lock.Granularity) {
	if !table && !hasSelectedRow(vec, filter, cols) {
		return false, nil, lock.Granularity_Row
	}
	return true, [][]byte{
		packKey(p, (*types.Packer).EncodeBool, false),
		packKey(p, (*types.Packer).EncodeBool, true),
	}, lock.Granularity_Range
}

func fetchVarlenaRows(vec *vector.Vector, p *types.Packer, _ types.Type, limit int,
	table bool, filter RowsFilter, cols []int32,
) (bool, [][]byte, lock.Granularity) {
	if table {
		low := packKey(p, (*types.Packer).EncodeStringType, []byte{})
		p.Reset()
		p.EncodeStringTypeMax()
		return true, [][]byte{low, p.Bytes()}, lock.Granularity_Range
	}
	area := vec.GetArea()
	data := vector.MustFixedColWithTypeCheck[types.Varlena](vec)
	if len(data) <= 1 {
		if len(data) == 0 || !hasSelectedRow(vec, filter, cols) {
			return false, nil, lock.Granularity_Row
		}
		key := packKey(p, (*types.Packer).EncodeStringType, data[0].GetByteSlice(area))
		return true, [][]byte{key}, lock.Granularity_Row
	}
	if len(data) <= limit {
		// Read inline strings in place instead of copying each varlena header.
		rows := make([][]byte, 0, len(data))
		for i := range data {
			if vec.GetNulls().Contains(uint64(i)) || filter != nil && !filter(i, cols) {
				continue
			}
			p.Reset()
			p.EncodeStringType(data[i].GetByteSlice(area))
			rows = append(rows, p.Bytes())
		}
		return len(rows) > 0, rows, lock.Granularity_Row
	}

	// Decode each header once and compare the borrowed slices directly.
	var low, high []byte
	found := false
	for i := range data {
		if vec.GetNulls().Contains(uint64(i)) || filter != nil && !filter(i, cols) {
			continue
		}
		v := data[i].GetByteSlice(area)
		if !found {
			low, high = v, v
			found = true
			continue
		}
		if bytes.Compare(v, low) < 0 {
			low = v
		}
		if bytes.Compare(v, high) > 0 {
			high = v
		}
	}
	if !found {
		return false, nil, lock.Granularity_Row
	}
	return keyRange(packKey(p, (*types.Packer).EncodeStringType, low), packKey(p, (*types.Packer).EncodeStringType, high))
}

func keyRange(low, high []byte) (bool, [][]byte, lock.Granularity) {
	if bytes.Equal(low, high) {
		return true, [][]byte{low}, lock.Granularity_Row
	}
	return true, [][]byte{low, high}, lock.Granularity_Range
}

func hasSelectedRow(vec *vector.Vector, filter RowsFilter, cols []int32) bool {
	if vec.IsConstNull() {
		return false
	}
	for i := range vec.Length() {
		if !vec.IsNull(uint64(i)) && (filter == nil || filter(i, cols)) {
			return true
		}
	}
	return false
}

func fetchRowKeys[T any](vec *vector.Vector, p *types.Packer, filter RowsFilter, cols []int32,
	values []T, encode func(*types.Packer, T),
) (bool, [][]byte, lock.Granularity) {
	// A constant has one physical key but its rows can belong to different partitions.
	if len(values) <= 1 {
		if len(values) == 0 || !hasSelectedRow(vec, filter, cols) {
			return false, nil, lock.Granularity_Row
		}
		return true, [][]byte{packKey(p, encode, values[0])}, lock.Granularity_Row
	}
	nulls := vec.GetNulls()
	rows := make([][]byte, 0, len(values))
	for i, v := range values {
		if nulls.Contains(uint64(i)) || filter != nil && !filter(i, cols) {
			continue
		}
		p.Reset()
		encode(p, v)
		rows = append(rows, p.Bytes())
	}
	return len(rows) > 0, rows, lock.Granularity_Row
}
