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

package vector

import "github.com/matrixorigin/matrixone/pkg/container/nulls"

// ForeachFixed calls op, in row order, on the rows of v, a vector of
// fixed-size T, until it returns an error, which ForeachFixed returns. With a
// non-empty sels it visits only the rows in sels; a nil or empty one selects
// every row. The value of a NULL row is unspecified.
func ForeachFixed[T any](v *Vector, sels *nulls.Nulls, op func(val T, isNull bool, row int) error) error {
	var vals []T
	var val T
	if !v.IsConst() {
		vals = MustFixedColWithTypeCheck[T](v)
	} else if !v.IsConstNull() {
		val = MustFixedColWithTypeCheck[T](v)[0]
	}
	length := v.Length()
	if sels.IsEmpty() {
		for row := 0; row < length; row++ {
			if vals != nil {
				val = vals[row]
			}
			if err := op(val, v.IsNull(uint64(row)), row); err != nil {
				return err
			}
		}
		return nil
	}
	for it := sels.GetBitmap().Iterator(); it.HasNext(); {
		row := int(it.Next())
		if row >= length {
			return nil
		}
		if vals != nil {
			val = vals[row]
		}
		if err := op(val, v.IsNull(uint64(row)), row); err != nil {
			return err
		}
	}
	return nil
}

// ForeachBytes is ForeachFixed for a varlena vector. The value of a NULL row
// is nil; the others point into v.
func ForeachBytes(v *Vector, sels *nulls.Nulls, op func(val []byte, isNull bool, row int) error) error {
	if sels.IsEmpty() {
		return ForeachRaw(v, 0, v.Length(), op)
	}
	for it := sels.GetBitmap().Iterator(); it.HasNext(); {
		row := int(it.Next())
		if row >= v.Length() {
			return nil
		}
		var val []byte
		isNull := v.IsNull(uint64(row))
		if !isNull {
			val = v.GetBytesAt(row)
		}
		if err := op(val, isNull, row); err != nil {
			return err
		}
	}
	return nil
}

// ForeachRaw calls op on rows [start, start+length) of v, of any type, until
// it returns an error, which ForeachRaw returns. val is the row's bytes in v:
// the fixed-size value's memory, or the varlena bytes. For a NULL row it is
// nil if v is varlena or constant, and unspecified bytes otherwise.
func ForeachRaw(v *Vector, start, length int, op func(val []byte, isNull bool, row int) error) error {
	end := start + length
	if v.IsConst() {
		var val []byte
		isNull := v.IsConstNull()
		if !isNull {
			val = v.GetRawBytesAt(0)
		}
		for row := start; row < end; row++ {
			if err := op(val, isNull, row); err != nil {
				return err
			}
		}
		return nil
	}
	if v.typ.IsVarlen() {
		col, area := MustVarlenaRawData(v)
		for row := start; row < end; row++ {
			var val []byte
			isNull := v.IsNull(uint64(row))
			if !isNull {
				val = col[row].GetByteSlice(area)
			}
			if err := op(val, isNull, row); err != nil {
				return err
			}
		}
		return nil
	}
	size := v.typ.TypeSize()
	data := v.UnsafeGetRawData()
	for row := start; row < end; row++ {
		if err := op(data[row*size:(row+1)*size], v.IsNull(uint64(row)), row); err != nil {
			return err
		}
	}
	return nil
}
