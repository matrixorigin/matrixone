// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package containers

import (
	"bytes"
	"fmt"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// MarkNull marks an existing row in an owned mutable vector as NULL. Unlike
// UpdateValue, it returns bitmap allocation errors to the caller.
func MarkNull(vec *vector.Vector, row uint32) error {
	mask := vec.GetNulls()
	if int64(row) >= mask.Len() {
		if err := nulls.TryExpand(mask, int(row)+1); err != nil {
			return err
		}
	}
	mask.Add(uint64(row))
	return nil
}

type OneSchemaBatchBuffer struct {
	sync.Mutex
	sizeCap  int
	currSize int
	attrs    []string
	typs     []types.Type
	buffer   []*batch.Batch
}

func NewOneSchemaBatchBuffer(
	sizeCap int,
	attrs []string,
	typs []types.Type,
) *OneSchemaBatchBuffer {
	if sizeCap <= 0 {
		sizeCap = mpool.MB * 32
	}
	return &OneSchemaBatchBuffer{
		sizeCap: sizeCap,
		buffer:  make([]*batch.Batch, 0),
		attrs:   attrs,
		typs:    typs,
	}
}

// Attrs returns the column names of the buffer's schema.
func (bb *OneSchemaBatchBuffer) Attrs() []string {
	return bb.attrs
}

func (bb *OneSchemaBatchBuffer) Len() int {
	bb.Lock()
	defer bb.Unlock()
	return len(bb.buffer)
}

func (bb *OneSchemaBatchBuffer) FetchWithTypes(types []types.Type, mp *mpool.MPool) *batch.Batch {
	bb.Lock()
	defer bb.Unlock()
	if len(types) != len(bb.typs) {
		panic(fmt.Sprintf("the length of types not match: bb.types=%v, types=%v",
			bb.typs, types))
	}
	for i := range types {
		if types[i].Oid != bb.typs[i].Oid {
			panic(fmt.Sprintf("types not match: %s %s", types[i].String(), bb.typs[i].String()))
		}
	}
	if len(bb.buffer) == 0 || !batchOfPool(bb.buffer[len(bb.buffer)-1], mp) {
		return batch.NewWithTypes(bb.typs, mp)
	}
	bat := bb.buffer[len(bb.buffer)-1]
	bb.buffer = bb.buffer[:len(bb.buffer)-1]
	bb.currSize -= bat.Allocated()
	return bat
}

func (bb *OneSchemaBatchBuffer) Fetch(mp *mpool.MPool) *batch.Batch {
	bb.Lock()
	defer bb.Unlock()
	if len(bb.buffer) == 0 || !batchOfPool(bb.buffer[len(bb.buffer)-1], mp) {
		return batch.NewWithTypes(bb.typs, mp)
	}
	bat := bb.buffer[len(bb.buffer)-1]
	bb.buffer = bb.buffer[:len(bb.buffer)-1]
	bb.currSize -= bat.Allocated()
	return bat
}

func (bb *OneSchemaBatchBuffer) Putback(bat *batch.Batch, mp *mpool.MPool) {
	bb.Lock()
	defer bb.Unlock()
	if bat == nil || bat.Vecs == nil {
		return
	}

	bat.CleanOnlyData()
	newSize := bb.currSize + bat.Allocated()
	if newSize > bb.sizeCap {
		bat.Clean(mp)
		return
	}

	bb.buffer = append(bb.buffer, bat)
	bb.currSize = newSize
}

func (bb *OneSchemaBatchBuffer) Close(mp *mpool.MPool) {
	bb.Lock()
	defer bb.Unlock()
	for i := range bb.buffer {
		if bb.buffer[i] != nil {
			bb.buffer[i].Clean(mp)
			bb.buffer[i] = nil
		}
	}
	bb.buffer = nil
}

// ### Shallow copy Functions

func ToCNBatch(tnBat *batch.BatchWithDeletes) *batch.Batch {
	cnBat := batch.NewWithSize(len(tnBat.Vecs))
	copy(cnBat.Vecs, tnBat.Vecs)
	cnBat.SetRowCount(tnBat.Length())
	return cnBat
}

// ToTNBatch wraps cnBat's vectors in a TN batch.
func ToTNBatch(cnBat *batch.Batch) *batch.BatchWithDeletes {
	tnBat := batch.NewBatchWithDeletes(len(cnBat.Vecs))
	tnBat.Vecs = append(tnBat.Vecs, cnBat.Vecs...)
	return tnBat
}

// CloneVector copies src into a vector lent by vp, or owned by mp when vp is
// nil.
func CloneVector(src *vector.Vector, mp *mpool.MPool, vp *vector.VectorPool) (*vector.Vector, error) {
	if vp != nil {
		vec := vp.GetVector(src.GetType())
		if err := src.CloneWindowTo(vec, 0, src.Length(), vp.GetMPool()); err != nil {
			vector.ReleaseVector(vec)
			return nil, err
		}
		return vec, nil
	}
	return src.CloneWindow(0, src.Length(), mp)
}

// ### Get Functions

// getNonNullValue returns row row of col as a value, without copying a
// varlena value and without looking at its NULL bit. Please don't merge it
// with GetValue(): Vector uses it for getting a non-null value.
func getNonNullValue(col *vector.Vector, row uint32) any {
	if !vector.SupportsAny(col.GetType().Oid) {
		panic(any("No Support"))
	}
	return vector.GetAny(col, int(row), false)
}

// ### Update Function

// UpdateValue sets row to val, or to NULL. It panics on a const or read-only
// vector.
func UpdateValue(col *vector.Vector, row uint32, val any, isNull bool, mp *mpool.MPool) {
	if col.IsConst() {
		panic(moerr.NewInternalErrorNoCtx("update to const vector"))
	}
	if !vector.SupportsAny(col.GetType().Oid) {
		panic(moerr.NewInternalErrorNoCtxf("%v not supported", col.GetType()))
	}
	if isNull {
		col.SetNull(uint64(row))
		return
	}
	if err := vector.SetAny(col, int(row), val, mp); err != nil {
		panic(err)
	}
	if col.GetNulls().Contains(uint64(row)) {
		col.UnsetNull(uint64(row))
	}
}

func ForeachVector(vec *vector.Vector, op any, sel *nulls.Nulls) (err error) {
	return ForeachVectorWindow(vec, 0, vec.Length(), op, nil, sel)
}

func ForeachVectorWindow(
	vec *vector.Vector,
	start, length int,
	op1 any,
	op2 func(v any, isNull bool, row int) error,
	sel *nulls.Nulls,
) (err error) {
	typ := vec.GetType()
	col := vec
	if typ.IsVarlen() {
		var op func([]byte, bool, int) error
		if op1 != nil {
			op = op1.(func([]byte, bool, int) error)
		}
		return ForeachWindowVarlen(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	}
	// typeswitch:partial low-precision floats cannot be primary keys; callers iterate keys, row ids or object stats
	switch typ.Oid {
	case types.T_bool:
		var op func(bool, bool, int) error
		if op1 != nil {
			op = op1.(func(bool, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_bit:
		var op func(uint64, bool, int) error
		if op1 != nil {
			op = op1.(func(uint64, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_int8:
		var op func(int8, bool, int) error
		if op1 != nil {
			op = op1.(func(int8, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_int16:
		var op func(int16, bool, int) error
		if op1 != nil {
			op = op1.(func(int16, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_int32:
		var op func(int32, bool, int) error
		if op1 != nil {
			op = op1.(func(int32, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_int64:
		var op func(int64, bool, int) error
		if op1 != nil {
			op = op1.(func(int64, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_uint8:
		var op func(uint8, bool, int) error
		if op1 != nil {
			op = op1.(func(uint8, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_uint16:
		var op func(uint16, bool, int) error
		if op1 != nil {
			op = op1.(func(uint16, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_uint32:
		var op func(uint32, bool, int) error
		if op1 != nil {
			op = op1.(func(uint32, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_uint64:
		var op func(uint64, bool, int) error
		if op1 != nil {
			op = op1.(func(uint64, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_decimal64:
		var op func(types.Decimal64, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Decimal64, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_decimal128:
		var op func(types.Decimal128, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Decimal128, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_decimal256:
		var op func(types.Decimal256, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Decimal256, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_float32:
		var op func(float32, bool, int) error
		if op1 != nil {
			op = op1.(func(float32, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_float64:
		var op func(float64, bool, int) error
		if op1 != nil {
			op = op1.(func(float64, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_timestamp:
		var op func(types.Timestamp, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Timestamp, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_date:
		var op func(types.Date, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Date, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_time:
		var op func(types.Time, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Time, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_datetime:
		var op func(types.Datetime, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Datetime, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_enum:
		var op func(types.Enum, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Enum, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_TS:
		var op func(types.TS, bool, int) error
		if op1 != nil {
			op = op1.(func(types.TS, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_Blockid:
		var op func(types.Blockid, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Blockid, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_uuid:
		var op func(types.Uuid, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Uuid, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	case types.T_Rowid:
		var op func(types.Rowid, bool, int) error
		if op1 != nil {
			op = op1.(func(types.Rowid, bool, int) error)
		}
		return ForeachWindowFixed(
			col,
			start,
			length,
			false,
			op,
			op2,
			sel)
	default:
		panic(fmt.Sprintf("unsupported type: %s", typ.String()))
	}
}

func ForeachWindowBytes(
	vec *vector.Vector,
	start, length int,
	op func(v []byte, isNull bool, row int) error,
	sels *nulls.Nulls,
) (err error) {
	typ := vec.GetType()
	if typ.IsVarlen() {
		return ForeachWindowVarlen(vec, start, length, false, op, nil, sels)
	}
	tsize := typ.TypeSize()
	data := vec.UnsafeGetRawData()[start*tsize : (start+length)*tsize]
	if sels.IsEmpty() {
		for i := 0; i < length; i++ {
			if err = op(data[i*tsize:(i+1)*tsize], vec.IsNull(uint64(i+start)), i+start); err != nil {
				break
			}
		}
	} else {
		end := start + length
		it := sels.GetBitmap().Iterator()
		for it.HasNext() {
			idx := uint32(it.Next())
			if int(idx) < start {
				continue
			} else if int(idx) >= end {
				break
			}
			i := int(idx)
			if err = op(data[i*tsize:(i+1)*tsize], vec.IsNull(uint64(i)), i); err != nil {
				break
			}
		}

	}
	return
}

func ForeachWindowFixed[T any](
	vec *vector.Vector,
	start, length int,
	reverse bool,
	op func(v T, isNull bool, row int) error,
	opAny func(v any, isNull bool, row int) error,
	sels *nulls.Nulls,
) (err error) {
	if vec.IsConst() {
		var v T
		isnull := false
		if vec.IsConstNull() {
			isnull = true
		} else {
			v = vector.GetFixedAtNoTypeCheck[T](vec, 0)
		}
		if sels.IsEmpty() {
			if reverse {
				for i := length - 1; i >= 0; i-- {
					if op != nil {
						if err = op(v, isnull, i+start); err != nil {
							break
						}
					}
					if opAny != nil {
						if err = opAny(v, isnull, i+start); err != nil {
							break
						}
					}
				}
			} else {
				for i := 0; i < length; i++ {
					if op != nil {
						if err = op(v, isnull, i+start); err != nil {
							break
						}
					}
					if opAny != nil {
						if err = opAny(v, isnull, i+start); err != nil {
							break
						}
					}
				}
			}
		} else {
			end := start + length
			it := sels.GetBitmap().Iterator()
			if reverse {
				panic("not support") // TODO
			} else {
				for it.HasNext() {
					idx := uint32(it.Next())
					if int(idx) < start {
						continue
					} else if int(idx) >= end {
						break
					}
					if op != nil {
						if err = op(v, isnull, int(idx)); err != nil {
							break
						}
					}
					if opAny != nil {
						if err = opAny(v, isnull, int(idx)); err != nil {
							break
						}
					}
				}
			}
		}

		return
	}
	slice := vector.MustFixedColWithTypeCheck[T](vec)[start : start+length]
	if sels.IsEmpty() {
		if reverse {
			for i := len(slice) - 1; i >= 0; i-- {
				if op != nil {
					if err = op(slice[i], vec.IsNull(uint64(i+start)), i+start); err != nil {
						break
					}
				}
				if opAny != nil {
					if err = opAny(slice[i], vec.IsNull(uint64(i+start)), i+start); err != nil {
						break
					}
				}
			}
		} else {
			for i, v := range slice {
				if op != nil {
					if err = op(v, vec.IsNull(uint64(i+start)), i+start); err != nil {
						break
					}
				}
				if opAny != nil {
					if err = opAny(v, vec.IsNull(uint64(i+start)), i+start); err != nil {
						break
					}
				}
			}
		}
	} else {
		end := start + length
		it := sels.GetBitmap().Iterator()
		if reverse {
			panic("not support") //TODO
		}
		for it.HasNext() {
			idx := uint32(it.Next())
			if int(idx) < start {
				continue
			} else if int(idx) >= end {
				break
			}
			v := slice[int(idx)-start]
			if op != nil {
				if err = op(v, vec.IsNull(uint64(idx)), int(idx)); err != nil {
					break
				}
			}
			if opAny != nil {
				if err = opAny(v, vec.IsNull(uint64(idx)), int(idx)); err != nil {
					break
				}
			}
		}
	}
	return
}

func ForeachWindowVarlen(
	vec *vector.Vector,
	start, length int,
	reverse bool,
	op func(v []byte, isNull bool, row int) error,
	opAny func(v any, isNull bool, row int) error,
	sels *nulls.Nulls,
) (err error) {
	if vec.IsConst() {
		var v []byte
		isnull := false
		if vec.IsConstNull() {
			isnull = true
		} else {
			v = vec.GetBytesAt(0)
		}
		if reverse {
			for i := length - 1; i >= 0; i-- {
				if op != nil {
					if err = op(v, isnull, i+start); err != nil {
						break
					}
				}
				if opAny != nil {
					if err = opAny(v, isnull, i+start); err != nil {
						break
					}
				}
			}
		} else {
			for i := 0; i < length; i++ {
				if op != nil {
					if err = op(v, isnull, i+start); err != nil {
						break
					}
				}
				if opAny != nil {
					if err = opAny(v, isnull, i+start); err != nil {
						break
					}
				}
			}
		}
		return
	}
	slice, area := vector.MustVarlenaRawData(vec)
	slice = slice[start : start+length]
	if sels.IsEmpty() {
		if reverse {
			for i := len(slice) - 1; i >= 0; i-- {
				var val []byte
				isNull := vec.IsNull(uint64(i + start))
				if !isNull {
					val = slice[i].GetByteSlice(area)
				}
				if op != nil {
					if err = op(val, isNull, i+start); err != nil {
						break
					}
				}
				if opAny != nil {
					if err = opAny(val, isNull, i+start); err != nil {
						break
					}
				}
			}
		} else {
			for i := range slice {
				var val []byte
				isNull := vec.IsNull(uint64(i + start))
				if !isNull {
					val = slice[i].GetByteSlice(area)
				}
				if op != nil {
					if err = op(val, isNull, i+start); err != nil {
						break
					}
				}
				if opAny != nil {
					if err = opAny(val, isNull, i+start); err != nil {
						break
					}
				}
			}
		}
	} else {
		if reverse {
			panic("todo")
		}
		end := start + length
		it := sels.GetBitmap().Iterator()
		for it.HasNext() {
			idx := uint32(it.Next())
			if int(idx) < start {
				continue
			} else if int(idx) >= end {
				break
			}
			v := slice[int(idx)-start]
			var val []byte
			isNull := vec.IsNull(uint64(idx))
			if !isNull {
				val = v.GetByteSlice(area)
			}
			if op != nil {
				if err = op(val, isNull, int(idx)); err != nil {
					break
				}
			}
			if opAny != nil {
				if err = opAny(val, isNull, int(idx)); err != nil {
					break
				}
			}
		}
	}
	return
}

func MakeForeachVectorOp(t types.T, overloads map[types.T]any, args ...any) any {
	if t.FixedLength() < 0 {
		overload := overloads[t].(func(...any) func([]byte, bool, int) error)
		return overload(args...)
	}
	// typeswitch:partial low-precision floats cannot be primary keys; callers iterate keys, row ids or object stats
	switch t {
	case types.T_bool:
		overload := overloads[t].(func(...any) func(bool, bool, int) error)
		return overload(args...)
	case types.T_int8:
		overload := overloads[t].(func(...any) func(int8, bool, int) error)
		return overload(args...)
	case types.T_int16:
		overload := overloads[t].(func(...any) func(int16, bool, int) error)
		return overload(args...)
	case types.T_int32:
		overload := overloads[t].(func(...any) func(int32, bool, int) error)
		return overload(args...)
	case types.T_int64:
		overload := overloads[t].(func(...any) func(int64, bool, int) error)
		return overload(args...)
	case types.T_uint8:
		overload := overloads[t].(func(...any) func(uint8, bool, int) error)
		return overload(args...)
	case types.T_uint16:
		overload := overloads[t].(func(...any) func(uint16, bool, int) error)
		return overload(args...)
	case types.T_uint32:
		overload := overloads[t].(func(...any) func(uint32, bool, int) error)
		return overload(args...)
	case types.T_uint64:
		overload := overloads[t].(func(...any) func(uint64, bool, int) error)
		return overload(args...)
	case types.T_float32:
		overload := overloads[t].(func(...any) func(float32, bool, int) error)
		return overload(args...)
	case types.T_float64:
		overload := overloads[t].(func(...any) func(float64, bool, int) error)
		return overload(args...)
	case types.T_decimal64:
		overload := overloads[t].(func(...any) func(types.Decimal64, bool, int) error)
		return overload(args...)
	case types.T_decimal128:
		overload := overloads[t].(func(...any) func(types.Decimal128, bool, int) error)
		return overload(args...)
	case types.T_decimal256:
		overload := overloads[t].(func(...any) func(types.Decimal256, bool, int) error)
		return overload(args...)
	case types.T_timestamp:
		overload := overloads[t].(func(...any) func(types.Timestamp, bool, int) error)
		return overload(args...)
	case types.T_time:
		overload := overloads[t].(func(...any) func(types.Time, bool, int) error)
		return overload(args...)
	case types.T_date:
		overload := overloads[t].(func(...any) func(types.Date, bool, int) error)
		return overload(args...)
	case types.T_datetime:
		overload := overloads[t].(func(...any) func(types.Datetime, bool, int) error)
		return overload(args...)
	case types.T_enum:
		overload := overloads[t].(func(...any) func(types.Enum, bool, int) error)
		return overload(args...)
	case types.T_TS:
		overload := overloads[t].(func(...any) func(types.TS, bool, int) error)
		return overload(args...)
	case types.T_Rowid:
		overload := overloads[t].(func(...any) func(types.Rowid, bool, int) error)
		return overload(args...)
	case types.T_Blockid:
		overload := overloads[t].(func(...any) func(types.Blockid, bool, int) error)
		return overload(args...)
	case types.T_uuid:
		overload := overloads[t].(func(...any) func(types.Uuid, bool, int) error)
		return overload(args...)
	}
	panic(fmt.Sprintf("unsupported type: %s", t.String()))
}

func DedupSortedBatches(
	uniqueIdx int,
	batches []*batch.Batch,
	mp *mpool.MPool,
) error {
	if len(batches) == 0 {
		return nil
	}
	var (
		curr, last []byte
	)
	var dups bitmap.Bitmap
	dups.Init(mp)
	defer dups.Free()
	for i := 0; i < len(batches); i++ {
		uniqueKey := batches[i].Vecs[uniqueIdx]
		if err := dups.InitWithSize(int64(uniqueKey.Length()), mp); err != nil {
			return err
		}
		for j := 0; j < uniqueKey.Length(); j++ {
			if i == 0 && j == 0 {
				last = uniqueKey.GetRawBytesAt(j)
			} else {
				curr = uniqueKey.GetRawBytesAt(j)
				if bytes.Equal(curr, last) {
					dups.Add(uint64(j))
				} else {
					last = curr
				}
			}
		}
		if !dups.IsEmpty() {
			if err := batches[i].ShrinkByMask(&dups, true, 0, mp); err != nil {
				return err
			}
		}
	}
	return nil
}

// CopyBatch replaces the rows of outputBat with those of src.
func CopyBatch(
	src *batch.Batch,
	outputBat *batch.Batch,
	mp *mpool.MPool,
) (err error) {
	if len(src.Vecs) == 0 {
		return
	}
	for i, vec := range src.Vecs {
		if outputBat.Vecs[i] != nil && outputBat.Vecs[i].IsReadOnly() {
			outputBat.Vecs[i].Free(nil)
			outputBat.Vecs[i] = nil
		}
		if outputBat.Vecs[i] == nil {
			outputBat.Vecs[i] = vector.NewVec(*vec.GetType(), mp)
		} else {
			outputBat.Vecs[i].ResetWithNewType(vec.GetType())
		}
		if err = outputBat.Vecs[i].UnionBatch(
			vec,
			0,
			vec.Length(),
			nil,
			mp,
		); err != nil {
			return
		}
	}
	outputBat.SetRowCount(outputBat.Vecs[0].Length())
	return
}

// batchOfPool reports whether every vector of bat belongs to mp, so bat can
// be handed to a caller that allocates through mp.
func batchOfPool(bat *batch.Batch, mp *mpool.MPool) bool {
	for _, vec := range bat.Vecs {
		if vec != nil && vec.MPool() != mp {
			return false
		}
	}
	return true
}
